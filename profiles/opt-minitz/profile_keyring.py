"""Per-identity Colab CLI keys. Never put OAuth data or passphrases in argv."""
import argparse
import getpass
import hashlib
import json
import logging
import os
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile
import time

from keyring.backend import KeyringBackend
from keyring.errors import PasswordDeleteError
from nacl.public import Box, PrivateKey, PublicKey
from nacl.secret import SecretBox
from nacl.pwhash import argon2id

PAIR = ("google-colab-cli", "oauth_token")
VERSION = "minitz.colab/1"


def encode(obj):
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def write(path, data, *, replace=False):
    """Durable same-directory publish. Never truncate a previous recovery file."""
    path = Path(path)
    fd, temp = tempfile.mkstemp(dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        if replace:
            os.replace(temp, path)
        else:
            os.link(temp, path)
        if os.name != "nt":
            fd = os.open(path.parent, os.O_DIRECTORY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
    finally:
        Path(temp).unlink(missing_ok=True)


def protect(name, data, decrypt=False):
    """Only pipe data to the OS credential API. No plaintext temporary files."""
    if sys.platform.startswith("linux"):
        op = "decrypt" if decrypt else "encrypt"
        cmd = ["/usr/bin/systemd-creds", op, "--name=" + name]
        if os.geteuid():
            cmd.append("--user")
        cmd.extend(["-", "-"])
    elif os.name == "nt":
        op = "Unprotect" if decrypt else "Protect"
        ps = ("$ErrorActionPreference='Stop';Add-Type -AssemblyName System.Security;"
              "$m=New-Object IO.MemoryStream;[Console]::OpenStandardInput().CopyTo($m);"
              "$d=[Security.Cryptography.ProtectedData]::" + op +
              "($m.ToArray(),[Text.Encoding]::UTF8.GetBytes('" + name +
              "'),[Security.Cryptography.DataProtectionScope]::CurrentUser);"
              "[Console]::OpenStandardOutput().Write($d,0,$d.Length)")
        cmd = [os.environ["SystemRoot"] + r"\System32\WindowsPowerShell\v1.0\powershell.exe",
               "-NoProfile", "-NonInteractive", "-Command", ps]
    else:
        raise RuntimeError("No supported OS vault")
    p = subprocess.run(cmd, input=data, capture_output=True, timeout=15)
    if p.returncode or not p.stdout:
        raise RuntimeError("OS credential protection failed")
    return p.stdout


def receive(path):
    if path.is_symlink() or not path.is_file() or path.stat().st_size > 131072:
        raise ValueError("Invalid encrypted record")
    return path.read_bytes()


class Profile(KeyringBackend):
    """One process selects one exact account. No default, chaining, or fallback."""
    priority = 0

    def __init__(self, root, account):
        super().__init__()
        self.account = account.strip().lower()
        if self.account.count("@") != 1 or not self.account.isascii() or any(
                ord(c) < 33 for c in self.account):
            raise ValueError("An explicit account is required")
        self.root = Path(root)
        self.root.mkdir(parents=True, mode=0o700, exist_ok=True)
        if self.root.is_symlink() or (os.name != "nt" and (
                self.root.stat().st_uid != os.getuid() or self.root.stat().st_mode & 0o077)):
            raise PermissionError("Private custody directory required")
        self.tag = "colab-" + hashlib.sha256(self.account.encode()).hexdigest()
        self.path = self.root / (self.tag + ".cred")

    def machine(self):
        path = self.root / "recipient.cred"
        if not path.exists():
            blob = protect("minitz-colab-recipient", bytes(PrivateKey.generate()))
            try:
                write(path, blob)
            except FileExistsError:
                pass
        return PrivateKey(protect("minitz-colab-recipient", receive(path), True))

    def record(self):
        data = json.loads(protect(self.tag, receive(self.path), True))
        self.validate(data)
        return data

    def validate(self, data):
        if data["schema"] != VERSION or data["account"] != self.account:
            raise ValueError("Identity mismatch")
        if data["kind"] == "lease":
            if set(data) != {"schema", "kind", "account", "expires", "token"}:
                raise ValueError("Unexpected lease field")
            if not time.time() < data["expires"] <= time.time() + 3600:
                raise PermissionError("Lease expired or invalid")
        elif data["kind"] != "owner" or not isinstance(data["oauth"], str):
            raise ValueError("Invalid profile")

    def publish(self, data, *, replace=False):
        self.validate(data)
        blob = protect(self.tag, encode(data))
        if json.loads(protect(self.tag, blob, True)) != data:
            raise RuntimeError("Encrypted readback mismatch")
        write(self.path, blob, replace=replace)

    def get_password(self, service, username):
        if (service, username) != PAIR or not self.path.exists():
            return None
        data = self.record()
        if data["kind"] != "owner":
            raise PermissionError("A lease cannot access an owner keyring")
        return data["oauth"]

    def set_password(self, service, username, password):
        if (service, username) != PAIR:
            raise ValueError("Unexpected keyring namespace")
        # The account must be checked against Google before any persistent save.
        credentials = checked_owner(password, self.account)
        self.store(credentials.to_json())

    def store(self, oauth):
        if self.path.exists() and self.record()["kind"] != "owner":
            raise PermissionError("Cannot upgrade a lease")
        self.publish(dict(schema=VERSION, account=self.account, kind="owner", oauth=oauth),
                     replace=self.path.exists())

    def delete_password(self, service, username):
        if (service, username) != PAIR or not self.path.exists():
            raise PasswordDeleteError("Profile missing")
        self.path.unlink()

    def send(self, recipient_hex, record):
        self.validate(record)
        box = Box(self.machine(), PublicKey(bytes.fromhex(recipient_hex)))
        return bytes(box.encrypt(encode(record)))

    def unpack(self, sender_hex, blob):
        box = Box(self.machine(), PublicKey(bytes.fromhex(sender_hex)))
        data = json.loads(box.decrypt(blob))
        self.validate(data)
        return data

    def accept(self, blob, data):
        """Do not replace a working identity. Preserve an anti-replay marker."""
        stamp = self.root / ("used-" + hashlib.sha256(blob).hexdigest())
        if self.path.exists():
            raise FileExistsError("Existing profile preserved")
        write(stamp, b"used\n")
        try:
            self.publish(data)
        except Exception:
            stamp.unlink(missing_ok=True)
            raise

    def backup(self, password):
        data = self.record()
        if data["kind"] != "owner":
            raise PermissionError("No backup of a temporary lease")
        salt = secrets.token_bytes(argon2id.SALTBYTES)
        return salt + bytes(recovery_box(password, salt).encrypt(encode(data)))

    def recover(self, password, blob):
        salt = blob[:argon2id.SALTBYTES]
        data = json.loads(recovery_box(password, salt).decrypt(blob[len(salt):]))
        self.validate(data)
        if data["kind"] != "owner":
            raise PermissionError("Owner backup required")
        return data


def recovery_box(password, salt):
    if len(password) < 16:
        raise ValueError("Use a strong independent recovery passphrase")
    return SecretBox(argon2id.kdf(SecretBox.KEY_SIZE, password, salt,
                                  opslimit=3, memlimit=64 * 1024 * 1024))

def identity(credentials, account):
    import requests
    r = requests.get("https://www.googleapis.com/oauth2/v2/userinfo",
                     headers={"Authorization": "Bearer " + credentials.token},
                     allow_redirects=False, timeout=15)
    if r.status_code != 200:
        raise PermissionError("Userinfo failed")
    user = r.json()
    if user.get("verified_email") is not True or user.get("email", "").lower() != account:
        raise PermissionError("Unverified or unexpected Google identity")
    return credentials


def checked_owner(oauth, account):
    from google.oauth2.credentials import Credentials
    from google.auth.transport.requests import Request
    info = json.loads(oauth)
    if info.get("token_uri", "https://oauth2.googleapis.com/token") != "https://oauth2.googleapis.com/token":
        raise ValueError("Unexpected token endpoint")
    credentials = Credentials.from_authorized_user_info(info)
    if not credentials.valid:
        credentials.refresh(Request())
    return identity(credentials, account)


def verify(data):
    """Live, non-allocating identity check and provider call. No session names."""
    from google.auth.transport.requests import AuthorizedSession
    from google.oauth2.credentials import Credentials
    from colab_cli.client import Client, Prod
    if data["kind"] == "owner":
        creds = checked_owner(data["oauth"], data["account"])
    else:
        if time.time() >= data["expires"]:
            raise PermissionError("Lease expired")
        creds = identity(Credentials(token=data["token"]), data["account"])
    with AuthorizedSession(creds, max_refresh_attempts=0) as session:
        from colab_cli.state import SettingsStore
        settings = SettingsStore()
        assignments = Client(Prod(), session,
                             use_public_api=settings.load().use_public_api).list_assignments()
    return creds, len(assignments)


def lease(account, creds, seconds):
    from datetime import timezone
    if not 1 <= seconds <= 3600 or creds.expiry is None:
        raise ValueError("A short-lived access token with known expiry is required")
    limit = int(creds.expiry.replace(tzinfo=timezone.utc).timestamp()) - 10
    until = min(int(time.time()) + seconds, limit)
    if until <= time.time():
        raise PermissionError("Token expired")
    return dict(schema=VERSION, kind="lease", account=account, expires=until, token=creds.token)


def private_prompt(label):
    if not sys.stdin.isatty():
        raise PermissionError("Private local input required")
    import warnings
    with warnings.catch_warnings():
        warnings.simplefilter("error", getpass.GetPassWarning)
        return getpass.getpass(label)


def login(profile):
    # The CLI's default flow echoes interactive input. Use its packaged OAuth
    # configuration, request no extra scopes, and keep the code off the terminal.
    from google_auth_oauthlib.flow import InstalledAppFlow
    from colab_cli.auth import PUBLIC_SCOPES, REMOTE_REDIRECT_URI
    from importlib.resources import files
    if profile.path.exists() or not sys.stdin.isatty() or not sys.stdout.isatty():
        raise PermissionError("New profile and local terminal required")
    config = json.loads(files("colab_cli").joinpath("oauth_config.json").read_text())
    flow = InstalledAppFlow.from_client_config(config, PUBLIC_SCOPES)
    flow.redirect_uri = REMOTE_REDIRECT_URI
    url, _ = flow.authorization_url(prompt="consent", token_usage="remote",
                                    login_hint=profile.account)
    print(url)
    code = private_prompt("Google code on this machine only: ")
    flow.oauth2session.scope = None
    result = flow.fetch_token(code=code)
    flow.oauth2session.scope = result.get("scope")
    profile.set_password(*PAIR, flow.credentials.to_json())


def main():
    import keyring
    os.umask(0o077)
    logging.disable(logging.CRITICAL)
    parser = argparse.ArgumentParser()
    parser.add_argument("account")
    parser.add_argument("action", choices=("public", "check", "login", "assign",
                                         "transfer", "restore", "backup", "recover",
                                         "remove", "prune", "revoke"))
    parser.add_argument("--file", type=Path)
    parser.add_argument("--peer", help="independently verified public key, hex")
    parser.add_argument("--seconds", type=int, default=900)
    parser.add_argument("--root", type=Path, help="Explicit isolated account custody directory")
    args = parser.parse_args()
    root = args.root or (Path.home() / "MiniTZ" / "colab" / "keyrings")
    p = Profile(root, args.account)
    keyring.set_keyring(p)
    if args.action == "public":
        print(bytes(p.machine().public_key).hex())
        return
    if args.action == "login":
        login(p)
    if args.action == "prune":
        if p.path.exists():
            d = json.loads(protect(p.tag, receive(p.path), True))
            if (d["kind"] == "lease" and d["account"] == p.account
                    and d["expires"] <= time.time()):
                p.delete_password(*PAIR)
        return
    if args.action in ("remove", "revoke"):
        if args.action == "revoke":
            import requests
            d = p.record()
            if d["kind"] != "owner":
                raise PermissionError("Only owner grants may be revoked remotely")
            refresh = json.loads(d["oauth"])["refresh_token"]
            if not refresh:
                raise ValueError("Refresh grant missing")
            r = requests.post("https://oauth2.googleapis.com/revoke", data={"token": refresh},
                              timeout=15, allow_redirects=False)
            if r.status_code != 200:
                raise RuntimeError("Revocation unconfirmed")
        p.delete_password(*PAIR)
        print("Local profile removed")
        return
    if args.action == "backup":
        password = private_prompt("Independent recovery passphrase: ").encode()
        if password != private_prompt("Repeat passphrase: ").encode():
            raise ValueError("Passphrase mismatch")
        blob = p.backup(password)
        write(args.file, blob)
        if p.recover(password, receive(args.file)) != p.record():
            raise RuntimeError("Backup check failed")
        print("Recovery decryption verified")
        return
    if args.action in ("restore", "recover"):
        blob = receive(args.file)
        if args.action == "restore":
            d = p.unpack(args.peer, blob)
        else:
            d = p.recover(private_prompt("Recovery passphrase: ").encode(), blob)
        verify(d)
        p.accept(blob, d)
    data = p.record()
    if data["kind"] == "owner":
        # Exercise the actual CLI keyring lookup without the plaintext migration path.
        from colab_cli import auth
        if auth._get_token_from_keyring() != data["oauth"]:
            raise PermissionError("Wrong CLI account")
    creds, count = verify(data)
    if data["kind"] == "owner" and json.loads(data["oauth"]).get("token") != creds.token:
        p.store(creds.to_json())
        data = p.record()
    if args.action in ("assign", "transfer"):
        if data["kind"] != "owner":
            raise PermissionError("Temporary credentials cannot be reissued")
        if args.action == "assign":
            data = lease(p.account, creds, args.seconds)
        write(args.file, p.send(args.peer, data))
    print("Google identity verified. Colab runtime list succeeded. Count", count)


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        # Do not emit upstream bodies, tokens, URL parameters or tracebacks.
        print("Credential operation failed:", type(error).__name__, file=sys.stderr)
        raise SystemExit(1) from None
