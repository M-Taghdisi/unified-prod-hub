#!/usr/bin/env python3
"""MiniTZ portable account-scoped Colab CLI launcher (no automatic logins).

A coordinator may run on any authorized persistent host; account, slot and
session are supplied explicitly and do not depend on its hostname. Historical
AWS pins are available only through explicit --legacy-aws-host. Google owns
the Colab kernel; MiniTZ CloudFS/Supabase retain task authority.

Usage: python3 minitz_colab_aws_launcher.py [status|install|probe|sessions|start|exec|smoke]

No command performs an interactive login or copies OAuth/ADC material into
Colab, Google Drive, GitHub, GitHub Actions, or another server.
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import re
import socket
import subprocess
import sys
import tempfile
from typing import Any

HOSTS: dict[str, dict[str, str]] = {
    'ip-172-31-29-4': {
        'root': 'mahditld', 'account': 'mahdi@taghdisilabs.digital',
        'slot': 'aws-mahditld-01', 'session': 'minitz-mahditld-01',
        'node': 'minitzaws3-m7i',
    },
    'ip-172-31-41-12': {
        'root': 'solo', 'account': 'solo@taghdisilabs.digital',
        'slot': 'minitz-colab-02', 'session': 'minitz-solo-01',
        'node': 'minitzaws2-c7',
    },
    'ip-172-31-37-164': {
        'root': 'admin', 'account': 'admin@taghdisilabs.digital',
        'slot': 'minitz-colab-04', 'session': 'minitz-admin-01',
        'node': 'minitzaws1-c7',
    },
    'ip-172-31-45-176': {
        'root': 'info', 'account': 'info@taghdisilabs.digital',
        'slot': 'minitz-colab-03', 'session': 'minitz-info-01',
        'node': 'minitzaws4-c7',
    },
}

LANE_STATE_ROOT = Path("/opt/minitz/state/lanes")


class LaunchError(RuntimeError):
    pass


def _required_list(value: Any, name: str) -> list[Any]:
    if not isinstance(value, list):
        raise LaunchError('REGISTRY_INVALID: ' + name + ' must be an array')
    return value


def _index_records(items: list[Any], key: str, label: str) -> dict[str, dict[str, Any]]:
    indexed: dict[str, dict[str, Any]] = {}
    for item in items:
        if not isinstance(item, dict):
            raise LaunchError(f'REGISTRY_INVALID: {label} entry must be an object')
        identity = str(item.get(key) or '').strip()
        if not identity or identity in indexed:
            raise LaunchError(f'REGISTRY_INVALID: duplicate or missing {key}')
        indexed[identity] = item
    return indexed


def _load_normalized_federation(payload: dict[str, Any]) -> dict[str, list[dict[str, Any]]]:
    model = payload.get('provider_federation')
    if not isinstance(model, dict) or model.get('schema') != 'minitz.provider_federation/v1':
        raise LaunchError('REGISTRY_INVALID: provider_federation schema is missing or unsupported')
    providers_raw = _required_list(model.get('providers'), 'providers')
    accounts_raw = _required_list(model.get('accounts'), 'accounts')
    hosts_raw = _required_list(model.get('hosts'), 'hosts')
    assignments = _required_list(model.get('assignments'), 'assignments')
    _required_list(model.get('resources'), 'resources')
    _required_list(model.get('delegations'), 'delegations')
    if not providers_raw and not accounts_raw and not hosts_raw and not assignments:
        raise LaunchError('REGISTRY_UNPOPULATED: no provider federation records')
    if not providers_raw or not accounts_raw or not hosts_raw or not assignments:
        raise LaunchError('REGISTRY_INVALID: provider federation is incomplete')

    providers = _index_records(providers_raw, 'provider_id', 'provider')
    accounts = _index_records(accounts_raw, 'account_id', 'account')
    hosts = _index_records(hosts_raw, 'host_id', 'host')
    for account in accounts.values():
        if str(account.get('provider_id') or '') not in providers:
            raise LaunchError('REGISTRY_INVALID: account references unknown provider')

    by_hostname: dict[str, list[dict[str, Any]]] = {}
    for host in hosts.values():
        names = host.get('hostnames')
        if not isinstance(names, list) or not names or not all(
                isinstance(name, str) and name.strip() for name in names):
            raise LaunchError('REGISTRY_INVALID: hostnames must contain registered names')
        for name in names:
            normalized = name.strip()
            if normalized in by_hostname:
                raise LaunchError('REGISTRY_INVALID: hostname assigned to multiple hosts')
            by_hostname[normalized] = []

    seen_assignments: set[str] = set()
    seen_lanes: set[tuple[str, str, str, str]] = set()
    for assignment in assignments:
        if not isinstance(assignment, dict):
            raise LaunchError('REGISTRY_INVALID: assignment entry must be an object')
        assignment_id = str(assignment.get('assignment_id') or '').strip()
        if not assignment_id or assignment_id in seen_assignments:
            raise LaunchError('REGISTRY_INVALID: duplicate or missing assignment_id')
        seen_assignments.add(assignment_id)
        authorization = assignment.get('authorization_state', assignment.get('status'))
        if authorization != 'AUTHORIZED':
            continue
        host_id = str(assignment.get('host_id') or '')
        account_id = str(assignment.get('account_id') or '')
        if host_id not in hosts or account_id not in accounts:
            raise LaunchError('REGISTRY_INVALID: assignment references unknown host or account')
        account = accounts[account_id]
        provider_id = str(account['provider_id'])
        declared_provider = assignment.get('provider_id')
        if declared_provider is not None and declared_provider != provider_id:
            raise LaunchError('REGISTRY_INVALID: assignment provider/account mismatch')
        email = str(account.get('authentication_identity') or '').strip()
        session = str(assignment.get('session') or '').strip()
        slot = str(assignment.get('slot') or '').strip()
        execution_identity = str(assignment.get('execution_identity')
                                 or account.get('execution_identity') or '').strip()
        permissions = assignment.get('permissions')
        if not email or not session or not slot or not execution_identity:
            raise LaunchError('REGISTRY_INVALID: authorized assignment is missing routing fields')
        if not isinstance(permissions, list) or not all(isinstance(value, str) for value in permissions):
            raise LaunchError('REGISTRY_INVALID: assignment permissions must be strings')
        lane_key = (host_id, provider_id, account_id, session)
        if lane_key in seen_lanes:
            raise LaunchError('REGISTRY_INVALID: duplicate provider account assignment')
        seen_lanes.add(lane_key)
        host = hosts[host_id]
        lane: dict[str, Any] = {
            'root': str(assignment.get('root') or account.get('profile_id') or account_id),
            'account': email,
            'account_id': account_id,
            'provider_id': provider_id,
            'profile_id': str(assignment.get('profile_id') or account.get('profile_id') or account_id),
            'identity_type': str(account.get('identity_type') or account.get('account_type') or 'unknown'),
            'authentication_state': str(assignment.get('authentication_state')
                                        or account.get('authentication_state') or 'UNVERIFIED'),
            'slot': slot,
            'session': session,
            'node': str(host.get('node') or host.get('node_name') or host_id),
            'host_id': host_id,
            'route_state': str(assignment.get('route_state')
                               or host.get('route_state') or 'UNVERIFIED'),
            'execution_identity': execution_identity,
            'permissions': list(permissions),
        }
        for hostname in host['hostnames']:
            by_hostname[hostname.strip()].append(dict(lane))
    populated = {hostname: lanes for hostname, lanes in by_hostname.items() if lanes}
    if not populated:
        raise LaunchError('REGISTRY_UNPOPULATED: no authorized host assignments')
    return populated



def _require_registered_lane(lane, provider):
    path = Path("/opt/minitz/ops/connectors/account_federation.json")
    if path.resolve() != path or not path.is_file():
        raise LaunchError("REGISTRY_MISSING")
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise LaunchError("REGISTRY_INVALID") from exc
    if not isinstance(payload,dict) or payload.get("schema") != "minitz.account_federation/v1":
        raise LaunchError("REGISTRY_INVALID")
    rows = _load_normalized_federation(payload).get(lane["node"], [])
    matches = [row for row in rows if row["provider_id"] == provider and
               all(row[k] == lane[k] for k in ("account","root","slot","session"))]
    if len(matches) != 1 or "execute" not in matches[0]["permissions"]:
        raise LaunchError("UNAUTHORIZED_OR_AMBIGUOUS_FEDERATION_LANE")
    if matches[0]["execution_identity"] != "os_user:" + _rx_seat():
        raise LaunchError("ASSIGNED_LINUX_SEAT_REQUIRED")


def _rx_seat():
    import pwd
    user = pwd.getpwuid(os.geteuid())
    if os.geteuid() == 0 or user.pw_uid != os.geteuid() or user.pw_name not in {
        "personalgmail","ma.taghdisigmail","icloud","solotld",
        "mahditld","infotld","admintld","managertld"
    } or Path(user.pw_dir) != Path("/home") / user.pw_name or Path.home() != Path(user.pw_dir):
        raise LaunchError("RX_NATIVE_LINUX_SEAT_REQUIRED")
    return user.pw_name


def _colab_state():
    base = LANE_STATE_ROOT / _rx_seat()
    if base.resolve() != base or not base.is_dir() or base.stat().st_uid != os.geteuid():
        raise LaunchError("INVALID_SEAT_ROOT")
    folder = base / "colab"
    if folder.is_symlink() or folder.resolve() != folder:
        raise LaunchError("INVALID_COLAB_ROOT")
    folder.mkdir(mode=0o700,exist_ok=True)
    st = folder.stat()
    if (not folder.is_dir() or st.st_uid != os.geteuid() or st.st_mode & 0o007
            or (st.st_mode & 0o070 and st.st_gid != base.stat().st_gid)):
        raise LaunchError("INVALID_COLAB_STATE_OWNER_OR_GROUP")
    return folder


def resolve_host(hostname: str) -> dict[str, str]:
    try:
        return HOSTS[hostname]
    except KeyError as exc:
        raise LaunchError('HOST_NOT_REGISTERED: ' + hostname) from exc


def resolve_lane(hostname: str, *, account=None, root=None, slot=None, session=None,
                 legacy_aws=False) -> dict[str, str]:
    values=(account,root,slot,session)
    if legacy_aws:
        if any(v is not None for v in values):
            raise LaunchError("LEGACY_AWS_AND_PORTABLE_LANE_CONFLICT")
        return resolve_host(hostname)
    if not all(isinstance(v,str) and v for v in values):
        raise LaunchError("EXPLICIT_ACCOUNT_ROOT_SLOT_SESSION_REQUIRED")
    if not re.fullmatch(r"[^\s@]+@[^\s@]+",account) or any(
        not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,119}",v)
        for v in (root,slot,session)):
        raise LaunchError("INVALID_PORTABLE_LANE")
    return {"root":root,"account":account,"slot":slot,"session":session,"node":hostname}

def paths(home: Path) -> dict[str, Path]:
    # Never repoint HOME to a disposable /content or /tmp location.
    return {
        'adc': home / '.config/gcloud/application_default_credentials.json',
        'sessions': home / '.config/colab-cli/sessions.json',
        'settings': home / '.config/colab-cli/settings.json',
        'legacy_oauth': home / '.config/colab-cli/token.json',
        'venv': Path('/opt/minitz/toolchains/colab-cli-venv'),
    }


def find_colab(home: Path | None = None) -> str | None:
    exe = Path("/opt/minitz/toolchains/colab-cli-venv/bin/colab")
    if not exe.is_file() or not os.access(exe, os.X_OK):
        return None
    if not exe.resolve().is_relative_to("/opt/minitz/toolchains/"):
        raise LaunchError("UNTRUSTED_TOOLCHAIN")
    for path in (exe.resolve(),*exe.resolve().parents):
        st = path.stat()
        if st.st_uid != 0 or st.st_mode & 0o022:
            raise LaunchError("UNTRUSTED_TOOLCHAIN")
    return str(exe)


def inspect(lane: dict[str, str], home: Path) -> dict[str, Any]:
    loc = paths(home)
    cli = find_colab(home)
    return {
        'status': 'INSTALLED' if cli else 'CLI_MISSING',
        'node': lane['node'], 'root': lane['root'], 'expected_account': lane['account'],
        'slot': lane['slot'], 'session': lane['session'],
        'cli_present': bool(cli), 'cli_path': cli,
        'adc_file_present': loc['adc'].is_file(),
        'colab_sessions_file_present': loc['sessions'].is_file(),
        'colab_settings_file_present': loc['settings'].is_file(),
        'colab_legacy_oauth_file_present': loc['legacy_oauth'].is_file(),
        'cached_oauth_keyring_state': 'NOT_INSPECTED',
        'authenticated_google_identity': 'NOT_YET_PROVEN',
        'credential_values_examined': False,
        'login_prompt_triggered': False,
        'aws_home_is_persistent': not str(home).startswith(('/content/', '/tmp/')),
    }


def run_cmd(argv: list[str], *, quiet: bool = False, timeout: int | None = 45,
            input_text: str | None = None) -> subprocess.CompletedProcess[str]:
    env = os.environ.copy()
    state = str(_colab_state())
    env["MINITZ_COLAB_LEDGER_DIR"] = state
    # Prevent auto-starting a browser or waiting for paste-code/other stdin.
    env['BROWSER'] = '/bin/false'
    env['PYTHONUNBUFFERED'] = '1'
    try:
        # Keep existing shared receipts accessible; isolate only transient CLI files.
        with tempfile.TemporaryDirectory(prefix=".cli-", dir=state) as scratch:
            env.update(TMPDIR=scratch, TEMP=scratch, TMP=scratch)
            proc = subprocess.run(
                argv, input=input_text, stdin=subprocess.DEVNULL if input_text is None else None,
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=env,
                timeout=timeout, check=False,
            )
    except subprocess.TimeoutExpired as exc:
        raise LaunchError('UPSTREAM_TIMEOUT: ' + argv[-1]) from exc
    if quiet:
        return proc
    return proc


def auth_candidates(home: Path, auth: str) -> tuple[str, ...]:
    """Prefer the existing ADC login, then check the native Colab OAuth keyring.

    Native Colab OAuth is commonly kept in the OS credential store, so absence
    of the old JSON files is NOT evidence of no login. Only provider-native
    whoami is authoritative. All probes are bounded, non-interactive and
    run within this Unix user: credentials are never copied or printed.
    """
    if auth in ('adc', 'oauth2'):
        return (auth,)
    loc = paths(home)
    env_adc = os.environ.get('GOOGLE_APPLICATION_CREDENTIALS', '')
    adc_present = loc['adc'].is_file() or bool(env_adc and Path(env_adc).is_file())
    return ('adc', 'oauth2') if adc_present else ('oauth2',)


def verify_account(lane: dict[str, str], home: Path, auth: str = 'auto') -> str:
    cli = find_colab(home)
    if not cli:
        raise LaunchError('CLI_MISSING: run install once on this coordinator')
    incomplete = None
    mismatched_identity = False
    for mode in auth_candidates(home, auth):
        try:
            result = run_cmd([cli, '--auth=' + mode, 'whoami'],
                             quiet=True, timeout=35)
        except LaunchError as exc:
            if auth != 'auto':
                raise
            incomplete = str(exc).split(':', 1)[0]
            continue
        if result.returncode != 0:
            continue
        match = re.search(r'^Email:\s*([^\s]+)', result.stdout,
                          flags=re.MULTILINE | re.IGNORECASE)
        if match is None:
            incomplete = 'IDENTITY_NOT_READABLE'
            continue
        actual = match.group(1).lower()
        expected = lane['account'].lower()
        if actual != expected:
            # An unrelated ADC login must not hide a valid native OAuth login.
            # Inspect the other cached provider but never use the wrong identity.
            if auth != 'auto':
                raise LaunchError('ACCOUNT_MISMATCH: host is pinned to ' + expected +
                                  ', authenticated identity differs')
            mismatched_identity = True
            continue
        required = ('/auth/colaboratory', '/auth/userinfo.email')
        if any(scope not in result.stdout for scope in required):
            incomplete = 'COLAB_SCOPE_MISSING'
            continue
        return mode
    if incomplete in ('COLAB_SCOPE_MISSING', 'UPSTREAM_TIMEOUT',
                      'IDENTITY_NOT_READABLE'):
        raise LaunchError(incomplete + ': cached login did not satisfy account requirements; no browser started')
    if mismatched_identity:
        raise LaunchError('ACCOUNT_MISMATCH: no cached Colab identity matched the pinned account ' +
                          lane['account'] + '; no browser started')
    if incomplete:
        raise LaunchError(incomplete + ': cached login did not satisfy account requirements; no browser started')
    raise LaunchError('AUTH_NOT_ESTABLISHED: no reusable native Colab CLI or ADC login verified; no interactive login attempted')


def install(lane: dict[str, str], home: Path) -> dict[str, Any]:
    existing = find_colab(home)
    if not existing:
        raise LaunchError("ROOT_MANAGED_COLAB_TOOLCHAIN_REQUIRED")
    return {"status":"REUSED_EXISTING_CLI","cli_path":existing,"account":lane["account"]}


def _session_cmd(lane: dict[str, str], home: Path, mode: str) -> list[str]:
    cli = find_colab(home)
    if cli is None:
        raise LaunchError('CLI_MISSING')
    return [cli, '--auth=' + mode]


def start(lane: dict[str, str], home: Path, auth: str,
          gpu: str | None, *, tpu: str | None = None, high_mem: bool = False) -> dict[str, Any]:
    if gpu and tpu:
        raise LaunchError("GPU_TPU_MUTUALLY_EXCLUSIVE")
    mode = verify_account(lane, home, auth)
    prefix = _session_cmd(lane, home, mode)
    name = lane['session']
    # Avoid allocating a second accelerator VM for a still-live session.
    exists = run_cmd(prefix + ['status', '-s', name], quiet=True, timeout=40)
    # Official CLI returns *exit 0* even when it prints "Session not found".
    # A failed provider readback must not provision a duplicate paid session.
    if exists.returncode != 0:
        raise LaunchError('COLAB_STATUS_UNVERIFIED: session lookup failed; allocation not attempted')
    if '[' + name + ']' in exists.stdout:
        return {'status': 'REUSED', 'session': name, 'node': lane['node'], 'account_verified': True}
    if not ("Session '" + name + "' not found" in exists.stdout):
        raise LaunchError('COLAB_STATUS_UNVERIFIED: unexpected status response; allocation not attempted')
    command = prefix + ['new', '-s', name]
    if gpu is not None:
        command.extend(['--gpu', gpu])
    if tpu is not None:
        command.extend(['--tpu', tpu])
    if high_mem:
        command.append('--high-mem')
    created = run_cmd(command, quiet=True, timeout=110)
    if created.returncode != 0:
        raise LaunchError('COLAB_SESSION_ALLOCATION_FAILED: entitlement, provider quota or API status requires readback')
    return {'status': 'CREATED', 'session': name, 'node': lane['node'],
            'account_verified': True, 'requested_gpu': gpu or ('CPU' if not tpu else None), 'requested_tpu': tpu, 'high_mem_requested': high_mem}


def named_session_absent(result, name):
    """Handle native Colab 0.8.1 stderr as well as legacy stdout."""
    expected = {f"Session '{name}' not found", f"Session '{name}' not found.",
                f"[colab] Session '{name}' not found."}
    stdout, stderr = result.stdout, getattr(result, 'stderr', '')
    if result.returncode == 0:
        return stdout.strip() in expected
    return (result.returncode == 1 and isinstance(stderr, str)
            and not stdout.strip() and stderr.strip() in expected)


def sessions(lane: dict[str, str], home: Path, auth: str) -> dict[str, Any]:
    """Read the registered session's *live provider state*, not a cached file flag."""
    mode = verify_account(lane, home, auth)
    name = lane['session']
    result = run_cmd(_session_cmd(lane, home, mode) + ['status', '-s', name],
                     quiet=True, timeout=50)
    absent = named_session_absent(result, name)
    if result.returncode != 0 and not absent:
        raise LaunchError('COLAB_SESSIONS_API_FAILED: authenticated backend readback unavailable')
    present = result.returncode == 0 and '[' + name + ']' in result.stdout
    if not absent and not present:
        raise LaunchError('COLAB_SESSIONS_API_FAILED: unexpected provider response')
    # Never expose the raw CLI text; it may contain temporary runtime URLs.
    status = re.search(r'Status:\s*([A-Za-z_]+)', result.stdout)
    hardware = re.search(r'Hardware:\s*([A-Za-z0-9_-]+)', result.stdout)
    return {'status': 'SESSIONS_READABLE', 'account_verified': True,
            'node': lane['node'], 'session_name': name,
            'session_present': present and not absent,
            'session_status': status.group(1).upper() if present and status else
                              'PRESENT_UNKNOWN' if present else 'NOT_FOUND',
            'hardware': hardware.group(1) if present and hardware else None,
            'backend_response_bytes': len(result.stdout)}


def execute(lane: dict[str, str], home: Path, auth: str,
            file: str | None, smoke: bool = False, *, command: str | None = None) -> dict[str, Any]:
    if command is not None and (not command.strip() or file is not None or smoke):
        raise LaunchError('INVALID_SHELL_COMMAND')
    mode = verify_account(lane, home, auth)
    base = _session_cmd(lane, home, mode) + ['exec', '-s', lane['session'], '--timeout', '0']
    if command is not None:
        # Use the existing session and native CLI stdin transport; never provision.
        code = (
            "import subprocess, json\n"
            "r = subprocess.run(['bash', '-lc', " + repr(command) + "], "
            "stdin=subprocess.DEVNULL, capture_output=True, text=True, errors='replace')\n"
            "print('MINITZ_SHELL=' + json.dumps({'remote_exit_code': r.returncode, "
            "'stdout': r.stdout[-8000:], 'stderr': r.stderr[-8000:]}))\n"
        )
        response = run_cmd(base, quiet=True, timeout=None, input_text=code)
        if response.returncode != 0:
            raise LaunchError('COLAB_EXEC_FAILED: existing session execution failed')
        records = [line[len('MINITZ_SHELL='):] for line in response.stdout.splitlines()
                   if line.startswith('MINITZ_SHELL=')]
        try:
            result = json.loads(records[-1])
            if type(result.get('remote_exit_code')) is not int or not all(
                isinstance(result.get(k), str) for k in ('stdout', 'stderr')
            ):
                raise ValueError('invalid result')
        except (IndexError, ValueError, TypeError, AttributeError):
            raise LaunchError('COLAB_SHELL_RESULT_UNVERIFIED: no valid remote exit receipt')
        return {**result, 'status': 'EXECUTED', 'session': lane['session'], 'account_verified': True}
    if smoke:
        data = ('import hashlib, platform, json\n'
                'print(json.dumps({"minitz_colab_smoke": True, "python": platform.python_version(), '
                '"digest": hashlib.sha256(b"MiniTZ-Colab-CPU-2026").hexdigest()}))\n')
        response = run_cmd(base, quiet=True, timeout=80, input_text=data)
    else:
        if not file or not Path(file).is_file():
            raise LaunchError('LOCAL_INPUT_NOT_FOUND: use --file /existing/source.py')
        if Path(file).suffix not in ('.py', '.ipynb'):
            raise LaunchError('INPUT_TYPE_NOT_ALLOWED: only .py and .ipynb')
        response = run_cmd(base + ['-f', file], quiet=True, timeout=None)
    if response.returncode != 0:
        raise LaunchError('COLAB_EXEC_FAILED: check existing session and provider output; no new login attempted')
    # The durable CLI history remains on the AWS host; actual product receipts
    # are handled by existing MiniTZ Supabase CAS / Drive owner-side workflow.
    return {'status': 'EXECUTED', 'session': lane['session'], 'account_verified': True,
            'stdout_excerpt': response.stdout[-500:]}


def execute_all(lane, home, auth, command):
    if not command or not command.strip():
        raise LaunchError("INVALID_SHELL_COMMAND")
    mode = verify_account(lane, home, auth)
    response = run_cmd(_session_cmd(lane, home, mode) + ["sessions"], quiet=True, timeout=50)
    if response.returncode != 0:
        raise LaunchError("COLAB_SESSIONS_API_FAILED")
    names = []
    unattached = 0
    for line in response.stdout.splitlines():
        match = re.match(r"^\[([A-Za-z0-9][A-Za-z0-9_.-]{0,119}|\?)\] .+ \| Hardware:", line)
        if not match:
            continue
        name = match.group(1)
        if name == "?":
            unattached += 1
        elif name not in names:
            names.append(name)
    if not names and not unattached:
        lines = [line.strip() for line in response.stdout.splitlines() if line.strip()
                 and not re.fullmatch(r"\[colab\] Pruned [0-9]+ stale local session\(s\)\.", line.strip())]
        if lines != ["[colab] No active sessions found on server."]:
            raise LaunchError("COLAB_SESSIONS_RESPONSE_UNVERIFIED")
        return {"status": "NO_ACTIVE_SESSIONS", "results": [], "unattached_sessions": 0}
    results = []
    for name in names:
        try:
            results.append(execute({**lane, "session": name}, home, mode, None, command=command))
        except LaunchError as exc:
            results.append({"session": name, "status": "UNVERIFIED", "error": str(exc)})
    ok = not unattached and all(r.get("status") == "EXECUTED" and r.get("remote_exit_code") == 0 for r in results)
    return {"status": "EXECUTED" if ok else "PARTIAL", "results": results, "unattached_sessions": unattached}


def model_request(lane: dict[str, str], home: Path, auth: str, *, prompt: str | None = None) -> dict[str, Any]:
    """Call a resident model over the existing authenticated Colab session only."""
    if prompt is not None and (not prompt.strip() or len(prompt) > 65536):
        raise LaunchError('INVALID_MODEL_PROMPT')
    mode = verify_account(lane, home, auth)
    code = 'PROMPT = ' + repr(prompt) + '\n' + """import json, urllib.request, urllib.error
try:
    if PROMPT is None:
        with urllib.request.urlopen('http://127.0.0.1:8080/health', timeout=10) as r:
            body = json.load(r)
        result = {'status': 'READY' if body.get('status') == 'ok' else 'UNAVAILABLE'}
    else:
        data = json.dumps({'messages':[{'role':'user','content':PROMPT}], 'max_tokens':512,'stream':False}).encode()
        req = urllib.request.Request('http://127.0.0.1:8080/v1/chat/completions', data=data, headers={'Content-Type':'application/json'})
        with urllib.request.urlopen(req, timeout=90) as r:
            body = json.load(r)
        message = body['choices'][0]['message'].get('content')
        result = {'status':'INFERRED','text':message} if isinstance(message,str) and message.strip() else {'status':'UNAVAILABLE'}
except (OSError, ValueError, KeyError, IndexError, TypeError):
    result = {'status':'UNAVAILABLE'}
print('MINITZ_MODEL='+json.dumps(result))
"""
    response = run_cmd(_session_cmd(lane, home, mode) + ['exec','-s',lane['session'],'--timeout','100'], quiet=True, timeout=125, input_text=code)
    matches = [line[len('MINITZ_MODEL='):] for line in response.stdout.splitlines() if line.startswith('MINITZ_MODEL=')]
    if response.returncode or len(matches) != 1:
        raise LaunchError('MODEL_EXEC_UNVERIFIED')
    try:
        result = json.loads(matches[0])
    except ValueError as exc:
        raise LaunchError('MODEL_RESPONSE_INVALID') from exc
    if not isinstance(result,dict) or result.get('status') not in ({'READY','UNAVAILABLE'} if prompt is None else {'INFERRED','UNAVAILABLE'}):
        raise LaunchError('MODEL_RESPONSE_INVALID')
    if result['status']=='INFERRED' and (not isinstance(result.get('text'),str) or not result['text'].strip()):
        raise LaunchError('MODEL_RESPONSE_INVALID')
    return {**result,'session':lane['session'],'account_verified':True,'node':lane['node']}


def portable_runtime():
    import importlib.util
    path = Path(__file__).resolve().parents[1] / 'minitz_colab_runtime.py'
    spec = importlib.util.spec_from_file_location('minitz_colab_portable_runtime', path)
    if spec is None or spec.loader is None:
        raise LaunchError('PORTABLE_RUNTIME_UNAVAILABLE')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def execution_root_slug(lane, registry, seat):
    """Match the actual provider principal, never infer it from the seat owner."""
    execution = registry.get('execution', {})
    account = lane['account'].casefold()
    candidates = [row for row in execution.get('rx_private_consent', {}).get('slots', [])
                  if str(row.get('account','')).casefold() == account
                  and (row.get('current_native_colab_seat') or row.get('alias')) == seat]
    if len(candidates) != 1:
        raise LaunchError('EXECUTION_IDENTITY_UNREGISTERED_OR_AMBIGUOUS')
    slots = [row for row in execution.get('slots', [])
             if row.get('slot_id') == lane['slot']
             and str(row.get('browser_account', {}).get('registered_email','')).casefold() == account]
    if len(slots) > 1:
        raise LaunchError('EXECUTION_SLOT_AMBIGUOUS')
    slug = slots[0].get('execution_root_slug') if slots else candidates[0].get('alias')
    if not isinstance(slug,str) or not re.fullmatch(r'[a-z][a-z0-9_-]{0,39}',slug):
        raise LaunchError('EXECUTION_ROOT_UNREGISTERED')
    return slug


def preserve_job_receipt(rt, job, slot, result, ledger):
    receipt = result.get('receipt') if isinstance(result,dict) else None
    if not isinstance(receipt,dict) or receipt.get('schema') != rt.RECEIPT:
        raise LaunchError('COLAB_JOB_RECEIPT_INVALID')
    expected = {'root_id':job['root_id'],'job_id':job['job_id'],'task_id':job['task_id'],
                'kind':job['kind'],'slot_id':slot,'input_sha256':rt.fingerprint(job)}
    if any(receipt.get(k)!=v for k,v in expected.items()) or not rt.receipt_digest_matches(receipt):
        raise LaunchError('COLAB_JOB_RECEIPT_SCOPE_OR_DIGEST_MISMATCH')
    if result.get('receipt_sha256') != receipt.get('receipt_sha256') or result.get('status') not in (receipt.get('status'), 'ALREADY_COMPLETE' if receipt.get('status')=='COMPLETE' else receipt.get('status')):
        raise LaunchError('COLAB_JOB_RECEIPT_STATUS_MISMATCH')
    if 'output' in receipt and rt.fingerprint(receipt['output']) != receipt.get('output_sha256'):
        raise LaunchError('COLAB_JOB_OUTPUT_DIGEST_MISMATCH')
    if not any(old.get('receipt_sha256') == receipt['receipt_sha256'] for old in ledger.events()):
        ledger.append(receipt)
    return receipt


def build_portable_job_code(source, job, slot):
    """Keep the same tested runtime namespace in the same live kernel."""
    import hashlib
    digest=hashlib.sha256(source.encode('utf-8')).hexdigest()
    return '_minitz_source = '+repr(source)+'\n_minitz_source_digest = '+repr(digest)+'\n_minitz_job = '+repr(job)+'\n_minitz_slot = '+repr(slot)+"""
import hashlib as _minitz_hashlib
if _minitz_hashlib.sha256(_minitz_source.encode('utf-8')).hexdigest() != _minitz_source_digest:
    raise ValueError('MiniTZ portable source digest mismatch')
if globals().get('_minitz_portable_cache',{}).get('sha256') != _minitz_source_digest:
    _minitz_namespace = {'__name__':'minitz_colab_runtime'}
    exec(compile(_minitz_source,'minitz_colab_runtime.py','exec'),_minitz_namespace)
    _minitz_portable_cache = {'sha256':_minitz_source_digest,'namespace':_minitz_namespace}
_minitz_rt = _minitz_portable_cache['namespace']
_minitz_base = _minitz_rt['Path'](_minitz_rt['_setting']('MINITZ_COLAB_LEDGER_DIR','/content/minitz_colab_checkpoints'))
_minitz_caps = _minitz_rt['probe_capabilities']() if _minitz_job['kind'] in ('capability.probe','gpu.matmul','tpu.matmul') else {'cpu':True}
_minitz_result = _minitz_rt['run_one'](_minitz_job,_minitz_caps,_minitz_rt['Ledger'](_minitz_base/_minitz_job['root_id']/_minitz_slot),slot_id=_minitz_slot)
print('MINITZ_JOB='+_minitz_rt['canonical'](_minitz_result))
"""


def job_request(lane, home, auth, file):
    """Run a bounded portable job via the native CLI, returning the existing receipt."""
    rt = portable_runtime()
    registry_path = Path(__file__).resolve().parents[2] / 'connectors' / 'account_federation.json'
    try:
        registry = json.loads(registry_path.read_text(encoding='utf-8'))
        root = execution_root_slug(lane,registry,_rx_seat())
        path = Path(file) if file else None
        if path is None or not path.is_file() or path.stat().st_size > 65536:
            raise LaunchError('BOUNDED_COLAB_JOB_FILE_REQUIRED')
        job = rt.validate_job(json.loads(path.read_text(encoding='utf-8')),root)
    except (OSError,ValueError,KeyError,TypeError) as exc:
        raise LaunchError('COLAB_JOB_INPUT_INVALID') from exc
    # This direct authenticated transport only dispatches bounded operations.
    # Production executable arguments remain with their existing qualified runner.
    if job['kind'] in rt.PRODUCTION_QUEUE_KINDS:
        raise LaunchError('PRODUCTION_JOB_REQUIRES_QUALIFIED_FEED')
    mode = verify_account(lane,home,auth)
    slot = lane['slot'].lower()
    if not rt.SLUG.fullmatch(slot):
        raise LaunchError('COLAB_JOB_SLOT_INVALID')
    source = (Path(__file__).resolve().parents[1]/'minitz_colab_runtime.py').read_text(encoding='utf-8')
    code = build_portable_job_code(source,job,slot)
    response = run_cmd(_session_cmd(lane,home,mode)+['exec','-s',lane['session'],'--timeout','180'],quiet=True,timeout=210,input_text=code)
    matches = [line[len('MINITZ_JOB='):] for line in response.stdout.splitlines() if line.startswith('MINITZ_JOB=')]
    if response.returncode or len(matches)!=1 or len(matches[0].encode('utf-8'))>32768:
        raise LaunchError('COLAB_JOB_EXEC_UNVERIFIED')
    try:
        result=json.loads(matches[0])
    except ValueError as exc:
        raise LaunchError('COLAB_JOB_RECEIPT_INVALID') from exc
    receipt = preserve_job_receipt(rt,job,slot,result,rt.Ledger(_colab_state()))
    return {'status':result['status'],'receipt':receipt,'receipt_sha256':receipt['receipt_sha256'],
            'account_verified':True,'account':lane['account'],'session':lane['session'],'journal':'LOCAL_RECEIPT_VERIFIED'}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command', choices=['status', 'install', 'probe', 'sessions', 'start', 'exec', 'exec-all', 'smoke', 'model-status', 'model-call', 'job-run'])
    parser.add_argument('--auth', choices=['auto', 'adc', 'oauth2'], default='auto')
    accelerator=parser.add_mutually_exclusive_group()
    accelerator.add_argument('--gpu', choices=['T4', 'L4', 'G4', 'H100', 'A100'])
    accelerator.add_argument('--tpu', choices=['V5E1', 'V6E1'])
    parser.add_argument('--high-mem', action='store_true')
    parser.add_argument('--account', default=os.getenv('MINITZ_COLAB_ACCOUNT'))
    parser.add_argument('--root', default=os.getenv('MINITZ_COLAB_ROOT'))
    parser.add_argument('--slot', default=os.getenv('MINITZ_COLAB_SLOT_ID'))
    parser.add_argument('--session', default=os.getenv('MINITZ_COLAB_SESSION'))
    parser.add_argument('--legacy-aws-host', action='store_true')
    parser.add_argument('--file', help='Existing .py or .ipynb file for exec')
    parser.add_argument('--command', dest='shell_command', help='Shell command on the existing session (exec only)')
    parser.add_argument('--prompt', help='Text for model-call')
    parser.add_argument('--provider', help='Require the normalized provider assignment for this Linux seat')
    opts = parser.parse_args(argv)
    if opts.shell_command is not None and opts.command not in ('exec', 'exec-all'): parser.error('--command requires exec or exec-all')
    if opts.command == 'exec-all' and (opts.provider or opts.file or opts.legacy_aws_host): parser.error('exec-all is for the native seat terminal only')
    try:
        lane = resolve_lane(socket.gethostname(),account=opts.account,root=opts.root,slot=opts.slot,session=opts.session,legacy_aws=opts.legacy_aws_host)
        _rx_seat()
        if opts.provider is not None:
            if opts.legacy_aws_host:
                raise LaunchError("PROVIDER_REQUIRES_EXPLICIT_PORTABLE_LANE")
            _require_registered_lane(lane, opts.provider)
        home = Path.home()
        if str(home).startswith(('/tmp/', '/content/')):
            raise LaunchError('EPHEMERAL_HOME_REJECTED: credentials must stay on persistent coordinator home')
        if opts.command == 'status':
            result = inspect(lane, home)
        elif opts.command == 'install':
            result = install(lane, home)
        elif opts.command == 'probe':
            mode = verify_account(lane, home, opts.auth)
            result = {'status': 'AUTHENTICATED', 'account': lane['account'],
                      'root': lane['root'], 'node': lane['node'], 'provider': mode}
        elif opts.command == 'sessions':
            result = sessions(lane, home, opts.auth)
        elif opts.command == 'start':
            result = start(lane, home, opts.auth, opts.gpu, tpu=opts.tpu, high_mem=opts.high_mem)
        elif opts.command == 'exec-all':
            result = execute_all(lane, home, opts.auth, opts.shell_command)
        elif opts.command == 'job-run':
            result = job_request(lane,home,opts.auth,opts.file)
        elif opts.command in ('model-status','model-call'):
            if opts.command == 'model-call' and opts.prompt is None:
                raise LaunchError('MODEL_PROMPT_REQUIRED')
            result = model_request(lane, home, opts.auth, prompt=opts.prompt if opts.command == 'model-call' else None)
        else:
            result = execute(lane, home, opts.auth, opts.file, smoke=opts.command == 'smoke', command=opts.shell_command)
        print(json.dumps(result, sort_keys=True))
        return 0
    except LaunchError as exc:
        print(json.dumps({'status': 'UNVERIFIED', 'error': str(exc),
                          'credential_values_disclosed': False, 'login_prompt_triggered': False}),
              file=sys.stderr)
        return 2

if __name__ == '__main__':
    raise SystemExit(main())
