#!/usr/bin/env bash
# ==============================================================================
# colab-runtime.sh — Multi-Profile x Multi-Runtime Colab Connector & Sync Daemon
# Executed inside ANY Google Colab Runtime VM (1..N concurrent runtimes/profile)
# ==============================================================================
set -Eeuo pipefail

P_HOST="${P_HOST:-github.com}"
P_USER="${P_USER:?P_USER required}"
P_TOK="${P_TOK:?P_TOK required}"
E_HOST="${E_HOST:-}"
E_USER="${E_USER:-}"
E_TOK="${E_TOK:-}"
SSH_B64="${SSH_B64:?SSH_B64 required}"
HUB_NAME="${HUB_NAME:-unified-prod-hub}"
PROFILE_INPUT="${PROFILE:-auto}"
SYNC_INTERVAL="${SYNC_INTERVAL:-120}"
MAX_MB="${MAX_MB:-45}"

RT_ROOT="/root/.unify-colab-rt"
RT_REPO="${RT_ROOT}/hub"
mkdir -p "$RT_ROOT" /root/.ssh
chmod 700 /root/.ssh

# 1. Fast CLI bootstrap (gh static binary takes ~1.5s if gh is missing in Colab)
if ! command -v jq >/dev/null 2>&1 || ! command -v rsync >/dev/null 2>&1; then
  export DEBIAN_FRONTEND=noninteractive
  apt-get update -qq && apt-get install -y -qq jq rsync openssh-client git >/dev/null 2>&1 || true
fi
if ! command -v gh >/dev/null 2>&1; then
  GH_VER="2.67.0"
  curl -fsSL "https://github.com/cli/cli/releases/download/v${GH_VER}/gh_${GH_VER}_linux_amd64.tar.gz" \
    | tar -xz -C /tmp && cp "/tmp/gh_${GH_VER}_linux_amd64/bin/gh" /usr/local/bin/gh && chmod +x /usr/local/bin/gh
fi

# 2. Bind the SAME Unified SSH Key across Personal & Enterprise accounts
printf '%s' "$SSH_B64" | base64 -d > /root/.ssh/id_ed25519_unified
chmod 600 /root/.ssh/id_ed25519_unified
ssh-keygen -y -f /root/.ssh/id_ed25519_unified > /root/.ssh/id_ed25519_unified.pub

cat <<SSHCFG > /root/.ssh/config
Host gh-personal
    HostName ssh.${P_HOST}
    Port 443
    User git
    IdentityFile /root/.ssh/id_ed25519_unified
    IdentitiesOnly yes
    StrictHostKeyChecking accept-new

Host gh-enterprise
    HostName ${E_HOST:-github.com}
    User git
    IdentityFile /root/.ssh/id_ed25519_unified
    IdentitiesOnly yes
    StrictHostKeyChecking accept-new
SSHCFG
chmod 600 /root/.ssh/config

# Also log gh CLI into both accounts inside this Colab runtime
printf '%s\n' "$P_TOK" | gh auth login --hostname "$P_HOST" --with-token --insecure-storage >/dev/null 2>&1 || true
if [[ -n "$E_HOST" && -n "$E_TOK" ]]; then
  printf '%s\n' "$E_TOK" | gh auth login --hostname "$E_HOST" --with-token --insecure-storage >/dev/null 2>&1 || true
fi

# 3. Resolve 2-Level Identity: Google Profile -> Specific Runtime VM (1..N)
if [[ "$PROFILE_INPUT" != "auto" && -n "$PROFILE_INPUT" ]]; then
  PROFILE_ID="$(printf '%s' "$PROFILE_INPUT" | tr ' /' '--' | tr -cd '[:alnum:]_-')"
elif [[ -d "/content/drive/MyDrive" ]]; then
  MARKER="/content/drive/MyDrive/.unify_profile_id"
  if [[ -f "$MARKER" ]]; then
    PROFILE_ID="$(tr -cd '[:alnum:]_-' < "$MARKER")"
  else
    PROFILE_ID="gprofile-$(head -c 3 /dev/urandom | od -An -tx1 | tr -d ' \n')"
    printf '%s\n' "$PROFILE_ID" > "$MARKER"
  fi
else
  PROFILE_ID="profile-$(hostname | cut -c1-6)"
fi

GPU_RAW="CPU"
if command -v nvidia-smi >/dev/null 2>&1; then
  GPU_RAW="$(nvidia-smi --query-gpu=name --format=csv,noheader 2>/dev/null | head -n1 | awk '{print $NF}' | tr -cd '[:alnum:]-')"
  [[ -z "$GPU_RAW" ]] && GPU_RAW="GPU"
fi
HOST_CLEAN="$(hostname | tr -cd '[:alnum:]-')"
RUNTIME_ID="rt-${HOST_CLEAN}-${GPU_RAW}"
BRANCH="runtime/${PROFILE_ID}/${RUNTIME_ID}"

# Persist env for background daemon & helper commands inside this runtime
cat <<ENVF > "${RT_ROOT}/runtime.env"
P_HOST="${P_HOST}"
P_USER="${P_USER}"
P_TOK="${P_TOK}"
E_HOST="${E_HOST}"
E_USER="${E_USER}"
E_TOK="${E_TOK}"
HUB_NAME="${HUB_NAME}"
PROFILE_ID="${PROFILE_ID}"
RUNTIME_ID="${RUNTIME_ID}"
BRANCH="${BRANCH}"
MAX_MB="${MAX_MB}"
RT_REPO="${RT_REPO}"
ENVF
chmod 600 "${RT_ROOT}/runtime.env"

# 4. Write single-shot sync worker (/usr/local/bin/unify-sync)
cat << 'SYNC_EOF' > /usr/local/bin/unify-sync
#!/usr/bin/env bash
set -Eeuo pipefail
source /root/.unify-colab-rt/runtime.env

mkdir -p "$RT_REPO"
if [[ ! -d "${RT_REPO}/.git" ]]; then
  git init -b main "$RT_REPO" >/dev/null
fi
cd "$RT_REPO"
git config user.name "$P_USER"
git config user.email "${P_USER}@users.noreply.github.com"

# Prefer Unified SSH over port 443; fallback to HTTPS token if needed
git remote remove personal 2>/dev/null || true
git remote add personal "git@gh-personal:${P_USER}/${HUB_NAME}.git"
if ! git ls-remote personal HEAD >/dev/null 2>&1; then
  git remote set-url personal "https://x-access-token:${P_TOK}@${P_HOST}/${P_USER}/${HUB_NAME}.git"
fi

if [[ -n "$E_HOST" && -n "$E_TOK" && -n "$E_USER" ]]; then
  git remote remove enterprise 2>/dev/null || true
  git remote add enterprise "https://x-access-token:${E_TOK}@${E_HOST}/${E_USER}/${HUB_NAME}.git"
fi

git fetch personal main >/dev/null 2>&1 || true
if git show-ref --verify --quiet "refs/remotes/personal/${BRANCH}"; then
  git fetch personal "${BRANCH}" >/dev/null 2>&1 || true
  git checkout -B "$BRANCH" "refs/remotes/personal/${BRANCH}" >/dev/null 2>&1
elif git show-ref --verify --quiet refs/remotes/personal/main; then
  git checkout -B "$BRANCH" refs/remotes/personal/main >/dev/null 2>&1
else
  git checkout -B "$BRANCH" >/dev/null 2>&1
fi

RT_DIR="${RT_REPO}/colabs/${PROFILE_ID}/runtimes/${RUNTIME_ID}"
WS_DIR="${RT_DIR}/workspace"
DRV_DIR="${RT_REPO}/colabs/${PROFILE_ID}/drive_notebooks"
NB_OUT="${RT_REPO}/notebooks/${PROFILE_ID}"
mkdir -p "$WS_DIR" "$DRV_DIR" "$NB_OUT" "${RT_REPO}/large_assets"

# Sync /content files under MAX_MB into this runtime's dedicated workspace
if [[ -d "/content" ]]; then
  rsync -a --max-size="${MAX_MB}m" \
    --exclude='sample_data/' --exclude='drive/' --exclude='.config/' \
    --exclude='.unify-colab-rt/' --exclude='.git/' --exclude='__pycache__/' \
    --exclude='.ipynb_checkpoints/' --exclude='node_modules/' --exclude='venv/' --exclude='.venv/' \
    /content/ "${WS_DIR}/" 2>/dev/null || true

  find /content -maxdepth 3 -name "*.ipynb" ! -path "/content/drive/*" ! -path "*/.ipynb_checkpoints/*" \
    -exec cp -u {} "${NB_OUT}/" \; 2>/dev/null || true

  # Chunk files >= MAX_MB in /content to GitHub Releases (1.9 GB parts)
  mapfile -t bigs < <(find /content -maxdepth 4 -type f -size +"${MAX_MB}"M ! -path "/content/drive/*" ! -path "*/.git/*" 2>/dev/null || true)
  if (( ${#bigs[@]} > 0 )); then
    GH_HOST="$P_HOST" GH_TOKEN="$P_TOK" gh release view large-assets --repo "${P_USER}/${HUB_NAME}" >/dev/null 2>&1 || \
    GH_HOST="$P_HOST" GH_TOKEN="$P_TOK" gh release create large-assets --repo "${P_USER}/${HUB_NAME}" --title "Unified Multi-GB Models & Datasets" --notes "Auto-chunked Colab runtime assets" >/dev/null 2>&1 || true

    mkdir -p /tmp/rt_chunks
    for bf in "${bigs[@]}"; do
      rel="${bf#/content/}"
      sid="${PROFILE_ID}__${RUNTIME_ID}__$(printf '%s' "$rel" | tr '/ ' '__' | tr -cd '[:alnum:]._-')"
      ptr="${RT_REPO}/large_assets/${sid}.pointer.json"
      fhash="$(sha256sum "$bf" | awk '{print $1}')"
      fsize="$(stat -c%s "$bf")"
      if [[ -f "$ptr" ]] && [[ "$(jq -r .sha256 "$ptr" 2>/dev/null)" == "$fhash" ]]; then
        continue
      fi
      rm -f /tmp/rt_chunks/*
      split -b 1900M -d -a 4 "$bf" "/tmp/rt_chunks/${sid}.part_"
      mapfile -t cparts < <(ls -1 /tmp/rt_chunks/"${sid}".part_* | sort)
      cnames=()
      for cp in "${cparts[@]}"; do cnames+=("$(basename "$cp")"); done
      GH_HOST="$P_HOST" GH_TOKEN="$P_TOK" gh release upload large-assets "${cparts[@]}" --clobber --repo "${P_USER}/${HUB_NAME}" >/dev/null
      jq -n --arg profile "$PROFILE_ID" --arg runtime "$RUNTIME_ID" --arg path "colabs/${PROFILE_ID}/runtimes/${RUNTIME_ID}/workspace/${rel}" \
            --arg sha "$fhash" --argjson bytes "$fsize" --arg ts "$(date -u +%FT%TZ)" \
            --argjson chunks "$(printf '%s\n' "${cnames[@]}" | jq -R . | jq -s .)" \
            '{profile: $profile, runtime: $runtime, relative_path: $path, size_bytes: $bytes, sha256: $sha, updated_utc: $ts, release_tag: "large-assets", chunks: $chunks}' > "$ptr"
      rm -f /tmp/rt_chunks/*
    done
  fi
fi

# Sync shared Google Drive Colab Notebooks for this Profile (if Drive is mounted)
if [[ -d "/content/drive/MyDrive/Colab Notebooks" ]]; then
  rsync -a --max-size="${MAX_MB}m" --include='*/' --include='*.ipynb' --exclude='*' \
    "/content/drive/MyDrive/Colab Notebooks/" "${DRV_DIR}/" 2>/dev/null || true
  find "${DRV_DIR}" -maxdepth 2 -name "*.ipynb" -exec cp -u {} "${NB_OUT}/" \; 2>/dev/null || true
fi

# Query Colab internal Jupyter session server for ALL open notebooks attached to THIS runtime
OPEN_NBS="$(python3 - << 'PY_SESS'
import glob, json, urllib.request
names = []
for url in ["http://172.28.0.12:9000/api/sessions", "http://127.0.0.1:9000/api/sessions", "http://127.0.0.1:8080/api/sessions"]:
    try:
        with urllib.request.urlopen(url, timeout=1.2) as r:
            data = json.loads(r.read().decode())
            for s in data:
                nm = (s.get("notebook") or {}).get("name") or s.get("name") or s.get("path")
                if nm and nm not in names:
                    names.append(nm)
    except Exception:
        pass
if not names:
    for jf in glob.glob("/root/.local/share/jupyter/runtime/kernel-*.json"):
        names.append(jf.rsplit("/", 1)[-1])
print(json.dumps(names))
PY_SESS
)"

GPU_FULL="$(nvidia-smi --query-gpu=name,memory.total --format=csv,noheader 2>/dev/null | head -n1 || echo 'CPU Runtime')"
WS_COUNT="$(find "$WS_DIR" -type f 2>/dev/null | wc -l | tr -d ' ')"
DRV_COUNT="$(find "$DRV_DIR" -name '*.ipynb' 2>/dev/null | wc -l | tr -d ' ')"

jq -n \
  --arg profile "$PROFILE_ID" \
  --arg runtime "$RUNTIME_ID" \
  --arg branch "$BRANCH" \
  --arg host "$(hostname)" \
  --arg gpu "$GPU_FULL" \
  --arg ts "$(date -u +%FT%TZ)" \
  --argjson open_nbs "$OPEN_NBS" \
  --argjson ws_cnt "${WS_COUNT:-0}" \
  --argjson drv_cnt "${DRV_COUNT:-0}" \
  '{profile_id: $profile, runtime_id: $runtime, branch: $branch, hostname: $host, gpu: $gpu, updated_utc: $ts, open_notebooks: $open_nbs, workspace_file_count: $ws_cnt, drive_notebook_count: $drv_cnt}' \
  > "${RT_DIR}/runtime.json"

git add -A
if ! git diff --cached --quiet; then
  git commit -m "runtime(${PROFILE_ID}/${RUNTIME_ID}): sync ${WS_COUNT} workspace files & ${DRV_COUNT} notebooks" >/dev/null
fi
git push -u personal "$BRANCH" --force-with-lease >/dev/null 2>&1 || git push -u personal "$BRANCH" --force >/dev/null 2>&1
if git remote get-url enterprise >/dev/null 2>&1; then
  git push -u enterprise "$BRANCH" --force >/dev/null 2>&1 || true
fi
SYNC_EOF
chmod +x /usr/local/bin/unify-sync

# Run initial sync immediately
/usr/local/bin/unify-sync

# 5. Start background auto-sync daemon inside this Colab runtime (idempotent)
if [[ -f /tmp/unify-rt-daemon.pid ]] && kill -0 "$(cat /tmp/unify-rt-daemon.pid)" 2>/dev/null; then
  true
else
  nohup bash -c "while true; do sleep ${SYNC_INTERVAL}; /usr/local/bin/unify-sync >/tmp/unify-rt-sync.log 2>&1 || true; done" >/dev/null 2>&1 &
  echo $! > /tmp/unify-rt-daemon.pid
fi

echo "=================================================================="
echo " [OK] COLAB RUNTIME BOUND & SYNCED TO UNIFIED HUB"
echo "   Google Profile ID : ${PROFILE_ID}"
echo "   Colab Runtime ID  : ${RUNTIME_ID}"
echo "   Branch Pushed     : ${BRANCH}"
echo "   Unified SSH Key   : Bound (${P_USER}@${P_HOST} + ${E_USER:-none}@${E_HOST:-none})"
echo "   Auto-Sync Daemon  : Active every ${SYNC_INTERVAL}s (manual trigger: !unify-sync)"
echo "   Live Fleet Portal : https://${P_USER}.github.io/${HUB_NAME}/"
echo "=================================================================="
