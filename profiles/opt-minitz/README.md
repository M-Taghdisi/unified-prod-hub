# MiniTZ OS portable Colab execution lane — MIN-20 G21–G30/G49

**Status:** runnable, reproducible CPU baseline; GPU and TPU are verified only by the actual Colab kernel. This lane uses provider-independent account-scoped Colab execution and the **existing** Supabase \`minitz-sync\` CAS/events journal. No second root/registry, no model download, no persistent AWS watcher, no implicit billing, no provider sign-in assumptions.

## One-cell universal notebook

Open **MINITZ_COLAB_PORTABLE.ipynb** in any authorized Google Colab account (or copy its sole Python cell into any notebook). The cell includes the entire tested Python runner. It has no mandatory pip install and no repository or account dependency for CPU fixtures.

Colab Runtime > Change runtime type > GPU or TPU if offered by that account. The runner checks live PyTorch CUDA and JAX TPU devices independently. If unavailable, the matching task is \`WAITING_CAPABILITY\`, **not** completed. A TPU variable or old A100 entitlement record is never counted as a device.

The notebook performs eight bounded stages:
1. G21 live device qualification, no account inference.
2. G22 fsync append-only local ledger + readback.
3. G23 deterministic CPU digest.
4. G23 bounded PyTorch CUDA matmul, only if currently CUDA-enabled.
5. G23 bounded JAX TPU matmul, only if currently TPU-enabled.
6. G28 deterministic quality artifact.
7. G30 model disagreement — \`WAITING_INPUT\` until two real model outputs and provenance are supplied.
8. G49 independent-worker convergence — \`WAITING_PEER\` until another worker's authenticated receipt exists.

Each stage has a stable ID, input SHA-256, outcome SHA-256, timestamp, slot, root claim and idempotent local checkpoint. Repeat runs with the same slot ID reuse completed receipts. Different payload under one job ID is rejected.

## Colab Secrets / environment

Use Colab's Secrets panel or environment variables. Never paste secrets into source code or an output cell. **Each root account must supply its own binding**. No account's login is copied between notebooks.

| Name | Required for | Value |
|---|---|---|
| \`MINITZ_COLAB_ROOT_ID\` | shared sync | Explicit root slug, e.g. \`solo\` or \`personal\` after registry mapping |
| \`MINITZ_COLAB_SLOT_ID\` | durable repeatability | Unique stable slot slug per Colab runtime/account (no email, e.g. \`solo01\`) |
| \`MINITZ_COLAB_LEDGER_DIR\` | persistence after runtime reset | Existing authorized mounted Drive directory or another durable writable path |
| \`MINITZ_COLAB_SYNC\` | optional live journal publishing | \`1\` only for authenticated shared execution |
| \`MINITZ_SYNC_URL\` | existing journal | Defaults to existing MiniTZ Supabase \`minitz-sync\` HTTPS endpoint |
| \`MINITZ_SYNC_TOKEN\` | shared sync | Scoped existing journal agent token; never printed or stored in ledger |
| \`MINITZ_COLAB_AGENT_ID\` | root and producer/consumer separation | Exact \`agent_id\` returned for that scoped journal token |
| \`MINITZ_COLAB_FEED_DIR\` | local feeder | Folder of bounded \`*.json\` job manifests |
| \`MINITZ_COLAB_REMOTE_FEED\` | optional coordinator→Colab pull | \`1\`; requires already-verified shared journal session |
| \`MINITZ_COLAB_FEED_ID\` | immutable remote batch | e.g. \`batch01\`, must match existing feeder |
| \`MINITZ_COLAB_CPU_ONLY\` | tests / CPU fallback | \`1\` forces CPU-only validation |

The \`root_id\` is an **explicit operator claim**, not a proven Google login mapping. Supabase authentication verifies the agent ID; independently reconcile root/account ownership using the existing MiniTZ identity registry before promoting the slot to production routing.

### Drive persistence

In a separate cell **before** running the portable code, mount your already-authorized Drive only if you want durable local checkpoints:

\`\`\`python
from google.colab import drive
drive.mount('/content/drive')
import os
os.environ['MINITZ_COLAB_LEDGER_DIR'] = '/content/drive/MyDrive/minitz_colab_checkpoints'
\`\`\`

This folder is a local checkpoint mirror, **not a new central ledger**. If Drive is absent and shared sync is disabled, \`/content/minitz_colab_checkpoints\` is ephemeral across Colab resets. The existing Supabase journal remains central once journal sync is enabled and authenticated.

## Parallel isolation, feeders and replay

- One job ID is scoped to exactly one root and immutable input fingerprint; it cannot be silently re-used with different payloads.
- Authenticated execution acquires a bounded Supabase CAS lease before starting. The claim has an epoch, holder, and expiry. Two workers cannot own the same unexpired lease. A stale claim may be reclaimed; the old holder cannot commit it.
- Completing a job requires a CAS update and independent readback. A credential/network outage leaves an explicit \`SYNC_CLAIM_UNVERIFIED\` or \`PENDING_RECONCILIATION\` outcome, never fabricated shared completion.
- No arbitrary shell or Python runs from feeder files. Only the eight allowlisted kinds are accepted; payloads and matrix dimensions are bounded; 20 jobs maximum per feed, 64 KiB maximum per local manifest.
- \`MINITZ_COLAB_FEED_DIR\` handles local JSON files. \`MINITZ_COLAB_REMOTE_FEED=1\` loads an immutable journal batch scoped to root, slot, batch ID and **authenticated intended agent ID**, with manifest digest verification.
- A matching completed receipt is reused; conflicting receipts require explicit reconciliation rather than last-writer-wins.
- G30 and G49 are not artificially passed by one worker. Learning begins as a candidate, requires independent slot reproduction and a separately verified regression to reach \`VERIFIED\`; **automatic promotion is disabled** until proven acceptance.

## Provider-independent one-shot feeder (no new daemon)

Deploy tested source to **staging under the existing MiniTZ filesystem** on an authorized persistent coordinator; use the producer's existing authorized agent token, never a login exported from a Google account.

Dry-run (no API call; replace identifiers with verified root/slot/agent from the existing registry):

\`\`\`bash
python3 ops/colab/minitz_colab_feeder.py \
  --root solo --slot solo01 --feed-id batch01 \
  --job-id solo01-g28-a --task-id G28 --kind cpu.digest \
  --text "minitz:quality:real-fixture" --target-agent-id ACTUAL_GOOGLE_AGENT_ID
\`\`\`

Only after the account mapping and entitlements are independently verified, include \`--commit --token-file /existing/protected/producer-token-file --producer-agent-id ACTUAL_PRODUCER_AGENT_ID\`. This writes one immutable job batch to the **existing** \`minitz-sync\` state via CAS and confirms readback. Choose the next \`feed-id\` for another batch; do not overwrite an existing one. The destination Colab account sets \`MINITZ_COLAB_REMOTE_FEED=1\` and the matching \`MINITZ_COLAB_FEED_ID\` then reruns the cell.

## CI and evidence

\`\`\`bash
python3 -m unittest discover -s tests -p test_minitz_colab_runtime.py -v
python3 ops/colab/generate_notebook.py --check
MINITZ_COLAB_CPU_ONLY=1 MINITZ_COLAB_ROOT_ID=ci MINITZ_COLAB_SLOT_ID=ci01 \
  python3 ops/colab/minitz_colab_runtime.py
\`\`\`

Observe explicit \`COMPLETE\`, \`WAITING_CAPABILITY\`, \`WAITING_INPUT\` and \`WAITING_PEER\` statuses. A local unit test does not prove actual TPU/GPU hardware, paid quota, Colab sign-in, 24/7 availability or multi-worker synchronization. See **GEMINI_COLAB_TASKS.md** for acceptance, provider responsibilities and next-step handoff.



## Temporary workers and automatic feed discovery (integration branch)

The existing `minitz_colab_runtime.py`, `minitz_colab_feeder.py`, and Supabase `minitz-sync`
remain the canonical execution and state contracts. There is **no second controller,
database, identity store or root directory**.

- `receiver.py` is a finite-duration task receiver. It authenticates the existing
  journal agent, validates root/slot/agent against each immutable feed, uses the
  existing CAS claim and receipt readback, and adapts its per-poll claim count to
  CPU/RAM. A transient failure or ambiguous receipt is not counted as complete.
- `inbox_publish.py` announces an already-verified immutable batch in a
  **versioned state key of the existing journal**, not in a separate queue.
  Completed inbox references may be compacted only after exact receipt proof;
  job records and receipts are never deleted.
- `scripts/start-windows.ps1` and `scripts/start-linux.sh` use the source
  in **this same repository** with the current OS user's registered agent token.
  Neither installs packages, changes system policies, creates a daemon, or
  alters RDP or network settings.
- `scripts/build_colab_attach_notebook.py` adds an optional temporary worker cell
  to a copy of the existing portable notebook; it preserves the canonical notebook.

### From the canonical source checkout

On Windows Server 2025, run in the existing PowerShell session:

```powershell
$env:MINITZ_COLAB_ROOT_ID = 'personal' # use the verified root binding
$env:MINITZ_COLAB_SLOT_ID = 'cpu-portal-00' # use the verified slot binding
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\ops\colab\scripts\start-windows.ps1 -Minutes 30
```

On Debian / Linux, from the existing checkout:

```bash
MINITZ_COLAB_ROOT_ID=personal MINITZ_COLAB_SLOT_ID=cpu-portal-00 \
  bash ops/colab/scripts/start-linux.sh
```

Both scripts request the **existing** registered agent token if one is not already
available in `MINITZ_SYNC_TOKEN`. They are examples, **not evidence that the account
or machine is currently connected**. Adjust root/slot only to actual verified
assignments.

To publish a feed **and** announce it to an auto-inbox receiver, use the existing
feeder with `--commit --announce` plus its documented root/slot/job/target-agent
and producer agent credentials. The two operations are CAS-verified separately.
If announcement fails after feed publication, keep the feed and retry the same
immutable announcement: do not create a duplicate job ID.

For one known feed, `python ops/colab/receiver.py --root ROOT --slot SLOT
--feed-id FEED --minutes 30` avoids the inbox index. For automatic discovery,
use `--auto-inbox`. Without the underlying scoped token, source/readme alone
do not enroll a machine or grant access.

### Feeder and runner recovery

The feeder validates the destination and job digest before publishing. If a write response is lost, it reads the same key and returns `READBACK_VERIFIED` only when the complete stored feed matches. A conflicting value stays intact.

The auto-inbox receiver reports the failed feed field or job index and continues with independent feeds. Local JSON errors include the filename and syntax location. For a missing, unreadable, oversized or mismatched evaluation batch, the job records `WAITING_INPUT`. During the receiver's polling window it checks the mounted file once per poll for all waiting feeds. Matching bytes wake the original job revision. A change to the file that still fails the digest check leaves the job waiting.

The slot ledger links the waiting receipt to a later accepted evaluation of that same job, revision and batch. A recurrence in the same root, slot and job kind can cite the earlier recovery for that batch. `learning.diagnosis_counts` summarizes observed checks, and `learning.recoveries` lists the latest twenty linked recoveries. A completed score can still carry `ANSWERS_MISMATCH`. Unknown execution exceptions carry `CAUSE_UNCONFIRMED`.

Run `python3 -m unittest discover -s tests -p 'test_minitz_colab_recovery.py'` to exercise mixed feeds, lost responses and receipt-backed recovery. A live acceptance run can verify the same waiting and completed receipt digests on one connected Colab slot and in its shared journal.

Local regression suite:
```bash
python -m unittest discover -s ops/colab/tests -p 'test_*.py' -v
```

**Not a production acceptance claim:** Server-enforced expiry of current
`minitz_sync_agents` tokens, independent provider-root verification,
live Colab kernels, and an end-to-end cross-machine dispatch still require
separate authenticated verification. The 30-minute worker lifetime applies
to the process, not the bearer token. The existing worker executes only the
canonical allowlisted task kinds.

## Warm receiver operation

Automatic inbox mode defaults to a 1,200-minute (20-hour) processing window. A single explicit feed defaults to 30 minutes. Both accept a finite override up to 1,440 minutes. These are receiver budgets, not guarantees of Google Runtime lifetime. Retry logs are emitted at consecutive failure counts 1, 2, 4, 8, etc.; the terminal result counts every retry and verified poll. Continue real queued work, not synthetic keepalive. Resume using the same account, session/slot and durable job receipts after a provider interruption.

## Active portable account-scoped launcher

AWS is retired from production. Use the existing account federation and existing authenticated account-specific CLI/ADC or native OAuth store on any available non-AWS coordinator. Do not share a credential store between accounts. Preserve slot, account and Tunnel IDs independently of hardware, hostname and workload. Keep active sessions warm; request replacement hardware only after the provider confirms the old session is gone.

```bash
python3 ops/colab/minitz_colab_feeder.py --account-plan --registry-file ops/connectors/account_federation.json
python3 ops/colab/scripts/minitz_colab_aws_launcher.py status --account solo@taghdisilabs.digital --root ROOT-02 --slot minitz-colab-02 --session minitz-solo-01
# From the corresponding authenticated profile, replace status with probe/sessions/start/exec as needed.
# start accepts --gpu H100 (or A100/G4/L4/T4), --tpu V6E1, or CPU --high-mem.
# exec --file workload.py reuses the session; CLI silence timeout is disabled.
```

The prior mixed CPU/TPU/L4/GPU fleet plan is retained as historical guidance, not a required allocation. For collective intelligence, start with one entitled runtime and expand toward six independently qualified inference workers (H100/A100/G4 or other useful available hardware); use CPU High-RAM and TPU only for compatible workloads. See [collective intelligence alignment](../intelligence/README.md) for source-bound patches, community implementation candidates, runtime admission and acceptance. Hardware is not pinned to any account. A reused session is not proof of allocated hardware or model residency. `reconcile_model_residency` in the canonical runner selects the largest catalog model that fits observed host RAM and VRAM, copies a ledger-local source only when the cache file's exact size and SHA-256 do not match, and keeps one process handle across later activations. A detached process resumes from `model-residency.json` without copying again. It does not install packages, call the network, accept a 98% partial file, or use the historical Drive loader's fixed model names. Live successive Colab jobs remain separate acceptance work. The largest-file/total-memory selection is current source behavior, not the intended final task-aware placement policy; preserve existing digest and cache behavior while implementing the planned available-memory, KV, engine and workload qualification.

Historical AWS multi-node plans remain accessible through `--host-plan aws-node-01 --allow-retired-aws` (and nodes 02–04). The same launcher's `--legacy-aws-host` option uses the original host pins only after explicit reactivation. EC2 heartbeat discovery is disabled unless `MINITZ_ENABLE_AWS_NODE_HEARTBEAT=1` is explicitly set. Neither a plan nor an opt-in flag provisions nodes or reactivates D1 registrations automatically.

## Historical four-AWS-account launcher (retired, explicit opt-in only)

Historical deployment record; not a production topology. Canonical executable: [`ops/colab/scripts/minitz_colab_aws_launcher.py`](scripts/minitz_colab_aws_launcher.py). At the recorded November deployment the launcher was installed **identically** under `/home/ubuntu/.local/share/minitz/colab-aws-launcher.py` on the four existing AWS coordinators; historical host placement is now disabled unless explicitly selected. Every launch still requires the matching authenticated account.

| Coordinator | Pinned Google principal | Colab slot / local alias | Stable Colab session |
|---|---|---|---|
| `minitzaws3-m7i`, `18.188.42.95` | `mahdi@taghdisilabs.digital` | `aws-mahditld-01` (local alias; not an existing 7-slot ID) | `minitz-mahditld-01` |
| `minitzaws2-c7`, `13.185.15.254` | `solo@taghdisilabs.digital` | `minitz-colab-02` | `minitz-solo-01` |
| `minitzaws1-c7`, `52.14.69.205` | `admin@taghdisilabs.digital` | `minitz-colab-04` | `minitz-admin-01` |
| `minitzaws4-c7`, `3.144.175.128` | `info@taghdisilabs.digital` | `minitz-colab-03` | `minitz-info-01` |

The existing **seven-slot** registry remains unchanged. Solo, Admin and Info reuse its registered slot IDs. The requested MahdiTLD account is **not** the personal 5 TB owner and currently has no registered seven-slot Colab ID; `aws-mahditld-01` is only a local CLI alias until a verified registry assignment exists. No existing slot was reassigned and no new central slot or Google account was created. The personal Google account continues owning CloudFS `00_CONTROL` independently of the AWS login.

Run on each SSH host as the same persistent `ubuntu` Unix account:

```bash
L="$HOME/.local/share/minitz/colab-aws-launcher.py"
python3 "$L" status --legacy-aws-host                    # local-only, no network, no login
python3 "$L" probe --legacy-aws-host                     # read-only whoami; never interactive
python3 "$L" sessions --legacy-aws-host                  # requires verified correct account
python3 "$L" start --legacy-aws-host                     # reuse existing session or allocate CPU
python3 "$L" start --legacy-aws-host --gpu T4            # explicit accelerator request only
python3 "$L" smoke --legacy-aws-host                     # execute bounded CPU fixture in Colab
python3 "$L" exec --legacy-aws-host --file /path/script.py
```

**Persisted login state:** the official `google-colab-cli` owns `~/.config/colab-cli/{sessions.json,settings.json,history/}`. Its OAuth2 refresh token is maintained in the OS keyring, or Colab CLI can use standard ADC in `~/.config/gcloud/application_default_credentials.json` (preferred for a headless worker). These files stay on the **persistent coordinator home filesystem**, not the disposable `/content` Colab runtime. The launcher never exports, reads or copies refresh tokens and never initiates an automatic OAuth browser/code prompt. A new Colab kernel normally reuses existing host authentication; session assignment itself can be reclaimed by Google. Provider-side revocation/expiration still requires fresh consent.

**One-time authorization only if no valid credentials already exist:** standard user ADC requires an account-specific authorization once, with `openid`, `cloud-platform`, `userinfo.email` and `colaboratory` scopes. The official command is:

```bash
gcloud auth application-default login --no-launch-browser \
  --scopes=openid,https://www.googleapis.com/auth/cloud-platform,https://www.googleapis.com/auth/userinfo.email,https://www.googleapis.com/auth/colaboratory
```

`gcloud` is a separate Google Cloud CLI program, not a synonym for the installed `colab` command. Do not infer that it is installed or that a historical browser profile authorizes Colab CLI. The launcher validates `colab whoami` email and scopes **before** `colab new`, preventing cross-account execution. Normal `probe`/`start` commands never ask for login; absent credentials return a typed `AUTH_NOT_ESTABLISHED` result.

**Deployment evidence (2026-11-20):** four AWS local copies independently SHA-256 matched the current canonical launcher; `google-colab-cli` present in all four host environments; each `status` reported the pinned account and no credential examination. Provider authorization remains `UNVERIFIED` for 4/4 (each `probe` declined without login). Thus **four launchers installed is not four authenticated Colab runtimes**. No GPU allocation or billable Colab VM was created by setup.

**Regression gate:** `python3 -m unittest discover -s tests -p test_colab_aws_launcher.py -v`, including failure-closed login, scope/account pinning, persisted ADC reuse, session status 0-with-not-found handling, no duplicate allocation on backend lookup failure.

## Per-account custody on RX

The 2026-12-11 qualification uses `ops/colab/profile_keyring.py` as the minitzrx user. Tested with google-colab-cli 0.8.1, keyring 25.7.0 and PyNaCl 1.6.2. Local protection uses systemd-creds in the user context. The Windows CurrentUser implementation still needs an independent test. Only synthetic credentials were restored during qualification. See [network qualification](../workstation/network-qualification.json) for receipts and limits.

Select exactly one account for each process. The helper installs a private backend for the fixed `google-colab-cli/oauth_token` pair only inside its own process. Standalone CLI calls do not inherit this selection. Do not fall back to shared ADC. Never pass codes, passphrases or grants as arguments, log output or repository content.

- Run `profile_keyring.py ACCOUNT login` only on a private local terminal with the intended account. Use `check` to verify Google identity and list Colab assignments. A separate bounded execution is still required to prove usable compute.
- Use `public` at each endpoint and authenticate the public keys independently. Use `assign --peer RECIPIENT_PUBLIC --seconds 900 --file NEW_ENVELOPE` for a temporary assignment. Use `transfer` only for an explicitly approved full owner copy. Move only the encrypted envelope via an authorized route. On the destination use `restore --peer SENDER_PUBLIC --file ENVELOPE`. Existing records are protected against replacement.
- The helper enforces a maximum lease of 3600 seconds, capped by provider token expiry. A local time limit does not invalidate a copied bearer token at the provider. Use `prune` for expired assignments or `remove` for a selected local copy. Use `revoke` only with authority to invalidate the owner grant. Verify the provider result and clean up all recipients separately.
- Use `backup --file NEW_BACKUP` on trusted independent storage, with a separate private recovery passphrase. Validate with `recover --file BACKUP` in a clean profile and perform a bounded provider execution before relying on it. Keep recovery material outside source control.
- Run `MINITZ_VAULT_INTEGRATION=1 python3 -m unittest discover -s tests -p test_colab_profile_keyring.py` in the configured Linux environment. These tests use fixtures. They never establish a real account binding.
