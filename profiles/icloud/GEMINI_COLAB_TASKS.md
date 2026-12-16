# Gemini execution handoff — MiniTZ existing MIN-20 G21–G30/G49

**Owner:** MiniTZ founder. **Execution surfaces:** available authenticated non-AWS coordinators, separate authorized Google Colab accounts, existing MiniTZ Supabase CAS/event journal, canonical GitHub \`MiniTZ-OS-ORG/MiniTZ-OS-Final\`, existing Drive and Linear MIN-20. **No new registry, root account, daemon, unauthorized paid quota or hardware claim.**

## Brief to paste into Gemini

You are the independent Google-side engineering and runtime qualification worker for MiniTZ OS. You must **execute**, not merely recommend, tasks G21–G30/G49 using the versioned artifacts in \`ops/colab\`. Preserve founder account segregation and report exact evidence, every failed attempt and correction. Use Google/Colab sessions already authorized to the current Google identity. Never assume an account is signed in because a CLI settings file exists; never assume a GPU/TPU is allocated from a model name, historical A100 documentation, or environment variable. Do not register extra accounts or billable services. Use the existing minitz-sync API and handoff contract, not a second ledger.

The portable notebook embeds the tested runner in **one cell** and can be copied to any Colab. First execute its CPU-only baseline with sync disabled; then, if hardware is actually available in the active Colab runtime, execute the GPU and/or TPU fixtures. Do not install PyTorch/XLA/JAX upgrades blindly on a running Colab runtime: detect the actual provider image and only propose version-specific dependency changes with evidence. If no TPU/JAX runtime is available, leave \`WAITING_CAPABILITY\`.

Before activating live sync, map each root to its actual existing Google account and its existing scoped journal agent identity through MiniTZ's canonical registry. Each Colab must have a unique stable \`root_id/slot_id\`, an authorized Drive checkpoint (optional), and a journal token that resolves to exactly the registered agent ID. Never copy a token between roots or print a token.

## Progressive tasks and proof contract

| ID / phase | Concrete task | Hardware/service | Required evidence / acceptance |
|---|---|---|---|
| G21-A | Readback account and kernel identity independently; inventory available Colab slots | Google login + Colab | Actual account root, notebook ID, kernel session, UTC timestamp. Two config locations are not proof of two logins. |
| G21-B | Live CPU / CUDA GPU / JAX TPU probe using notebook one-cell runner | Colab kernel | \`observed_at_utc\`, backend, device count and name if available. No inferred GPU/TPU. |
| G22-A | Mount only the current account's authorized Drive and configure slot checkpoint folder | Google Drive / Colab | Local fsync JSONL receipt hash readback; storage owner/root recorded; no cross-root folder. |
| G22-B | Simulate runtime interruption, replay same slot ID and payload | Colab + journal | \`ALREADY_COMPLETE\`, no duplicate completed effect, same receipt SHA. |
| G23-A | Route bounded CPU fixture, one per independent slot | Non-AWS coordinator / Colab CPU | Reproduced SHA-256 receipt, duration, source revision, root, slot. |
| G23-B | Run bounded CUDA matmul (128²) only after \`torch.cuda.is_available()\` | Actual GPU runtime | Device name, numerical result = 128, distinct receipt; else \`WAITING_CAPABILITY\`. |
| G23-C | Run bounded JAX TPU matmul (128²) on \`jax.devices('tpu')\` | Actual TPU runtime | Actual TPU device, numerical result = 128, distinct receipt; else \`WAITING_CAPABILITY\`. |
| G23-D | Verify entitlement and cost routing across all qualified roots | existing provider/account mapping | No unapproved billable dispatch; record actual quota evidence, not assumed A100 slots. |
| G28-A | Run deterministic artifact stage and compare its SHA/readback with the local ledger | Python/Drive/journal | \`COMPLETE\` with source/input/output SHA and journal CAS version when authenticated. |
| G28-B | Authorized producer submits one bounded JSON feeder batch to an intended Colab agent | Non-AWS coordinator + Supabase | Exact \`feed_id\`, intended agent, immutable jobs SHA, CAS write + readback, no arbitrary code. |
| G28-C | Intended Colab worker reads its feed, claims shared job, executes and returns verified receipt | Colab + Supabase | Agent ID matches journal identity; lease epoch and completion hash readback; stale owner rejected. |
| G30-A | Compare two **real** model outputs under the same task and input identity | AI Studio/Gemini or permitted model | Distinct response/usage receipts and semantic disagreement report; no fake inference. |
| G41/G42 | Cite evidence and distinguish historical account/GPU claims from live kernel claims | Drive/GitHub/Linear | Exact source/revision, date and validity verdict. No promotion of stale observations. |
| G49-A | Test two independent Colab workers with one contested shared job key | 2 authenticated sessions | Exactly one valid lease owner, failed competitor held, no duplicate committed effect. |
| G49-B | Inject stale lease/retry/offline one worker, let another resume | Colab + non-AWS coordinator + Supabase | Lease epoch increased; old holder completion rejected; output digest stable and convergence readback. |
| G49-C | Promote one independently reproduced regression result into verified learning | 2+ independent slots and test | \`CANDIDATE→REPRODUCED→VERIFIED\` with independent regression artifact; no automatic promotion by default. |

## Runner / feeder / ledger protocol

- **Job** \`minitz.colab.job/v1\`: \`root_id\`, \`job_id\`, \`task_id\`, \`kind\`, bounded \`parameters\`, immutable fingerprint.
- **Feeder** \`minitz.colab.feed/v1\`: \`root_id\`, \`slot_id\`, \`feed_id\`, \`target_agent_id\`, \`jobs\`, \`jobs_sha256\`. Existing Supabase state key: \`minitz/colab/feed/<root>/<slot>/<batch>\`.
- **Claim** \`minitz.colab.lease/v1\`: epoch, holder, expiry, slot, input SHA. Existing Supabase state key: \`minitz/colab/jobs/<root>/<job_id>\`.
- **Receipt** \`minitz.colab.receipt/v1\`: output digest, source/input hash, hardware observation, exact slot/root and result classification; local JSONL + Supabase CAS readback.
- **No privileged operations in the notebook:** no \`eval\`, \`exec\`, shell jobs, model installs, direct provider billable calls or unvalidated remote URLs. The feeder accepts only known bounded task kinds.
- **Sync failure:** record \`SYNC_CLAIM_UNVERIFIED\` or \`PENDING_RECONCILIATION\` and leave shared-state completion unknown. CPU-only local success is not synchronized completion.
- **Progress:** \`PLANNED→CAPABILITY_PROVED→READY→LEASED→RUNNING→RECEIPT_VERIFIED\`; failures remain visible as \`WAITING_CAPABILITY/WAITING_INPUT/WAITING_PEER/RETRY_EXHAUSTED\`.
- **Learning:** candidate is an observation; independent reproduction is not regression validation; verify before any promotion. Update existing Linear MIN-20 and the same journal with references, not a parallel learning database.

## Historical AWS alignment checks (retired, explicit opt-in only)

- **NODE-02 \`minitzaws2-c7\`**: Colab CLI and a settings file were found under \`/home/ubuntu/.config/colab-cli/settings.json\`. Qualified authenticated session: **UNKNOWN** until CLI/provider readback.
- **NODE-03 \`minitzaws3-m7i\`**: \`/opt/minitz/config/colab_aws_bindings.json\` exists. Account mapping and actual kernels: **UNKNOWN** until reconciled against Google provider runtime.
- **NODE-01 and NODE-04**: no independent authenticated Colab kernel was proved by the earlier filename search.
- Do not interpret historic 5-slot A100/6-GPU slot inventories as current allocations.

## Gemini output required

One task/slot receipt row per attempt: \`task_id\`, \`root_id\`, \`slot_id\`, \`account_mapping_source\`, \`kernel_observed_at_utc\`, \`hardware\`, \`entitlement_readback\`, \`source_commit\`, \`input_sha256\`, \`receipt_sha256\`, \`journal_state_key\`, \`journal_version\`, \`test_name/result\`, \`failure_class\`, \`correction\`, \`learning_state\`, \`remaining_blocker\`.

After each completed vertical slice: read from the **actual provider or journal** to verify that the effect happened, then update the existing MIN-20 record. If no authenticated Colab runtime exists, report exactly \`CONFIGURED_NOT_SIGNED_IN\` (or \`NO_KERNEL\`) rather than claiming a GPU task passed. AWS controller cutover is retired from production; do not reactivate it automatically.

## Additional execution lane — multiple AI Studio accounts as bounded design/coding agents

The source for this lane is [minitz_aistudio_shards.py](https://github.com/M-Taghdisi/minitz-engine/blob/main/ops/sync/minitz_aistudio_shards.py), with the exact executable contract in [AI_STUDIO_SHARDED_CODING.md](https://github.com/M-Taghdisi/minitz-engine/blob/main/ops/sync/AI_STUDIO_SHARDED_CODING.md). This **extends**, not replaces, G01–G10, G23, G28, G30, G41/G42 and G49, and the existing MIN-19 parallel dispatcher.

**G01/G02:** Distinguish Google AI Studio signed-in UI/Build agents, Google Cloud projects, and API keys. Each authenticated root remains independent; multiple keys in one project share the same quota and scheduling slot. Do not invent additional accounts or quotas.

**G03–G05:** Reconcile fresh identity and generation entitlement by account/project, with founder-authorized cost caps and project-wide CAS budget. No generation if actual project ownership or spend admission is unknown.

**G23/G28:** For one real source-bound MiniTZ task, partition small design, code, test and simple app-component jobs into distinct paths with no concurrent file ownership. Route API work through the existing Gemini provider adapter; let authorized AI Studio Build UI agents return bounded ZIP exports. Validate every returned path and source revision, preserve candidate contents and hashes, and stage proposals without writing to production code.

**G06–G10/G30:** Preserve original proposals, request independent project review, verify actual named regression tests and source revision, and only then classify material as eligible for integration through existing GitHub PR workflow. Do not consider syntactically valid generated code finished.

**G41/G42/G49:** Use evidence freshness, per-project capacity and single global shard CAS lease. Test one project offline, same-project duplicate keys, contested shard claims across roots, cost exhaustion, stale lease fencing, conflicting outputs and independent reproducibility before learning promotion.

Each Gemini result must report root ID, actual project ID, account reference, shard ID, owned paths, model/backend, source SHA, input and artifact SHA, usage if returned, journal CAS version, test acceptance, reviewer project, and any unresolved discrepancy. No new registry/database/agent account is to be created. Live Google UI/Build exports and billable inference remain **UNVERIFIED** until actual provider readback.

**Integration evidence gate:** A generated proposal or AI Studio Build export is untrusted until an independent reviewer and actual regression-test observer read back the matching source/artifact hashes. The shard quality classifier returns WAITING_EVIDENCE without a trusted observer, even if a caller reports all tests passed.
