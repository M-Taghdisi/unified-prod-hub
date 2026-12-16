"""Account-scoped Colab feeder for the existing Supabase journal. No daemon."""
from __future__ import annotations
import argparse
import json
import os
from pathlib import Path
import sys
import uuid

from minitz_colab_runtime import (
    MODEL_BATCH_PATH, MODEL_JOB_ID, SCHEMA, SYNC_DEFAULT, FeedRejected, SyncBridge, SyncConflict, SyncError,
    feed_state_key, fingerprint, validate_feed_jobs, validate_job,
)

HOST_ALIASES = {
    "node01": "aws-node-01", "node02": "aws-node-02",
    "node03": "aws-node-03", "node04": "aws-node-04",
    "vps1eu": "vps1euro-fr",
}

def _plan_provider_federation(model, host_id, bindings, *, allow_retired_aws=False):
    import re
    if not isinstance(model, dict) or model.get("schema") != "minitz.provider_federation/v1":
        raise ValueError("provider federation schema invalid")
    for name in ("providers", "accounts", "hosts", "assignments"):
        if not isinstance(model.get(name), list):
            raise ValueError("provider federation " + name + " missing")

    def indexed(items, key):
        result = {}
        for item in items:
            if not isinstance(item, dict) or not isinstance(item.get(key), str) or not item[key]:
                raise ValueError("invalid provider federation " + key)
            if item[key] in result:
                raise ValueError("duplicate provider federation " + key)
            result[item[key]] = item
        return result

    providers = indexed(model["providers"], "provider_id")
    accounts = indexed(model["accounts"], "account_id")
    hosts = indexed(model["hosts"], "host_id")
    names = set(hosts)
    for host in hosts.values():
        aliases = host.get("hostnames", [])
        if not isinstance(aliases, list):
            raise ValueError("invalid hostnames")
        for alias in aliases:
            if not isinstance(alias, str) or not alias.strip() or (alias in names and alias != host["host_id"]):
                raise ValueError("invalid or ambiguous host alias")
            names.add(alias)
    selected_host_id = host_id
    if selected_host_id not in hosts:
        matches = [item["host_id"] for item in model["hosts"]
                   if host_id in item.get("hostnames", [])]
        if len(matches) != 1:
            raise ValueError("unknown coordinator host")
        selected_host_id = matches[0]
    selected = hosts[selected_host_id]
    if not allow_retired_aws and (selected_host_id.lower().startswith("aws") or
            str(selected.get("kind", "")).lower() == "aws" or
            selected.get("placement_status") == "RETIRED_HISTORICAL"):
        raise ValueError("AWS or retired coordinator requires explicit opt-in")
    seen_assignments, seen_slots = set(), set()
    rows = []
    for assignment in model["assignments"]:
        if not isinstance(assignment, dict):
            raise ValueError("invalid provider federation assignment")
        assignment_id = assignment.get("assignment_id")
        slot = assignment.get("slot")
        if not isinstance(assignment_id, str) or not assignment_id or assignment_id in seen_assignments:
            raise ValueError("duplicate provider federation assignment")
        if not isinstance(slot, str) or not slot or slot in seen_slots:
            raise ValueError("duplicate provider federation slot")
        seen_assignments.add(assignment_id)
        seen_slots.add(slot)
        account = accounts.get(assignment.get("account_id"))
        assigned_host = assignment.get("host_id")
        if account is None or assigned_host not in hosts:
            raise ValueError("assignment references unknown account or host")
        provider_id = account.get("provider_id")
        if provider_id not in providers or assignment.get("provider_id", provider_id) != provider_id:
            raise ValueError("assignment provider/account conflict")
        authorization = assignment.get("authorization_state", assignment.get("status"))
        if authorization != "AUTHORIZED" or assigned_host != selected_host_id:
            continue
        target = bindings.get(slot)
        if target is not None and (not isinstance(target, str) or not target.strip()):
            raise ValueError("invalid target-agent ID")
        permissions = assignment.get("permissions", [])
        if not isinstance(permissions, list) or not all(isinstance(value, str) for value in permissions):
            raise ValueError("invalid assignment permissions")
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,119}",slot):
            raise ValueError("invalid slot")
        slug = assignment.get("root") or account.get("profile_id") or account["account_id"]
        if not isinstance(slug,str) or not re.fullmatch(r"[a-z][a-z0-9_-]{0,39}",slug):
            raise ValueError("invalid execution slug")
        rows.append({
            "coordinator_host": selected_host_id,
            "slot_id": slot,
            "root_id": assignment.get("root") or account.get("profile_id") or account["account_id"],
            "root_slug": assignment.get("root") or account.get("profile_id") or account["account_id"],
            "provider_id": provider_id,
            "account_id": account["account_id"],
            "registered_email": account.get("authentication_identity"),
            "execution_identity": assignment.get("execution_identity") or account.get("execution_identity"),
            "permissions": permissions,
            "authentication_state": assignment.get("authentication_state") or account.get("authentication_state", "UNVERIFIED"),
            "route_state": assignment.get("route_state") or hosts[assigned_host].get("route_state", "UNVERIFIED"),
            "pipeline_lane": assignment.get("pipeline_lane", "capability_and_regression"),
            "first_job_kind": "capability.probe",
            "target_agent_id": target,
            "state": "READY_TO_FEED" if target else "WAITING_SCOPED_AGENT",
            "target_agent_authentication_verified": False,
            "colab_kernel_verified": False,
        })
    return sorted(rows, key=lambda row: row["slot_id"])

def plan_account_assignments(federation, target_agents=None):
    """Plan existing account slots without any coordinator placement."""
    return _plan_assignments(federation, None, target_agents)


def plan_host_assignments(federation, host_id, target_agents=None, *, allow_retired_aws=False):
    """Explicit historical/provider-specific placement, never the default."""
    host_id = HOST_ALIASES.get(host_id, host_id)
    if isinstance(host_id,str) and host_id.lower().startswith("aws") and not allow_retired_aws:
        raise ValueError("AWS coordinator retired; explicit opt-in required")
    return _plan_assignments(federation, host_id, target_agents, allow_retired_aws=allow_retired_aws)


def _plan_assignments(federation, host_id, target_agents=None, *, allow_retired_aws=False):
    """Route registered roots independently of hardware and coordinator.

    Target-agent identifiers are references, not authenticated Google kernels.
    The existing feeder still authenticates and CAS-writes before dispatch.
    """
    import re
    if not isinstance(federation, dict) or federation.get("schema") != "minitz.account_federation/v1":
        raise ValueError("canonical federation required")
    if host_id is not None and "provider_federation" in federation:
        bindings = {} if target_agents is None else target_agents
        if not isinstance(bindings, dict):
            raise ValueError("agent bindings must be a map")
        return _plan_provider_federation(federation["provider_federation"], host_id,
                                         bindings, allow_retired_aws=allow_retired_aws)
    ex = federation.get("execution")
    if not isinstance(ex, dict):
        raise ValueError("execution map missing")
    hosts = ex.get("host_coordinators", [])
    host_ids = [h.get("host_id") for h in hosts]
    if host_id is not None:
        if host_id not in host_ids or len(set(host_ids)) != len(host_ids):
            raise ValueError("unknown coordinator host")
        host = next(h for h in hosts if h.get("host_id")==host_id)
        if (host.get("kind")=="aws" or host.get("placement_status")=="RETIRED_HISTORICAL") and not allow_retired_aws:
            raise ValueError("AWS or retired coordinator requires explicit opt-in")
    root_rows = federation.get("roots", [])
    roots = {r.get("root_id"): r.get("email", "").lower() for r in root_rows}
    if len(roots) != len(root_rows):
        raise ValueError("duplicate root identity")
    bindings = target_agents or {}
    if not isinstance(bindings, dict):
        raise ValueError("agent bindings must be a map")
    rows, seen_slots, seen_roots, seen_slugs = [], set(), set(), set()
    for slot in ex.get("slots", []):
        sid = slot.get("slot_id")
        rid = slot.get("candidate_root_id")
        slug = slot.get("execution_root_slug")
        email = slot.get("browser_account", {}).get("registered_email", "").lower()
        coordinator = slot.get("coordinator_host")
        if (sid in seen_slots or rid in seen_roots or slug in seen_slugs
                or (host_id is not None and coordinator not in host_ids) or rid not in roots
                or roots[rid] != email or not isinstance(sid, str)
                or not re.fullmatch(r"minitz-colab-0[1-7]", sid)
                or not isinstance(slug, str)
                or not re.fullmatch(r"[a-z][a-z0-9_-]{0,39}", slug)):
            raise ValueError("root, slot, account or coordinator conflict")
        seen_slots.add(sid);seen_roots.add(rid);seen_slugs.add(slug)
        if host_id is not None and coordinator != host_id:
            continue
        target = bindings.get(sid)
        if target is not None and (not isinstance(target,str) or not target.strip()):
            raise ValueError("invalid target-agent ID")
        rows.append({
            "coordinator_host":host_id,"slot_id":sid,"root_id":rid,
            "root_slug":slug,"registered_email":email,
            "pipeline_lane":slot.get("execution_lane","capability_and_regression"),
            "first_job_kind":"capability.probe",
            "target_agent_id":target,
            "state":"READY_TO_FEED" if target else "WAITING_SCOPED_AGENT",
            "target_agent_authentication_verified":False,
            "colab_kernel_verified":False,
        })
    if host_id is not None:
        expected=next(h.get("slot_numbers", []) for h in hosts if h.get("host_id")==host_id)
        if sorted(int(r["slot_id"][-2:]) for r in rows)!=sorted(expected):
            raise ValueError("host slot numbers contradict canonical mapping")
    return sorted(rows,key=lambda r:r["slot_id"])


def prepare(root, slot, feed_id, job_id, task_id, kind, parameters, target_agent_id):
    job = validate_job({
        "schema": SCHEMA, "root_id": root, "job_id": job_id,
        "task_id": task_id, "kind": kind, "parameters": parameters,
    }, root)
    if not isinstance(target_agent_id, str) or not target_agent_id.strip():
        raise ValueError("specific intended agent ID is required")
    value = {
        "schema": "minitz.colab.feed/v1", "root_id": root, "slot_id": slot,
        "feed_id": feed_id, "target_agent_id": target_agent_id,
        "task_id": task_id, "status": "QUEUED", "jobs": [job],
        "jobs_sha256": fingerprint([job]),
    }
    return feed_state_key(root, slot, feed_id), value

def prepare_model(template, root, slot, feed_id, task_id, kind, evaluation, target_agent_id):
    """Translate only the registered model template. Historical command_args are never executed."""
    if (not isinstance(template, dict) or template.get("job_id") != MODEL_JOB_ID
            or template.get("workload_kind") != "MODEL_INFERENCE_OR_LORA_EVAL"
            or template.get("input_artifact_relpath") != MODEL_BATCH_PATH
            or template.get("slot_id") != "SLOT_00" or template.get("status") != "READY_TEMPLATE"
            or kind not in ("model.score", "model.evaluate") or not isinstance(evaluation, dict)):
        raise ValueError("unsupported model template or evaluation")
    params = {**evaluation, "source_job_id": MODEL_JOB_ID}
    # A provider baseline and a candidate evaluation must never share a lease.
    # Identity follows the registered workload lane; revisions belong in the CAS value, not the key.
    job_id = f"{MODEL_JOB_ID.lower()}-{kind.split('.')[1]}"
    return prepare(root, slot, feed_id, job_id, task_id, kind, params, target_agent_id)


def publish(bridge, key, value):
    current = bridge.read(key)
    if current and current.get("value") != value:
        raise SyncConflict("batch ID already contains different work; choose a fresh feed_id")
    parts = key.split("/")
    if len(parts) != 6 or feed_state_key(*parts[3:]) != key:
        raise ValueError("invalid scoped feeder key")
    agent = value.get("target_agent_id") if isinstance(value, dict) else None
    if not isinstance(agent, str) or not agent.strip():
        raise ValueError("specific intended agent ID is required")
    validate_feed_jobs(value, *parts[3:], agent)
    if current:
        return "ALREADY_PUBLISHED"
    event = str(uuid.uuid5(uuid.NAMESPACE_URL, key + "/" + value["jobs_sha256"]))
    status = "PUBLISHED"
    try:
        bridge.cas(key, value, 0, event)
    except SyncError:
        # A concurrent publisher or a lost reply can leave the correct immutable value in place.
        after = bridge.read(key)
        if not after:
            raise
        status = "READBACK_VERIFIED"
    else:
        after = bridge.read(key)
    if after and after.get("value") != value:
        raise SyncConflict("batch ID contains different work on readback; preserve both inputs")
    if not after or after.get("version", 0) < 1:
        raise SyncError("feed write did not pass independent readback")
    return status

def main(argv=None):
    if argv is None:
        argv = sys.argv[1:]
    if "--host-plan" in argv or "--account-plan" in argv:
        hp = argparse.ArgumentParser(description="MiniTZ account-first root/slot routing")
        mode = hp.add_mutually_exclusive_group(required=True)
        mode.add_argument("--host-plan")
        mode.add_argument("--account-plan",action="store_true")
        hp.add_argument("--allow-retired-aws",action="store_true",help="Explicitly inspect historical AWS placement; does not activate provider")
        hp.add_argument("--registry-file", required=True, type=Path)
        hp.add_argument("--agent-bindings-file", type=Path)
        a = hp.parse_args(argv)
        f = json.loads(a.registry_file.read_text(encoding="utf-8"))
        b = (json.loads(a.agent_bindings_file.read_text(encoding="utf-8"))
             if a.agent_bindings_file else {})
        rows = plan_account_assignments(f,b) if a.account_plan else plan_host_assignments(f,a.host_plan,b,allow_retired_aws=a.allow_retired_aws)
        print(json.dumps({"host":a.host_plan,"assignments":rows},
                         indent=2,sort_keys=True))
        return 0
    ap = argparse.ArgumentParser(description="MiniTZ bounded one-shot Colab job feeder")
    for name in ("root", "slot", "feed-id", "job-id", "task-id", "kind", "target-agent-id"):
        ap.add_argument("--" + name, required=True)
    ap.add_argument("--template-queue", type=Path, help="Original CloudFS queue for a model workload")
    ap.add_argument("--evaluation", type=Path, help="Model evaluation parameters bound to the batch SHA-256")
    ap.add_argument("--extraction", type=Path, help="Digest-bound engineering extraction parameters")
    ap.add_argument("--model-input", type=Path, help="Bounded native model identity or inference parameters")
    ap.add_argument("--review",type=Path,help="Two existing extraction receipts for G30 comparison")
    ap.add_argument("--text", default="minitz:verified-feeder-fixture")
    ap.add_argument("--size", type=int, default=128)
    ap.add_argument("--commit", action="store_true", help="Write authenticated CAS record; default is dry-run")
    ap.add_argument("--announce", action="store_true", help="After feed CAS write, announce to existing scoped inbox")
    ap.add_argument("--token-file", help="Existing protected producer token file; never copy into notebook")
    ap.add_argument("--producer-agent-id", help="Exact agent_id from authenticated producer identity")
    args = ap.parse_args(argv)
    params = ({"text": args.text} if args.kind in ("cpu.digest", "quality.digest")
              else {"size": args.size} if args.kind in ("gpu.matmul", "tpu.matmul") else {})
    try:
        if args.kind in ("model.score", "model.evaluate"):
            if not args.template_queue or not args.evaluation:
                raise ValueError("model workload requires --template-queue and --evaluation")
            queue = json.loads(args.template_queue.read_text(encoding="utf-8"))
            matches = [j for j in queue["jobs"] if j.get("job_id") == args.job_id]
            if len(matches) != 1:
                raise ValueError("model template ID must match exactly one queue entry")
            key, value = prepare_model(matches[0], args.root, args.slot, args.feed_id, args.task_id,
                                       args.kind, json.loads(args.evaluation.read_text(encoding="utf-8")),
                                       args.target_agent_id)
        else:
            if args.kind == "model.extract":
                if not args.extraction or args.extraction.stat().st_size > 65536:
                    raise ValueError("model.extract requires a bounded --extraction JSON input")
                params = json.loads(args.extraction.read_text(encoding="utf-8"))
            elif args.kind in ("model.infer", "model.identity"):
                if not args.model_input or args.model_input.stat().st_size > 65536:
                    raise ValueError("native model job requires bounded --model-input JSON")
                params=json.loads(args.model_input.read_text(encoding="utf-8"))
            elif args.kind=="model.disagreement" and args.review:
                if args.review.stat().st_size>65536:raise ValueError("review input exceeds manifest capacity")
                params=json.loads(args.review.read_text(encoding="utf-8"))
            elif args.extraction or args.model_input or args.review:
                raise ValueError("model parameters require a corresponding model job kind")
            key, value = prepare(args.root, args.slot, args.feed_id, args.job_id,
                                 args.task_id, args.kind, params, args.target_agent_id)
        if not args.commit:
            print(json.dumps({"effect": "DRY_RUN", "state_key": key, "jobs_sha256": value["jobs_sha256"],
                              "tasks": [j["task_id"] for j in value["jobs"]]}, indent=2))
            return 0
        token = (Path(args.token_file).read_text(encoding="utf-8").strip()
                 if args.token_file else os.getenv("MINITZ_SYNC_TOKEN", "").strip())
        agent_id = args.producer_agent_id or os.getenv("MINITZ_COLAB_PRODUCER_AGENT_ID", "")
        if not token or not agent_id:
            raise ValueError("producer scoped token and exact agent_id are required for --commit")
        bridge = SyncBridge(os.getenv("MINITZ_SYNC_URL", SYNC_DEFAULT), token, agent_id, args.root)
        verified = bridge.verify_identity()
        status = publish(bridge, key, value)
        announcement = "NOT_REQUESTED"
        if args.announce:
            from inbox_publish import publish_to_inbox
            result = publish_to_inbox(bridge, args.root, args.slot,
                                      args.feed_id, args.target_agent_id)
            announcement = result["status"]
        print(json.dumps({"effect": status, "inbox_announcement": announcement,
                          "key": key, "jobs_sha256": value["jobs_sha256"],
                          "verified_producer_agent": verified["agent_id"]}, indent=2))
        return 0
    except FeedRejected as exc:
        print(json.dumps({"effect": "FEED_REJECTED", "diagnosis": exc.diagnosis}), file=sys.stderr)
        return 2
    except (ValueError, SyncError) as exc:
        print("FEED_BLOCKED:", str(exc), file=sys.stderr)
        return 2

if __name__ == "__main__":
    raise SystemExit(main())
