#!/usr/bin/env python3
"""Bounded portable receiver for the EXISTING MiniTZ Colab feed protocol.

Requires the unmodified canonical ops/colab/minitz_colab_runtime.py next to this
script; does not register new databases, services, MCP servers or identities.
"""
from __future__ import annotations

import argparse
import json
import math
import os
from pathlib import Path
import re
import sys
import time
from datetime import datetime, timezone

SLUG = re.compile(r"^[a-z][a-z0-9_-]{0,39}$")
MAX_WORKER_MINUTES = 1440
DEFAULT_INBOX_MINUTES = 1200
DEFAULT_FEED_MINUTES = 30


def validate_args(root: str, slot: str, agent: str, feed: str, minutes: float) -> None:
    if not all(isinstance(x, str) and SLUG.fullmatch(x) for x in (root, slot, feed)):
        raise ValueError("root, slot and feed must be lower-case safe slugs")
    if agent is not None and (not isinstance(agent, str) or not agent.strip()):
        raise ValueError("agent ID must be a nonempty string when supplied")
    if not isinstance(minutes, (int, float)) or not math.isfinite(minutes) or not 0 < minutes <= MAX_WORKER_MINUTES:
        raise ValueError("worker lifetime must be finite and between 0 and 1440 minutes")


def validate_poll_seconds(seconds: float) -> None:
    if not isinstance(seconds, (int, float)) or not math.isfinite(seconds) or not 0.05 <= seconds <= 300:
        raise ValueError("poll interval must be finite and between 0.05 and 300 seconds")


def retry_delay(poll_seconds: float, failures: int) -> float:
    return max(0.001, poll_seconds) * (2 ** min(3, failures))


def report_sync_error(exc, failures: int) -> None:
    # First failure and exponentially spaced milestones; aggregate every retry.
    if failures > 0 and (failures & (failures - 1)) == 0:
        print(json.dumps({"event": "RETRYABLE_SYNC_ERROR", "failure_class": type(exc).__name__,
                          "retry": failures, "at": utc()}), file=sys.stderr)


def available_memory_mb() -> int | None:
    try:
        if sys.platform.startswith("linux"):
            for line in Path("/proc/meminfo").read_text().splitlines():
                if line.startswith("MemAvailable:"):
                    return int(line.split()[1]) // 1024
        elif sys.platform == "win32":
            import ctypes
            class MEMORYSTATUSEX(ctypes.Structure):
                _fields_ = [("dwLength", ctypes.c_ulong), ("dwMemoryLoad", ctypes.c_ulong),
                           ("ullTotalPhys", ctypes.c_ulonglong), ("ullAvailPhys", ctypes.c_ulonglong),
                           ("ullTotalPageFile", ctypes.c_ulonglong), ("ullAvailPageFile", ctypes.c_ulonglong),
                           ("ullTotalVirtual", ctypes.c_ulonglong), ("ullAvailVirtual", ctypes.c_ulonglong),
                           ("ullAvailExtendedVirtual", ctypes.c_ulonglong)]
            status = MEMORYSTATUSEX()
            status.dwLength = ctypes.sizeof(status)
            if ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(status)):
                return int(status.ullAvailPhys // (1024 * 1024))
    except (OSError, ValueError, AttributeError):
        return None
    return None


def batch_budget(cpus: int | None, available_mb: int | None) -> int:
    """Jobs remain sequential; this is the safe per-cycle pacing budget."""
    cpu = max(1, cpus or 1)
    memory_budget = 1 if available_mb is not None and available_mb < 512 else (2 if available_mb is None else 8)
    return min(8, cpu, memory_budget)


def utc() -> str:
    return datetime.now(timezone.utc).isoformat()


def receive_once(runtime, bridge, root: str, slot: str, agent: str,
                 feed: str, ledger, *, deadline: float | None = None, offset: int = 0,
                 waiting_jobs=None, batch_digest=None):
    identity = bridge.verify_identity()
    if identity.get('agent_id') != agent:
        raise RuntimeError('agent identity mismatch, no work accepted')
    try:
        jobs, feed_status = runtime.remote_feed_jobs(bridge, root, slot, feed, agent)
    except runtime.SyncError as exc:
        diagnosis = getattr(exc, "diagnosis", None)
        if diagnosis:
            return {"status": "TERMINAL_FAILURE", "feed_status": "REJECTED_FEED",
                    "root": root, "slot": slot, "feed": feed, "diagnosis": diagnosis}
        return {"status": "RETRYABLE", "feed_status": "READ_UNVERIFIED",
                "root": root, "slot": slot, "feed": feed,
                "diagnosis": {"stage": "feed_read", "code": "FEED_READ_UNVERIFIED",
                              "next_check": "Read the same journal key again before accepting work."}}
    if feed_status == 'NO_FEED':
        return {'status': 'NO_FEED', 'root': root, 'slot': slot, 'feed': feed}
    if feed_status != 'VERIFIED_FEED':
        raise RuntimeError('remote feed is not verified')

    caps = runtime.probe_capabilities()
    pace = batch_budget(os.cpu_count(), available_memory_mb())
    if jobs:
        rotation = offset % len(jobs)
        jobs = jobs[rotation:] + jobs[:rotation]
    results = []
    fresh_claims = 0
    for job in jobs:
        if deadline is not None and time.monotonic() >= deadline:
            results.append({'job': job['job_id'], 'status': 'WORKER_EXPIRED_BEFORE_EXECUTION'})
            continue
        prior = (waiting_jobs or {}).get(job["job_id"])
        if (prior and prior["diagnosis"]["expected_sha256"] != batch_digest
                and prior["input_sha256"] == runtime.fingerprint(job)):
            results.append(prior)
            continue
        if fresh_claims >= pace:
            results.append({'job': job['job_id'], 'status': 'RESOURCE_DEFERRED_CYCLE'})
            continue
        key = runtime.state_key(root, job['job_id'])
        try:
            claim = runtime.claim_remote(bridge, key, job, slot)
        except (runtime.SyncError, ValueError) as exc:
            results.append({'job': job['job_id'], 'status': 'SYNC_CLAIM_UNVERIFIED',
                            'failure_class': type(exc).__name__})
            continue
        if claim['status'] != 'ACQUIRED':
            results.append({'job': job['job_id'], 'status': claim['status']})
            continue
        fresh_claims += 1
        try:
            outcome = runtime.run_one(job, caps, ledger, slot_id=slot)
        except (ValueError, OSError, RuntimeError) as exc:
            results.append({'job': job['job_id'], 'status': 'LOCAL_EXECUTION_ERROR',
                            'failure_class': type(exc).__name__})
            continue
        item = {'job': job['job_id'], 'status': outcome['status'],
                'receipt_sha256': outcome['receipt_sha256']}
        for field in ("diagnosis", "recovery"):
            if field in outcome["receipt"]:
                item[field] = outcome["receipt"][field]
        if item.get("diagnosis", {}).get("stage") == "batch_input":
            item["input_sha256"] = outcome["receipt"]["input_sha256"]
        try:
            item['journal'] = runtime.finish_remote(bridge, key, claim, outcome['receipt'])
        except (runtime.SyncError, ValueError):
            # The CAS may have succeeded while its HTTP response was lost. Never
            # re-run the job merely because the finish response is ambiguous.
            item['journal'] = 'PENDING_RECONCILIATION'
            try:
                observed = bridge.read(key)
                state = observed.get('value') if isinstance(observed, dict) else None
                if (isinstance(state, dict) and state.get('status') == outcome['receipt']['status']
                        and state.get('receipt_sha256') == outcome['receipt_sha256']
                        and state.get('receipt') == outcome['receipt']):
                    item['journal'] = 'READBACK_VERIFIED'
            except (runtime.SyncError, ValueError, OSError):
                pass
        results.append(item)
    unresolved = sum(
        item.get('status') in {'SYNC_CLAIM_UNVERIFIED', 'LOCAL_EXECUTION_ERROR',
                               'WORKER_EXPIRED_BEFORE_EXECUTION', 'LEASE_HELD',
                               'FAILED', 'RESOURCE_DEFERRED_CYCLE'}
        or item.get('journal') == 'PENDING_RECONCILIATION'
        for item in results)
    terminal_failures = sum(item.get('status') == 'RETRY_EXHAUSTED' for item in results)
    deferred = sum(item.get('status') in {'WAITING_CAPABILITY', 'WAITING_INPUT', 'WAITING_PEER'}
                   for item in results)
    status = ('RETRYABLE' if unresolved else 'TERMINAL_FAILURE' if terminal_failures else
              'DEFERRED' if deferred else 'PROCESSED')
    return {'status': status, 'pending_job_count': unresolved,
            'terminal_failure_count': terminal_failures, 'deferred_job_count': deferred,
            'feed_status': feed_status,
            'root': root, 'slot': slot,
            'feed': feed, 'resources': {'cpu_count': os.cpu_count(),
                                      'available_ram_mb': available_memory_mb(),
                                      'gpu_verified': bool(caps.get('gpu')),
                                      'tpu_verified': bool(caps.get('tpu')),
                                      'jobs_per_cycle': pace}, 'jobs': results}


INBOX_SCHEMA = 'minitz.colab.inbox/v1'


def inbox_key(root: str, slot: str) -> str:
    if not SLUG.fullmatch(root) or not SLUG.fullmatch(slot):
        raise ValueError('invalid root or slot for inbox')
    return f'minitz/colab/inbox/{root}/{slot}'


def discover_inbox(bridge, root: str, slot: str, agent: str) -> list[str]:
    state = bridge.read(inbox_key(root, slot))
    if state is None:
        return []
    value = state.get('value')
    if (not isinstance(value, dict) or value.get('schema') != INBOX_SCHEMA
            or value.get('root_id') != root or value.get('slot_id') != slot
            or value.get('target_agent_id') != agent):
        raise RuntimeError('inbox identity or schema mismatch')
    feeds = value.get('feed_ids')
    if (not isinstance(feeds, list) or len(feeds) > 64 or
            any(not isinstance(x, str) or not SLUG.fullmatch(x) for x in feeds) or
            len(set(feeds)) != len(feeds)):
        raise RuntimeError('inbox feed index invalid')
    return feeds


def wait_for_inbox(runtime, bridge, root, slot, agent, ledger,
                   *, minutes: float, poll_seconds: float = 10):
    deadline = time.monotonic() + minutes * 60
    processed: set[str] = set()
    deferred: set[str] = set()
    waiting_jobs: dict[str, dict] = {}
    terminal: set[str] = set()
    latest: dict[str, dict] = {}
    rotations: dict[str, int] = {}
    failures = 0
    total_failures = 0
    verified_polls = 0
    while time.monotonic() < deadline:
        try:
            verified = bridge.verify_identity()
            if verified.get('agent_id') != agent:
                raise RuntimeError('inbox agent identity mismatch')
            feed_ids = discover_inbox(bridge, root, slot, agent)
            verified_polls += 1
            failures = 0
            digest = runtime.mounted_batch_digest() if waiting_jobs else None
            for feed in feed_ids:
                if time.monotonic() >= deadline:
                    break
                if feed in processed or feed in terminal:
                    continue
                prior = waiting_jobs.get(feed, {})
                if feed in deferred:
                    if not any(item["diagnosis"]["expected_sha256"] == digest for item in prior.values()):
                        continue
                    deferred.remove(feed)
                result = receive_once(runtime, bridge, root, slot, agent, feed,
                                      ledger, deadline=deadline, offset=rotations.get(feed, 0),
                                      waiting_jobs=prior, batch_digest=digest)
                rotations[feed] = rotations.get(feed, 0) + result.get('resources', {}).get('jobs_per_cycle', 1)
                latest[feed] = {'feed': feed, 'result': result}
                if "jobs" in result:
                    waits = {item["job"]: item for item in result["jobs"]
                             if item.get("diagnosis", {}).get("stage") == "batch_input"
                             and item.get("journal") in ("PUBLISHED", "READBACK_VERIFIED")}
                    if waits:
                        waiting_jobs[feed] = waits
                    else:
                        waiting_jobs.pop(feed, None)
                if result['status'] == 'PROCESSED':
                    processed.add(feed)
                elif result['status'] == 'DEFERRED':
                    deferred.add(feed)
                elif result['status'] == 'TERMINAL_FAILURE':
                    terminal.add(feed)
        except runtime.SyncError as exc:
            failures += 1
            total_failures += 1
            report_sync_error(exc, failures)
        remaining = max(0, deadline - time.monotonic())
        if remaining:
            time.sleep(min(remaining, retry_delay(poll_seconds, failures)))
    pending = sorted(set(latest) - processed - deferred - terminal)
    state = ('EXPIRED_WITH_PENDING' if pending else
             'EXPIRED_SYNC_UNAVAILABLE' if failures and not verified_polls else
             'EXPIRED_WITH_TERMINAL_FAILURE' if terminal else
             'EXPIRED_WITH_DEFERRED' if deferred else
             'EXPIRED_AFTER_INBOX_POLL')
    return {'status': state,
            'root': root, 'slot': slot, 'processed_feed_count': len(processed),
            'deferred_feed_count': len(deferred),
            'terminal_failure_feed_count': len(terminal),
            'pending_feeds': pending, 'feed_results': [latest[k] for k in sorted(latest)],
            'sync_failure_count': total_failures, 'verified_poll_count': verified_polls,
            'consecutive_sync_failures': failures,
            'at': utc()}


def wait_for_feed(runtime, bridge, root, slot, agent, feed, ledger,
                  *, minutes: float, poll_seconds: float = 10):
    deadline = time.monotonic() + minutes * 60
    failures = 0
    total_failures = 0
    last_pending = None
    verified_polls = 0
    rotation = 0
    while time.monotonic() < deadline:
        try:
            result = receive_once(runtime, bridge, root, slot, agent, feed, ledger,
                                  deadline=deadline, offset=rotation)
            rotation += result.get('resources', {}).get('jobs_per_cycle', 1)
            verified_polls += 1
            failures = 0
            if result['status'] in {'PROCESSED', 'DEFERRED', 'TERMINAL_FAILURE'}:
                return {**result, 'sync_failure_count':total_failures, 'verified_poll_count':verified_polls}
            if result['status'] == 'RETRYABLE':
                last_pending = result
        except runtime.SyncError as exc:
            failures += 1
            total_failures += 1
            report_sync_error(exc, failures)
        seconds = min(max(0, deadline - time.monotonic()), retry_delay(poll_seconds, failures))
        if seconds > 0:
            time.sleep(seconds)
    if last_pending is not None:
        return {'status': 'EXPIRED_WITH_PENDING', 'root': root, 'slot': slot,
                'feed': feed, 'last_result': last_pending, 'at': utc(),
                'sync_failure_count':total_failures, 'verified_poll_count':verified_polls}
    return {'status': 'EXPIRED_SYNC_UNAVAILABLE' if failures and not verified_polls else 'EXPIRED_NO_FEED',
            'root': root, 'slot': slot, 'feed': feed, 'at': utc(),
            'sync_failure_count':total_failures, 'verified_poll_count':verified_polls}


def main(argv=None):
    p = argparse.ArgumentParser(description='MiniTZ temporary feed receiver (existing SyncBridge only)')
    p.add_argument('--root', required=True)
    p.add_argument('--slot', required=True)
    p.add_argument('--agent-id', help='optional: discovered from verified bearer identity if omitted')
    mode = p.add_mutually_exclusive_group(required=True)
    mode.add_argument('--feed-id')
    mode.add_argument('--auto-inbox', action='store_true', help='poll existing journal state inbox; no new controller')
    p.add_argument('--minutes', type=float, help='default: 1200 for inbox, 30 for a single feed')
    p.add_argument('--poll-seconds', type=float, default=10)
    p.add_argument('--ledger-dir', default=os.getenv('MINITZ_COLAB_LEDGER_DIR', str(Path.home() / '.cache' / 'minitz_colab')))
    p.add_argument('--sync-url', default=os.getenv('MINITZ_SYNC_URL', 'https://zrywajrjlsszlbxhmjdq.supabase.co/functions/v1/minitz-sync'))
    args = p.parse_args(argv)
    if args.minutes is None:
        args.minutes = DEFAULT_INBOX_MINUTES if args.auto_inbox else DEFAULT_FEED_MINUTES
    validate_args(args.root, args.slot, args.agent_id, args.feed_id or 'inbox', args.minutes)
    validate_poll_seconds(args.poll_seconds)
    token = os.getenv('MINITZ_SYNC_TOKEN', '').strip()
    if not re.fullmatch(r'[0-9a-fA-F]{64}', token):
        raise SystemExit('MINITZ_SYNC_TOKEN must be the already registered 64-hex scoped agent token (not a tunnel/Jupyter token)')
    import minitz_colab_runtime as runtime
    # The provider's authenticated /v1/identity is authoritative for agent ID.
    # A root slug is still only a claim until independently mapped to its Google identity.
    bridge = runtime.SyncBridge(args.sync_url, token, args.agent_id or 'discover', args.root)
    if args.agent_id is None:
        identity = bridge._request('GET', '/v1/identity')
        actor = identity.get('agent') if isinstance(identity, dict) else None
        detected = actor.get('agent_id') if isinstance(actor, dict) else None
        if not isinstance(detected, str) or not detected.strip():
            raise RuntimeError('authenticated identity cannot be resolved from existing token')
        bridge.expected_agent_id = detected
        args.agent_id = detected
    bridge.verify_identity()
    ledger = runtime.Ledger(Path(args.ledger_dir) / args.root / args.slot)
    if args.auto_inbox:
        result = wait_for_inbox(runtime, bridge, args.root, args.slot, args.agent_id,
                                ledger, minutes=args.minutes,
                                poll_seconds=args.poll_seconds)
    else:
        result = wait_for_feed(runtime, bridge, args.root, args.slot, args.agent_id,
                               args.feed_id, ledger, minutes=args.minutes,
                               poll_seconds=args.poll_seconds)
    result['observed_at_utc'] = utc()
    result['ledger'] = str(ledger.path)
    result['connection_mode'] = 'OUTBOUND_HTTPS_NO_TUNNEL'
    result['server_side_token_expiry'] = 'UNVERIFIED_NOT_ENFORCED_BY_CURRENT_AGENT_SCHEMA'
    print(json.dumps(result, indent=2, sort_keys=True))
    if result['status'] == 'EXPIRED_NO_FEED':
        return 3
    if result['status'] == 'EXPIRED_SYNC_UNAVAILABLE':
        return 5
    if result['status'] == 'EXPIRED_WITH_PENDING':
        return 4
    if result['status'] in {'DEFERRED', 'EXPIRED_WITH_DEFERRED'}:
        return 7
    if result['status'] in {'TERMINAL_FAILURE', 'EXPIRED_WITH_TERMINAL_FAILURE'}:
        return 6
    all_results = [result] if not args.auto_inbox else [row['result'] for row in result.get('feed_results', [])]
    if any(entry.get('status') == 'RETRYABLE' for entry in all_results):
        return 4
    return 0


if __name__ == '__main__':
    try:
        raise SystemExit(main())
    except (ValueError, RuntimeError) as exc:
        print('WORKER_NOT_READY:', type(exc).__name__, str(exc), file=sys.stderr)
        raise SystemExit(2)
