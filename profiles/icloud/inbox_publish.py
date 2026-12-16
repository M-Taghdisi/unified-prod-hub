#!/usr/bin/env python3
"""Announce an EXISTING immutable MiniTZ Colab feed in the EXISTING SyncBridge state.

No job execution, new database, or unverified feed publication.
"""
from __future__ import annotations

import argparse
import base64
import hashlib
import importlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import uuid

from receiver import INBOX_SCHEMA, SLUG, inbox_key


def load_canonical_runtime():
    """Use the canonical module from this MiniTZ repository, never a pinned external clone."""
    return importlib.import_module('minitz_colab_runtime')


def _compact_completed_feeds(runtime, bridge, root, slot, agent, feed_ids, limit=8):
    """Remove only *independently verified* completed references from a full index.

    Immutable feeds and completed CAS receipts are preserved; no deletion occurs.
    Returns unchanged references when completion cannot be proved.
    """
    retained, compacted = [], []
    for old_feed in feed_ids:
        if len(compacted) >= limit:
            retained.append(old_feed)
            continue
        try:
            jobs, status = runtime.remote_feed_jobs(bridge, root, slot, old_feed, agent)
            if status != 'VERIFIED_FEED' or not jobs:
                retained.append(old_feed)
                continue
            verified = True
            for job in jobs:
                state = bridge.read(runtime.state_key(root, job['job_id']))
                value = state.get('value') if isinstance(state, dict) else None
                receipt = value.get('receipt') if isinstance(value, dict) else None
                if (not isinstance(value, dict) or value.get('status') != 'COMPLETE'
                        or value.get('root_id') != root or not isinstance(receipt, dict)
                        or receipt.get('root_id') != root or receipt.get('slot_id') != slot
                        or receipt.get('status') != 'COMPLETE'
                        or receipt.get('input_sha256') != runtime.fingerprint(job)
                        or receipt.get('receipt_sha256') != value.get('receipt_sha256')):
                    verified = False
                    break
            if verified:
                compacted.append(old_feed)
            else:
                retained.append(old_feed)
        except (runtime.SyncError, ValueError, KeyError, TypeError):
            retained.append(old_feed)
    return retained, compacted


def publish_to_inbox(bridge, root: str, slot: str, feed: str, agent: str):
    if any(not SLUG.fullmatch(x) for x in (root, slot, feed)):
        raise ValueError('invalid root, slot or feed')
    runtime = load_canonical_runtime()
    # Existing feed is authoritative; verify its target agent and digest.
    jobs, state = runtime.remote_feed_jobs(bridge, root, slot, feed, agent)
    if state != 'VERIFIED_FEED' or not jobs:
        raise ValueError('feed is not verified; publish with the existing canonical feeder first')
    key = inbox_key(root, slot)
    for _ in range(5):
        old = bridge.read(key)
        version = old['version'] if old else 0
        current = old['value'] if old else None
        if current:
            if (current.get('schema') != INBOX_SCHEMA or
                    current.get('root_id') != root or
                    current.get('slot_id') != slot or
                    current.get('target_agent_id') != agent):
                raise ValueError('inbox identity or schema mismatch')
            feed_ids = current.get('feed_ids')
            if (not isinstance(feed_ids, list) or len(feed_ids) > 64
                    or any(not isinstance(i, str) or not SLUG.fullmatch(i) for i in feed_ids)
                    or len(set(feed_ids)) != len(feed_ids)):
                raise ValueError('inbox malformed or at capacity')
        else:
            feed_ids = []
        if feed in feed_ids:
            return {'status': 'ALREADY_ANNOUNCED', 'key': key, 'version': version}
        compacted = []
        if len(feed_ids) == 64:
            feed_ids, compacted = _compact_completed_feeds(runtime, bridge, root, slot, agent, feed_ids)
        if len(feed_ids) == 64:
            raise ValueError('inbox full of uncompleted feeds; nothing removed')
        value = {'schema': INBOX_SCHEMA, 'root_id': root, 'slot_id': slot,
                 'target_agent_id': agent, 'feed_ids': feed_ids + [feed],
                 'task_id': jobs[0]['task_id'], 'status': 'READY'}
        event_id = str(uuid.uuid5(uuid.NAMESPACE_URL, key + '/announce/' + feed))
        try:
            bridge.cas(key, value, version, event_id)
        except runtime.SyncConflict:
            continue
        readback = bridge.read(key)
        if not readback or readback['value'] != value or readback['version'] <= version:
            raise runtime.SyncError('inbox announcement readback failed')
        return {'status': 'ANNOUNCED_VERIFIED', 'key': key, 'version': readback['version'],
                'compacted_completed_feeds': len(compacted)}
    raise runtime.SyncConflict('inbox CAS retries exhausted')


def main():
    p = argparse.ArgumentParser(description='Announce a pre-existing MiniTZ feed in the journal inbox')
    for name in ('root', 'slot', 'feed-id', 'target-agent-id', 'producer-agent-id'):
        p.add_argument('--' + name, required=True)
    p.add_argument('--commit', action='store_true', help='enable journal write; default is dry run')
    p.add_argument('--token-file', help='protected local file containing existing producer bearer token')
    p.add_argument('--sync-url', default=os.getenv('MINITZ_SYNC_URL', 'https://zrywajrjlsszlbxhmjdq.supabase.co/functions/v1/minitz-sync'))
    a = p.parse_args()
    key = inbox_key(a.root, a.slot)
    if not a.commit:
        print(json.dumps({'status': 'DRY_RUN', 'key': key, 'feed_id': a.feed_id,
                          'target_agent_id': a.target_agent_id}, indent=2))
        return 0
    if a.token_file:
        from pathlib import Path
        token = Path(a.token_file).read_text(encoding='utf-8').strip()
    else:
        token = os.getenv('MINITZ_SYNC_TOKEN', '').strip()
    if not token:
        raise ValueError('existing authenticated producer token missing')
    runtime = load_canonical_runtime()
    bridge = runtime.SyncBridge(a.sync_url, token, a.producer_agent_id, a.root)
    if bridge.verify_identity()['agent_id'] != a.producer_agent_id:
        raise ValueError('producer identity mismatch')
    print(json.dumps(publish_to_inbox(bridge, a.root, a.slot,
                                      a.feed_id, a.target_agent_id), indent=2))
    return 0


if __name__ == '__main__':
    try:
        raise SystemExit(main())
    except (ValueError, RuntimeError, OSError) as exc:
        import sys
        print('INBOX_PUBLISH_NOT_READY:', type(exc).__name__, str(exc), file=sys.stderr)
        raise SystemExit(2)
