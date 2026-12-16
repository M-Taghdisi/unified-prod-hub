#!/usr/bin/env python3
"""Append a MiniTZ temporary inbox attachment cell to the canonical Colab notebook.

Uses only Python stdlib. Original notebook is never modified. Receiver source is
embedded in the resulting notebook, so hosted Colab needs no GitHub CLI.
"""
from __future__ import annotations
import argparse
import base64
import json
import os
from pathlib import Path
import textwrap
import zlib

SCRIPT_ROOT = Path(__file__).resolve().parents[1]
RECEIVER_SOURCE = SCRIPT_ROOT / 'receiver.py'


def attachment_source(receiver_source: str) -> str:
    payload = base64.b64encode(zlib.compress(receiver_source.encode('utf-8'), level=9)).decode('ascii')
    template = '''
# Run after the canonical MiniTZ portable runtime cell in this SAME notebook.
# Use Colab Secrets or existing environment; never paste journal tokens into this cell.
import base64 as _b64, zlib as _zlib, types as _types, os as _os
from pathlib import Path as _Path

_required = ('SyncBridge', 'Ledger', 'remote_feed_jobs', 'claim_remote',
             'finish_remote', 'run_one', 'probe_capabilities', 'state_key',
             'SyncError', 'SyncConflict', 'SYNC_DEFAULT', '_setting')
_missing = [name for name in _required if name not in globals()]
if _missing:
    raise RuntimeError('Run the canonical MiniTZ notebook code cell first: ' + ', '.join(_missing))

_receiver_ns = {'__name__': 'minitz_colab_bridge_receiver'}
exec(compile(_zlib.decompress(_b64.b64decode('__PAYLOAD__')).decode('utf-8'),
             'minitz_colab_bridge_receiver.py', 'exec'), _receiver_ns)
_receiver = _types.SimpleNamespace(**_receiver_ns)
_runtime = _types.SimpleNamespace(**{name: globals()[name] for name in _required if name != '_setting'})
_root = _setting('MINITZ_COLAB_ROOT_ID').lower()
_slot = _setting('MINITZ_COLAB_SLOT_ID').lower()
_token = _setting('MINITZ_SYNC_TOKEN')
_agent = _setting('MINITZ_COLAB_AGENT_ID')
_feed = _setting('MINITZ_COLAB_FEED_ID')
_minutes = float(_setting('MINITZ_WORKER_MINUTES', '30'))
_poll = float(_setting('MINITZ_WORKER_POLL_SECONDS', '10'))
if not _root or _root == 'unbound' or not _slot or not _token:
    raise RuntimeError("Configure MINITZ_COLAB_ROOT_ID, MINITZ_COLAB_SLOT_ID and MINITZ_SYNC_TOKEN in this account\'s Colab Secrets")
_receiver.validate_args(_root, _slot, _agent or None, _feed or 'inbox', _minutes)
_receiver.validate_poll_seconds(_poll)
_bridge = SyncBridge(_setting('MINITZ_SYNC_URL', SYNC_DEFAULT), _token, _agent or 'discover', _root)
if not _agent:
    _identity = _bridge._request('GET', '/v1/identity')
    _actor = _identity.get('agent') if isinstance(_identity, dict) else None
    _agent = _actor.get('agent_id') if isinstance(_actor, dict) else None
    if not _agent:
        raise RuntimeError('MiniTZ authenticated agent identity unavailable')
    _bridge.expected_agent_id = _agent
_bridge.verify_identity()
_folder = _Path(_setting('MINITZ_COLAB_LEDGER_DIR', '/content/minitz_colab_checkpoints'))
_ledger = Ledger(_folder / _root / _slot)
if _feed:
    _result = _receiver.wait_for_feed(_runtime, _bridge, _root, _slot, _agent,
                                     _feed, _ledger, minutes=_minutes, poll_seconds=_poll)
else:
    _result = _receiver.wait_for_inbox(_runtime, _bridge, _root, _slot, _agent,
                                      _ledger, minutes=_minutes, poll_seconds=_poll)
print('MiniTZ temporary Colab receiver:', _result['status'])
print('Verified remote results:', sum(1 for item in _result.get('feed_results', [])
                                     if item['result']['status'] == 'PROCESSED'))
_result
'''
    return textwrap.dedent(template).lstrip().replace('__PAYLOAD__', payload)


def build(canonical_path: Path, destination: Path | None = None) -> Path:
    canonical = json.loads(canonical_path.read_text(encoding='utf-8'))
    if not isinstance(canonical.get('cells'), list) or not any(
        cell.get('cell_type') == 'code' for cell in canonical['cells']
    ):
        raise ValueError('source is not a runnable Jupyter notebook')
    output = destination or canonical_path.with_name('MINITZ_COLAB_WITH_TEMP_RECEIVER.ipynb')
    if output.resolve() == canonical_path.resolve():
        raise ValueError('original canonical notebook cannot be overwritten')
    if output.exists():
        raise FileExistsError('existing generated notebook will not be overwritten')
    code = attachment_source(RECEIVER_SOURCE.read_text(encoding='utf-8'))
    compile(code, 'colab_bridge_attachment_cell', 'exec')
    canonical['cells'].append({'cell_type': 'code', 'metadata': {},
                               'source': code.splitlines(keepends=True),
                               'execution_count': None, 'outputs': []})
    output.write_text(json.dumps(canonical, ensure_ascii=False, indent=1) + '\n', encoding='utf-8')
    return output


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('canonical_notebook', type=Path, nargs='?', help='existing canonical notebook (or set MINITZ_ENGINE_ROOT)')
    parser.add_argument('--output', type=Path)
    args = parser.parse_args()
    source = args.canonical_notebook
    if source is None:
        candidates = []
        if os.environ.get('MINITZ_ENGINE_ROOT'):
            candidates.append(Path(os.environ['MINITZ_ENGINE_ROOT']) / 'ops/colab/MINITZ_COLAB_PORTABLE.ipynb')
        candidates.append(Path.cwd() / 'ops/colab/MINITZ_COLAB_PORTABLE.ipynb')
        source = next((p for p in candidates if p.is_file()), None)
    if source is None:
        parser.error('Canonical MiniTZ notebook not found; set MINITZ_ENGINE_ROOT or pass its existing path')
    print(build(source, args.output))

if __name__ == '__main__':
    main()
