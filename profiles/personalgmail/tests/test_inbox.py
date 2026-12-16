"""Local isolated tests for journal inbox only; no remote calls or credentials."""
import importlib
import sys
import types
import unittest
from unittest.mock import patch
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import receiver

stub = types.ModuleType('minitz_colab_runtime')
class SyncError(RuntimeError):
    pass
class SyncConflict(SyncError):
    pass
stub.SyncError = SyncError
stub.SyncConflict = SyncConflict
stub.SYNC_DEFAULT = 'https://example.invalid/minitz-sync'
stub.remote_feed_jobs = lambda bridge, root, slot, feed, agent: (
    [{'task_id': 'G28', 'job_id': 'job1'}], 'VERIFIED_FEED'
)
inbox = importlib.import_module('inbox_publish')


class FakeBridge:
    def __init__(self, value=None):
        self.value = value
        self.version = 1 if value else 0
        self.puts = 0
        self.agent_id = 'existing-agent'

    def read(self, key):
        return {'value': self.value, 'version': self.version} if self.value else None

    def cas(self, key, value, version, event_id):
        if version != self.version:
            raise SyncConflict('conflict')
        self.puts += 1
        self.value = value
        self.version += 1
        return {'version': self.version}

    def verify_identity(self):
        return {'agent_id': self.agent_id}


class InboxTests(unittest.TestCase):
    def setUp(self):
        runtime_patch = patch.object(inbox, "load_canonical_runtime", return_value=stub)
        runtime_patch.start()
        self.addCleanup(runtime_patch.stop)

    def test_inbox_is_a_state_key_not_new_service(self):
        self.assertEqual(receiver.inbox_key('personal', 'slot01'), 'minitz/colab/inbox/personal/slot01')

    def test_read_identity_and_feed_validation(self):
        b = FakeBridge({'schema': receiver.INBOX_SCHEMA, 'root_id': 'personal',
                        'slot_id': 'slot01', 'target_agent_id': 'existing-agent',
                        'feed_ids': ['batch01', 'batch02']})
        self.assertEqual(receiver.discover_inbox(b, 'personal','slot01','existing-agent'), ['batch01','batch02'])
        with self.assertRaises(RuntimeError):
            receiver.discover_inbox(b,'personal','slot01','wrong-agent')
        b.value['feed_ids'] = ['batch01', 'batch01']
        with self.assertRaises(RuntimeError):
            receiver.discover_inbox(b,'personal','slot01','existing-agent')

    def test_publish_requires_verified_existing_feed_and_idempotent_readback(self):
        b=FakeBridge()
        first = inbox.publish_to_inbox(b,'personal','slot01','batch01','existing-agent')
        self.assertEqual(first['status'],'ANNOUNCED_VERIFIED')
        self.assertEqual(b.puts,1)
        self.assertEqual(b.value['feed_ids'],['batch01'])
        again = inbox.publish_to_inbox(b,'personal','slot01','batch01','existing-agent')
        self.assertEqual(again['status'],'ALREADY_ANNOUNCED')
        self.assertEqual(b.puts,1)
        next_result = inbox.publish_to_inbox(b,'personal','slot01','batch02','existing-agent')
        self.assertEqual(next_result['status'],'ANNOUNCED_VERIFIED')
        self.assertEqual(b.value['feed_ids'],['batch01','batch02'])

    def test_new_target_cannot_take_over_inbox(self):
        b=FakeBridge({'schema':receiver.INBOX_SCHEMA,'root_id':'personal','slot_id':'slot01',
                      'target_agent_id':'existing-agent','feed_ids':['batch01']})
        with self.assertRaises(ValueError):
            inbox.publish_to_inbox(b,'personal','slot01','batch02','other-agent')
        self.assertEqual(b.puts,0)

    def test_rejects_unverified_feed(self):
        old = stub.remote_feed_jobs
        try:
            stub.remote_feed_jobs = lambda *args: ([], 'NO_FEED')
            b=FakeBridge()
            with self.assertRaises(ValueError):
                inbox.publish_to_inbox(b,'personal','slot01','batch01','existing-agent')
            self.assertEqual(b.puts,0)
        finally:
            stub.remote_feed_jobs = old

    def test_receive_inbox_does_not_process_unannounced_work(self):
        class Runtime:
            SyncError = SyncError
            def remote_feed_jobs(self, *args):
                raise AssertionError('unannounced feed must never be fetched')
        b=FakeBridge()
        res=receiver.wait_for_inbox(Runtime(),b,'personal','slot01','existing-agent',object(),
                                    minutes=0.00001,poll_seconds=0.0001)
        self.assertEqual(res['status'],'EXPIRED_AFTER_INBOX_POLL')
        self.assertEqual(res['processed_feed_count'],0)


if __name__=='__main__':
    unittest.main()

class PublisherRegressionTests(unittest.TestCase):
    def test_dry_run_does_not_need_github_or_canonical_import(self):
        import os,subprocess
        env=dict(os.environ)
        env.pop('MINITZ_SYNC_TOKEN',None)
        result=subprocess.run([sys.executable, str(ROOT/'inbox_publish.py'), '--root','personal', '--slot','slot01', '--feed-id','batch01', '--target-agent-id','existing-agent','--producer-agent-id','producer'],env=env,capture_output=True,text=True,timeout=10)
        self.assertEqual(result.returncode,0,result.stderr)
        self.assertIn('DRY_RUN',result.stdout)

class CompactionTests(unittest.TestCase):
    def setUp(self):
        runtime_patch = patch.object(inbox, "load_canonical_runtime", return_value=stub)
        runtime_patch.start()
        self.addCleanup(runtime_patch.stop)

    def _full(self, completed):
        root, slot, agent='personal','slot01','existing-agent'
        feeds=['batch%02d'%i for i in range(64)]
        class Bridge(FakeBridge):
            def read(self, key):
                if key.startswith('minitz/colab/jobs/'):
                    job_id=key.rsplit('/',1)[1]
                    if job_id not in completed:
                        return {'version':1,'value':{'status':'LEASED'}}
                    job={'task_id':'G28','job_id':job_id,'root_id':root}
                    receipt={'root_id':root,'slot_id':slot,'input_sha256':'fp:'+job_id,'status':'COMPLETE','receipt_sha256':'r:'+job_id}
                    return {'version':2,'value':{'status':'COMPLETE','root_id':root,'receipt_sha256':'r:'+job_id,'receipt':receipt}}
                return super().read(key)
        value={'schema':receiver.INBOX_SCHEMA,'root_id':root,'slot_id':slot,
               'target_agent_id':agent,'feed_ids':feeds}
        return Bridge(value),feeds

    def test_verified_completed_feeds_free_space_for_new_batch(self):
        b, feeds=self._full({'batch00'})
        original=stub.remote_feed_jobs
        old_key=getattr(stub,'state_key',None); old_fp=getattr(stub,'fingerprint',None)
        stub.remote_feed_jobs=lambda bridge,root,slot,feed,agent: ([{'task_id':'G28','job_id':feed,'root_id':root}], 'VERIFIED_FEED')
        stub.state_key=lambda root,job_id: f'minitz/colab/jobs/{root}/{job_id}'
        stub.fingerprint=lambda job:'fp:'+job['job_id']
        try:
            result=inbox.publish_to_inbox(b,'personal','slot01','batch64','existing-agent')
            self.assertEqual(result['status'],'ANNOUNCED_VERIFIED')
            self.assertNotIn('batch00',b.value['feed_ids'])
            self.assertIn('batch64',b.value['feed_ids'])
            self.assertEqual(len(b.value['feed_ids']),64)
            self.assertEqual(result['compacted_completed_feeds'],1)
        finally:
            stub.remote_feed_jobs=original
            if old_key is None: delattr(stub,'state_key')
            else: stub.state_key=old_key
            if old_fp is None: delattr(stub,'fingerprint')
            else: stub.fingerprint=old_fp

    def test_incomplete_work_is_never_dropped_to_make_room(self):
        b,feeds=self._full(set())
        old=stub.remote_feed_jobs
        old_key=getattr(stub,'state_key',None)
        stub.remote_feed_jobs=lambda bridge,root,slot,feed,agent: ([{'task_id':'G28','job_id':feed,'root_id':root}], 'VERIFIED_FEED')
        stub.state_key=lambda root,job_id: f'minitz/colab/jobs/{root}/{job_id}'
        try:
            with self.assertRaises(ValueError):
                inbox.publish_to_inbox(b,'personal','slot01','batch64','existing-agent')
            self.assertEqual(b.puts,0)
            self.assertEqual(b.value['feed_ids'],feeds)
        finally:
            stub.remote_feed_jobs=old
            if old_key is None: delattr(stub,'state_key')
            else: stub.state_key=old_key
