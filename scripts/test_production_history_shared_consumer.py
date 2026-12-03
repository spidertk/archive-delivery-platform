"""Guard shared batch scheduling, durable submission intent and exact frozen lineage."""

from datetime import datetime
import fcntl
import importlib.util
from pathlib import Path
import tempfile
import threading
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import Mock, patch

SCRIPT = Path(__file__).with_name('production-history-shared-consumer.py')
SPEC = importlib.util.spec_from_file_location('production_history_shared_consumer', SCRIPT)
consumer = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(consumer)

PARENT = {'parentId': 1800, 'parentBatch': 'history-recovery-012345abcdef-june-0000',
          'parentURI': 'oss://sg-storage-20261013-6vmlk-01/internal/.archive-control/history-recovery-012345abcdef/'
                       'history-recovery-012345abcdef-june-0000.archive-sources.json',
          'parentPipelineVersion': 765, 'deliveryPipelineVersion': 760}
NOW = datetime(2026, 12, 1, 16, tzinfo=consumer.ops.TZ)
SAMPLE = {'workFreeBytes': consumer.RESERVE + 7 * consumer.LIMIT, 'ftpFreeBytes': consumer.RESERVE + 7 * consumer.LIMIT,
          'sharedVolume': False, 'ftpUsedPackages': 5999, 'workers': 8, 'cpuBusyPct': 22, 'diskBusyPct': 55,
          'memoryAvailableBytes': 8 * 1024**3, 'workerImages': [consumer.WORKER_IMAGE]}
NAME = 'batch_0000001.tar.gz'
SOURCE = {'ossUri': f'oss://{consumer.BUCKET}/internal/history/products/original.tar.gz',
          'etag': 'a' * 32, 'sha256': 'b' * 64, 'sizeBytes': 500}
PACKAGES = {NAME: {'sources': [SOURCE], 'plannedGroup': 'group2', 'plannedEntity': 'june',
                   'originalPackageRefs': [{'originalTaskId': 101}]}}
PLAN = {'name': NAME, 'worker': 'group2', 'sources': 1, 'bytes': 500}
TARGET = {'vendorCode': 'alibaba', 'entityCode': 'june', 'targetCount': 1}
CHILD = {'id': 1801, 'date': '2026-12-01', 'version': 760, 'targets': [TARGET]}


class SharedConsumerTest(TestCase):
    def test_closing_child_passes_durable_proof_to_the_existing_reclaimer(self):
        # 真正的回收入口需要子单目录与已落盘凭据，保持与生产复用函数的签名一致。
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp).resolve()
            job = {'targetHost': 'june', 'phase': 'bulk'}
            child = {**CHILD, 'submitted': NOW.timestamp() - 10}
            release = {**PARENT, 'packagesSha256': 'a' * 64}
            tasks = [{'sizeBytes': 500}]
            with patch.object(consumer, 'proof_tasks', return_value=(job, tasks)), \
                 patch.object(consumer.ops, 'strict_readback', return_value='b' * 64), \
                 patch.object(consumer.ops, 'local_directory_evidence', return_value='c' * 64), \
                 patch.object(consumer.ops, 'reclaim_verified_copies', autospec=True) as reclaim:
                summary = consumer.close_child(None, release, PACKAGES, 'june', root, {}, child)
                receipt = consumer.ops.read_private(root / 'verified.json')
                reclaim.assert_called_once_with(None, job, root, receipt)
                self.assertEqual(1, summary['packages'])
                self.assertEqual(500, summary['sizeBytes'])

    def test_legacy_run_lock_is_retained_and_required(self):
        with tempfile.TemporaryDirectory() as temp:
            state = Path(temp).resolve()
            lock = state / 'run.lock'
            lock.touch(mode=0o600)
            with self.assertRaises(FileNotFoundError):
                with consumer.legacy_fence(state):
                    self.fail('An undrained legacy controller cannot be fenced')
            (state / 'DRAIN').touch(mode=0o600)
            with lock.open() as handle:
                with consumer.legacy_fence(state):
                    with self.assertRaises(BlockingIOError):
                        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)

    def test_wave_honors_actual_local_space_quota_and_verified_cutoff(self):
        with patch.object(consumer.time, 'time', return_value=NOW.timestamp()):
            edge = NOW.replace(hour=17)
            self.assertEqual(1, consumer.wave_capacity(SAMPLE, 20, edge, [])[0])
            sample = {**SAMPLE, 'ftpUsedPackages': 4000}
            self.assertEqual(2, consumer.wave_capacity(sample, 20, edge, [])[0])
            sample['sharedVolume'] = True
            self.assertEqual(1, consumer.wave_capacity(sample, 20, edge, [])[0])
            sample['workFreeBytes'] = sample['ftpFreeBytes'] = consumer.RESERVE + 1000 * consumer.LIMIT
            self.assertEqual(2, consumer.wave_capacity(sample, 20, edge, [], pilot=True)[0])
            recent = [{'seconds': 8000, 'packages': 4}]
            self.assertEqual(1, consumer.wave_capacity(sample, 20, edge, recent)[0])

    def test_ambiguous_post_keeps_exact_intent_and_never_reissues_post(self):
        # An asynchronous child does not need claims to be matched to its already persisted submission intent.
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp).resolve()
            args = SimpleNamespace(state=root)
            folder = root / '000001'
            patches = {'write_gate': Mock(), 'minimum_cutoff': Mock(), 'maintain_ftp_dates': Mock(),
                       'worker_capacity': Mock(return_value=SAMPLE),
                       'request_api': Mock(side_effect=TimeoutError), 'now': Mock(return_value=NOW), 'emit': Mock()}
            with patch.multiple(consumer.ops, **patches), patch.object(consumer, 'check_release'), \
                 patch.object(consumer, 'planned_for_entity', return_value=[PLAN]), \
                 patch.object(consumer, 'child_rows', side_effect=[[], [], [CHILD]]), \
                 patch.object(consumer.time, 'time', return_value=NOW.timestamp()):
                result = consumer.start_child(args, PARENT, PACKAGES, 'june', 0, [], folder, threading.Event())
                saved = consumer.ops.read_private(folder / 'intent.json')
                self.assertEqual(result, saved)
                self.assertEqual([NAME], saved['names'])
                self.assertFalse((folder / 'accepted.json').exists())
                with self.assertRaises(consumer.ops.Hold):
                    consumer.accepted_child(PARENT, 'june', saved)
                self.assertEqual(CHILD, consumer.accepted_child(PARENT, 'june', saved))
                patches['request_api'].assert_called_once()

    def test_duplicate_child_or_mismatched_target_never_adopted(self):
        intent = {'afterChildId': 0, 'payload': {'targets': [TARGET], 'deliveryDate': '2026-12-01'}}
        with patch.object(consumer, 'child_rows', return_value=[CHILD, {**CHILD, 'id': 1802}]):
            with self.assertRaisesRegex(ValueError, 'More than one child'):
                consumer.accepted_child(PARENT, 'june', intent)
        with patch.object(consumer, 'child_rows', return_value=[{**CHILD, 'date': '2026-12-02'}]):
            with self.assertRaisesRegex(ValueError, 'exact original intent'):
                consumer.accepted_child(PARENT, 'june', intent)

    def test_proof_rejects_sources_that_differ_from_release(self):
        executed = {'name': NAME, 'seq': 1, 'uri': SOURCE['ossUri'], 'version': SOURCE['etag'],
                    'size': SOURCE['sizeBytes'], 'sha256': 'd' * 64, 'entity': 'june', 'worker': 'group2'}
        with patch.object(consumer, 'terminal_rows', return_value=[{'canonical': NAME}]), \
             patch.object(consumer, 'released_source_rows', return_value=[executed]):
            with self.assertRaisesRegex(ValueError, 'source location, identity or order'):
                consumer.proof_tasks(PARENT, PACKAGES, 'june', {'names': [NAME]}, CHILD)

    def test_accepted_task_must_own_and_clean_the_verified_workspace(self):
        executed = {'name': NAME, 'seq': 1, 'uri': SOURCE['ossUri'], 'version': SOURCE['etag'],
                    'size': SOURCE['sizeBytes'], 'sha256': SOURCE['sha256'], 'entity': 'june', 'worker': 'group2'}
        facts = {'canonical': NAME, 'date': '2026-12-01', 'nodes': {
            'python.repair': {'requestCount': 2}, 'ftp.download-verify': {'workCopyCleaned': False}}}
        with patch.object(consumer, 'terminal_rows', return_value=[facts]), \
             patch.object(consumer, 'released_source_rows', return_value=[executed]), \
             patch.object(consumer.ops, 'terminal_row', return_value={'sha256': '7' * 64}) as terminal:
            with self.assertRaisesRegex(ValueError, 'did not clean'):
                consumer.proof_tasks(PARENT, PACKAGES, 'june', {'names': [NAME]}, CHILD)
            terminal.assert_not_called()
            facts['nodes']['ftp.download-verify']['workCopyCleaned'] = True
            job, tasks = consumer.proof_tasks(PARENT, PACKAGES, 'june', {'names': [NAME]}, CHILD)
            self.assertEqual(1, job['sourceCount'])
            self.assertEqual([[101]], job['actualOriginalTaskIds'])
            self.assertEqual([{'sha256': '7' * 64}], tasks)
