"""Tests for truthful original-order recovery stages and immutable completion evidence."""
import importlib.util
from datetime import date, datetime
from pathlib import Path
import tempfile
from unittest import TestCase

SCRIPT = Path(__file__).with_name('production-history-progress.py')
SPEC = importlib.util.spec_from_file_location('history_progress', SCRIPT)
progress = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(progress)

SHA = '0' * 64
OTHER = '1' * 64
RESULT = '2' * 64
JOB = {'jobId': 'history-recovery-2badbbd793e5-june-0005', 'manifestSha256': '3' * 64}
OUTPUT = {'taskId': 12, 'targetHost': 'june', 'deliveryDate': '2026-12-01',
          'filename': 'batch_0000003.tar.gz', 'sizeBytes': 12, 'sha256': RESULT,
          'ossUri': 'oss://sg-storage-20261013-6vmlk-01/root/example.tar.gz'}
FACT = {'parentId': 5, 'parentReady': True, 'parentStatus': 'DELIVERED',
        'children': [{'deliveryId': 6, 'status': 'DELIVERED', 'version': 760,
                      'tasks': [{**OUTPUT, 'state': 'SUCCEEDED'}]}],
        'sources': [{'sha256': SHA, 'claimedBy': 6, 'taskId': 12,
                     'taskState': 'SUCCEEDED', 'batchStatus': 'DELIVERED'}]}


class OriginalProgressTest(TestCase):
    def test_machine_counts_follow_accepted_task_business_dates_and_unique_output(self):
        # 已提前跨日的成品、当日加单、仅受理的子单及无成品回执使用同一业务口径。
        waves = {'early': (1, 2), 'due': (1, 32), 'advance': (2, 32),
                 'held': (1, 8), 'future': (3, 4), 'prepared': (2, 6)}
        jobs = {name: {'targetHost': 'june', 'plannedDay': day, 'packageCount': count}
                for name, (day, count) in waves.items()}
        facts = {'early': {'children': [{'tasks': [{**OUTPUT, 'deliveryDate': '2026-11-30'}]}]},
                 'advance': {'children': [{'tasks': [OUTPUT, {**OUTPUT, 'taskId': 13},
                                                     {**OUTPUT, 'taskId': 14, 'deliveryDate': '2026-12-02'}]}]},
                 'prepared': {'children': [], 'parentDate': '2026-12-01'}}
        observed = datetime(2026, 12, 1, 12, tzinfo=progress.TZ)
        report = progress.machine_delivery(jobs, facts, {SHA: OUTPUT, OTHER: OUTPUT}, {'held'}, observed.date(), observed)
        self.assertEqual({'plannedTotal': 84, 'plannedToday': 40, 'verifiedToday': 1}, report['hosts']['june'])
        self.assertEqual('2026-12-02T02:00:00+08:00', report['dayEndsAt'])

    def test_machine_planning_carries_due_waves_at_the_two_am_boundary(self):
        # 午夜仍属前一业务日。日切后接续到期波，同时受单机业务配额约束。
        jobs = {str(i): {'targetHost': 'june', 'plannedDay': 1 + i // 100, 'packageCount': 32}
                for i in range(200)}
        for hour, minute, day, planned in ((1, 59, '2026-12-01', 3200), (2, 0, '2026-12-02', 6000)):
            stamp = datetime(2026, 12, 2, hour, minute, tzinfo=progress.TZ)
            report = progress.machine_delivery(jobs, {}, {}, set(), date(2026, 12, 1), stamp)
            self.assertEqual((day, planned), (report['businessDate'], report['hosts']['june']['plannedToday']))

    def test_partially_covered_original_has_no_full_completion(self):
        original = {'raw': [{'sha256': SHA}, {'sha256': OTHER}]}
        actual = {SHA: ('verified', 'CURRENT_EXTERNAL_VERIFIED', 6)}
        status, sources, states, _, ids = progress.task_progress({}, original, actual)
        self.assertEqual((status, sources, states['verified'], ids), ('pending', {SHA, OTHER}, 1, [6]))

    def test_success_without_two_proofs_remains_awaiting_verification(self):
        self.assertEqual(progress.submission_sources(FACT, {}), {SHA: 'PACKAGE_EXTERNALLY_UNVERIFIED'})
        with tempfile.TemporaryDirectory() as temp:
            self.assertEqual(progress.corroborate_receipt(JOB, Path(temp), FACT), ({}, set(), None))

    def test_only_accepted_parent_can_move_a_reserved_source_to_preparing(self):
        admitted = {SHA: {'disposition': 'reserved'}, OTHER: {'disposition': 'held'}}
        self.assertEqual(progress.submission_sources(None, admitted), {})
        accepted = {'parentId': 5, 'parentStatus': 'SUBMITTED', 'parentReady': False, 'children': [], 'sources': []}
        self.assertEqual(progress.submission_sources(accepted, admitted), {SHA: 'BATCH_PARENT_PREPARING'})

    def test_real_proof_requires_same_pg_task_source_and_oss_location(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp)
            (path/'independent.log').write_bytes(b'independent source,target,ftp,size,partial evidence')
            (path/'business-sftp.json').write_bytes(b'business readback evidence')
            verified = {'jobId': JOB['jobId'], 'originalManifestSha256': JOB['manifestSha256'], 'deliveryId': 6,
                        'independentLogSha256': progress.sha_file(path/'independent.log'),
                        'businessSftpReceiptSha256': progress.sha_file(path/'business-sftp.json'),
                        'tasks': [{**OUTPUT, 'batchDeliveryId': 5, 'deliveryId': 6, 'sourceShas': [SHA]}]}
            (path/'verified.json').write_bytes(progress.json_bytes(verified))
            artifacts, _, delivery = progress.corroborate_receipt(JOB, path, FACT)
            self.assertEqual((artifacts[SHA]['ossUri'], delivery), (OUTPUT['ossUri'], 6))
            wrong = {**FACT, 'sources': [{**FACT['sources'][0], 'taskId': 99}]}
            with self.assertRaisesRegex(ValueError, 'PG raw source coverage'):
                progress.corroborate_receipt(JOB, path, wrong)

    def test_manual_locator_is_not_a_delivery_receipt(self):
        with tempfile.TemporaryDirectory() as temp:
            p = Path(temp)/'manual.jsonl'
            p.write_bytes(progress.json_bytes({'originalDeliveryId': 42, 'oss_uri': OUTPUT['ossUri']}))
            self.assertEqual(progress.manual_entries(p, {42: {}})[42],
                             [{'oss_uri': OUTPUT['ossUri'], 'scope': '人工关联，待核验'}])
            p.write_bytes(progress.json_bytes({'originalDeliveryId': 42, 'oss_uri': OUTPUT['ossUri']+'?token=secret'}))
            with self.assertRaisesRegex(ValueError, 'Invalid manual OSS'):
                progress.manual_entries(p, {42: {}})
