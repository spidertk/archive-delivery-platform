"""Regression tests for production controller restart, shape, and independent evidence gates."""
import importlib.util
from collections import Counter
from datetime import date, datetime, time
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import Mock, patch

SCRIPT = Path(__file__).with_name('production-history-recovery.py')
SPEC = importlib.util.spec_from_file_location('production_history_recovery', SCRIPT)
recovery = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(recovery)
WORKER_SPEC = importlib.util.spec_from_file_location('production_history_worker',
                                                     SCRIPT.with_name('production-history-worker.py'))
history_worker = importlib.util.module_from_spec(WORKER_SPEC)
WORKER_SPEC.loader.exec_module(history_worker)

JOB_ID = 'history-recovery-2badbbd793e5-june-0001'
DELIVERY_DATE = date(2026, 12, 1)
SHA = '1' * 64
SOURCE_SHA = '2' * 64
JOB = {'jobId': JOB_ID, 'phase': 'representative', 'targetHost': 'june', 'targetWorkerGroup': 'group2',
       'packageCount': 2, 'ossUri': 'oss://' + recovery.BUCKET + '/internal/.archive-control/known'}
PARENT = {'id': 1300, 'date': DELIVERY_DATE.isoformat()}
RAW = [{'sha256': ch * 64, 'sizeBytes': 55 * 1024**2} for ch in '123']


def recorded_request(*_args, **_kwargs):
    return {'reservation_created': True, 'already_recorded': False, 'unique_count': 1, 'equivalent_count': 0}


def fake_job(host, job_id, planned_day=1):
    return {**JOB, 'targetHost': host, 'jobId': job_id, 'phase': 'bulk', 'plannedDay': planned_day}


def run_test_hosts(state, jobs, complete, *, automatic=False, **patches):
    """Exercise the real host scheduling and stop handling without touching production systems."""
    args = SimpleNamespace(state=state, one_current_wave=[], automatic_planning=automatic)
    callbacks = {'approval_gate': Mock(return_value=DELIVERY_DATE), 'authoritative_nov30': Mock(),
                 'load_completed': Mock(return_value=({}, set())), 'Oss': Mock(), 'credentials': Mock(),
                 'complete_wave': complete, 'emit': Mock(),
                 'now': Mock(return_value=datetime(2026, 12, 1, 4, tzinfo=recovery.TZ)), **patches}
    with patch.multiple(recovery, **callbacks), patch.object(recovery.signal, 'signal'):
        recovery.run_jobs(args, {'jobs': jobs}, [], Mock(), Mock(), time(2))


def verified_test_wave():
    return {'verifiedSources': [], 'deliveredPackages': 1, 'heldSources': [], 'state': 'verified'}


class RecoveryControlTest(TestCase):
    def test_worker_can_load_exact_receipt_module_under_isolated_python(self):
        # 受限 SSH 启动器使用安全路径，开发环境的 PYTHONPATH 不能成为 Worker 依赖。
        result = subprocess.run([sys.executable, '-I', '-B', str(WORKER_SPEC.origin), '--help'],
                                check=True, capture_output=True, text=True, timeout=5)
        self.assertIn('ftp-directory', result.stdout)

    def test_prepared_cache_uses_actual_database_owner_for_a_routed_wave(self):
        from hashlib import md5
        from uuid import UUID
        uri = f'oss://{recovery.BUCKET}/internal/sample/products/raw.tar.gz'
        version = 'a' * 32
        cache = UUID(bytes=md5((uri + '#' + version).encode()).digest(), version=3)
        job = 'history-recovery-2badbbd793e5-june-3-0044'
        fact = {'uri': uri, 'version': version, 'path': f'/data/work/source-cache/{cache}/raw.tar.gz',
                'sha256': SOURCE_SHA, 'entity': 'june-1', 'worker': 'group3', 'package': 'batch_0000001.tar.gz'}
        with patch.object(history_worker, 'readonly_query', return_value=[fact]) as read:
            self.assertEqual('source', history_worker.prepared_source_facts(1348, 1, job, [SOURCE_SHA])[0]['kind'])
            self.assertIn("'entityCode',b.entity_code", read.call_args.args[1])
            read.return_value = [{**fact, 'worker': 'group4'}]
            with self.assertRaisesRegex(ValueError, 'remote owner differs'):
                history_worker.prepared_source_facts(1348, 1, job, [SOURCE_SHA])

    def test_automatic_dispatch_prefers_earlier_backlog_and_resumes_its_pinned_host(self):
        early = fake_job('june-3', 'early', planned_day=1)
        future = fake_job('june-2', 'future', planned_day=2)
        other = fake_job('june-1', 'other', planned_day=1)
        pending = [early, future, other]
        self.assertEqual(early, recovery.select_wave(pending, 'june-2', set(), {}, True))
        self.assertEqual(other, recovery.select_wave(pending, 'june-1', set(), {}, True))
        self.assertEqual(future, recovery.select_wave(pending, 'june-2', set(), {}, False))
        pinned = {'early': {**early, 'targetHost': 'june-2'}}
        self.assertEqual(early, recovery.select_wave(pending, 'june-2', set(), pinned, True))
        self.assertEqual(other, recovery.select_wave(pending, 'june-3', set(), pinned, True))
        self.assertEqual(future, recovery.select_wave(pending, 'june-2', {'early', 'other'}, pinned, True))

    def test_automatic_dispatch_claims_each_approved_wave_once_across_four_threads(self):
        # 四台同时领取同一积压队列时，按原波 ID 去重。各目标独立完成后续领取。
        jobs = [fake_job('june-3', f'older-wave-{i}', planned_day=2) for i in range(8)]
        first = threading.Barrier(4, timeout=3)
        observed = []
        started = set()
        guard = threading.Lock()

        def complete(_args, _stop, actual, day, *_other, original=None):
            host = actual['targetHost']
            with guard:
                initial = host not in started
                started.add(host)
                observed.append((actual['jobId'], host, day, original))
            if initial:
                first.wait()
            return verified_test_wave()

        with tempfile.TemporaryDirectory() as directory:
            run_test_hosts(Path(directory), jobs, Mock(side_effect=complete), automatic=True,
                           wait_for_host_retry=lambda _args, stop, _delay: not stop.wait(0.01))
        self.assertEqual(Counter(row['jobId'] for row in jobs), Counter(row[0] for row in observed))
        self.assertEqual(set(recovery.GROUPS), {row[1] for row in observed})
        self.assertEqual({DELIVERY_DATE}, {row[2] for row in observed})
        self.assertTrue(all(row[3]['jobId'] == row[0] for row in observed if row[1] != 'june-3'))

    def test_cross_host_assignment_persists_exact_wave_and_rejects_already_accepted_parent(self):
        original = {**fake_job('june-3', 'transfer'), 'manifestSha256': SHA, 'targetWorkerGroup': 'group4'}
        job = {**original, 'targetHost': 'june-2', 'targetWorkerGroup': 'group1'}
        with tempfile.TemporaryDirectory() as directory:
            args = SimpleNamespace(state=Path(directory))
            folder = args.state / 'jobs' / original['jobId']
            folder.mkdir(parents=True)
            with patch.object(recovery, 'parent_by_name', return_value=PARENT):
                with self.assertRaisesRegex(ValueError, 'untouched'):
                    recovery.record_target_assignment(args, threading.Event(), DELIVERY_DATE, folder, original, job)
            self.assertEqual(original, recovery.routed_job(args.state, original))
            with patch.object(recovery, 'parent_by_name', return_value=None), patch.object(recovery, 'emit'):
                recovery.record_target_assignment(args, threading.Event(), DELIVERY_DATE, folder, original, job)
                self.assertEqual(job, recovery.routed_job(args.state, original))
                with self.assertRaisesRegex(ValueError, 'untouched'):
                    recovery.record_target_assignment(args, threading.Event(), DELIVERY_DATE, folder, original, job)

    def test_restore_existing_child_skips_maintenance_and_new_child_cannot_skip_it(self):
        # 每次实际 POST 前清理或守窗。恢复已受理单只承认原有子单，不再次运行维护或 POST。
        job = fake_job('june-1', 'pending')
        child = {'id': 1301, 'version': 760, 'targets': [recovery.request_target(job)],
                 'date': DELIVERY_DATE.isoformat(), 'packages': job['packageCount']}
        with tempfile.TemporaryDirectory() as directory:
            state = Path(directory)
            args, stop = SimpleNamespace(state=state, wait_seconds=90), threading.Event()
            calls = Mock()
            calls.post.return_value = child
            with patch.multiple(recovery, child_by_parent=Mock(side_effect=[None, child]),
                                maintain_ftp_dates=calls.maintenance, capacity_gate=calls.capacity,
                                authoritative_recovery_sha_guard=Mock(), post_once=calls.post,
                                release_remote_preparation=Mock(), wait_for_child=Mock(return_value=child)):
                for _ in range(2):
                    self.assertEqual(child, recovery.ensure_child(args, stop, job, state, PARENT,
                                                                  DELIVERY_DATE, time(2)))
            self.assertEqual(['maintenance', 'capacity', 'post'], [call[0] for call in calls.mock_calls])

    def test_ftp_busy_only_holds_this_target_before_submit(self):
        job = fake_job('june-1', 'pending')
        with tempfile.TemporaryDirectory() as directory:
            args = SimpleNamespace(state=Path(directory))
            with patch.object(recovery, 'worker_command', return_value='{"entity":"june-1","status":"DEFERRED"}'):
                with self.assertRaisesRegex(recovery.Hold, 'account lock'):
                    recovery.maintain_ftp_dates(args, threading.Event(), job, DELIVERY_DATE)

    def test_remote_preparation_cleanup_transport_failure_defers_without_receipt(self):
        """An accepted child's independent verification can proceed with its cache copy intact."""
        job = {**fake_job('june-1', 'remote'), 'sources': RAW}
        with tempfile.TemporaryDirectory() as directory:
            state = Path(directory)
            args = SimpleNamespace(state=state)
            failure = recovery.WorkerCallError('Checked request failed')
            with patch.object(recovery, 'worker_command', side_effect=failure) as recycle:
                recovery.release_remote_preparation(args, threading.Event(), job, state, PARENT)
            self.assertEqual((args, 'june', 'reclaim-prepared', PARENT['id'], job['packageCount']),
                             recycle.call_args.args)
            self.assertFalse((state / 'prepared-source-reclaimed.json').exists())

    def test_only_authorized_target_advances_on_the_named_business_date(self):
        """Advance the approved group's original wave on the requested day and protect the other schedule."""
        future = fake_job('june-1', 'future', planned_day=3)
        with tempfile.TemporaryDirectory() as directory:
            state = Path(directory)
            scope = {'schemaVersion': 1, 'planId': SHA, 'businessDate': DELIVERY_DATE.isoformat(),
                     'targetHosts': ['june-1']}
            recovery.durable_json(state / 'advance-delivery.json', scope)
            self.assertEqual((DELIVERY_DATE, {'june-1'}), recovery.early_delivery_scope(state, {'planId': SHA}))
            with self.assertRaisesRegex(ValueError, 'differs from the approved plan'):
                recovery.early_delivery_scope(state, {'planId': SOURCE_SHA})
            permit = Mock(return_value=(DELIVERY_DATE, {'june-1'}))
            complete = Mock(return_value=verified_test_wave())
            run_test_hosts(state, [future], complete, early_delivery_scope=permit)
            self.assertEqual((future, DELIVERY_DATE), complete.call_args.args[2:4])
            for day, hosts in ((DELIVERY_DATE, {'june'}), (date(2026, 11, 30), {'june-1'})):
                complete.reset_mock()
                with patch.object(recovery, 'wait_for_host_retry',
                                  side_effect=lambda _args, stop, _delay: stop.set() or False):
                    run_test_hosts(state, [future], complete, early_delivery_scope=Mock(return_value=(day, hosts)))
                complete.assert_not_called()

    def test_existing_early_parent_is_resumed_after_business_date_changes(self):
        """An accepted early parent is reconciled on the next day even after the authorization expires."""
        job = fake_job('june-2', 'accepted-early', planned_day=4)
        with tempfile.TemporaryDirectory() as directory:
            state = Path(directory)
            folder = state / 'jobs' / job['jobId']
            folder.mkdir(parents=True)
            recovery.durable_json(folder / 'create-intent.json', {'action': 'create'})
            complete = Mock(return_value=verified_test_wave())
            run_test_hosts(state, [job], complete,
                           now=Mock(return_value=datetime(2026, 12, 2, 8, tzinfo=recovery.TZ)),
                           early_delivery_scope=Mock(return_value=(DELIVERY_DATE, {'june-2'})),
                           parent_by_name=Mock(return_value=PARENT))
            self.assertEqual((job, date(2026, 12, 2)), complete.call_args.args[2:4])

    def test_remote_preparation_rechecks_references_after_hashing(self):
        """The preparer deletes its exact copy only while the remote allocation remains eligible."""
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            path = root / 'work' / 'source-cache' / '11111111-1111-1111-1111-111111111111' / 'raw.tar.gz'
            path.parent.mkdir(parents=True)
            blob = b'raw archive'
            path.write_bytes(blob)
            fact = {'kind': 'source', 'path': '/data/' + str(path.relative_to(root)),
                    'sha256': recovery.sha_bytes(blob), 'size': len(blob), 'eligible': True}
            request = {'jobId': 'history-recovery-2badbbd793e5-june-1-0044', 'sourceShas': [fact['sha256']]}
            with patch.multiple(history_worker, RECLAIMER=SCRIPT.with_name('production-remaining.py').resolve(),
                    workers=Mock(), actual_work_mount=Mock(return_value=root), private_directory=Mock(return_value=root)):
                with patch.object(history_worker, 'prepared_source_facts',
                                  side_effect=[[fact], [{**fact, 'eligible': False}]]):
                    held = history_worker.reclaim_prepared('group2', 1348, 1, request)
                self.assertEqual(0, held['freedBytes'])
                self.assertEqual(blob, path.read_bytes())
                with patch.object(history_worker, 'prepared_source_facts', return_value=[fact]):
                    released = history_worker.reclaim_prepared('group2', 1348, 1, request)
                self.assertEqual(len(blob), released['freedBytes'])
                self.assertFalse(path.exists())
                with self.assertRaisesRegex(ValueError, 'belong to the history preparer'):
                    history_worker.reclaim_prepared('group3', 1348, 1, request)

    def test_verified_preparer_cleanup_runs_above_legacy_watermark(self):
        """Only the history preparer can use immediate cleanup, with the usual independent evidence."""
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            doc = {'verified': {'tasks': [{'targetHost': 'june'}]}}
            with patch.multiple(history_worker, workers=Mock(), actual_work_mount=Mock(return_value=root),
                    free_bytes=Mock(return_value=history_worker.SOURCE_CACHE_LOW_BYTES + 1),
                    delivery_facts=Mock(return_value={}), reclaim_receipts=Mock(return_value=('log', 'business-sftp.json', b'proof')),
                    private_directory=Mock(return_value=root), check_local_receipts=Mock(),
                    cleanup_copies=Mock(return_value=30)):
                self.assertEqual(0, history_worker.reclaim_source('group2', 1349, 1, doc)['freedBytes'])
                self.assertFalse(history_worker.cleanup_copies.called)
                result = history_worker.reclaim_source('group2', 1349, 1, {**doc, 'afterVerification': True})
                self.assertEqual(30, result['freedBytes'])
                self.assertTrue(result['afterVerification'])
                self.assertFalse(result['thresholdApplied'])
                history_worker.cleanup_copies.assert_called_once_with('group2', 1349, {}, root, root, 'source')

    def test_old_zero_source_reclaim_is_retried_once_below_low_watermark(self):
        """A pre-V34 zero receipt cannot permanently skip a cache, and a rechecked zero stays terminal."""
        with tempfile.TemporaryDirectory() as directory:
            state = Path(directory)
            name = 'history-recovery-2badbbd793e5-june-1-0044'
            folder = state / 'jobs' / name
            folder.mkdir(parents=True)
            proof = folder / 'verified.json'
            reclaim = folder / 'source-cache-reclaimed.json'
            recovery.durable_json(folder / 'business-sftp.json', {'port': 2222})
            recovery.durable_json(proof, {'jobId': name, 'deliveryId': 1349, 'tasks': [{}],
                                          'businessSftpReceiptSha256': recovery.sha_file(folder / 'business-sftp.json')})
            digest = recovery.sha_file(proof)
            recovery.durable_json(folder / 'complete.json', {'deliveryId': 1349, 'jobId': name,
                                  'deliveredPackages': 1, 'verifiedReceiptSha256': digest})
            (folder / 'independent.log').write_text('verified')
            old = {'intent': 'SOURCE_CACHE_COPIES_ONLY', 'deliveryId': 1349, 'freedBytes': 0,
                   'verifiedPackages': 1, 'thresholdApplied': True, 'verifiedSha256': digest}
            recovery.durable_json(reclaim, old)
            args = SimpleNamespace(state=state)
            trigger = recovery.SOURCE_CACHE_LOW_WATERMARK
            at_limit = {'workFreeBytes': trigger}
            below_limit = {'workFreeBytes': trigger - 1}
            stopped = threading.Event()
            replies = [recovery.json_bytes({**old, 'thresholdApplied': False}), recovery.json_bytes(old)]
            with patch.object(recovery, 'worker_command', side_effect=replies) as worker:
                recovery.reclaim_preparer_at_low_watermark(args, at_limit, stopped)
                worker.assert_not_called()
                recovery.reclaim_preparer_at_low_watermark(args, below_limit, stopped)
                self.assertEqual(old, recovery.read_private(reclaim))
                recovery.reclaim_preparer_at_low_watermark(args, below_limit, stopped)
                recovery.reclaim_preparer_at_low_watermark(args, below_limit, stopped)
                self.assertEqual(worker.call_count, 2)
                self.assertEqual(worker.call_args.args, (args, 'june', 'reclaim-source', 1349, 1))
            self.assertEqual(old, recovery.read_private(folder / 'source-cache-reclaimed.before-v34.json'))
            self.assertEqual(recovery.SOURCE_CACHE_LOCATOR_FIELD,
                             recovery.read_private(reclaim)['sourceLocatorField'])

    def test_worker_retries_exact_checks_and_keeps_unverified_waves_stopped(self):
        """Retry an identical preflight or reclaim request; keep final independent checks fail-closed."""
        args = SimpleNamespace(worker_program='worker.py')
        for action, parameters in (('sample', ('2026-12-01',)), ('reclaim-source', (1361, 32))):
            with self.subTest(action=action), patch.object(recovery, 'run_command',
                    side_effect=[RuntimeError('transport interrupted'), '{}']) as command, \
                    patch.object(recovery.time, 'sleep') as delay:
                self.assertEqual('{}', recovery.worker_command(args, 'june-2', action, *parameters))
                self.assertEqual(command.call_args_list[0], command.call_args_list[1])
                delay.assert_called_once_with(2)
        with patch.object(recovery, 'run_command', side_effect=RuntimeError('failed')) as command, \
                patch.object(recovery.time, 'sleep'):
            with self.assertRaisesRegex(RuntimeError, 'june-2/verify failed after 2'):
                recovery.worker_command(args, 'june-2', 'verify', 1361, 32)
            self.assertEqual(command.call_args_list[0], command.call_args_list[1])
            self.assertEqual(2, command.call_count)

    def test_download_window_retry_requires_same_verified_reason_for_every_remaining_task(self):
        """Only documented FTP protection waits can park a host past its ordinary timeout."""
        stamp = datetime(2026, 12, 1, 4, tzinfo=recovery.TZ)
        edge = datetime(2026, 12, 1, 10, tzinfo=recovery.TZ)
        passed = {'execution': 'SUCCEEDED'}
        protected = {'execution': 'WAITING', 'nodeType': 'ftp.download-verify', 'nodeStatus': 'WAITING',
                     'reason': 'DOWNLOAD_WINDOW_WAIT', 'retryEpoch': edge.timestamp() + 1}
        with patch.object(recovery, 'pg', return_value=[passed, protected]) as pg:
            due = recovery.protected_child_retry(1451, 2, stamp)
            self.assertEqual(edge.timestamp() + 4, due.timestamp())
            self.assertIn('t.current_node_id', pg.call_args.args[0])
            self.assertIsNone(recovery.protected_child_retry(1451, 32, stamp))
            self.assertIsNone(recovery.protected_child_retry(1451, 2, edge))
            self.assertIsNone(recovery.protected_child_retry(1451, 2, stamp.replace(hour=1, minute=59)))
        # Keep both direct and capped retries protected during a mixed wave, waking at the earliest worker recheck.
        intermediate = stamp.timestamp() + 18_000
        with patch.object(recovery, 'pg', return_value=[passed, protected, {**protected, 'retryEpoch': intermediate}]):
            self.assertEqual(intermediate + 3, recovery.protected_child_retry(1451, 3, stamp).timestamp())
        with patch.object(recovery, 'pg', return_value=[passed, protected]):
            self.assertEqual(edge.timestamp() + 4,
                             recovery.protected_child_retry(1451, 2, edge.replace(hour=9, minute=59)).timestamp())
        for change in ({'reason': 'CAPACITY_WAIT'}, {'execution': 'READY'}, {'retryEpoch': edge.timestamp() + 3600}):
            with patch.object(recovery, 'pg', return_value=[passed, protected, {**protected, **change}]):
                self.assertIsNone(recovery.protected_child_retry(1451, 3, stamp))

    def test_existing_child_parks_until_window_end_or_preserves_real_failure(self):
        """The normal child waiter delegates an admitted FTP protection hold to the per-host runner."""
        end = datetime(2026, 12, 1, 10, 0, 3, tzinfo=recovery.TZ)
        with patch.object(recovery, 'child_by_parent', return_value={'id': 1451, 'status': 'PROCESSING'}), \
                patch.object(recovery, 'protected_child_retry', return_value=end) as wait:
            with self.assertRaises(recovery.Hold) as hold:
                recovery.wait_for_child(1450, 1451, 32, 2700)
            self.assertEqual(end, hold.exception.retry_at)
            self.assertEqual((1451, 32), wait.call_args.args[:2])
        with patch.object(recovery, 'child_by_parent', return_value={'id': 1451, 'status': 'BLOCKED'}), \
                patch.object(recovery, 'protected_child_retry') as wait:
            with self.assertRaisesRegex(ValueError, 'Child entered BLOCKED'):
                recovery.wait_for_child(1450, 1451, 32, 2700)
            wait.assert_not_called()

    def test_held_host_resumes_same_job_while_other_host_is_active(self):
        """The second target need not finish its jobs before the first target rechecks a recoverable hold."""
        other_active = threading.Event()
        first_resumed = threading.Event()
        attempts = []

        def complete(_args, _stop, job, day, *_):
            self.assertEqual(day, DELIVERY_DATE)
            if job['targetHost'] == 'june-1':
                other_active.set()
                self.assertTrue(first_resumed.wait(timeout=3))
            else:
                attempts.append(job['jobId'])
                if len(attempts) == 1:
                    raise recovery.Hold('Temporary worker pressure')
                first_resumed.set()
            return verified_test_wave()

        def wait(_args, _stop, delay):
            self.assertGreaterEqual(delay, 30)
            self.assertTrue(other_active.wait(timeout=3))
            return True

        with tempfile.TemporaryDirectory() as folder:
            run_test_hosts(Path(folder), [fake_job('june', 'first'), fake_job('june-1', 'other')],
                           complete, wait_for_host_retry=wait)
        self.assertEqual(attempts, ['first', 'first'])

    def test_host_retries_never_start_new_work_after_drain_or_signal(self):
        """The real interruptible wait checks local drain promptly and reacts immediately to an Event."""
        for mechanism in ('DRAIN', 'signal'):
            with self.subTest(mechanism=mechanism), tempfile.TemporaryDirectory() as folder:
                state = Path(folder)
                seen = []
                real_wait = recovery.wait_for_host_retry

                def complete(_args, _stop, job, _day, *_):
                    seen.append(job['jobId'])
                    raise recovery.Hold('Awaiting work capacity')

                def pause(args, stop, delay):
                    def interrupt(interval):
                        self.assertLessEqual(interval, recovery.DRAIN_POLL_SECONDS)
                        if mechanism == 'DRAIN':
                            (state / 'DRAIN').touch()
                        else:
                            stop.set()
                    with patch.object(stop, 'wait', side_effect=interrupt):
                        return real_wait(args, stop, delay)

                run_test_hosts(state, [fake_job('june', 'first'), fake_job('june', 'next')],
                               complete, wait_for_host_retry=pause)
                self.assertEqual(seen, ['first'])

    def test_safety_error_stops_instead_of_retrying(self):
        """Only Hold is retryable, while integrity and eligibility errors leave persistent attention."""
        with tempfile.TemporaryDirectory() as folder:
            state = Path(folder)
            complete = Mock(side_effect=ValueError('Production wave differs from pinned identities'))
            wait = Mock()
            with self.assertRaisesRegex(ValueError, 'pinned identities'):
                run_test_hosts(state, [fake_job('june', 'first'), fake_job('june', 'next')],
                               complete, wait_for_host_retry=wait)
            self.assertEqual(recovery.read_private(state / 'requires-attention.json')['errorType'], 'ValueError')
            complete.assert_called_once()
            wait.assert_not_called()

    def test_future_planned_day_waits_to_cutoff_without_attempting_new_work(self):
        """Future-date work waits locally and the actual Beijing business date is recalculated on wakeup."""
        before_open = datetime(2026, 12, 2, 1, 50, tzinfo=recovery.TZ)
        business_day_opens = datetime(2026, 12, 2, 2, tzinfo=recovery.TZ)
        wall_clock = [before_open]
        submitted_days = []

        def wait(_args, _stop, delay):
            self.assertEqual(submitted_days, [])
            self.assertEqual(delay, 600)
            wall_clock[0] = business_day_opens
            return True

        def complete(_args, _stop, _job, day, *_):
            submitted_days.append(day)
            return verified_test_wave()

        with tempfile.TemporaryDirectory() as folder:
            run_test_hosts(Path(folder), [fake_job('june', 'next-day', 2)], complete,
                           wait_for_host_retry=wait, now=lambda: wall_clock[0])
        self.assertEqual(submitted_days, [date(2026, 12, 2)])

    def test_raw_prefetch_is_bounded_and_ledger_follows_plan_order(self):
        """Read two allowed originals concurrently and commit the earlier plan entry first."""
        later_ready = threading.Event()
        completed_reads = []
        classified = []
        main_thread = threading.get_ident()

        def read(_oss, item, _scratch):
            sha = item['sha256']
            if sha == SHA:
                self.assertTrue(later_ready.wait(timeout=2))
            if sha == RAW[2]['sha256']:
                self.assertEqual(classified[0], SHA)
            completed_reads.append(sha)
            if sha == SOURCE_SHA:
                later_ready.set()
            return [sha]

        def classify(sha, records, **kwargs):
            self.assertEqual(threading.get_ident(), main_thread)
            self.assertEqual(records, [sha])
            self.assertTrue(kwargs['reserve_unique'])
            classified.append(sha)
            return recorded_request()

        ledger = Mock()
        ledger.get.return_value = None
        ledger.classify.side_effect = classify
        stats = Counter()
        with patch.object(recovery, 'read_admission_source', side_effect=read):
            report = recovery.admit_sources(RAW, ledger, object(), Path('.'), set(), 2, stats)
        self.assertEqual(completed_reads, [SOURCE_SHA, SHA, RAW[2]['sha256']])
        self.assertEqual(classified, [row['sha256'] for row in RAW])
        self.assertEqual([next(iter(row)) for row in report.values()], classified)
        self.assertEqual(stats['freshValidatedSources'], 3)

    def test_failed_ordered_read_stops_future_reservations(self):
        """A later successful GET cannot reserve requests after an earlier source validation failure."""
        later_ready = threading.Event()

        def read(_oss, item, _scratch):
            sha = item['sha256']
            if sha == SHA:
                self.assertTrue(later_ready.wait(timeout=2))
                raise ValueError('Exact source SHA differs')
            self.assertEqual(sha, SOURCE_SHA)
            later_ready.set()
            return [sha]

        ledger = Mock()
        ledger.get.return_value = None
        stats = Counter()
        with patch.object(recovery, 'read_admission_source', side_effect=read) as checked:
            with self.assertRaisesRegex(ValueError, 'Exact source SHA differs'):
                recovery.admit_sources(RAW, ledger, object(), Path('.'), set(), 2, stats)
        self.assertEqual(checked.call_count, 2)
        self.assertEqual(stats['scheduledReads'], 2)
        ledger.classify.assert_not_called()

    def test_ledger_reuse_issues_no_get_and_parallelism_one_preserves_baseline(self):
        """An already admitted source is reused and the one-lane profile has no read-ahead."""
        ledger = Mock()
        ledger.get.side_effect = {SHA: {'request_count': 14}}.get
        ledger.classify.side_effect = recorded_request
        stats = Counter()

        def read(_oss, item, _scratch):
            self.assertNotEqual(item['sha256'], SHA)
            if item['sha256'] == RAW[2]['sha256']:
                self.assertEqual(ledger.classify.call_count, 1)
            return [item['sha256']]

        with patch.object(recovery, 'read_admission_source', side_effect=read) as checked:
            report = recovery.admit_sources(RAW, ledger, object(), Path('.'), set(), 1, stats)
        self.assertEqual(checked.call_count, 2)
        self.assertEqual(stats['reusedLedgerSources'], 1)
        self.assertEqual(report['1'][SHA], {'disposition': 'reserved', 'requests': 14})

    def test_post_gate_follows_actual_beijing_business_date(self):
        """A scheduled future date cannot publish a manifest, parent, or new child before 02:00."""
        cutoff = time(2)
        before = datetime(2026, 12, 1, 1, 44, 59, tzinfo=recovery.TZ)
        with patch.object(recovery, 'now', return_value=before):
            self.assertEqual(recovery.business_day(before, cutoff), date(2026, 11, 30))
            recovery.minimum_cutoff(date(2026, 11, 30), cutoff)
            with self.assertRaisesRegex(recovery.Hold, 'outside the current Beijing business day'):
                recovery.minimum_cutoff(DELIVERY_DATE, cutoff)
        boundary = datetime(2026, 12, 1, 2, 0, 0, tzinfo=recovery.TZ)
        with patch.object(recovery, 'now', return_value=boundary):
            self.assertEqual(recovery.business_day(boundary, cutoff), DELIVERY_DATE)
            recovery.minimum_cutoff(DELIVERY_DATE, cutoff)
            with self.assertRaises(recovery.Hold):
                recovery.minimum_cutoff(date(2026, 11, 30), cutoff)

    def test_current_wave_retries_only_the_reviewed_next_jobs(self):
        """Explicit jobs make a retried manual run reconcile rather than consume a second wave."""
        first = {**JOB, 'phase': 'bulk', 'plannedDay': 1, 'jobId': 'first'}
        later = {**first, 'jobId': 'later'}
        other = {**first, 'targetHost': 'june-1', 'jobId': 'other'}
        plan = {'jobs': [JOB, first, later, other]}
        self.assertEqual(recovery.current_wave_jobs(plan, {}, ['first', 'other']), [first, other])
        self.assertEqual(recovery.current_wave_jobs(plan, {'first': {}}, ['first', 'other']), [first, other])
        with self.assertRaisesRegex(ValueError, 'next pending job'):
            recovery.current_wave_jobs(plan, {}, ['later'])
        with self.assertRaisesRegex(ValueError, 'one job per delivery host'):
            recovery.current_wave_jobs(plan, {}, ['first', 'later'])

    def test_capacity_preflight_emits_the_verified_sample_date(self):
        """A passing real worker sample already contains the business date used for its capacity check."""
        sample = {'deliveryDate': DELIVERY_DATE.isoformat(), 'workerImages': [recovery.EXPECTED_WORKER_IMAGE],
                  'workers': 8, 'memoryAvailableBytes': recovery.MIN_MEMORY_BYTES, 'cpuBusyPct': 1,
                  'diskBusyPct': 1, 'ftpUsedPackages': 2, 'sharedVolume': True,
                  'workFreeBytes': recovery.MIN_FREE_BYTES * 2, 'ftpFreeBytes': recovery.MIN_FREE_BYTES * 2}
        with patch.multiple(recovery, write_gate=lambda *_: None, minimum_cutoff=lambda *_: None,
                            health=lambda: None, approval_settings=lambda: None,
                            worker_capacity=lambda *_: sample), patch.object(recovery, 'emit') as emit:
            recovery.capacity_gate(None, {**JOB, 'sourceBytes': 100}, DELIVERY_DATE, None, threading.Event())
            self.assertEqual(emit.call_args.kwargs['deliveryDate'], DELIVERY_DATE.isoformat())

    def test_lost_post_reply_never_retries_if_pg_has_no_authoritative_record(self):
        """A non-idempotent submit always keeps its fsynced intent, even on missing transport response."""
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder)
            args = SimpleNamespace(state=path)
            stop = threading.Event()
            with patch.object(recovery, 'request_api', side_effect=TimeoutError) as submit:
                with self.assertRaisesRegex(ValueError, 'acknowledgment is ambiguous'):
                    recovery.post_once(args, stop, path, 'submit', {'targetCount': 2}, lambda: None, '/deliveries')
                with self.assertRaisesRegex(ValueError, 'no authoritative committed fact'):
                    recovery.post_once(args, stop, path, 'submit', {'targetCount': 2}, lambda: None, '/deliveries')
                self.assertEqual(submit.call_count, 1)
                self.assertEqual(recovery.read_private(path/'submit-intent.json')['action'], 'submit')

    def test_recover_accepted_child_before_any_new_post(self):
        """An accepted prior representative child is reconciled even if it has not yet claimed its tasks."""
        child = {'id': 1320, 'version': 760, 'status': 'SUBMITTED', 'date': DELIVERY_DATE.isoformat(),
                 'packages': 0, 'targets': [recovery.request_target(JOB)]}
        final = {**child, 'status': 'DELIVERED', 'packages': 2}
        with patch.object(recovery, 'child_by_parent', side_effect=[child, final]), \
                patch.object(recovery, 'request_api') as submit:
            result = recovery.ensure_child(SimpleNamespace(wait_seconds=2), threading.Event(), JOB, Path('.'),
                                           PARENT, DELIVERY_DATE, None)
            self.assertEqual(result, final)
            submit.assert_not_called()

    def test_do_not_build_missing_representative_parent(self):
        """The coordinator owns no representative write if the fixed reviewed parent is absent."""
        with patch.object(recovery, 'parent_by_name', return_value=None), \
                patch.object(recovery, 'request_api') as submit:
            with self.assertRaisesRegex(ValueError, 'Externally owned representative parent'):
                recovery.ensure_parent(None, threading.Event(), JOB, None, DELIVERY_DATE, None, None)
            submit.assert_not_called()

    def test_mixed_conflict_holds_whole_source_and_preserves_owned_clean_inputs(self):
        """A duplicate request can block one raw archive without removing or splitting another one."""
        source_common = {'sizeBytes': 20 * 1024**2, 'etag': '3' * 32}
        kept = {**source_common, 'sha256': SHA, 'objectKey': 'internal/in/products/a.tar.gz'}
        held = {**source_common, 'sha256': SOURCE_SHA, 'objectKey': 'internal/in/products/b.tar.gz'}
        job = {**JOB, 'phase': 'bulk', 'manifestFilename': JOB_ID+'.archive-sources.json',
               'packageOriginalTaskIds': [[102, 103]]}
        admission = {'admission': {'1': {SHA: {'disposition': 'reserved', 'requests': 98},
                                         SOURCE_SHA: {'disposition': 'held'}}}}
        prepared = recovery.admitted_job(job, b'unused', [kept, held], admission)
        self.assertEqual(prepared['sources'], [kept])
        self.assertEqual(prepared['heldSources'], [SOURCE_SHA])
        self.assertEqual(prepared['heldOriginalTaskIds'], [102, 103])
        self.assertEqual(prepared['packageRequestCounts'], [98])

    def test_independent_verifier_requires_exact_five_checks_and_content_result(self):
        """One real result per task and exact completion count are prerequisites to accepting the Worker log."""
        job = {**JOB, 'phase': 'bulk', 'sourceCount': 1}
        child = {'id': 1320}
        tasks = [{'taskId': 120, 'targetHost': 'june', 'requestCount': 10, 'sourceCount': 1,
                  'sizeBytes': 256, 'sha256': SHA}]
        narrow = f'REAL VERIFIED deliveryId=1320 taskId=120 sources=1 size=256 sha256={SHA}\n'
        complete = (narrow + f'REAL CONTENT VERIFIED taskId=120 entityCode=june requests=10 sha256={SHA} bodySha256={SOURCE_SHA}\n'
                    f'REAL E2E PASSED deliveryId=1320 tasks=1 sources=1 maxPackageBytes={recovery.LIMIT}\n')
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder)
            with patch.object(recovery, 'worker_command', return_value=narrow):
                with self.assertRaisesRegex(ValueError, 'five-item receipt'):
                    recovery.strict_readback(None, job, child, tasks, path)
            self.assertFalse((path/'independent.log').exists())
            with patch.object(recovery, 'worker_command', return_value=complete):
                self.assertEqual(recovery.strict_readback(None, job, child, tasks, path),
                                 recovery.sha_bytes(complete.encode()))

    def test_port_21_cannot_substitute_business_sftp_port_2222(self):
        """Retained historical proofs must still bind the original business-account readback."""
        name = 'batch_0000100.tar.gz'
        task = {'filename': name, 'sizeBytes': 443, 'sha256': SHA}
        job = {**JOB, 'phase': 'bulk'}
        child = {'id': 1320, 'date': DELIVERY_DATE.isoformat()}
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder)
            fake = {'port': 21, 'account': 'maas_reader', 'files': [task]}
            recovery.durable_json(path/'business-sftp.json', fake)
            with self.assertRaisesRegex(ValueError, 'Business port 2222'):
                recovery.business_sftp(None, job, child, [task], path)
            business = {**fake, 'port': 2222}
            recovery.durable_json(path/'business-sftp.json', business)
            self.assertEqual(recovery.business_sftp(None, job, child, [task], path),
                             recovery.sha_bytes(recovery.json_bytes(business)))

    def test_local_ftp_files_reject_same_size_content_drift_half_packages_and_symlinks(self):
        # 使用真实临时目录验证失败条件，无额外下载副本，也不影响不属于本波的路径。
        blob = b'correct archive bytes'
        name = 'batch_0000100.tar.gz'
        expected = {name: {'sizeBytes': len(blob), 'sha256': recovery.sha_bytes(blob)}}
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder).resolve()
            file = root/name
            file.write_bytes(blob)
            (root/'batch_0000101.tar.gz.partial').touch()
            history_worker.verify_local_files(root, expected)
            pending = root/f'.{name}.partial'
            pending.touch()
            with self.assertRaisesRegex(ValueError, 'temporary'):
                history_worker.verify_local_files(root, expected)
            pending.unlink()
            file.write_bytes(b'x' * len(blob))
            with self.assertRaisesRegex(ValueError, 'digest differs'):
                history_worker.verify_local_files(root, expected)
            other = root/'outside'
            file.rename(other)
            file.symlink_to(other)
            with self.assertRaises(OSError):
                history_worker.verify_local_files(root, expected)

    def test_bulk_receipt_uses_actual_local_directory_and_reuses_durable_proof(self):
        task = {'filename': 'batch_0000100.tar.gz', 'sizeBytes': 443, 'sha256': SHA}
        job = {**JOB, 'phase': 'bulk', 'manifestSha256': SHA, 'activeManifestSha256': SHA,
               'heldSources': [], 'coveredSources': [], 'heldOriginalTaskIds': []}
        child = {'id': 1320, 'date': DELIVERY_DATE.isoformat()}
        expected = recovery.directory_receipt(child['id'], 'june', child['date'], [task])
        with tempfile.TemporaryDirectory() as folder, patch.multiple(recovery,
                package_terminals=Mock(return_value=[task]), strict_readback=Mock(return_value=SHA),
                worker_command=Mock(return_value=recovery.json_bytes(expected)), emit=Mock()):
            path = Path(folder)
            proof = recovery.receipts(None, job, PARENT, child, path)
            self.assertEqual((None, 'june', 'ftp-directory', child['date'], 1), recovery.worker_command.call_args.args)
            self.assertEqual(expected, recovery.read_private(path/'ftp-directory.json'))
            self.assertEqual(proof, recovery.receipts(None, job, PARENT, child, path))
            self.assertEqual(1, recovery.worker_command.call_count)
            self.assertFalse((path/'business-sftp.json').exists())
            self.assertEqual(proof['ftpDirectoryReceiptSha256'], recovery.sha_file(path/'ftp-directory.json'))

    def test_capacity_checks_independent_preparation_host(self):
        """A large june-3 delivery cannot hide a tight or busy archive-batch preparation volume on june."""
        sample = {'workFreeBytes': recovery.MIN_FREE_BYTES, 'memoryAvailableBytes': recovery.MIN_MEMORY_BYTES,
                  'workerImages': [recovery.EXPECTED_WORKER_IMAGE], 'workers': 8, 'cpuBusyPct': 5.0, 'diskBusyPct': 8.0}
        with patch.object(recovery, 'worker_capacity', return_value=sample) as disk, \
                patch.object(recovery, 'reclaim_preparer_at_low_watermark') as reclaim:
            with self.assertRaisesRegex(recovery.Hold, 'preparation host'):
                recovery.preparer_capacity(None, {'targetHost': 'june-3', 'sourceBytes': recovery.LIMIT},
                                           DELIVERY_DATE, threading.Event())
            self.assertTrue(all(call.args[1] == 'june' for call in disk.call_args_list))
            reclaim.assert_called_once()

    def test_cleanup_before_low_watermark_is_never_called(self):
        """The separate preparation-source policy cannot mutate a healthy working volume."""
        with patch.object(recovery, 'worker_command') as cleanup:
            recovery.reclaim_preparer_at_low_watermark(None, {'workFreeBytes': recovery.SOURCE_CACHE_LOW_WATERMARK+1},
                                                       threading.Event())
            cleanup.assert_not_called()
