"""全量续跑的破坏性边界只在临时目录和固定事实替身中验证，不连接 OSS/FTP/PG。"""
import datetime
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import types
import unittest
from unittest.mock import patch

SPEC = importlib.util.spec_from_file_location('production_remaining', Path(__file__).with_name('production-remaining.py'))
runner = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(runner)


class ProductionRemainingTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary.name)
        self.volume = self.root / 'volume'
        self.volume.mkdir()
        self.evidence = self.root / 'evidence'
        self.evidence.mkdir()
        self.locator = '/data/work/source-cache/00000000-0000-0000-0000-000000000001/source.tar.gz'
        self.path = self.volume / self.locator.removeprefix('/data/')
        self.path.parent.mkdir(parents=True)
        self.path.write_bytes(b'original source bytes')
        self.fact = {'kind': 'source', 'path': self.locator, 'size': self.path.stat().st_size,
                     'sha256': hashlib.sha256(self.path.read_bytes()).hexdigest()}

    def tearDown(self):
        self.temporary.cleanup()

    def receipt(self):
        log = self.evidence / 'external-6.log'
        log.write_text('REAL E2E PASSED deliveryId=6 tasks=2 sources=3\n')
        runner.save(self.evidence / 'verified-6.json', {'deliveryId': 6, 'expected': 2, 'logSha256': runner.digest(log)})

    def test_cleanup_removes_only_listed_verified_local_files(self):
        final = self.volume / 'final-ftp.tar.gz'
        final.write_bytes(b'preserve business artifact')
        self.receipt()
        facts = {'status': 'DELIVERED', 'unfinished': 0, 'taskCount': 2, 'files': [self.fact]}
        with patch.object(runner, 'query', return_value=facts):
            runner.cleanup(6, 5, self.evidence, self.volume)
        self.assertFalse(self.path.exists())
        self.assertTrue(final.exists())
        receipts = list(self.evidence.glob('local-copies-6-*.json'))
        self.assertEqual([self.fact], json.loads(receipts[0].read_text())['files'])

    def test_ftp_only_cleanup_keeps_source_cache_and_records_exact_scope(self):
        # 空间充足时回收已核验的 FTP 回验副本，源缓存即使有扩展回收授权也不入本次白名单。
        self.receipt()
        locator = '/data/ftp-verify/6/2026-11-29/entity-1/batch_0000001.tar.gz'
        ftp = runner.local_file(self.volume, locator, 'ftp', 6)
        ftp.parent.mkdir(parents=True)
        ftp.write_bytes(b'verified ftp bytes')
        fact = {'kind': 'ftp', 'path': locator, 'size': ftp.stat().st_size, 'sha256': runner.digest(ftp)}
        facts = {'status': 'DELIVERED', 'unfinished': 0, 'taskCount': 2, 'files': [fact]}
        with patch.dict(os.environ, {'PROD_EVICT_VERIFIED_SOURCE_CACHE': 'true'}), \
             patch.object(runner, 'query', return_value=facts) as query:
            runner.cleanup(6, 5, self.evidence, self.volume, include_sources=False)
        self.assertTrue(self.path.exists())
        self.assertFalse(ftp.exists())
        self.assertTrue(all('AND FALSE' in call.args[0] for call in query.call_args_list))
        audit = json.loads(next(self.evidence.glob('local-copies-6-*.json')).read_text())
        self.assertFalse(audit['evictVerifiedSourceCache'])
        self.assertFalse(audit['includedSourceCache'])
        self.assertEqual([locator], audit['removed'])

    def test_failed_or_running_submission_cannot_remove_cache(self):
        for status, unfinished in [('BLOCKED', 0), ('DELIVERED', 1)]:
            facts = {'status': status, 'unfinished': unfinished, 'files': [self.fact]}
            with patch.object(runner, 'query', return_value=facts), self.assertRaises(RuntimeError):
                runner.cleanup(6, 5, self.evidence, self.volume)
            self.assertTrue(self.path.exists())

    def test_source_newly_referenced_by_active_task_is_preserved(self):
        # 文件核对期间出现新引用时，二次事实查询必须将其移出白名单，不能按旧快照删除。
        self.receipt()
        before = {'status': 'DELIVERED', 'unfinished': 0, 'taskCount': 2, 'files': [self.fact]}
        after = dict(before, files=[])
        with patch.object(runner, 'query', side_effect=[before, after]):
            runner.cleanup(6, 5, self.evidence, self.volume)
        self.assertTrue(self.path.exists())
        audit = json.loads(next(self.evidence.glob('local-copies-6-*.json')).read_text())
        self.assertEqual([], audit['removed'])
        self.assertEqual([self.locator], audit['skipped'])

    def test_explicit_eviction_permission_is_recorded_with_exact_file_audit(self):
        self.receipt()
        facts = {'status': 'DELIVERED', 'unfinished': 0, 'taskCount': 2, 'files': [self.fact]}
        with patch.dict(os.environ, {'PROD_EVICT_VERIFIED_SOURCE_CACHE': 'true'}), \
             patch.object(runner, 'query', return_value=facts):
            runner.cleanup(6, 5, self.evidence, self.volume)
        audit = json.loads(next(self.evidence.glob('local-copies-6-*.json')).read_text())
        self.assertTrue(audit['evictVerifiedSourceCache'])
        self.assertEqual([self.locator], audit['removed'])

    def test_same_size_wrong_sha_is_never_deleted(self):
        self.receipt()
        self.path.write_bytes(b'x' * self.fact['size'])
        with patch.object(runner, 'query', return_value={'status': 'DELIVERED', 'unfinished': 0, 'taskCount': 2, 'files': [self.fact]}):
            with self.assertRaises(RuntimeError):
                runner.cleanup(6, 5, self.evidence, self.volume)
        self.assertTrue(self.path.exists())

    def test_delivered_without_external_receipt_cannot_delete_local_copy(self):
        with patch.object(runner, 'query', return_value={'status': 'DELIVERED', 'unfinished': 0, 'taskCount': 2, 'files': [self.fact]}):
            with self.assertRaises(FileNotFoundError):
                runner.cleanup(6, 5, self.evidence, self.volume)
        self.assertTrue(self.path.exists())

    def test_paths_cannot_escape_cache_or_cross_delivery(self):
        for locator, kind in [('/data/work/source-cache/../final.tar.gz', 'source'),
                              ('/data/ftp-verify/7/2026-11-24/entity-1/batch_0000001.tar.gz', 'ftp'),
                              ('/srv/ftp/batch_0000001.tar.gz', 'source')]:
            with self.assertRaises(ValueError):
                runner.local_file(self.volume, locator, kind, 6)

    def test_symlink_cannot_redirect_cache_cleanup(self):
        self.path.unlink()
        outside = self.root / 'outside.tar.gz'
        outside.write_bytes(b'preserve')
        self.path.symlink_to(outside)
        with self.assertRaises(ValueError):
            runner.local_file(self.volume, self.locator, 'source', 6)
        self.assertTrue(outside.exists())

    def test_skipped_external_test_does_not_create_receipt(self):
        def skipped(*args, **kwargs):
            kwargs['stdout'].write('Tests run: 1, Failures: 0, Errors: 0, Skipped: 1\n')
            return types.SimpleNamespace(returncode=0)
        with patch.object(runner.subprocess, 'run', side_effect=skipped), self.assertRaises(RuntimeError):
            runner.verify_delivery(6, 2, self.evidence)
        self.assertFalse((self.evidence / 'verified-6.json').exists())

    def test_blocked_summary_stops_without_creating_another_submission(self):
        summary = {'deliveryStatus': 'BLOCKED', 'succeeded': 1, 'blocked': 1}
        with patch.object(runner, 'api', return_value=summary) as api, self.assertRaises(RuntimeError):
            runner.wait_delivery(6, 2, self.evidence)
        api.assert_called_once_with('/dashboard/summary?deliveryId=6')

    def test_worker_pg_client_is_read_only_and_does_not_put_password_in_arguments(self):
        # 扩展机只能用临时客户端查询中心事实；共享环境中的密码不能变成命令行或普通输出。
        environment = {'PROD_REMOTE_PG_HOST': '192.0.2.47', 'ARCHIVE_DB_USER': 'archive',
                       'ARCHIVE_DB_PASSWORD': 'local-test-private-value'}
        with patch.dict(os.environ, environment), patch.object(runner.subprocess, 'run',
                return_value=types.SimpleNamespace(stdout='{"ok":true}')) as execute:
            self.assertEqual({'ok': True}, runner.query("SELECT json_build_object('ok',true)"))
        command = execute.call_args.args[0]
        self.assertNotIn(environment['ARCHIVE_DB_PASSWORD'], ' '.join(command))
        self.assertIn('default_transaction_read_only=on', execute.call_args.kwargs['env']['PGOPTIONS'])
        self.assertEqual(environment['ARCHIVE_DB_PASSWORD'], execute.call_args.kwargs['env']['PGPASSWORD'])

    def test_read_only_query_timeout_retries_same_read_without_exposing_credentials(self):
        import subprocess
        with patch.dict(os.environ,{'ARCHIVE_DB_USER':'archive','PROD_REMOTE_PG_HOST':''}), \
             patch.object(runner.subprocess,'run',side_effect=[subprocess.TimeoutExpired('psql',45),types.SimpleNamespace(stdout='{"ok":true}')]) as run, \
             patch.object(runner.time,'sleep'):
            self.assertEqual({'ok':True},runner.query("SELECT json_build_object('ok',true)"))
        self.assertEqual(2,run.call_count)
        for call in run.call_args_list:
            self.assertIn('default_transaction_read_only=on',call.kwargs['env']['PGOPTIONS'])
            self.assertIn('exec',call.args[0])

    def test_repeated_read_timeout_cannot_delete_any_cache(self):
        import subprocess
        self.receipt()
        with patch.dict(os.environ,{'ARCHIVE_DB_USER':'archive','PROD_REMOTE_PG_HOST':''}), \
             patch.object(runner.subprocess,'run',side_effect=subprocess.TimeoutExpired('psql',45)) as run, \
             patch.object(runner.time,'sleep'),self.assertRaises(RuntimeError):
            runner.cleanup(6,5,self.evidence,self.volume)
        self.assertEqual(3,run.call_count)
        self.assertTrue(self.path.exists())
        self.assertFalse(list(self.evidence.glob('local-copies-*.json')))

    def test_four_hash_readers_run_together_before_any_file_is_deleted(self):
        # 回收校验可并发读取，但删除必须等全部 SHA 与第二次引用复查通过。
        self.receipt()
        facts=[]
        for index in range(4):
            path=self.path.with_name(f'source-{index}.tar.gz');path.write_bytes(b'verified bytes')
            facts.append({'kind':'source','path':self.locator.replace('source.tar.gz',path.name),'size':path.stat().st_size,'sha256':runner.digest(path)})
        data={'status':'DELIVERED','unfinished':0,'taskCount':2,'files':facts}
        barrier=threading.Barrier(4);original=runner.digest
        def simultaneous(path):
            if path.is_relative_to(self.volume):
                self.assertTrue(all(runner.local_file(self.volume,f['path'],'source',6).exists() for f in facts))
                barrier.wait(timeout=5)
            return original(path)
        with patch.object(runner,'query',return_value=data),patch.object(runner,'digest',side_effect=simultaneous):
            runner.cleanup(6,5,self.evidence,self.volume)
        self.assertTrue(all(not runner.local_file(self.volume,f['path'],'source',6).exists() for f in facts))
        audit=json.loads(next(self.evidence.glob('local-copies-*.json')).read_text())
        self.assertEqual(4,audit['verificationThreads'])
        self.assertEqual(4,len(audit['removed']))

    def test_one_corrupt_copy_prevents_all_deletions_in_parallel_validation(self):
        self.receipt()
        other=self.path.with_name('wrong.tar.gz');other.write_bytes(b'incorrect bytes')
        bad=dict(self.fact,path=self.locator.replace('source.tar.gz','wrong.tar.gz'))
        data={'status':'DELIVERED','unfinished':0,'taskCount':2,'files':[self.fact,bad]}
        with patch.object(runner,'query',return_value=data),self.assertRaises(RuntimeError):
            runner.cleanup(6,5,self.evidence,self.volume)
        self.assertTrue(self.path.exists())
        self.assertTrue(other.exists())
        self.assertFalse(list(self.evidence.glob('local-copies-*.json')))

    def test_full_run_resumes_trial_and_submits_the_small_tail_once(self):
        # 已存在的两包试跑必须先核验；仅剩三个包时只提交三个，不能按波次大小多领或重发。
        deploy = self.root / 'deploy'
        deploy.mkdir()
        (deploy / 'golden-case.json').write_text(json.dumps({'targets': [
            {'vendorCode': 'alibaba', 'entityCode': 'jun-2', 'workerGroup': 'group1'}]}))
        requests = []

        def api(path, payload=None):
            if payload is not None:
                requests.append(payload)
                return {'deliveryId': 7}
            if path == '/delivery-batches/5':
                return {'deliveryBatch': 'test-batch', 'sourceUri': 'oss://bucket/products/'}
            if path.startswith('/dashboard/'):
                return {'deliveryStatus': 'DELIVERED'}
            return {}

        first = [{'delivery_id': 6, 'expected': 2}]
        second = first + [{'delivery_id': 7, 'expected': 3}]
        environment = {'PROD_DELIVERY_BATCH': 'test-batch', 'PROD_OSS_URI': 'oss://bucket/products/',
                       'PROD_DELIVERY_DATE': '2026-11-24', 'DATA_VOLUME': 'test-volume'}
        args = types.SimpleNamespace(batch_id=5, evidence=self.evidence, wave_size=100)
        with patch.dict(os.environ, environment), patch.object(runner, 'ROOT', self.root), \
             patch.object(runner.os, 'chdir'), patch.object(runner, 'api', side_effect=api), \
             patch.object(runner, 'submissions', side_effect=[first, second]), \
             patch.object(runner, 'remaining', side_effect=[[{'entity_code': 'jun-2', 'worker_group': 'group1', 'packages': 3}], []]), \
             patch.object(runner, 'wait_delivery'), patch.object(runner, 'verify_delivery') as verify, \
             patch.object(runner, 'cleanup'), patch.object(runner.shutil, 'disk_usage', return_value=types.SimpleNamespace(free=50 * 1024**3)), \
             patch.object(runner.subprocess, 'run', return_value=types.SimpleNamespace(stdout=str(self.volume))):
            runner.run(args)
        self.assertEqual([3], [request['targets'][0]['targetCount'] for request in requests])
        self.assertEqual([6, 7], [call.args[0] for call in verify.call_args_list])

    def wave_input(self, **changes):
        return dict({'state': 'READY', 'remaining': 800, 'ftpUsed': 2500, 'vendorCode': 'alibaba',
                     'deliveryDate': '2026-11-28', 'ftpDateDirectories': [],
                     'workFreeBytes': 44 * 1024**3, 'ftpFreeBytes': 44 * 1024**3,
                     'sharedVolume': True, 'maxPackageBytes': 100 * 1024**2,
                     'observedAt': 1795881600, 'cutoffAt': 1795885200,
                     'recentWaves': [{'packages': 2, 'seconds': 80}, {'packages': 64, 'seconds': 750}]}, **changes)

    def test_wave_budget_counts_shared_bytes_once_and_preserves_daily_cap(self):
        # 同盘同时预留成品及本地回验；分盘后分别使用实际挂载余量。
        shared = runner.recommend_wave(self.wave_input(), 100)
        separate = runner.recommend_wave(self.wave_input(sharedVolume=False), 100)
        almost_full = runner.recommend_wave(self.wave_input(ftpUsed=5997), 100)
        physical_full = runner.recommend_wave(self.wave_input(ftpUsed=6000), 100)
        self.assertEqual((66, ['disk']), (shared['targetCount'], shared['limitingFactors']))
        self.assertEqual(100, separate['targetCount'])
        self.assertEqual((3, ['ftpQuota']), (almost_full['targetCount'], almost_full['limitingFactors']))
        self.assertEqual((0, ['ftpQuota']), (physical_full['targetCount'], physical_full['limitingFactors']))

    def test_wave_snapshot_unions_reserved_names_with_packages_in_the_bound_date_directory(self):
        ftp = self.root / 'ftp'
        day = ftp / '2026-12-01'
        day.mkdir(parents=True)
        old = ftp / '2026-11-30'
        old.mkdir()
        (old / 'historical.tar.gz').write_bytes(b'kept')
        (ftp / 'non-date.tar.gz').write_bytes(b'kept')
        (day / 'first.tar.gz').write_bytes(b'final')
        (day / 'first.tar.gz.partial').write_bytes(b'staging')
        (day / 'manual.tar.gz.partial').write_bytes(b'staging')
        (day / 'readme.txt').write_bytes(b'description')
        started = datetime.datetime(2026, 12, 1, tzinfo=datetime.timezone.utc).timestamp()
        batch = {'deliveryDate': started * 1000, 'cutoffAt': (started + 3600) * 1000,
                 'batchExtension': {'maxPackageBytes': 104857600}}
        target = {'vendorCode': 'alibaba', 'entityCode': 'jun', 'hostRoot': str(ftp)}
        with patch.dict(os.environ, {'PROD_DELIVERY_DATE': '2026-12-01'}), \
             patch.object(runner, 'ftp_reservations', return_value=['first.tar.gz', 'reserved.tar.gz']):
            snapshot = runner.current_wave_input(batch, target, self.volume, 6, [])
        self.assertEqual((2, 2, 3), (snapshot['ftpFiles'], snapshot['ftpReserved'], snapshot['ftpUsed']))
        self.assertEqual(['2026-11-30', '2026-12-01'], snapshot['ftpDateDirectories'])
        self.assertEqual(set(), runner.ftp_day_packages(ftp / '2026-12-02'))
        (day / 'outside-link').symlink_to(self.volume)
        with self.assertRaisesRegex(ValueError, 'Unsupported entry'):
            runner.ftp_day_packages(day)

    def test_alibaba_maintenance_candidates_follow_beijing_download_window(self):
        utc = datetime.timezone.utc
        boundary = datetime.datetime(2026, 11, 28, 2, tzinfo=utc).timestamp()
        cases = [(-28801, False, '00:00:00'), (-28800, True, '10:00:00'), (-10800, True, '10:00:00'),
                 (-1, True, '10:00:00'), (0, False, '10:00:00'), (3600, False, '10:00:00')]
        # 时窗打开仅生成候选。当前交付日、将来日期和非日期目录仍不能进入清单。
        for seconds, protected, window_start in cases:
            observed = boundary + seconds
            snapshot = self.wave_input(observedAt=observed, cutoffAt=observed+3600,
                                       ftpDateDirectories=['2026-11-27', '2026-11-28', '2026-11-29', 'operator'])
            advice = runner.recommend_wave(snapshot, 2)
            self.assertEqual(2, advice['targetCount'])
            plan = advice['ftpMaintenance']
            self.assertEqual(protected, plan['downloadProtected'])
            self.assertEqual(not protected, plan['cleanupWindowOpen'])
            self.assertEqual([] if protected else ['2026-11-27'], plan['candidateDates'])
            self.assertEqual(f'2026-11-28T{window_start}+08:00', plan['cleanupNotBefore'])

    def test_adaptive_planning_requires_an_explicit_vendor_policy(self):
        with self.assertRaisesRegex(ValueError, 'No FTP planning policy'):
            runner.recommend_wave(self.wave_input(vendorCode='another-vendor'), 2)

    def test_wave_budget_respects_time_and_inflight_or_failed_state(self):
        # 用最近正常波次的高位耗时预估，重启恢复中、失锁或外验失败时均暂停建议。
        snapshot = self.wave_input(cutoffAt=1795881960, recentWaves=[{'packages': 40, 'seconds': 800}])
        decision = runner.recommend_wave(snapshot, 100)
        self.assertEqual((9, ['cutoff']), (decision['targetCount'], decision['limitingFactors']))
        for state in ('IN_FLIGHT', 'LEASE_LOST', 'UNVERIFIED', 'BLOCKED'):
            stopped = runner.recommend_wave(dict(snapshot, state=state), 100)
            self.assertEqual((0, [state], None), (stopped['targetCount'], stopped['limitingFactors'],
                                                 stopped['estimatedVerifiedAt']))

    def test_replay_accepts_only_a_local_record_and_reproduces_the_decision(self):
        snapshot = self.wave_input(remaining=15)
        record = self.root / 'synthetic-wave.json'
        record.write_text(json.dumps({'input': snapshot, 'waveSize': 100}))
        # 允许重放位置与工作目录不同，程序只读输入并输出 JSON。
        result = subprocess.run([sys.executable, str(Path(SPEC.origin).resolve()), '--replay', str(record)],
                                cwd=self.root, check=True, capture_output=True, text=True, timeout=5)
        self.assertEqual(runner.recommend_wave(snapshot, 100), json.loads(result.stdout))
        self.assertEqual({'evidence', 'synthetic-wave.json', 'volume'}, {path.name for path in self.root.iterdir()})

    def test_adaptive_entry_records_budget_and_stops_before_post(self):
        # 正常续跑入口遇到容量或截止暂停时，保留可回放决策，禁止领取下一波。
        deploy = self.root / 'deploy'
        deploy.mkdir()
        (deploy / 'golden-case.json').write_text(json.dumps({'targets': [
            {'vendorCode': 'alibaba', 'entityCode': 'jun-2', 'workerGroup': 'group1'}]}))
        args = types.SimpleNamespace(batch_id=5, evidence=self.evidence, wave_size=100, adaptive_waves=True)
        batch = {'deliveryBatch': 'test-batch', 'sourceUri': 'oss://bucket/products/'}
        available = [{'entity_code': 'jun-2', 'worker_group': 'group1', 'packages': 8}]
        snapshot = self.wave_input(remaining=8, ftpUsed=6000)
        with patch.dict(os.environ, {'PROD_DELIVERY_BATCH': 'test-batch', 'PROD_OSS_URI': batch['sourceUri'],
                                    'PROD_DELIVERY_DATE': '2026-11-28', 'DATA_VOLUME': 'test-volume'}), \
             patch.object(runner, 'ROOT', self.root), \
             patch.object(runner.os, 'chdir'), patch.object(runner, 'api', return_value=batch) as api, \
             patch.object(runner, 'submissions', return_value=[]), patch.object(runner, 'remaining', return_value=available), \
             patch.object(runner, 'current_wave_input', return_value=snapshot), \
             patch.object(runner.shutil, 'disk_usage', return_value=types.SimpleNamespace(free=50 * 1024**3)), \
             patch.object(runner.subprocess, 'run', return_value=types.SimpleNamespace(stdout=str(self.volume))):
            with self.assertRaisesRegex(RuntimeError, 'ftpQuota'):
                runner.run(args)
        api.assert_called_once_with('/delivery-batches/5')
        saved = json.loads((self.evidence / 'wave-plan-1.json').read_text())
        self.assertEqual(runner.recommend_wave(snapshot, 2), saved['decision'])


if __name__ == '__main__':
    unittest.main()
