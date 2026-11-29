"""跨机协调的日期边界、恢复和失败停写测试；不连接真实主机或业务外部存储。"""
import datetime as dt
import hashlib
import importlib.util
import fcntl
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import types
import unittest
from unittest.mock import patch
from zoneinfo import ZoneInfo

SPEC = importlib.util.spec_from_file_location('dual', Path(__file__).with_name('production-dual-worker.py'))
dual = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(dual)


class DualWorkerTest(unittest.TestCase):
    def setUp(self):
        dual.STOP.clear()
        dual.REMOTE_LEASE_FAILED.clear()
        maintenance = patch.object(dual, 'maintain_before_submit')
        maintenance.start()
        self.addCleanup(maintenance.stop)
        self.temp = tempfile.TemporaryDirectory()
        self.args = types.SimpleNamespace(batch_id=46, batch_name='test-dual', wave_size=100, trial_size=2,
                                          evidence=Path(self.temp.name), source_uri='oss://test-source/products/')

    def tearDown(self):
        self.temp.cleanup()
        dual.STOP.clear()
        dual.REMOTE_LEASE_FAILED.clear()

    def test_online_primary_executes_locally_and_extension_uses_dedicated_ssh_config(self):
        # 线上回环管理入口无需 SSH 回连；异机使用专用配置，不能依赖本地 SSH agent。
        primary = dual.TARGETS['jun-2'][1]
        extension_host = dual.TARGETS['jun'][1]
        with patch.dict(os.environ, {'ARCHIVE_COORDINATOR_LOCAL_HOST': primary,
                                     'ARCHIVE_COORDINATOR_SSH_CONFIG': '/controlled/ssh.conf'}):
            self.assertEqual(['bash', '-se'], dual.host_command(primary, None))
            extension = dual.host_command(extension_host, None)
        self.assertEqual('ssh', extension[0])
        self.assertIn('/controlled/ssh.conf', extension)
        self.assertEqual([extension_host, 'bash -se'], extension[-2:])

    def test_lost_heartbeat_blocks_post_even_before_ssh_process_exits(self):
        dual.REMOTE_LEASE_FAILED.set()
        with patch.object(dual, 'remote') as remote, self.assertRaises(dual.CoordinatorLeaseLost):
            dual.api('/deliveries', {'targetCount': 100})
        remote.assert_not_called()

    def test_stale_heartbeat_blocks_post_after_controller_wakes_from_a_long_pause(self):
        # 本地休眠恢复时，即使 SSH 尚未报告退出，也不能使用超过有效期的排他确认。
        process = types.SimpleNamespace(poll=lambda: None)
        with patch.object(dual, 'REMOTE_LEASE_PROCESSES', [process]), \
             patch.object(dual, 'REMOTE_LEASE_LAST_ACK', time.monotonic()-40), \
             patch.object(dual, 'remote') as remote, self.assertRaises(dual.CoordinatorLeaseLost):
            dual.api('/deliveries', {'targetCount': 100})
        remote.assert_not_called()

    def test_disconnected_controller_expires_os_lock_and_preserves_lock_file(self):
        # 保持 stdin 打开模拟断电后的半开 SSH；无心跳仍必须超时释放，而不是依赖 EOF。
        with patch.object(dual, 'REMOTE', self.temp.name):
            code = dual.coordinator_lock_code(46, timeout_seconds=0.15)
        process = subprocess.Popen([sys.executable, '-c', code], stdin=subprocess.PIPE,
                                   stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        try:
            self.assertEqual('COORDINATOR_LOCKED', process.stdout.readline().strip())
            process.stdin.write('PI')
            process.stdin.flush()
            time.sleep(0.02)
            process.stdin.write('NG\n')
            process.stdin.flush()
            self.assertEqual('COORDINATOR_ALIVE', process.stdout.readline().strip())
            process.wait(timeout=2)
            lock_path = Path(self.temp.name)/'.tools'/'production-dual-46.lock'
            self.assertTrue(lock_path.exists())
            with lock_path.open('a') as lock:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        finally:
            if process.poll() is None:
                process.kill()
            process.communicate(timeout=2)

    def test_attention_marker_blocks_system_service_restart_before_any_external_io(self):
        # 业务故障与传输失联分开：守护服务重启不能绕过验收失败或运维暂停。
        root = Path(self.temp.name)
        evidence = root/'docs'/'evidence'/'test-dual'/'full'
        evidence.mkdir(parents=True)
        (evidence/'requires-attention.json').write_text('{}')
        with patch.object(dual, 'ROOT', root), patch.object(sys, 'argv', ['dual', '46', 'test-dual']), \
             patch.object(dual, 'remote_coordinator_lease') as lease, patch.object(dual, 'run') as run:
            dual.main()
        lease.assert_not_called()
        run.assert_not_called()

    def test_authorized_date_changes_at_beijing_two_and_never_spills_to_another_day(self):
        # 北京时间截止前后使用不同交付日，授权两日窗口结束后必须停写。
        zone = ZoneInfo('Asia/Shanghai')
        self.assertEqual('2026-11-25', dual.delivery_date(dt.datetime(2026, 11, 26, 1, 59, 59, tzinfo=zone)))
        self.assertEqual('2026-11-26', dual.delivery_date(dt.datetime(2026, 11, 26, 2, tzinfo=zone)))
        with self.assertRaises(RuntimeError):
            dual.delivery_date(dt.datetime(2026, 11, 27, 2, tzinfo=zone))

    def test_drain_stops_new_consumption_without_faking_completion(self):
        # 停止标记只阻止新的 POST，不触碰交付状态、租约或剩余规划包。
        self.args.drain_file = self.args.evidence/'drain'
        self.args.drain_file.touch()
        with patch.object(dual, 'submissions', return_value=[]), patch.object(dual, 'query') as query, patch.object(dual, 'api') as api:
            dual.run_group('jun', self.args)
        query.assert_not_called()
        api.assert_not_called()

    def test_lost_remote_coordinator_lock_blocks_post_before_network(self):
        lease = types.SimpleNamespace(poll=lambda: 1)
        with patch.object(dual, 'REMOTE_LEASE_PROCESSES', [lease]), patch.object(dual, 'remote') as call, self.assertRaises(RuntimeError):
            dual.api('/deliveries', {'targetCount': 100})
        call.assert_not_called()

    def test_blocked_delivery_stops_without_any_post(self):
        # 真实阻断只能由运维修复，不得通过新提交继续消耗后面的包。
        summary = {'deliveryStatus': 'BLOCKED', 'blocked': 1, 'succeeded': 0}
        with patch.object(dual, 'api', return_value=summary) as api, self.assertRaises(RuntimeError):
            dual.wait_delivery({'delivery_id': 47, 'expected': 2}, self.args)
        api.assert_called_once_with('/dashboard/summary?deliveryId=47')

    def test_resume_verifies_existing_submit_before_consuming_only_the_small_tail(self):
        # 已有两包提交先完成验收，剩余三包只创建一次三包提交，重新查询发现后不重复 POST。
        first = [{'delivery_id': 47, 'expected': 2}]
        second = first+[{'delivery_id': 48, 'expected': 3}]
        requests = []

        def api(path, payload=None):
            if payload:
                requests.append(payload)
                return {'deliveryId': 48}
            return {}

        def receipt(host, delivery_id, args):
            log = f'REAL E2E PASSED deliveryId={delivery_id} tasks={2 if delivery_id == 47 else 3}\n'
            return {'deliveryId': delivery_id, 'expected': 2 if delivery_id == 47 else 3,
                    'logSha256': hashlib.sha256(log.encode()).hexdigest()}, log

        with patch.object(dual, 'submissions', side_effect=[first, second]), \
             patch.object(dual, 'wait_delivery'), patch.object(dual, 'worker_action') as action, \
             patch.object(dual, 'read_receipt', side_effect=receipt), patch.object(dual, 'api', side_effect=api), \
             patch.object(dual, 'query', side_effect=[{'remaining': 3, 'reserved': 200}, {'remaining': 0, 'reserved': 203}]), patch.object(dual, 'disk_free', return_value=1024**4), \
             patch.object(dual, 'delivery_date', return_value='2026-11-26'):
            dual.run_group('jun-2', self.args)
        self.assertEqual([3], [p['targets'][0]['targetCount'] for p in requests])
        self.assertEqual(['2026-11-26'], [p['deliveryDate'] for p in requests])
        self.assertEqual([('verify',47),('cleanup',47),('verify',48),('cleanup',48)], [(c.args[0],c.args[3]['delivery_id']) for c in action.call_args_list])

    def test_daily_ftp_capacity_stops_before_post(self):
        with patch.object(dual,'submissions',return_value=[]), \
             patch.object(dual,'query',return_value={'remaining':1,'reserved':6000}), \
             patch.object(dual,'delivery_date',return_value='2026-11-26'),patch.object(dual,'api') as api, self.assertRaises(RuntimeError):
            dual.run_group('jun',self.args)
        api.assert_not_called()

    def test_verified_resume_checks_terminal_status_and_receipt_without_reloading_large_snapshots(self):
        # 已有真实收据只省略重复的大快照；仍需终态等待与摘要复核，不重新上传或跳过失败门禁。
        import json
        log='REAL E2E PASSED deliveryId=47 tasks=2\n'
        receipt={'deliveryId':47,'expected':2,'logSha256':hashlib.sha256(log.encode()).hexdigest()}
        (self.args.evidence/'external-47.log').write_text(log)
        (self.args.evidence/'verified-47.json').write_text(json.dumps(receipt))
        submit={'delivery_id':47,'expected':2}
        with patch.object(dual,'submissions',return_value=[submit]),patch.object(dual,'wait_delivery') as wait, \
             patch.object(dual,'query',return_value={'remaining':0,'reserved':2}),patch.object(dual,'api') as api, \
             patch.object(dual,'worker_action') as action,patch.object(dual,'disk_free',return_value=1024**4), \
             patch.object(dual,'delivery_date',return_value='2026-11-26'):
            dual.run_group('jun',self.args)
        wait.assert_called_once_with(submit,self.args)
        api.assert_not_called()
        action.assert_called_once_with('cleanup', dual.TARGETS['jun'][1], 'group2', submit, self.args)

    def test_corrupted_resume_receipt_still_stops_before_new_consumption(self):
        import json
        (self.args.evidence/'external-47.log').write_text('different bytes')
        (self.args.evidence/'verified-47.json').write_text(json.dumps({'deliveryId':47,'expected':2,'logSha256':'0'*64}))
        with patch.object(dual,'submissions',return_value=[{'delivery_id':47,'expected':2}]),patch.object(dual,'wait_delivery'), \
             patch.object(dual,'query') as query,patch.object(dual,'api') as api,self.assertRaises(RuntimeError):
            dual.run_group('jun',self.args)
        query.assert_not_called()
        api.assert_not_called()

    def test_failed_verification_cannot_consume_another_wave(self):
        # 已完成业务状态仍不足以放行下一波，独立验收失败必须先停止。
        with patch.object(dual, 'submissions', return_value=[{'delivery_id': 47, 'expected': 2}]), \
             patch.object(dual, 'wait_delivery'), patch.object(dual, 'worker_action', side_effect=RuntimeError('SHA mismatch')), \
             patch.object(dual, 'api') as api, patch.object(dual, 'query') as query, self.assertRaises(RuntimeError):
            dual.run_group('jun', self.args)
        api.assert_not_called()
        query.assert_not_called()

    def test_copied_receipt_remains_valid_json_and_preserves_exact_log_bytes(self):
        # 主机缓存回收依赖异机收据；复制不得引入字面转义、改变日志换行或绕过 SHA 校验。
        import json
        log = 'REAL E2E PASSED deliveryId=47 tasks=2\n'
        receipt = {'deliveryId': 47, 'expected': 2, 'logSha256': hashlib.sha256(log.encode()).hexdigest()}

        def remote(host, command):
            code = command.split("python3 - <<'PY'\n", 1)[1].rsplit('PY', 1)[0]
            exec(compile(code, '<receipt-copy>', 'exec'), {})
            return ''

        with patch.object(dual, 'REMOTE', self.temp.name), patch.object(dual, 'remote', side_effect=remote):
            dual.copy_receipt_to_primary(47, receipt, log, self.args)
        root = Path(self.temp.name)/'docs'/'evidence'/'test-dual'/'full'
        self.assertEqual(receipt, json.loads((root/'verified-47.json').read_text()))
        self.assertEqual(log.encode(), (root/'external-47.log').read_bytes())

    def test_fresh_group_submits_only_two_trial_packages_before_expanding(self):
        # 初次来源先用两包取得真实验收，再领取剩余十包；尾包不能按配置波次多领。
        snapshots = [[], [{'delivery_id': 47, 'expected': 2}],
                     [{'delivery_id': 47, 'expected': 2}, {'delivery_id': 48, 'expected': 10}]]
        requests = []

        def api(path, payload=None):
            if payload:
                requests.append(payload)
                return {'deliveryId': 46+len(requests)}
            return {}

        def receipt(host, delivery_id, args):
            expected = 2 if delivery_id == 47 else 10
            log = f'REAL E2E PASSED deliveryId={delivery_id} tasks={expected}\n'
            return {'deliveryId': delivery_id, 'expected': expected,
                    'logSha256': hashlib.sha256(log.encode()).hexdigest()}, log

        with patch.object(dual, 'submissions', side_effect=snapshots), patch.object(dual, 'wait_delivery'), \
             patch.object(dual, 'worker_action'), patch.object(dual, 'read_receipt', side_effect=receipt), \
             patch.object(dual, 'api', side_effect=api), patch.object(dual, 'query', side_effect=[{'remaining': 12, 'reserved': 0}, {'remaining': 10, 'reserved': 2}, {'remaining': 0, 'reserved': 12}]), \
             patch.object(dual, 'disk_free', return_value=1024**4), \
             patch.object(dual, 'delivery_date', return_value='2026-11-26'):
            dual.run_group('jun', self.args)
        self.assertEqual([2, 10], [p['targets'][0]['targetCount'] for p in requests])


if __name__ == '__main__':
    unittest.main()
