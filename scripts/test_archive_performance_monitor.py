import importlib.util
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from datetime import datetime
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch


SPEC = importlib.util.spec_from_file_location("archive_performance_monitor",
                                              Path(__file__).with_name("archive-performance-monitor.py"))
monitor = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(monitor)

GATE = {"schemaVersion": 1, "planId": "1" * 64, "planIndexSha256": "2" * 64}
AT_0130 = int(datetime(2026, 12, 1, 1, 30, tzinfo=monitor.SFTP.BUSINESS_TZ).timestamp())


def history_summary(stamp=AT_0130):
    return {**GATE, "snapshotMode": "生产只读", "beforeBusinessDate": "2026-11-30",
            "observedAt": datetime.fromtimestamp(stamp, monitor.SFTP.BUSINESS_TZ).isoformat(),
            "historicalPackages": 100, "controllerHasAttentionMarker": False, "controllerDrainRequested": False,
            "packages": {"verified": 10, "awaitingVerification": 3, "inProgress": 6,
                         "held": 1, "pending": 79, "tracePending": 1, "excludedAcceptanceReplay": 6}}


def narrow_sample():
    return {"workers": 8, "cpu_busy_pct": 19, "cpu_iowait_pct": 1, "memory_available_bytes": 11 * monitor.GIB,
            "disks": [{"free_bytes": 300 * monitor.GIB, "io": {"busy_pct": 21}}]}


def history_jobs(temp):
    """Create a synthetic copy of the fixed controller path with private directories."""
    root = Path(temp).resolve() / "opt" / "archive-delivery-control" / f"history-recovery-{GATE['planId'][:12]}"
    jobs = root / "jobs"
    jobs.mkdir(parents=True)
    for path in (jobs, *list(jobs.parents)[:3]):
        path.chmod(0o700)
    return jobs


def completion(jobs, name, stamp, delivery, packages, output, *, state="verified"):
    """Write a checkpoint with the fields and mtime published by the recovery controller."""
    job = jobs / f"{jobs.parent.name}-{name}"
    job.mkdir(mode=0o700)
    receipt = job / "complete.json"
    receipt.write_text(json.dumps({"jobId": job.name, "deliveryId": delivery, "deliveredPackages": packages,
                                   "verifiedOutputBytes": output, "verifiedReceiptSha256": "3" * 64,
                                   "state": state}))
    receipt.chmod(0o600)
    os.utime(receipt, (stamp, stamp))
    return receipt


def simulated_root_owner(*, foreign_inode=None):
    """Let unprivileged local tests exercise real descriptor, permission and symlink checks."""
    fstat = monitor.os.fstat

    def info(fd):
        actual = fstat(fd)
        return SimpleNamespace(st_uid=12 if actual.st_ino == foreign_inode else 0,
                               st_mode=actual.st_mode, st_mtime_ns=actual.st_mtime_ns)

    return patch.object(monitor.os, "fstat", side_effect=info)


class ArchivePerformanceMonitorTest(unittest.TestCase):
    def test_samples_use_disk_sectors_and_guard_counter_resets(self):
        self.assertEqual((80.0, 10.0), monitor.cpu_load((100, 10, 10), (200, 20, 20)))
        self.assertEqual((90.0, 0.0), monitor.cpu_load((100, 10, 10), (200, 20, 5)))
        self.assertEqual({"read_bytes_s": 1024, "write_bytes_s": 1536, "busy_pct": 75.0},
                         monitor.disk_load((10, 20, 50), (14, 26, 1550), 2))
        self.assertIsNone(monitor.disk_load((10, 20, 50), (2, 26, 1550), 2))

    def test_worker_count_and_data_paths_use_production_compose_labels(self):
        # 验收容器即使继承 worker 服务标签，也不进入生产运行数。
        with patch.object(monitor.subprocess, "run", side_effect=[
                Mock(stdout="archive_jun1_worker-worker-4-1\tworker-4\nmonitor\twatch\n"),
                Mock(stdout="/var/lib/docker/volumes/archive_jun1_worker_archive_data/_data\n")]) as command:
            self.assertEqual((1, {Path("/var/lib/docker/volumes/archive_jun1_worker_archive_data/_data")}),
                             monitor.workers_and_paths("archive_jun1_worker"))
        self.assertIn("label=com.docker.compose.project=archive_jun1_worker", command.call_args_list[0].args[0])
        self.assertIn("label=com.docker.compose.oneoff=False", command.call_args_list[0].args[0])
        self.assertNotIn("monitor", command.call_args_list[1].args[0])

    def test_debounce_waits_for_three_consecutive_observations(self):
        issue = "june/磁盘"
        state = {}
        for expected in ([], [], [f"{issue} low"], []):
            state, entered = monitor.transitions(state, {issue: "low"}, True)
            self.assertEqual(expected, entered)
        state, _ = monitor.transitions(state, {}, True)
        self.assertTrue(state[issue]["active"])
        for _ in range(3):
            state, entered = monitor.transitions(state, {issue: False}, True)
            self.assertEqual([], entered)
        self.assertEqual({}, state)
        state, _ = monitor.transitions(state, {issue: "low"}, True)
        state, _ = monitor.transitions(state, {issue: "low"}, True)
        state, entered = monitor.transitions(state, {issue: "low"}, False)
        self.assertEqual((1, []), (state[issue]["count"], entered))

    def test_absent_collection_does_not_clear_other_anomaly(self):
        observed = monitor.observe({"june": None}, None, {"june": 8})
        self.assertIn("中心/任务队列", observed)
        self.assertIn("june/只读采集", observed)
        self.assertNotIn("june/CPU", observed)

    def test_preview_never_sends_or_mutates_state(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            state = root / "state"
            (root / "coordinator.json").write_text(json.dumps({"targets": {"june": None},
                                                               "performance_expected_workers": {"june": 8}}))
            with patch.object(monitor, "fetch_sample", return_value={}), patch.object(monitor, "queue_counts",
                    return_value={}), patch.object(monitor.SFTP, "send_wecom") as send:
                self.assertEqual(0, monitor.run(root, state, preview=True))
            self.assertFalse(state.exists())
            send.assert_not_called()

    def test_quiet_machine_inspection_uses_live_mounts_and_hides_expired_today(self):
        # 日切前的交付台账仍可显示全期规划。日切后缺新台账就保留待核，采集照常刷新。
        end = datetime(2026, 12, 1, 2, tzinfo=monitor.SFTP.BUSINESS_TZ)
        when = int(end.timestamp())
        summary = history_summary(when - 60)
        summary["machineDelivery"] = {"businessDate": "2026-11-30", "dayEndsAt": end.isoformat(),
            "hosts": {host: {"plannedTotal": 200, "plannedToday": 30, "verifiedToday": 15} for host in monitor.HOSTS}}
        disk = {"role": "ftp", "total_bytes": 500 * monitor.GIB, "free_bytes": 200 * monitor.GIB, "io": None}
        sample = {**narrow_sample(), "memory_total_bytes": 16 * monitor.GIB,
                  "disks": [disk, {**disk, "role": "worker", "free_bytes": 100 * monitor.GIB}]}
        workers = {entity: base for entity, (_, _, base) in monitor.HOSTS.items()}
        with TemporaryDirectory() as temp, patch.object(monitor, "history_gate", return_value=GATE), \
                patch.object(monitor, "managed_json", return_value=summary), \
                patch.object(monitor, "fetch_sample", return_value=sample), \
                patch.object(monitor, "queue_counts", return_value={}), \
                patch.object(monitor.time, "time", side_effect=[when - 1, when]), \
                patch.object(monitor.SFTP, "send_wecom") as send:
            path = Path(temp)
            (path / "coordinator.json").write_text(json.dumps({"targets": dict.fromkeys(workers)}))
            state = path / "state"
            table = state / "machine-inspection.md"
            self.assertEqual(0, monitor.run(path, state, True, inspect_machines=True))
            self.assertIn("| 机器 | 全期规划 | 今日计划 | 今日已交 | 磁盘容量 | 可用空间 |", table.read_text())
            self.assertIn("| june | 200 | 30 | 15 | FTP 500.0 / 工作卷 500.0 | FTP 200.0 / 工作卷 100.0 |", table.read_text())
            self.assertEqual(0, monitor.run(path, state, True, inspect_machines=True))
            self.assertIn("| june | 200 | 待核 | 待核 |", table.read_text())
            self.assertEqual([table], list(state.iterdir()))
            send.assert_not_called()

    def test_shared_inspection_carries_verified_legacy_today_without_double_counting_backlog(self):
        release = {"parentId": 1800, "parentBatch": "history-recovery-012345abcdef-june-0000"}
        now = AT_0130 + 3 * 3600
        stamp = datetime.fromtimestamp(now, monitor.SFTP.BUSINESS_TZ)
        statuses = {
            e: ({"state": "EXECUTING", "deliveryId": 1803, "verifiedPackages": 6, "lastVerifiedDeliveryId": 1802,
                 "errorCodes": ["IO_RECHECK"]}, stamp) for e in monitor.HOSTS
        }
        facts = {e: {"legacy_planned": 12, "legacy_today": 10, "shared_planned": 103,
                     "shared_today": 12, "shared_verified_today": 6} for e in monitor.HOSTS}
        prior = {e: {"plannedTotal": 200, "plannedToday": 30, "verifiedToday": 10} for e in monitor.HOSTS}
        with (
            patch.object(monitor, "shared_release", return_value=release),
            patch.object(monitor, "machine_progress", return_value=(stamp.date(), stamp, prior, [])),
            patch.object(monitor, "managed_json", return_value=release),
            patch.object(monitor, "shared_status", side_effect=lambda entity, _: statuses[entity]),
            patch.object(monitor, "shared_machine_counts", return_value=facts),
        ):
            rendered = monitor.machine_inspection(now, {}, {}, {})
            self.assertIn("| june | 115 | 22 | 16 |", rendered)
            self.assertIn("june/共享补传 执行中 · 子单 1803 · 独验 6/103 包", rendered)
            self.assertIn("IO_RECHECK", rendered)

    def test_shared_inspection_keeps_new_progress_when_legacy_verification_not_reported(self):
        release = {"parentId": 1800, "parentBatch": "history-recovery-012345abcdef-june-0000"}
        now = AT_0130 + 3 * 3600
        stamp = datetime.fromtimestamp(now, monitor.SFTP.BUSINESS_TZ)
        facts = {e: {"legacy_planned": 12, "legacy_today": 10, "shared_planned": 103,
                     "shared_today": 12, "shared_verified_today": 6} for e in monitor.HOSTS}
        status = ({"state": "VERIFIED", "verifiedPackages": 6, "lastVerifiedDeliveryId": 1802}, stamp)
        with (
            patch.object(monitor, "managed_json", return_value=release),
            patch.object(monitor, "shared_status", return_value=status),
            patch.object(monitor, "shared_machine_counts", return_value=facts),
        ):
            _, rows, notices = monitor.merge_shared_progress(release, now, None, {})
        self.assertNotIn("verifiedToday", rows["june"])
        self.assertEqual(22, rows["june"]["plannedToday"])
        self.assertTrue(any("june/共享补传 子单已验收 · 独验 6/103 包" in notice for notice in notices))

    def test_unacknowledged_message_replays_without_duplicate_alert(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            state_dir = root / "state"
            (root / "coordinator.json").write_text(json.dumps({"targets": {"june": None},
                    "performance_expected_workers": {"june": 8}, "api_env_file": "/test/env"}))
            with patch.object(monitor, "fetch_sample", side_effect=[RuntimeError()] * 4), patch.object(monitor,
                    "queue_counts", return_value={}), patch.object(monitor.time, "time", side_effect=[60, 120, 180, 240]), \
                    patch.object(monitor.SFTP, "wecom_address", return_value="/test/webhook"), \
                    patch.object(monitor.SFTP, "send_wecom", side_effect=[RuntimeError(), None]) as send:
                monitor.run(root, state_dir, preview=False)
                monitor.run(root, state_dir, preview=False)
                with self.assertRaises(RuntimeError):
                    monitor.run(root, state_dir, preview=False)
                path = state_dir / "state.json"
                pending = json.loads(path.read_text())["pending"]
                self.assertIn("june/只读采集", pending)
                monitor.run(root, state_dir, preview=False)
                self.assertIsNone(json.loads(path.read_text())["pending"])
                self.assertEqual([pending, pending], [call.args[1] for call in send.call_args_list])

    def test_task_input_executes_only_the_fixed_read_only_query(self):
        with patch.object(monitor.subprocess, "run", return_value=Mock(stdout="{}\n")) as run:
            self.assertEqual({}, monitor.queue_counts())
        self.assertIn("BEGIN READ ONLY", run.call_args.kwargs["input"])
        self.assertIn("ROLLBACK", run.call_args.kwargs["input"])
        self.assertNotIn("UPDATE", run.call_args.kwargs["input"])

    def test_history_root_owned_file_refuses_symlink_and_writable_summary(self):
        with TemporaryDirectory() as temp:
            p = Path(temp) / "summary.json"
            p.write_text("{}")
            p.chmod(0o600)
            link = Path(temp) / "linked.json"
            link.symlink_to(p)
            with self.assertRaises(OSError):
                monitor.managed_json(link)
            with patch.object(monitor.os, "fstat", return_value=Mock(st_mode=p.stat().st_mode, st_uid=12)):
                with self.assertRaisesRegex(ValueError, "untrusted"):
                    monitor.managed_json(p)
            p.chmod(0o622)
            with patch.object(monitor.os, "fstat", return_value=Mock(st_mode=p.stat().st_mode, st_uid=0)):
                with self.assertRaisesRegex(ValueError, "untrusted"):
                    monitor.managed_json(p)

    def test_confirmed_progress_uses_only_fresh_production_summary_for_same_plan(self):
        summary = history_summary()
        with patch.object(monitor, "managed_json", return_value=summary):
            done, report = monitor.confirmed_history(GATE, AT_0130 + 30)
            self.assertFalse(done)
            self.assertIn("已通过独验和交付成品核验 10/100", report)
            self.assertIn("在途 6", report)
            self.assertIn("生产终态待独验 3", report)
            _, stale = monitor.confirmed_history(GATE, AT_0130 + 16 * 60)
            self.assertIn("未及时更新", stale)
            self.assertNotIn("10/100", stale)
        for broken in ({"snapshotMode": "本地回放"}, {"planId": "3" * 64}, {"observedAt": 0}):
            with patch.object(monitor, "managed_json", return_value={**summary, **broken}):
                done, report = monitor.confirmed_history(GATE, AT_0130 + 30)
                self.assertIsNone(done)
                self.assertIn("暂不可用", report)

    def test_history_broadcast_labels_partial_samples(self):
        queues = {"group2": dict.fromkeys(monitor.QUEUE_FIELDS, 0)}
        queues["group2"]["running"] = 5
        with patch.object(monitor, "managed_json", return_value=history_summary()):
            _, message = monitor.history_message(GATE, AT_0130, {"june": narrow_sample()}, queues, {"june": 8})
        self.assertIn("june Worker 8/8 · CPU 19%", message)
        self.assertIn("运行5/排队0/阻塞0/暂停0", message)
        for host in ("june-1", "june-2", "june-3"):
            self.assertIn(host + " 机器采样不可用", message)
        self.assertIn("任务采样不可用", monitor.host_status("june", narrow_sample(), None, 8))

    def test_tuning_requires_real_backlog_at_full_slots_and_checks_pressure_first(self):
        # 空闲 CPU、短期读数及缺失磁盘指标都不能支持加槽判断。
        disk = {"role": "ftp", "free_bytes": 300 * monitor.GIB, "total_bytes": 500 * monitor.GIB,
                "io": {"read_bytes_s": 10, "write_bytes_s": 10, "busy_pct": 21}}
        data = {**narrow_sample(), "entity": "june", "ftp_and_worker_share_disk": True,
                "memory_total_bytes": 16 * monitor.GIB, "disks": [disk]}
        queue = {**dict.fromkeys(monitor.QUEUE_FIELDS, 0), "ready": 12, "running": 8}
        healthy = {"hosts": {"june": data}, "queues": {"group2": queue}}
        self.assertEqual("可试加1槽（5次）", monitor.tuning_host("june", 8, [healthy] * 5))
        self.assertEqual("有效采样不足", monitor.tuning_host("june", 8, [healthy] * 4))
        idle = {**healthy, "queues": {}}
        self.assertEqual("近30分钟无带载", monitor.tuning_host("june", 8, [idle] * 8))
        bottleneck = {**healthy, "hosts": {"june": {**data, "cpu_iowait_pct": 28}}}
        self.assertEqual("I/O 压力 3次", monitor.tuning_host("june", 8, [healthy] * 5 + [bottleneck] * 3))
        no_io = {**healthy, "hosts": {"june": {**data, "disks": [{**disk, "io": None}]}}}
        self.assertEqual("按当前槽位观察", monitor.tuning_host("june", 8, [no_io] * 8))
        stalled = {**healthy, "queues": {"group2": {**queue, "running": 0}}}
        self.assertEqual("待领无执行 5次", monitor.tuning_host("june", 8, [stalled] * 5))

    def test_tuning_window_deduplicates_minute_and_excludes_invalid_or_old_rows(self):
        # 手动刷新与 systemd 同一分钟时只保留一份，避免把短暂余量当成持续证据。
        prior = {"observed_at": AT_0130 - 59, "hosts": {}, "queues": {}}
        rows = [{**prior, "observed_at": AT_0130 - 1800}, prior,
                {**prior, "observed_at": AT_0130 - 50}, {**prior, "observed_at": AT_0130 + 1}]
        journal = "\n".join([*(json.dumps(row) for row in rows), '{"observed_at":broken}'])
        with patch.object(monitor.subprocess, "run", return_value=Mock(stdout=journal)):
            picked = monitor.tuning_samples(AT_0130, {}, {})
        self.assertEqual([AT_0130 - 50, AT_0130], [row["observed_at"] for row in picked])

    def test_recent_output_counts_new_checkpoints_once_in_the_window(self):
        with TemporaryDirectory() as temp:
            jobs = history_jobs(temp)
            completion(jobs, "june-0041", AT_0130 - 1799, 10, 10, 1_000_000_000)
            completion(jobs, "june-0042", AT_0130 - 1, 10, 10, 1_000_000_000)
            completion(jobs, "june-2-0043", AT_0130, 12, 4, 400_000_000, state="partlyHeld")
            completion(jobs, "june-3-0044", AT_0130 - 1800, 13, 5, 450_000_000)
            completion(jobs, "june-3-0045", AT_0130 + 1, 14, 5, 450_000_000)
            completion(jobs, "june-1-0046", AT_0130 - 1, None, 0, None, state="held")
            completion(jobs, "june-1-0047", AT_0130 - 1, None, 0, None, state="sourceCovered")
            with patch.object(monitor, "HISTORY_JOBS", jobs), simulated_root_owner():
                recent = monitor.recent_verified_output(GATE, AT_0130)
            self.assertEqual({"june": (10, 1_000_000_000), "june-1": (0, 0),
                              "june-2": (4, 400_000_000), "june-3": (0, 0)}, recent)
            text = "\n".join(monitor.recent_output_lines(recent))
            self.assertIn("14 包，1.40 GB", text)
            self.assertIn("june-2 4包/0.40 GB", text)
            self.assertIn("june-3 0包/0.00 GB", text)

    def test_recent_output_refuses_unknown_or_incomplete_source(self):
        with TemporaryDirectory() as temp:
            jobs = history_jobs(temp)
            with patch.object(monitor, "HISTORY_JOBS", jobs), simulated_root_owner():
                self.assertEqual(dict.fromkeys(monitor.HOSTS, (0, 0)),
                                 monitor.recent_verified_output(GATE, AT_0130))
                self.assertIsNone(monitor.recent_verified_output({**GATE, "planId": "4" * 64}, AT_0130))
                first = completion(jobs, "june-0041", AT_0130 - 1, 10, 10, 1_000_000_000)
                second = completion(jobs, "june-2-0042", AT_0130 - 1, 10, 4, 400_000_000)
                self.assertIsNone(monitor.recent_verified_output(GATE, AT_0130))
                second.unlink()
                second.symlink_to(first)
                self.assertIsNone(monitor.recent_verified_output(GATE, AT_0130))
                second.unlink()
                with patch.object(monitor, "JOBS_SCAN_LIMIT", 1):
                    self.assertIsNone(monitor.recent_verified_output(GATE, AT_0130))
                first.chmod(0o644)
                self.assertIsNone(monitor.recent_verified_output(GATE, AT_0130))
                first.chmod(0o600)
                jobs_mode = jobs.stat().st_mode
                jobs.chmod(0o770)
                self.assertIsNone(monitor.recent_verified_output(GATE, AT_0130))
                jobs.chmod(jobs_mode & 0o777)
            with patch.object(monitor, "HISTORY_JOBS", jobs), simulated_root_owner(foreign_inode=first.stat().st_ino):
                self.assertIsNone(monitor.recent_verified_output(GATE, AT_0130))

    def test_recent_output_rejects_boolean_metrics_and_labels_stale_summary(self):
        with TemporaryDirectory() as temp:
            jobs = history_jobs(temp)
            completion(jobs, "june-0041", AT_0130 - 1, 10, True, 1)
            with patch.object(monitor, "HISTORY_JOBS", jobs), simulated_root_owner():
                self.assertIsNone(monitor.recent_verified_output(GATE, AT_0130))
            with patch.object(monitor, "managed_json", return_value=history_summary(AT_0130 - 16 * 60)), \
                    patch.object(monitor, "recent_verified_output") as recent:
                _, text = monitor.history_message(GATE, AT_0130, {}, {}, {})
                recent.assert_not_called()
            self.assertIn("近30分钟新成品验收数据暂不可用", text)
            self.assertNotIn("0.00 GB", text)

    def test_report_now_and_timer_share_one_acknowledgement_per_half_hour(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            state = root / "state"
            (root / "coordinator.json").write_text(json.dumps({"targets": {"june": None},
                                                               "performance_expected_workers": {"june": 8},
                                                               "api_env_file": "/test/env"}))
            with patch.object(monitor, "fetch_sample", return_value=None), patch.object(monitor, "queue_counts",
                    return_value={}), patch.object(monitor, "history_gate", return_value=GATE), patch.object(
                    monitor, "managed_json", side_effect=[history_summary(), history_summary(AT_0130 + 1800)]), \
                    patch.object(monitor.time, "time", side_effect=[AT_0130 + 240, AT_0130 + 360, AT_0130 + 1801]), \
                    patch.object(monitor.SFTP, "wecom_address", return_value="/test/webhook"), \
                    patch.object(monitor.SFTP, "send_wecom") as send:
                self.assertEqual(0, monitor.run(root, state, preview=False, report_now=True))
                self.assertEqual(0, monitor.run(root, state, preview=False))
                self.assertEqual(0, monitor.run(root, state, preview=False))
            self.assertEqual(send.call_count, 2)
            saved = json.loads((state / "state.json").read_text())["history_report"]
            self.assertEqual(saved["last_ack_slot"], AT_0130 // monitor.REPORT_INTERVAL + 1)
            self.assertIsNone(saved["pending"])

    def test_failed_broadcast_retries_original_body_and_then_closes_completed_plan(self):
        with TemporaryDirectory() as temp:
            p = Path(temp) / "state.json"
            state = {}
            summary = history_summary()
            summary["packages"] = {**dict.fromkeys(monitor.HISTORY_FIELDS, 0), "verified": 100}
            with patch.object(monitor, "history_gate", return_value=GATE), patch.object(monitor, "managed_json",
                    return_value=summary) as read, patch.object(monitor.SFTP, "send_wecom",
                    side_effect=[RuntimeError(), None]) as send:
                with self.assertRaises(RuntimeError):
                    monitor.report_history(p, state, "", AT_0130, {}, {}, {})
                state = json.loads(p.read_text())
                saved = state["history_report"]
                self.assertTrue(saved["pending"]["closed"])
                self.assertFalse(saved["closed"])
                self.assertEqual(saved["last_ack_slot"], -1)
                monitor.report_history(p, state, "", AT_0130 + 61, {}, None, {})
                self.assertTrue(json.loads(p.read_text())["history_report"]["closed"])
                self.assertEqual(monitor.report_history(p, state, "", AT_0130 + 1800, {}, None, {}), "closed")
            self.assertEqual(send.call_count, 2)
            self.assertEqual(send.call_args_list[0], send.call_args_list[1])
            read.assert_called_once()

    def test_paused_plan_can_report_and_gate_removal_stops_new_sends(self):
        with TemporaryDirectory() as temp:
            p = Path(temp) / "state.json"
            state = {}
            summary = {**history_summary(), "controllerDrainRequested": True}
            with patch.object(monitor, "history_gate", side_effect=[GATE, None]), patch.object(
                    monitor, "managed_json", return_value=summary), patch.object(monitor.SFTP, "send_wecom") as send:
                monitor.report_history(p, state, "", AT_0130, {}, {}, {})
                self.assertEqual(monitor.report_history(p, state, "", AT_0130 + 1800, {}, {}, {}), "disabled")
            send.assert_called_once()
            self.assertIn("协调器正在停写", send.call_args.args[1])
            self.assertFalse(state["history_report"]["closed"])

    def test_history_failure_does_not_suppress_existing_anomaly_outbox(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            state_dir = root / "state"
            state_dir.mkdir()
            state_file = state_dir / "state.json"
            state_file.write_text(json.dumps({"last": AT_0130 - 60, "signals": {}, "pending": "existing alert"}))
            (root / "coordinator.json").write_text(json.dumps({"targets": {"june": None},
                                                               "performance_expected_workers": {"june": 8},
                                                               "api_env_file": "/test/env"}))
            with patch.object(monitor, "fetch_sample", return_value=None), patch.object(monitor, "queue_counts",
                    return_value={}), patch.object(monitor, "history_gate", return_value=GATE), patch.object(
                    monitor, "managed_json", return_value=history_summary()), patch.object(
                    monitor.time, "time", return_value=AT_0130), patch.object(monitor.SFTP, "wecom_address",
                    return_value="/test/webhook"), patch.object(monitor.SFTP, "send_wecom",
                    side_effect=[RuntimeError(), None]) as send:
                with self.assertRaises(RuntimeError):
                    monitor.run(root, state_dir, preview=False)
            persisted = json.loads(state_file.read_text())
            self.assertIsNotNone(persisted["history_report"]["pending"])
            self.assertIsNone(persisted["pending"])
            self.assertEqual(send.call_args_list[1].args[1], "existing alert")


if __name__ == "__main__":
    unittest.main()
