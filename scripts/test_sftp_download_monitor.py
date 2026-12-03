import csv
import importlib.util
import json
from datetime import date, datetime
from io import StringIO
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch


spec = importlib.util.spec_from_file_location("sftp_monitor", Path(__file__).with_name("sftp-download-monitor.py"))
monitor = importlib.util.module_from_spec(spec)
spec.loader.exec_module(monitor)


def stamp(day, hour, minute=0):
    return int(datetime(2026, 12, day, hour, minute, tzinfo=monitor.BUSINESS_TZ).timestamp())


def totals(logins=1, downloads=1):
    return {"logins": logins, "downloads": downloads, "bytes": downloads * 12}


def event(entity="june", read_at="2026-12-01T02:00:00+08:00"):
    return {"entity": entity, "delivery_date": "2026-11-30", "file_name": "batch_0000001.tar.gz",
            "bytes": 12, "file_bytes": 12, "close": "normal", "complete": True, "source": "network", "read_at": read_at}


def setup_coordinator(root):
    # 中心本机与三台远端保持实际拓扑，测试替身仅替换采集和发送。
    targets = {"june": "192.0.2.1", "june-1": "192.0.2.2", "june-2": None, "june-3": "192.0.2.3"}
    (root / "coordinator.json").write_text(json.dumps({"targets": targets, "api_env_file": "/unused"}))


class SftpDownloadMonitorTest(unittest.TestCase):
    def test_close_records_file_identity_and_marks_forced_or_short_reads(self):
        # 每条非零关闭保留真实文件身份，短读、强制关闭和已移除文件都无法证明整包。
        with TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            relative = "maasData/archive/june-3/2026-11-30/batch_0000001.tar.gz"
            path = root / relative
            path.parent.mkdir(parents=True)
            path.write_bytes(b"abc")
            message = f'internal-sftp[123]: close "/{relative}" bytes read 3 written 0'.encode()
            receipt = monitor.transfer_event(message, "june-3", root)
            self.assertEqual({"entity": "june-3", "delivery_date": "2026-11-30", "file_name": path.name,
                              "bytes": 3, "file_bytes": 3, "complete": True, "close": "normal"}, receipt)
            self.assertFalse(monitor.transfer_event(message.replace(b"read 3", b"read 2"), "june-3", root)["complete"])
            forced = monitor.transfer_event(message.replace(b": close", b": forced close"), "june-3", root)
            self.assertEqual(("forced", False), (forced["close"], forced["complete"]))
            self.assertIsNone(monitor.transfer_event(message.replace(b"read 3", b"read 0"), "june-3", root))
            self.assertIsNone(monitor.transfer_event(message, "june-1", root))
            path.unlink()
            missing = monitor.transfer_event(message, "june-3", root)
            self.assertEqual((None, False), (missing["file_bytes"], missing["complete"]))

    def test_sessions_bind_sources_to_sending_process_and_clear_on_close(self):
        # 本机验收和业务连接可以并行，来源仅用于同一发送进程的关闭事件。
        sessions = {}
        prefix = b"internal-sftp[123]: session "
        open_event = b"opened for local user maas_reader from [%s]"
        self.assertIsNone(monitor.audit_event(prefix + open_event % b"::ffff:127.0.0.1", "june", 123, sessions))
        login = monitor.audit_event(prefix + open_event % b"192.0.2.3", "june", 456, sessions)
        self.assertEqual({"entity", "login_at"}, set(login))
        with patch.object(monitor, "transfer_event", side_effect=lambda *_: {"bytes": 3}):
            self.assertEqual("loopback", monitor.audit_event(b"file close", "june", 123, sessions)["source"])
            self.assertEqual("network", monitor.audit_event(b"file close", "june", 456, sessions)["source"])
            monitor.audit_event(prefix + b"closed for local user maas_reader from [192.0.2.3]", "june", 456, sessions)
            self.assertEqual("unknown", monitor.audit_event(b"file close", "june", 456, sessions)["source"])

    def test_detail_files_keep_repeats_and_use_read_time_not_delivery_date(self):
        # 07:00 后的读取也要留明细。重复关闭原样保留，以便按实体、业务日及文件名对账。
        before = event(read_at="2026-12-01T01:59:59+08:00")
        start = event()
        cutoff = event(read_at="2026-12-01T07:00:00+08:00")
        after = event(read_at="2026-12-01T08:01:01+08:00")
        with TemporaryDirectory() as directory, patch("builtins.print"):
            root = Path(directory)
            for row in (before, start, cutoff, after, after):
                monitor.record_event(row, root)
            with patch.object(monitor.time, "time", return_value=stamp(2, 0)):
                self.assertEqual([start], list(monitor.download_details("june", stamp(1, 2), stamp(1, 7), root)))
                self.assertEqual([before, start, cutoff, after, after],
                                 list(monitor.download_details("june", stamp(1, 0), stamp(2, 0), root)))
            self.assertTrue((root / "2026-12-01.jsonl").is_file())

    def test_collect_counts_network_logins_and_complete_network_downloads(self):
        # 部分传输、回环和未知来源均保留审计明细，仅已确认网络整包可触发成功。
        start, end = stamp(1, 2), stamp(1, 3)
        rows = [event(), dict(event(), complete=False), dict(event(), source="loopback"), dict(event(), source="unknown")]
        logins = ({"entity": "june", "login_at": "2026-12-01T02:00:00+08:00"},
                  {"entity": "june", "login_at": "2026-12-01T03:00:00+08:00"})
        with TemporaryDirectory() as directory, patch("builtins.print"), \
             patch.object(monitor.time, "time", return_value=end), patch.object(monitor.subprocess, "run"):
            root = Path(directory)
            for row in (*logins, *rows):
                monitor.record_event(row, root)
            self.assertEqual({"entity": "june", "start": start, "end": end, **totals()},
                             monitor.collect("june", start, end, root))

    def test_daily_report_distinguishes_missing_activity_and_collection(self):
        rows = {"june": totals(), "june-1": totals(logins=0), "june-2": totals(downloads=0)}
        self.assertIsNone(monitor.daily_report(date(2026, 12, 1), stamp(1, 6, 30), stamp(1, 7), rows))
        result = monitor.daily_report(date(2026, 12, 1), stamp(1, 7), stamp(1, 7), rows)
        self.assertEqual("alert", result["kind"])
        for text in ("1/4 台", "june-1 · 无登录", "june-2 · 无整包下载", "june-3 · 采集未确认"):
            self.assertIn(text, result["text"])

    def test_run_sends_one_success_and_keeps_deadline_for_next_day(self):
        # 当日成功后 07 点不再报警。次日数据重新采集，告警只用截止前的事实。
        ready = {entity: totals() for entity in monitor.ENTITIES}
        missing = dict(ready, **{"june-3": totals(0, 0)})
        with TemporaryDirectory() as directory, patch("builtins.print"), \
             patch.object(monitor, "wecom_address", return_value="/path"), \
             patch.object(monitor, "send_wecom") as send, \
             patch.object(monitor, "collect_hosts", side_effect=[missing, ready, missing]) as hosts, \
             patch.object(monitor.time, "time") as now:
            root = Path(directory)
            setup_coordinator(root)
            now.return_value = stamp(1, 2, 30) + 5
            self.assertEqual(0, monitor.run(root, root, False))
            send.assert_not_called()
            now.return_value = stamp(1, 3) + 5
            self.assertEqual(0, monitor.run(root, root, False))
            self.assertIn("SFTP 下载正常 · 4/4 台", send.call_args.args[1])
            now.return_value = stamp(1, 7) + 5
            self.assertEqual(0, monitor.run(root, root, False))
            self.assertEqual(1, send.call_count)
            now.return_value = stamp(2, 7) + 5
            self.assertEqual(0, monitor.run(root, root, False))
            self.assertIn("june-3 · 无登录、无整包下载", send.call_args.args[1])
            self.assertEqual((stamp(2, 2), stamp(2, 7)), hosts.call_args.args[2]["june-3"])
            self.assertEqual(0, monitor.run(root, root, False))
            self.assertEqual(2, send.call_count)

    def test_preview_after_deadline_never_posts_or_saves_result(self):
        # 预览可读出历史窗口结论，结果不会进入正常发送状态。
        rows = {entity: totals() for entity in monitor.ENTITIES}
        with TemporaryDirectory() as directory, patch("builtins.print") as console, \
             patch.object(monitor, "send_wecom") as send, \
             patch.object(monitor, "collect_hosts", return_value=rows), \
             patch.object(monitor.time, "time", return_value=stamp(1, 8)):
            root = Path(directory)
            setup_coordinator(root)
            self.assertEqual(0, monitor.run(root, root, True))
            report = json.loads(console.call_args.args[0])
            self.assertEqual("success", report["report"]["kind"])
            self.assertFalse((root / "daily-report.json").exists())
        send.assert_not_called()

    def test_export_details_is_sorted_and_requires_all_four_hosts(self):
        # CSV 保留读包明细，并在未取全时直接失败，避免交出容易误判的半张清单。
        later = event("june-3", "2026-12-01T08:00:00+08:00")
        first = event("june-2")
        rows = {"june": [], "june-1": [], "june-2": [first], "june-3": [later, later]}
        with TemporaryDirectory() as directory, patch.object(monitor.time, "time", return_value=stamp(2, 0)), \
             patch.object(monitor, "collect_hosts", side_effect=[rows, {"june": []}]) as collect:
            root = Path(directory)
            setup_coordinator(root)
            out = StringIO()
            monitor.export_details(root, date(2026, 12, 1), out)
            result = list(csv.DictReader(StringIO(out.getvalue())))
            self.assertEqual([row["entity"] for row in result], ["june-2", "june-3", "june-3"])
            self.assertEqual("2026-11-30", result[0]["delivery_date"])
            empty = StringIO()
            with self.assertRaises(RuntimeError):
                monitor.export_details(root, date(2026, 12, 1), empty)
            self.assertEqual("", empty.getvalue())
            self.assertEqual((stamp(1, 0), stamp(2, 0)), collect.call_args.args[2]["june-3"])

    def test_remote_collector_does_not_read_caller_input(self):
        # 运维可在同一 SSH here-doc 中运行采集，SSH 子进程不能读走调用方输入。
        row = {"entity": "june-3", "start": 1, "end": 2, **totals()}
        with patch.object(monitor.subprocess, "run", return_value=Mock(stdout=json.dumps(row))) as run:
            self.assertEqual(row, monitor.collect_target(Path("/tmp"), "june-3", "192.0.2.3", (1, 2)))
            self.assertEqual(monitor.subprocess.DEVNULL, run.call_args.kwargs["stdin"])
            self.assertEqual(["1", "2"], run.call_args.args[0][-2:])

    def test_collector_only_accepts_fixed_requests(self):
        # 性能入口保留。仅支持本实体的数字范围，并拒绝额外参数或命令分隔符。
        with patch.object(monitor.subprocess, "run") as command, patch.object(monitor, "download_details") as details, \
             patch.object(monitor, "collect", return_value={}) as collect, patch("builtins.print"):
            monitor.dispatch_collection("june-3", "performance")
            self.assertEqual(["sample", "--entity", "june-3"], command.call_args.args[0][-3:])
            monitor.dispatch_collection("june-3", "1 2")
            collect.assert_called_once_with("june-3", 1, 2)
            monitor.dispatch_collection("june-3", "details 1 2")
            details.assert_called_once_with("june-3", 1, 2)
            for forbidden in ("performance --entity june", "performance; id", " performance", "performance\n",
                              "details 1 2 3", "details 1 2; id", "1 2 0 0"):
                with self.assertRaises(ValueError):
                    monitor.dispatch_collection("june-3", forbidden)

    def test_publish_keeps_pending_until_integer_acknowledgement(self):
        # HTTP 200 加企业微信整数 errcode=0 才标记当日已报，响应不符保留原文。
        with TemporaryDirectory() as directory, patch("builtins.print"):
            path = Path(directory) / "daily-report.json"
            state = {"day": "2026-12-01", "sent": None, "pending": {"kind": "alert", "text": "observed"}}
            monitor.save_state(path, state)
            response = Mock(status=200)
            connection = Mock()
            connection.getresponse.return_value = response
            response.read.side_effect = [b'{"errcode":false}', b'{"errcode":0}']
            with patch.object(monitor.http.client, "HTTPSConnection", return_value=connection):
                with self.assertRaises(RuntimeError):
                    monitor.flush_pending(path, state, "/path")
                self.assertIsNotNone(json.loads(path.read_text())["pending"])
                monitor.flush_pending(path, state, "/path")
            self.assertIsNone(json.loads(path.read_text())["pending"])
            self.assertEqual("alert", json.loads(path.read_text())["sent"])


if __name__ == "__main__":
    unittest.main()
