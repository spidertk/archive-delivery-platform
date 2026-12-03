import ftplib
import datetime
import hashlib
import fcntl
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).parent))
import ftp_download_verify as node
from ftp_retention import hold_account_transfer
import ftp_policy
from ftp_capacity import reserve_capacity


class FileFtp:
    """本地文件模拟 FTP 协议结果，验证删除边界和真实字节校验，不访问业务服务。"""
    def __init__(self, root):
        self.root = root
        self.retrievals = 0
        self.fail_retrieval = False

    def path(self, value):
        return self.root / value.lstrip("/")

    def connect(self, *args, **kwargs): pass
    def login(self, *args): pass
    def voidcmd(self, *args): pass
    def quit(self): pass
    def close(self): pass

    def mlsd(self, value):
        for path in self.path(value).iterdir():
            kind = "OS.unix=slink" if path.is_symlink() else "dir" if path.is_dir() else "file"
            yield path.name, {"type": kind}

    def size(self, value):
        path = self.path(value)
        if not path.is_file():
            raise ftplib.error_perm("550 not found")
        return path.stat().st_size

    def mkd(self, value):
        try:
            self.path(value).mkdir()
        except FileExistsError:
            raise ftplib.error_perm("550 directory exists")

    def storbinary(self, command, stream):
        self.path(command.removeprefix("STOR ")).write_bytes(stream.read())

    def retrbinary(self, command, callback, blocksize=8192):
        self.retrievals += 1
        if self.fail_retrieval:
            callback(b"incomplete")
            raise ConnectionError("interrupted")
        callback(self.path(command.removeprefix("RETR ")).read_bytes())

    def rename(self, source, target):
        self.path(source).rename(self.path(target))

    def delete(self, value):
        self.path(value).unlink()

    def rmd(self, value):
        self.path(value).rmdir()


class FtpNodeTest(unittest.TestCase):
    def setUp(self):
        # 业务时间单独覆盖，普通协议测试不依赖执行时间。
        download_window = patch.object(node, "download_window_retry_seconds", return_value=0)
        download_window.start()
        self.addCleanup(download_window.stop)
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        remote = self.root / "remote"
        remote.mkdir()
        self.ftp = FileFtp(remote)
        source = self.root / "source.tar.gz"
        source.write_bytes(b"verified archive bytes")
        self.request = {
            "host": "ftp-test", "port": 21, "username": "test", "password": "test-secret",
            "rootPath": "/", "remotePath": "2026-11-21/batch_0000001.tar.gz",
            "sourcePath": str(source), "downloadPath": str(self.root / "downloads" / "batch_0000001.tar.gz"),
            "expectedSize": source.stat().st_size, "expectedSha256": hashlib.sha256(source.read_bytes()).hexdigest(),
            "deliveryDate": "2026-11-21", "retentionRoot": str(self.root / "locks")}

    def tearDown(self):
        self.temp.cleanup()

    def write_remote(self, path, content=b"old"):
        target = self.ftp.path(path)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(content)

    def transfer(self):
        with patch.object(node.ftplib, "FTP", return_value=self.ftp):
            return node.transfer(self.request)

    def test_capacity_counts_active_reservations_and_allows_retry_at_limit(self):
        # 未开始 STOR 的活动预留也占一位，完成文件及 partial 不再重复计数。
        first = dict(self.request)
        second = dict(first, remotePath="2026-11-21/batch_0000002.tar.gz")
        third = dict(first, remotePath="2026-11-21/batch_0000003.tar.gz")
        with reserve_capacity(self.ftp, first, maximum=2) as a:
            with reserve_capacity(self.ftp, second, maximum=2) as b:
                with reserve_capacity(self.ftp, third, maximum=2) as c:
                    self.assertTrue(a.granted and b.granted)
                    self.assertFalse(c.granted)
        self.write_remote(first["remotePath"])
        self.write_remote(second["remotePath"]+".partial")
        with reserve_capacity(self.ftp, first, maximum=2) as retry:
            self.assertTrue(retry.granted and retry.final_exists)
        with reserve_capacity(self.ftp, third, maximum=2) as full:
            self.assertFalse(full.granted)

    def test_capacity_ignores_locked_claim_that_has_not_reached_admission(self):
        # 复现另一 Worker 已取得包锁但仍在等待容量锁的窗口，未写完的记录不能导致 JSON 错误。
        import ftp_capacity as capacity
        identity='\0'.join(str(self.request[k]) for k in ('host','port','username','rootPath'))
        directory=Path(self.request['retentionRoot'])/(hashlib.sha256(identity.encode()).hexdigest()+'.capacity')
        directory.mkdir(parents=True)
        for incomplete in ('','{"remotePath":'):
            with (directory/'waiting.claim').open('w+') as pending:
                pending.write(incomplete);pending.flush();fcntl.flock(pending,fcntl.LOCK_EX)
                with capacity.reserve_capacity(self.ftp,self.request,maximum=1) as granted:
                        self.assertTrue(granted.granted)

    def test_capacity_counts_only_packages_and_active_claims_for_the_bound_date(self):
        other = dict(self.request, remotePath="2026-11-21/batch_0000002.tar.gz")
        old = dict(self.request, deliveryDate="2026-11-20", remotePath="2026-11-20/active.tar.gz")
        self.write_remote("2026-11-20/already-delivered.tar.gz")
        self.write_remote("2026-11-21/readme.txt")
        with reserve_capacity(self.ftp, old, maximum=2), reserve_capacity(self.ftp, self.request, maximum=1) as first:
            self.assertTrue(first.granted)
            with reserve_capacity(self.ftp, other, maximum=1) as full:
                self.assertFalse(full.granted)
        with reserve_capacity(self.ftp, other, maximum=1) as again:
            self.assertTrue(again.granted)
        self.assertTrue(self.ftp.path("2026-11-20/already-delivered.tar.gz").exists())

    def test_final_and_same_package_partial_share_one_slot(self):
        name = self.request["remotePath"]
        self.write_remote(name)
        self.write_remote(name + ".partial")
        other = dict(self.request, remotePath="2026-11-21/batch_0000002.tar.gz")
        with reserve_capacity(self.ftp, other, maximum=2) as second:
            self.assertTrue(second.granted)

    def test_upload_preserves_other_dates_and_ordinary_files_outside_protection(self):
        unchecked = ["2026-11-19/nested/a.tar.gz", "2026-11-22/b.tar.gz",
                     "2026-11-21/keep.tar.gz", "operator-evidence/keep.txt", "2026-02-30/invalid-date.txt"]
        for path in unchecked:
            self.write_remote(path)
        self.assertEqual(self.request["expectedSha256"], self.transfer()["sha256"])
        self.assertEqual(1, self.ftp.retrievals)
        for path in unchecked:
            self.assertEqual(b"old", self.ftp.path(path).read_bytes())

    def test_upload_preserves_published_path_with_nested_date(self):
        self.request["remotePath"] = "delivery-1/2026-11-21/entity-1/batch_0000001.tar.gz"
        self.assertEqual(self.request["expectedSha256"], self.transfer()["sha256"])
        self.assertTrue(self.ftp.path(self.request["remotePath"]).is_file())

    def test_download_window_defers_replacing_an_existing_partial(self):
        name = self.request["remotePath"]
        self.write_remote(name + ".partial", b"unfinished")
        protected_at = datetime.datetime(2026, 12, 2, 9, 30, tzinfo=ftp_policy.BEIJING)
        with patch.object(node, "download_window_retry_seconds",
                          side_effect=lambda: ftp_policy.download_window_retry_seconds(protected_at)):
            self.assertEqual({"status": "DOWNLOAD_WINDOW_WAIT", "retryAfterSeconds": 1800}, self.transfer())
        self.assertEqual(b"unfinished", self.ftp.path(name + ".partial").read_bytes())
        self.assertFalse(self.ftp.path(name).exists())
        self.assertEqual(self.request["expectedSha256"], self.transfer()["sha256"])
        self.assertFalse(self.ftp.path(name + ".partial").exists())

    def test_download_window_keeps_partial_after_an_interrupted_new_upload(self):
        self.ftp.fail_retrieval = True
        name = self.request["remotePath"]
        with patch.object(node, "download_window_retry_seconds", return_value=600):
            with self.assertRaises(ConnectionError):
                self.transfer()
        self.assertFalse(self.ftp.path(name).exists())
        self.assertEqual(Path(self.request["sourcePath"]).read_bytes(), self.ftp.path(name + ".partial").read_bytes())
        self.assertFalse(list((self.root / "downloads").glob("*.partial")))

    def test_download_window_allows_new_publication_and_read_only_verification(self):
        with patch.object(node, "download_window_retry_seconds", return_value=600), \
                patch.object(node.ftplib, "FTP", return_value=self.ftp):
            result = node.transfer(self.request)
            checked = node.transfer(self.request, verify_only=True)
        self.assertEqual(self.request["expectedSha256"], checked["sha256"])
        self.assertEqual(checked["uri"], result["uri"])
        self.assertFalse(list(self.ftp.root.rglob("*.partial")))

    def test_matching_final_and_stale_partial_remain_untouched_until_window_ends(self):
        name = self.request["remotePath"]
        content = Path(self.request["sourcePath"]).read_bytes()
        self.write_remote(name, content)
        self.write_remote(name + ".partial", b"unfinished")
        with patch.object(node, "download_window_retry_seconds", return_value=1):
            self.assertEqual("DOWNLOAD_WINDOW_WAIT", self.transfer()["status"])
        self.assertEqual(content, self.ftp.path(name).read_bytes())
        self.assertEqual(b"unfinished", self.ftp.path(name + ".partial").read_bytes())
        self.assertEqual(self.request["expectedSha256"], self.transfer()["sha256"])
        self.assertFalse(self.ftp.path(name + ".partial").exists())

    def test_read_only_verification_rejects_remote_partial_beside_good_final(self):
        name = self.request["remotePath"]
        content = Path(self.request["sourcePath"]).read_bytes()
        self.write_remote(name, content)
        self.write_remote(name + ".partial", b"unfinished")
        with patch.object(node.ftplib, "FTP", return_value=self.ftp):
            with self.assertRaisesRegex(ValueError, "staging file remains"):
                node.transfer(self.request, verify_only=True)
        self.assertEqual(content, self.ftp.path(name).read_bytes())
        self.assertEqual(b"unfinished", self.ftp.path(name + ".partial").read_bytes())

    def test_same_name_different_sha_is_never_overwritten(self):
        content = b"x" * self.request["expectedSize"]
        self.write_remote(self.request["remotePath"], content)
        with self.assertRaisesRegex(ValueError, "SHA mismatch"):
            self.transfer()
        self.assertEqual(self.ftp.path(self.request["remotePath"]).read_bytes(), content)
        self.assertFalse(list(self.root.rglob("*.partial")))

    def test_interrupted_upload_does_not_publish_final_or_leave_partial(self):
        self.ftp.fail_retrieval = True
        with self.assertRaises(ConnectionError):
            self.transfer()
        self.assertFalse(self.ftp.path(self.request["remotePath"]).exists())
        self.assertFalse(list(self.root.rglob("*.partial")))

    def test_day_capacity_ignores_other_directory_links_and_rejects_target_links(self):
        self.write_remote("2026-11-19/regular.txt")
        self.ftp.path("evidence").symlink_to(self.ftp.path("2026-11-19"))
        self.transfer()
        self.ftp.path("2026-11-22").symlink_to(self.ftp.path("2026-11-19"))
        self.request.update(deliveryDate="2026-11-22", remotePath="2026-11-22/batch_0000001.tar.gz")
        with self.assertRaisesRegex(ValueError, "unsupported"):
            self.transfer()
        self.assertEqual(b"old", self.ftp.path("2026-11-19/regular.txt").read_bytes())

    def test_unsafe_date_or_path_cannot_upload(self):
        self.write_remote("2026-11-19/keep.tar.gz")
        for value in ["2026-11-20/a.tar.gz", "../2026-11-21/a.tar.gz", "2026-11-21/a\nDELE x"]:
            self.request["remotePath"] = value
            with self.assertRaises(ValueError):
                self.transfer()
            self.assertTrue(self.ftp.path("2026-11-19/keep.tar.gz").exists())

    def test_independent_verification_cannot_repair_a_missing_remote_file(self):
        with patch.object(node.ftplib, "FTP", return_value=self.ftp):
            with self.assertRaisesRegex(ValueError, "missing during read-only"):
                node.transfer(self.request, verify_only=True)
        self.assertFalse(list(self.ftp.root.iterdir()))

    def test_independent_verification_streams_bytes_without_local_archive(self):
        self.write_remote(self.request["remotePath"], Path(self.request["sourcePath"]).read_bytes())
        with patch.object(node.ftplib, "FTP", return_value=self.ftp):
            result = node.transfer(self.request, verify_only=True)
        self.assertEqual(self.request["expectedSha256"], result["sha256"])
        self.assertFalse(Path(self.request["downloadPath"]).exists())
        self.assertEqual(1, self.ftp.retrievals)

    def test_independent_verification_rejects_same_size_corruption(self):
        self.write_remote(self.request["remotePath"], b"x" * self.request["expectedSize"])
        with patch.object(node.ftplib, "FTP", return_value=self.ftp):
            with self.assertRaisesRegex(ValueError, "SHA mismatch"):
                node.transfer(self.request, verify_only=True)
        self.assertFalse(Path(self.request["downloadPath"]).exists())

    def test_exclusive_maintenance_lock_waits_for_active_transfer(self):
        identity = "\0".join(str(self.request[key]) for key in ("host", "port", "username", "rootPath"))
        lock_name = hashlib.sha256(identity.encode()).hexdigest() + ".lock"
        started, finished = threading.Event(), threading.Event()

        def acquire_exclusive():
            # 独立运维只能在当前上传释放同账户共享锁后进入排他段。
            with (Path(self.request["retentionRoot"]) / lock_name).open("a") as lock:
                started.set()
                fcntl.flock(lock, fcntl.LOCK_EX)
                finished.set()

        with hold_account_transfer(self.request):
            worker = threading.Thread(target=acquire_exclusive)
            worker.start()
            self.assertTrue(started.wait(2))
            self.assertFalse(finished.wait(0.1))
        worker.join(3)
        self.assertTrue(finished.is_set())


class RetentionWindowTest(unittest.TestCase):
    def test_download_window_includes_two_and_excludes_ten_in_beijing(self):
        # 凌晨业务方下载时段按北京时间计算，不受运行机器 UTC 本地日历影响。
        utc = datetime.timezone.utc
        self.assertEqual(0, ftp_policy.download_window_retry_seconds(datetime.datetime(2026, 12, 1, 17, 59, 59, tzinfo=utc)))
        self.assertEqual(28800, ftp_policy.download_window_retry_seconds(datetime.datetime(2026, 12, 1, 18, tzinfo=utc)))
        self.assertEqual(10800, ftp_policy.download_window_retry_seconds(datetime.datetime(2026, 12, 1, 23, tzinfo=utc)))
        self.assertEqual(1, ftp_policy.download_window_retry_seconds(datetime.datetime(2026, 12, 2, 1, 59, 59, 900000, tzinfo=utc)))
        self.assertEqual(0, ftp_policy.download_window_retry_seconds(datetime.datetime(2026, 12, 2, 2, tzinfo=utc)))

    def test_ftp_protection_rejects_an_unbound_local_clock(self):
        with self.assertRaisesRegex(ValueError, "timezone-aware"):
            ftp_policy.download_window_retry_seconds(datetime.datetime(2026, 11, 26, 7))


if __name__ == "__main__":
    unittest.main()
