#!/usr/bin/env python3
import ftplib
import hashlib
import json
import os
import sys
from pathlib import Path, PurePosixPath
from ftp_policy import download_window_retry_seconds
from ftp_retention import hold_account_transfer
from ftp_capacity import reserve_capacity

REQUIRED = {"host", "port", "username", "password", "rootPath", "remotePath", "sourcePath",
            "downloadPath", "expectedSize", "expectedSha256", "deliveryDate", "retentionRoot"}


def sha256(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def make_remote_directories(ftp, root, relative):
    current = root.rstrip("/")
    for part in relative.parts[:-1]:
        current = (current + "/" + part).replace("//", "/")
        try:
            ftp.mkd(current)
        except ftplib.error_perm as error:
            if not str(error).startswith("550"):
                raise


def remote_size(ftp, remote):
    try:
        return ftp.size(remote)
    except ftplib.error_perm as error:
        if not str(error).startswith("550"):
            raise
        return None


def remote_matches(ftp, remote, expected_size, expected_sha):
    """返回已存在文件的完整匹配结果，缺失时才允许发布新文件名。"""
    size = remote_size(ftp, remote)
    if size is None:
        return None
    if size != expected_size:
        return False
    digest = hashlib.sha256()
    ftp.retrbinary("RETR " + remote, digest.update)
    return digest.hexdigest() == expected_sha


def discard_remote_partial(ftp, path):
    """每次 DELE 前复核业务时钟，下载窗口内将清理交给 07:00 后的重试。"""
    retry_after = download_window_retry_seconds()
    if not retry_after:
        ftp.delete(path)
    return retry_after


def download_window_wait(seconds):
    return {"status": "DOWNLOAD_WINDOW_WAIT", "retryAfterSeconds": seconds}


def transfer(request, verify_only=False):
    """FTP 同名不同 SHA 永不覆盖；下载核验通过后才从 .partial 原子封存最终文件。"""
    if set(request) != REQUIRED:
        raise ValueError("FTP request fields do not match the fixed contract")
    source = Path(request["sourcePath"]).resolve(strict=True)
    if not source.is_file() or source.stat().st_size != request["expectedSize"] or sha256(source) != request["expectedSha256"]:
        raise ValueError("Verified OSS copy does not match expected size/SHA")
    remote = PurePosixPath(request["remotePath"])
    if remote.is_absolute() or ".." in remote.parts or any(c in str(remote) for c in "\\\r\n") or len(remote.parts) < 2:
        raise ValueError("Unsafe FTP remote path")
    root = PurePosixPath(request["rootPath"])
    if not root.is_absolute() or ".." in root.parts or any(c in str(root) for c in "\\\r\n"):
        raise ValueError("Unsafe FTP root path")
    remote_full = str(root / remote).replace("//", "/")
    download = Path(request["downloadPath"]).resolve()
    if download.name != remote.name:
        raise ValueError("FTP download file name differs from artifact")
    download.parent.mkdir(parents=True, exist_ok=True)
    partial = download.with_name(download.name + ".partial")
    ftp = ftplib.FTP()
    try:
        ftp.connect(request["host"], int(request["port"]), timeout=30)
        ftp.login(request["username"], request["password"])
        ftp.voidcmd("TYPE I")
        print(f"FTP_CONNECTED host={request['host']} rootPath={root} remotePath={remote_full}", flush=True)
        if verify_only:
            return verify_existing(ftp, request, remote_full)
        with hold_account_transfer(request):
            # 容量只检查当前交付日；独立运维与传输共享账户锁，上传流程不处理历史成品。
            with reserve_capacity(ftp, request) as reservation:
                if not reservation.granted:
                    return {"status": "CAPACITY_WAIT", "retryAfterSeconds": 60}
                return transfer_verified(ftp, request, source, remote, root, remote_full, download, partial,
                                         reservation)
    finally:
        try:
            ftp.quit()
        except Exception:
            ftp.close()


def verify_existing(ftp, request, remote_full):
    """独立回验完整读取远端字节，仅累计 size/SHA；不写本地副本或修复任何远端文件。"""
    try:
        size = ftp.size(remote_full)
    except ftplib.error_perm as error:
        raise ValueError("FTP artifact is missing during read-only verification") from error
    if size != request["expectedSize"]:
        raise ValueError("FTP remote exists with different size or SHA")
    digest = hashlib.sha256()
    received = 0

    # RETR 回调只处理真实收到的块，截断、错误 SHA 和断连都不能形成成功证据。
    def consume(block):
        nonlocal received
        digest.update(block)
        received += len(block)

    ftp.retrbinary("RETR " + remote_full, consume, blocksize=1024 * 1024)
    if received != size or digest.hexdigest() != request["expectedSha256"]:
        raise ValueError("FTP download size/SHA mismatch")
    # 外验的 NO_PARTIAL 也检查同包远端暂存，读到遗留文件时原样保留并停止出具收据。
    if remote_size(ftp, remote_full + ".partial") is not None:
        raise ValueError("FTP staging file remains after publication")
    return {"uri": "ftp://" + request["host"] + remote_full,
            "sizeBytes": received, "sha256": digest.hexdigest()}


def transfer_verified(ftp, request, source, remote, root, remote_full, download, partial, reservation):
    """一次 RETR 同时完成远端 SHA 与本地回验，只有完整文件才原子发布。"""
    existing_size = remote_size(ftp, remote_full)
    if reservation.final_exists and existing_size is None:
        raise ValueError("FTP final file listed but not readable by SIZE")
    if existing_size is not None and existing_size != request["expectedSize"]:
        raise ValueError("FTP remote exists with different size or SHA")
    remote_partial = remote_full + ".partial"
    retrieval_path = remote_full
    upload_started = False
    try:
        if existing_size is None:
            make_remote_directories(ftp, str(root), remote)
            # STOR 会截断同名暂存文件。持同包预留锁先清除旧暂存，保护窗口则等待重试。
            if reservation.partial_exists:
                retry_after = discard_remote_partial(ftp, remote_partial)
                if retry_after:
                    return download_window_wait(retry_after)
            upload_started = True
            with source.open("rb") as stream:
                ftp.storbinary("STOR " + remote_partial, stream)
            retrieval_path = remote_partial
        with partial.open("wb") as stream:
            ftp.retrbinary("RETR " + retrieval_path, stream.write)
        if partial.stat().st_size != request["expectedSize"] or sha256(partial) != request["expectedSha256"]:
            raise ValueError("FTP download size/SHA mismatch")
        if existing_size is None:
            # 重试竞争时也不覆盖已存在的不同内容；正常路径仅一次 RETR。
            concurrent = remote_matches(ftp, remote_full, request["expectedSize"], request["expectedSha256"])
            if concurrent is False:
                raise ValueError("FTP remote exists with different size or SHA")
            if concurrent is None:
                ftp.rename(remote_partial, remote_full)
            else:
                retry_after = discard_remote_partial(ftp, remote_partial)
                if retry_after:
                    partial.unlink(missing_ok=True)
                    return download_window_wait(retry_after)
            upload_started = False
            print(f"FTP_UPLOAD_VERIFIED remotePath={remote_full} size={request['expectedSize']} sha256={request['expectedSha256']}", flush=True)
        elif reservation.partial_exists:
            # 仅在最终文件完整匹配后处理本包遗留暂存，等待期间保留两者供后续复核。
            retry_after = discard_remote_partial(ftp, remote_partial)
            if retry_after:
                partial.unlink(missing_ok=True)
                return download_window_wait(retry_after)
        if download.exists():
            if download.stat().st_size != request["expectedSize"] or sha256(download) != request["expectedSha256"]:
                raise ValueError("Local FTP verification target exists with different size or SHA")
            partial.unlink()
        else:
            os.replace(partial, download)
    except Exception:
        partial.unlink(missing_ok=True)
        if upload_started:
            try:
                discard_remote_partial(ftp, remote_partial)
            except ftplib.all_errors:
                pass
        raise
    return {
        "uri": "ftp://" + request["host"] + remote_full,
        "downloadPath": str(download),
        "sizeBytes": download.stat().st_size,
        "sha256": sha256(download)
    }


def preflight(request):
    """预检只验证当前组账户和授权根目录，不创建、删除或修改任何 FTP 文件。"""
    required = {"host", "port", "username", "password", "rootPath"}
    if set(request) != required:
        raise ValueError("FTP preflight fields do not match the fixed contract")
    ftp = ftplib.FTP()
    try:
        ftp.connect(request["host"], int(request["port"]), timeout=15)
        ftp.login(request["username"], request["password"])
        ftp.cwd(request["rootPath"])
        return {"status": "OK"}
    finally:
        try:
            ftp.quit()
        except Exception:
            ftp.close()


def main():
    try:
        if sys.argv[1:] == ["--preflight"]:
            result = preflight(json.load(sys.stdin))
            print(json.dumps(result, ensure_ascii=False))
        else:
            if sys.argv[1:] not in ([], ["--verify-only"]):
                raise ValueError("Unsupported FTP node mode")
            result = transfer(json.load(sys.stdin), verify_only=sys.argv[1:] == ["--verify-only"])
            print("FTP_RESULT " + json.dumps(result, ensure_ascii=False))
    except Exception as error:
        print(type(error).__name__ + ": " + str(error), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
