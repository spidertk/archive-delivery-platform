"""保护 FTP 传输和独立运维的并发边界。"""
import fcntl
import hashlib
from contextlib import contextmanager
from pathlib import Path


def directory_entries(ftp, directory, selected=None):
    """只信任 MLSD 的文件类型，不跟随链接或猜测 LIST 格式。"""
    entries = []
    for name, facts in ftp.mlsd(directory):
        kind = facts.get("type", "")
        if kind in {"cdir", "pdir"} or (selected is not None and name != selected):
            continue
        if not name or name in {".", ".."} or any(c in name for c in "/\\\r\n") or kind not in {"dir", "file"}:
            raise ValueError("Unsafe or unsupported FTP directory entry")
        entries.append((name, kind))
    # MLSD 会切到 ASCII；后续 SIZE 和 RETR 使用二进制模式。
    ftp.voidcmd("TYPE I")
    return entries


def account_lock_path(request):
    """从实际 FTP 路由生成唯一锁路径，上传和日期清理使用同一锁文件。"""
    identity = "\0".join(str(request[key]) for key in ("host", "port", "username", "rootPath"))
    key = hashlib.sha256(identity.encode()).hexdigest()
    return Path(request["retentionRoot"]) / (key + ".lock")


@contextmanager
def hold_account_transfer(request):
    """传输持同机共享账户锁；独立运维须用同一把锁排他，节点本身不执行目录清理。"""
    path = account_lock_path(request)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_SH)
        yield
