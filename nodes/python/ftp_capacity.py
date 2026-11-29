"""同机各 Worker 按 FTP 账户与交付日期共享文件与在途上传名额。"""
import fcntl
import hashlib
import json
from contextlib import contextmanager
from pathlib import Path, PurePosixPath
from typing import NamedTuple
from ftp_policy import MAX_DAILY_FILES, archive_package, delivery_directory
from ftp_retention import directory_entries


class CapacityReservation(NamedTuple):
    granted: bool
    final_exists: bool
    partial_exists: bool


def remote_files(ftp, root, day):
    """只遍历选定日期子树；用父目录的 MLSD 区分目录尚未创建与列表读取失败。"""
    current = PurePosixPath(root)
    for part in day.relative_to(current).parts:
        selected = directory_entries(ftp, str(current), selected=part)
        if not selected:
            return set()
        if selected != [(part, 'dir')]:
            raise ValueError("FTP delivery date path must be a directory")
        current /= part
    result = set()
    pending = [str(day)]
    while pending:
        current = pending.pop()
        for name, kind in directory_entries(ftp, current):
            path = str(PurePosixPath(current) / name)
            if kind == 'dir':
                pending.append(path)
            else:
                result.add(path)
    return result


@contextmanager
def reserve_capacity(ftp, request, maximum=MAX_DAILY_FILES):
    """同账户锁内只计算本业务日，包锁贯穿传输；其他日期的 FTP 文件和预留不占名额。"""
    identity = '\0'.join(str(request[key]) for key in ('host', 'port', 'username', 'rootPath'))
    directory = Path(request['retentionRoot']) / (hashlib.sha256(identity.encode()).hexdigest()+'.capacity')
    directory.mkdir(parents=True, exist_ok=True)
    remote = str(PurePosixPath(request['rootPath']) / request['remotePath'])
    day = delivery_directory(request['rootPath'], request['remotePath'], request['deliveryDate'])
    claim_path = directory / (hashlib.sha256(remote.encode()).hexdigest()+'.claim')
    with claim_path.open('a+') as claim:
        fcntl.flock(claim, fcntl.LOCK_EX)
        with (directory / 'capacity.lock').open('a') as capacity:
            fcntl.flock(capacity, fcntl.LOCK_EX)
            files = remote_files(ftp, request['rootPath'], day)
            used = {name for path in files if (name := archive_package(path))}
            for path in directory.glob('*.claim'):
                if path == claim_path:
                    continue
                with path.open() as other:
                    try:
                        fcntl.flock(other, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    except BlockingIOError:
                        # 只有仍被进程持有的预留计入容量；进程退出留下的文件不会永久占位。
                        try:
                            value = json.loads(other.read())
                        except json.JSONDecodeError:
                            # 包锁可先于容量锁取得；空/中断记录尚未获准，不能当活动预留或令其他上传失败。
                            # 已获准记录只在容量锁内写入，故持此锁的扫描不会读到其半写状态。
                            continue
                        target = value['remotePath']
                        if PurePosixPath(target).is_relative_to(day):
                            used.add(target)
            represented = remote in files or remote+'.partial' in files
            granted = represented or len(used) < maximum
            if granted:
                claim.seek(0)
                claim.truncate()
                json.dump({'remotePath': remote}, claim)
                claim.flush()
        # 持包锁复用实际 MLSD 名单，避免把 SIZE 的 550 误当作已有暂存可覆盖。
        yield CapacityReservation(granted, remote in files, remote+'.partial' in files)
