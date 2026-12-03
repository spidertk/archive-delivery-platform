"""FTP 文件口径及按厂商登记的波次规划策略。"""
import datetime
import math
from dataclasses import dataclass
from pathlib import PurePosixPath

BEIJING = datetime.timezone(datetime.timedelta(hours=8), "Asia/Shanghai")
DOWNLOAD_START = datetime.time(2)
DOWNLOAD_END = datetime.time(10)
MAX_DAILY_FILES = 6000


def download_window_retry_seconds(now=None):
    """保护已有 FTP 文件；新上传和只读核验仍可执行。"""
    current = now or datetime.datetime.now(BEIJING)
    if current.utcoffset() is None:
        raise ValueError("FTP protection clock must be timezone-aware")
    current = current.astimezone(BEIJING)
    if DOWNLOAD_START <= current.time() < DOWNLOAD_END:
        end = datetime.datetime.combine(current.date(), DOWNLOAD_END, BEIJING)
        return math.ceil((end - current).total_seconds())
    return 0


def date_name(value):
    """目录名必须是规范 ISO 日期，拒绝看似日期但无效的名称。"""
    if not isinstance(value, str):
        return False
    try:
        return datetime.date.fromisoformat(value).isoformat() == value
    except ValueError:
        return False


def delivery_directory(root, remote_path, delivery_date):
    """按任务业务日定位真实日期子树，保留已发布版本的路径层级。"""
    parts = PurePosixPath(remote_path).parts[:-1]
    if not date_name(delivery_date) or delivery_date not in parts:
        raise ValueError("FTP remote path must contain the bound delivery date directory")
    return PurePosixPath(root, *parts[:parts.index(delivery_date) + 1])


def archive_package(file_name):
    """成品和同包 .partial 共用一个文件身份，普通文件不占包数。"""
    name = file_name.removesuffix(".partial")
    return name if name.endswith(".tar.gz") else None


@dataclass(frozen=True)
class AlibabaFtpPolicy:
    max_daily_files: int = MAX_DAILY_FILES

    def daily_directory(self, root, delivery_date):
        return root / delivery_date.isoformat()

    def maintenance_plan(self, delivery_date, existing_dates, observed_at):
        """保护窗外列出早于交付日和北京时间今日的日期候选，实际处置由提交入口执行。"""
        local = datetime.datetime.fromtimestamp(observed_at, BEIJING)
        retry = download_window_retry_seconds(local)
        cutoff = min(delivery_date, local.date().isoformat())
        candidates = sorted({name for name in existing_dates if date_name(name) and name < cutoff})
        start = datetime.time.min if local.time() < DOWNLOAD_START else DOWNLOAD_END
        window_start = datetime.datetime.combine(local.date(), start, BEIJING)
        return {
            "downloadProtected": retry > 0,
            "cleanupWindowOpen": retry == 0,
            "cleanupNotBefore": window_start.isoformat(),
            "candidateDates": candidates if retry == 0 else [],
        }


FTP_PLANNING_POLICIES = {"alibaba": AlibabaFtpPolicy()}


def ftp_planning_policy(vendor_code):
    """厂商必须登记其真实规划规则，未知厂商不会套用 Alibaba 的清理窗口。"""
    try:
        return FTP_PLANNING_POLICIES[vendor_code]
    except KeyError:
        raise ValueError(f"No FTP planning policy registered for vendor {vendor_code}") from None
