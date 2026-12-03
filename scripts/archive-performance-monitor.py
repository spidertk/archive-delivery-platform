#!/usr/bin/env python3
"""Sample delivery hosts and send scheduled history progress or persistent fault notifications."""

import argparse
from collections import Counter
import concurrent.futures
from contextlib import ExitStack, contextmanager
import fcntl
import http.client
import importlib.util
import json
import math
import os
from pathlib import Path
import re
import stat
import subprocess
import sys
import tempfile
import time
from datetime import date, datetime, timedelta


SFTP_SPEC = importlib.util.spec_from_file_location(
    "archive_sftp_monitor", Path(__file__).with_name("sftp-download-monitor.py"))
SFTP = importlib.util.module_from_spec(SFTP_SPEC)
SFTP_SPEC.loader.exec_module(SFTP)

# 固定生产 Compose 项目用于排除 docker run/compose run 验收容器。
HOSTS = {
    "june": ("deploy", "group2", 8),
    "june-1": ("archive_jun1_worker", "group3", 4),
    "june-2": ("archive_delivery_production", "group1", 8),
    "june-3": ("archive_jun3_worker", "group4", 4),
}
GIB = 1 << 30
DISK_GUARD = 30 * GIB
CONSECUTIVE = 3
TIMEOUTS = (OSError, ValueError, RuntimeError, KeyError, subprocess.SubprocessError, http.client.HTTPException)
QUEUE_FIELDS = ("ready", "running", "waiting", "retry_wait", "blocked", "paused")
HISTORY_GATE = Path("/opt/archive-delivery-control/history-recovery-2badbbd793e5/release-gate.json")
HISTORY_SUMMARY = Path("/var/lib/archive-history-progress/summary.json")
HISTORY_JOBS = HISTORY_GATE.with_name("jobs")
SHARED_HOME = Path("/opt/archive-history-shared/current")
SHARED_NAME = re.compile(r"history-recovery-[a-f0-9]{12}-june-0000")
SHARED_STAGES = {
    "EXECUTING": "执行中", "VERIFYING": "独立验收中", "VERIFIED": "子单已验收", "PILOT_VERIFIED": "试跑已验收",
    "CAPACITY_HOLD": "等待容量或提交确认", "FTP_PROTECTION_HOLD": "等待 FTP 保护窗口",
    "CHILD_NEEDS_ATTENTION": "子单待处理", "INTEGRITY_HOLD": "事实待核，组停写",
    "WORKER_RECHECK": "Worker 复查", "OPERATION_RECHECK": "控制面复查", "EXHAUSTED": "组已交完", "DRAINED": "组已停写",
}
REPORT_INTERVAL = 30 * 60
TUNING_MIN_SAMPLES = 5
SUMMARY_MAX_AGE = 15 * 60
SUMMARY_LIMIT_BYTES = 64 * 1024
COMPLETION_LIMIT_BYTES = 1024 * 1024
JOBS_SCAN_LIMIT = 4096
JOBS_SCAN_SECONDS = 5
MAX_PACKAGE_BYTES = 100 * 1024 * 1024
MAX_WAVE_PACKAGES = 64
HISTORY_FIELDS = ("verified", "awaitingVerification", "inProgress", "held", "pending", "tracePending")
SHA256 = re.compile(r"[0-9a-f]{64}")
QUEUE_SQL = """
BEGIN READ ONLY;
SELECT COALESCE(jsonb_object_agg(worker_group, to_jsonb(q)-'worker_group'), '{}'::jsonb)
FROM (
    SELECT worker_group,
           count(*) FILTER (WHERE execution_status='READY') AS ready,
           count(*) FILTER (WHERE execution_status='RUNNING') AS running,
           count(*) FILTER (WHERE execution_status='WAITING') AS waiting,
           count(*) FILTER (WHERE execution_status='RETRY_WAIT') AS retry_wait,
           count(*) FILTER (WHERE execution_status='BLOCKED') AS blocked,
           count(*) FILTER (WHERE execution_status='PAUSED') AS paused
    FROM archive_delivery.delivery_task
    WHERE execution_status NOT IN ('SUCCEEDED','EXPIRED','CANCELLED')
    GROUP BY worker_group
) q;
ROLLBACK;
"""


def cpu_counters():
    # 累计前八列已涵盖 guest，重复加最后两列会高估 CPU 时间。
    with Path("/proc/stat").open() as metrics:
        fields = metrics.readline().split()
    if len(fields) < 9 or fields[0] != "cpu":
        raise ValueError("invalid aggregate CPU counters")
    values = tuple(int(value) for value in fields[1:9])
    return sum(values), values[3], values[4]


def cpu_load(before, after):
    total, idle, iowait = (latest - initial for initial, latest in zip(before, after))
    # 某些内核会调整 iowait 累计值，保留有效样本并限制该分量不低于零。
    if total <= 0 or not 0 <= idle <= total:
        raise ValueError("invalid CPU sample interval")
    iowait = max(0, min(total - idle, iowait))
    return round(100 * (total - idle - iowait) / total, 2), round(100 * iowait / total, 2)


def disk_capacity(path):
    usage = os.statvfs(path)
    return {"total_bytes": usage.f_blocks * usage.f_frsize, "free_bytes": usage.f_bavail * usage.f_frsize}


def disk_counters(device):
    # sysfs 的读写扇区均以 512 B 为单位，单独读取目标文件系统所在块设备。
    path = Path("/sys/dev/block") / f"{os.major(device)}:{os.minor(device)}" / "stat"
    try:
        fields = path.read_text().split()
        return tuple(int(fields[i]) for i in (2, 6, 9))
    except (OSError, IndexError, ValueError):
        return None


def disk_load(before, after, seconds):
    if before is None or after is None:
        return None
    read, write, ticks = (latest - initial for initial, latest in zip(before, after))
    if min(read, write, ticks) < 0:
        return None
    return {"read_bytes_s": round(read * 512 / seconds), "write_bytes_s": round(write * 512 / seconds),
            "busy_pct": round(min(100, ticks / (seconds * 10)), 2)}


def workers_and_paths(project):
    # 只读发行项目固定标签、Worker 服务名和 /data 挂载，不读取容器环境或镜像配置。
    form = '{{.Names}}\t{{.Label "com.docker.compose.service"}}'
    rows = subprocess.run(["docker", "ps", "--filter", f"label=com.docker.compose.project={project}",
                           "--filter", "label=com.docker.compose.oneoff=False", "--format", form],
                          check=True, capture_output=True, text=True, timeout=4).stdout.splitlines()
    names = [name for name, service in (row.split("\t", 1) for row in rows)
             if re.fullmatch(r"worker(?:-[0-9]+)?", service)]
    if not names:
        return 0, set()
    if any(not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", name) for name in names):
        raise ValueError("invalid container name")
    form = '{{range .Mounts}}{{if eq .Destination "/data"}}{{println .Source}}{{end}}{{end}}'
    mounts = subprocess.run(["docker", "inspect", "--type", "container", "--format", form, *names],
                            check=True, capture_output=True, text=True, timeout=4).stdout.splitlines()
    paths = {Path(value) for value in mounts if value}
    if not paths or any(not path.is_absolute() for path in paths):
        raise ValueError("worker data mount unavailable")
    return len(names), paths


def sample(entity):
    # 每轮仅两次内核计数器读取和当前卷 statvfs。不同挂载单独采样，避免重复计算同盘 I/O。
    project, _, _ = HOSTS[entity]
    workers, paths = workers_and_paths(project)
    ftp = SFTP.CHROOT / "maasData" / "archive" / entity
    ftp_device = ftp.stat().st_dev
    devices = {ftp_device: ftp}
    for path in sorted(paths):
        devices.setdefault(path.stat().st_dev, path)
    before = cpu_counters()
    since = time.monotonic()
    disk_before = {device: disk_counters(device) for device in devices}
    time.sleep(1)
    busy, iowait = cpu_load(before, cpu_counters())
    elapsed = time.monotonic() - since
    disk = []
    for device, path in devices.items():
        disk.append({"role": "ftp" if device == ftp_device else "worker", **disk_capacity(path),
                     "io": disk_load(disk_before[device], disk_counters(device), elapsed)})
    mem = {}
    for line in Path("/proc/meminfo").read_text().splitlines():
        label, _, value = line.partition(":")
        if label in ("MemTotal", "MemAvailable"):
            mem[label] = int(value.split()[0]) * 1024
    return {"entity": entity, "cpu_busy_pct": busy, "cpu_iowait_pct": iowait, "disks": disk,
            "memory_available_bytes": mem["MemAvailable"], "memory_total_bytes": mem["MemTotal"],
            "ftp_and_worker_share_disk": bool(workers) and len(devices) == 1, "workers": workers}


def fetch_sample(config_dir, entity, address):
    data = SFTP.remote_collection(config_dir, address, ("performance",), 18) if address else sample(entity)
    return validate_host_sample(entity, data)


def validate_host_sample(entity, data):
    # 拒绝错主机或类型不符的回执。群消息只取固定标签及校验后的数值。
    fields = {"entity", "workers", "cpu_busy_pct", "cpu_iowait_pct", "ftp_and_worker_share_disk", "disks",
              "memory_available_bytes", "memory_total_bytes"}
    if (not isinstance(data, dict) or set(data) != fields or data["entity"] != entity
            or type(data["workers"]) is not int or data["workers"] < 0):
        raise ValueError("invalid host sample identity")
    for key in ("cpu_busy_pct", "cpu_iowait_pct"):
        if type(data.get(key)) not in (int, float) or not math.isfinite(data[key]) or not 0 <= data[key] <= 100:
            raise ValueError("invalid CPU sample")
    disks = data["disks"]
    if (not isinstance(disks, list) or not disks or type(data["ftp_and_worker_share_disk"]) is not bool
            or any(not isinstance(d, dict) or set(d) != {"free_bytes", "total_bytes", "io", "role"}
                   or d["role"] not in ("ftp", "worker") for d in disks)):
        raise ValueError("missing disk sample")
    capacity = [(data.get("memory_available_bytes"), data.get("memory_total_bytes"))]
    capacity.extend((d.get("free_bytes"), d.get("total_bytes")) for d in data["disks"])
    if any(type(free) is not int or type(total) is not int or not 0 <= free <= total or total == 0
           for free, total in capacity):
        raise ValueError("invalid host capacity")
    for disk in disks:
        io = disk["io"]
        if io is not None and (not isinstance(io, dict) or set(io) != {"read_bytes_s", "write_bytes_s", "busy_pct"}
                               or any(type(n) not in (int, float) or not math.isfinite(n) or n < 0
                                      for n in io.values()) or io["busy_pct"] > 100):
            raise ValueError("invalid disk I/O sample")
    return data


def queue_counts():
    # 固定中心容器和只读事务，查询未终态索引；不给采集公钥开放 PG。
    return validate_queues(read_center(QUEUE_SQL))


def read_center(sql):
    """Use the fixed private PostgreSQL endpoint and bounded queries from this monitor."""
    result = subprocess.run(["docker", "exec", "-i", "--env", "PGOPTIONS=-c statement_timeout=5000",
                             "archive_delivery_production-postgres-1", "psql", "-XAtq", "-v", "ON_ERROR_STOP=1",
                             "-U", "archive", "-d", "archive_delivery"],
                            input=sql, check=True, capture_output=True, text=True, timeout=8)
    return json.loads(result.stdout)


def validate_queues(counts):
    # 实时和历史队列使用同一允许字段，缺组表示当时没有未终态任务。
    if not isinstance(counts, dict) or any(
            not re.fullmatch(r"group[0-9]+", group) or not isinstance(queue, dict) or set(queue) != set(QUEUE_FIELDS)
            or any(type(n) is not int or n < 0 for n in queue.values()) for group, queue in counts.items()):
        raise ValueError("invalid task count response")
    return counts


def observe(metrics, queues, workers):
    # 未采到证据时只评估采集失败，资源状态需等下一轮有效样本才能消警。
    observed = {"中心/任务队列": "只读查询失败" if queues is None else False}
    for entity, data in metrics.items():
        _, group, _ = HOSTS[entity]
        observed[f"{entity}/只读采集"] = "采集失败" if data is None else False
        if data is not None:
            cpu = data["cpu_busy_pct"]
            wait = data["cpu_iowait_pct"]
            memory = data["memory_available_bytes"] * 100 / data["memory_total_bytes"]
            free = min(d["free_bytes"] for d in data["disks"])
            busy = max((d["io"]["busy_pct"] for d in data["disks"] if d.get("io")), default=0)
            count = data["workers"]
            observed.update({f"{entity}/CPU": f"忙碌 {cpu:.1f}%" if cpu >= 95 else False,
                             f"{entity}/I/O 等待": f"{wait:.1f}%" if wait >= 25 else False,
                             f"{entity}/内存": f"可用 {memory:.1f}%" if memory <= 10 else False,
                             f"{entity}/磁盘": f"最少可用 {free / GIB:.1f} GiB" if free < DISK_GUARD else False,
                             f"{entity}/磁盘忙碌": f"{busy:.1f}%" if busy >= 95 else False,
                             f"{entity}/Worker": f"运行 {count}/{workers[entity]}" if count < workers[entity] else False})
        if queues is not None:
            queue = queues.get(group, dict.fromkeys(QUEUE_FIELDS, 0))
            blocked = queue["blocked"]
            ready = queue["ready"]
            observed[f"{entity}/任务阻塞"] = f"BLOCKED {blocked}" if blocked else False
            observed[f"{entity}/任务停滞"] = f"READY {ready}，RUNNING 0" if ready and not queue["running"] else False
    return observed


def transitions(previous, observed, adjacent):
    # 相同异常只提醒一次，连续三次正常后才允许同一异常再次触发。
    signals = {}
    entered = []
    for key in sorted(previous.keys() | observed.keys()):
        prior = previous.get(key, {})
        active = prior.get("active", False)
        current = observed.get(key)
        count = 0
        if current is not None and bool(current) != active:
            count = (prior.get("count", 0) if adjacent else 0) + 1
            if count >= CONSECUTIVE:
                active = bool(current)
                count = 0
                if active:
                    entered.append(f"{key} {current}")
        if active or count:
            signals[key] = {"active": active, "count": count}
    return signals, entered


def managed_json(path):
    """Open only a bounded, non-symlink file owned and writable solely by the root publisher."""
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
    with os.fdopen(os.open(path, flags), "rb") as stream:
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_uid != 0 or info.st_mode & 0o022:
            raise ValueError("untrusted history report file")
        payload = stream.read(SUMMARY_LIMIT_BYTES + 1)
        if len(payload) > SUMMARY_LIMIT_BYTES:
            raise ValueError("history report file is too large")
    return json.loads(payload)


def history_gate():
    """Enable this campaign only when the center has published a private, approved release gate."""
    try:
        gate = managed_json(HISTORY_GATE)
    except FileNotFoundError:
        return None
    if (not isinstance(gate, dict) or type(gate.get("schemaVersion")) is not int
            or gate["schemaVersion"] != 1
            or any(not isinstance(gate.get(key), str) or not SHA256.fullmatch(gate[key])
                   for key in ("planId", "planIndexSha256"))):
        raise ValueError("invalid history release gate")
    return gate


def production_summary(gate):
    """Bind a private summary and its observation timestamp to the approved plan before displaying counts."""
    summary = managed_json(HISTORY_SUMMARY)
    if (summary["schemaVersion"] != 1 or summary["snapshotMode"] != "生产只读"
            or summary["planId"] != gate["planId"] or summary["planIndexSha256"] != gate["planIndexSha256"]
            or summary["beforeBusinessDate"] != "2026-11-30"):
        raise ValueError("history summary does not match the production release")
    timestamp = summary["observedAt"]
    if not isinstance(timestamp, str):
        raise ValueError("invalid history observation timestamp")
    return summary, datetime.fromisoformat(timestamp.replace("Z", "+00:00"))


def confirmed_history(gate, now):
    """Report production summary counts only when the plan and observation timestamp still match."""
    try:
        summary, stamp = production_summary(gate)
        if stamp.tzinfo is None or not -60 <= now - stamp.timestamp() <= SUMMARY_MAX_AGE:
            return None, "原交付单进度台账未及时更新，本轮进度待确认。"
        counts = {key: summary["packages"][key] for key in HISTORY_FIELDS}
        if (type(summary["historicalPackages"]) is not int or summary["historicalPackages"] <= 0
                or any(type(number) is not int or number < 0 for number in counts.values())
                or sum(counts.values()) != summary["historicalPackages"]
                or any(type(summary[field]) is not bool for field in
                       ("controllerHasAttentionMarker", "controllerDrainRequested"))):
            raise ValueError("inconsistent history summary counts")
    except (OSError, ValueError, KeyError, TypeError, OverflowError):
        return None, "原交付单进度台账暂不可用，本轮进度待确认。"
    remaining = summary["historicalPackages"] - counts["verified"]
    progress = (f"原历史包已通过独验和交付成品核验 {counts['verified']:,}/{summary['historicalPackages']:,}"
                f"（{counts['verified'] / summary['historicalPackages']:.1%}），待完成 {remaining:,} 包。")
    stages = (f"在途 {counts['inProgress']:,} · 生产终态待独验 {counts['awaitingVerification']:,}"
              f" · 待受理 {counts['pending']:,} · 暂停 {counts['held']:,}"
              f" · 原料待追溯 {counts['tracePending']:,}")
    observed_at = stamp.astimezone(SFTP.BUSINESS_TZ).strftime("%m-%d %H:%M")
    status = (" · 协调器待处理" if summary["controllerHasAttentionMarker"] else
              " · 协调器正在停写" if summary["controllerDrainRequested"] else "")
    return remaining == 0, "\n".join((progress, stages, f"进度快照 {observed_at}{status}"))


def machine_progress(now, *, shared_active=False):
    """Keep current business-day counts unavailable until the first verified snapshot after cutover."""
    gate = history_gate()
    if gate is None:
        raise ValueError("active history recovery release gate is unavailable")
    summary, stamp = production_summary(gate)
    if stamp.tzinfo is None or now - stamp.timestamp() < -60 or (now - stamp.timestamp() > SUMMARY_MAX_AGE
            and not (shared_active and summary["controllerDrainRequested"] is True)):
        raise ValueError("machine delivery snapshot is stale")
    progress = summary["machineDelivery"]
    day = date.fromisoformat(progress["businessDate"])
    ends_at = datetime.fromisoformat(progress["dayEndsAt"])
    rows = progress["hosts"]
    keys = {"plannedTotal", "plannedToday", "verifiedToday"}
    if (ends_at.tzinfo is None or stamp >= ends_at or not isinstance(rows, dict) or set(rows) != set(HOSTS)
            or any(not isinstance(row, dict) or set(row) != keys
                   or any(type(value) is not int or value < 0 for value in row.values())
                   or row["verifiedToday"] > row["plannedToday"] for row in rows.values())
            or any(type(summary[key]) is not bool for key in ("controllerHasAttentionMarker", "controllerDrainRequested"))):
        raise ValueError("invalid machine delivery snapshot")
    notices = []
    if summary["controllerHasAttentionMarker"]:
        notices.append("协调器已停写，原单与验收证据待核对")
    if summary["controllerDrainRequested"]:
        notices.append("协调器处于人工停写")
    current = now < ends_at.timestamp()
    if not current:
        notices.append("已切换业务日，今日交付数据等待新快照")
    return day if current else None, stamp, rows, notices


def shared_release():
    """An unpublished shared release leaves the original inspection entirely active."""
    try:
        release = managed_json(SHARED_HOME / "release.json")
    except FileNotFoundError:
        return None
    if not (type(release["parentId"]) is int and 0 < release["parentId"] < 2**63
            and SHARED_NAME.fullmatch(release["parentBatch"])):
        raise ValueError("invalid shared inspection release")
    return release


def shared_status(entity, now):
    """Read the accepted group's cumulative verification boundary and its latest stage."""
    try:
        row = managed_json(SHARED_HOME / "state" / entity / "status.json")
        stamp = datetime.fromisoformat(row["observedAt"])
        if (row["target"] != entity or row["group"] != HOSTS[entity][1] or row["state"] not in SHARED_STAGES
                or stamp.tzinfo is None or stamp.timestamp() > now + 60
                or any(type(row[key]) is not int or not 0 <= row[key] < 2**63 for key in
                       ("plannedPackages", "verifiedPackages", "lastVerifiedDeliveryId"))
                or row["verifiedPackages"] > row["plannedPackages"]
                or bool(row["verifiedPackages"]) != bool(row["lastVerifiedDeliveryId"])):
            raise ValueError("invalid shared group status")
    except (OSError, ValueError, KeyError, TypeError, OverflowError):
        return None
    return row, stamp


def shared_machine_counts(release, day, statuses):
    """Count actual legacy tasks, shared plan and issued tasks from one root-scoped PG snapshot."""
    bounds = ", ".join(f"('{entity}', {status[0]['lastVerifiedDeliveryId'] if status else 0})"
                       for entity, status in statuses.items())
    return read_center(f"""
    BEGIN READ ONLY;
    WITH limits(entity, verified_through) AS (VALUES {bounds}),
    shared_parent AS (
      SELECT delivery_id FROM archive_delivery.delivery_submit
      WHERE submission_type='BATCH_CREATE' AND delivery_id={release['parentId']}
        AND delivery_batch='{release['parentBatch']}' AND discovery_completed_at IS NOT NULL
    ), parents AS (
      SELECT delivery_id, true AS shared FROM shared_parent
      UNION ALL SELECT delivery_id, false AS shared FROM archive_delivery.delivery_submit
      WHERE submission_type='BATCH_CREATE' AND delivery_batch ~ '^history-recovery-2badbbd793e5-june(-[123])?-[0-9]{{4}}$'
    ), shared_plan AS (
      SELECT b.entity_code,count(*) AS packages FROM archive_delivery.delivery_batch b
      JOIN shared_parent p ON p.delivery_id=b.batch_delivery_id WHERE b.source_seq=1 GROUP BY b.entity_code
    ), tasks AS (
      SELECT t.entity_code,t.delivery_id,t.delivery_date,t.execution_status,p.shared
      FROM parents p JOIN archive_delivery.delivery_submit s ON s.batch_delivery_id=p.delivery_id
      JOIN archive_delivery.delivery_task t ON t.delivery_id=s.delivery_id
      WHERE s.submission_type='BATCH_SUBMIT' AND t.execution_status NOT IN ('EXPIRED','CANCELLED')
    ), facts AS (
      SELECT l.entity,
        COALESCE(plan.packages,0) AS shared_planned,
        count(*) FILTER (WHERE NOT t.shared) AS legacy_planned,
        count(*) FILTER (WHERE NOT t.shared AND t.delivery_date=DATE '{day}') AS legacy_today,
        count(*) FILTER (WHERE t.shared AND t.delivery_date=DATE '{day}') AS shared_today,
        count(*) FILTER (WHERE t.shared AND t.delivery_date=DATE '{day}' AND t.execution_status='SUCCEEDED'
          AND t.delivery_id<=l.verified_through) AS shared_verified_today
      FROM limits l LEFT JOIN tasks t ON t.entity_code=l.entity LEFT JOIN shared_plan plan ON plan.entity_code=l.entity
      GROUP BY l.entity,l.verified_through,plan.packages
    )
    SELECT jsonb_object_agg(entity,to_jsonb(f)-'entity') FROM facts f HAVING EXISTS (SELECT 1 FROM shared_parent);
    ROLLBACK;
    """)


def merge_shared_progress(release, now, prior_day, prior):
    """Show shared progress alongside confirmed legacy output without counting its retired backlog twice."""
    local = datetime.fromtimestamp(now, SFTP.BUSINESS_TZ)
    day = local.date() - timedelta(days=int(local.hour < 2))
    try:
        binding = managed_json(SHARED_HOME / "state" / "release-binding.json")
    except FileNotFoundError:
        binding = None
    statuses = {entity: shared_status(entity, now) if binding == release else None for entity in HOSTS}
    facts = shared_machine_counts(release, day, statuses)
    rows, notices = {}, ["共享父单的今日计划按已受理并生成任务的包统计，下一波按执行机资源滚动。"]
    for entity, status in statuses.items():
        row = facts[entity]
        rows[entity] = {"plannedTotal": row["legacy_planned"] + row["shared_planned"],
                        "plannedToday": row["legacy_today"] + row["shared_today"]}
        if (prior_day == day or not row["legacy_today"]) and (status or not row["shared_today"]):
            old_count = prior[entity]["verifiedToday"] if prior_day == day else 0
            rows[entity]["verifiedToday"] = old_count + row["shared_verified_today"]
        if status:
            detail, observed = status
            accepted = f" · 子单 {detail['deliveryId']}" if type(detail.get("deliveryId")) is int else ""
            error_codes = detail.get("errorCodes", [])
            errors = " · " + "/".join(error_codes) if isinstance(error_codes, list) and error_codes and all(
                isinstance(code, str) and re.fullmatch(r"[A-Z0-9_]{1,128}", code) for code in error_codes) else ""
            notices.append(f"{entity}/共享补传 {SHARED_STAGES[detail['state']]}{accepted} · "
                           f"独验 {detail['verifiedPackages']:,}/{row['shared_planned']:,} 包 · "
                           f"{observed.astimezone(SFTP.BUSINESS_TZ):%H:%M:%S}{errors}")
        else:
            notices.append(f"{entity}/共享补传尚无有效组快照")
    return day, rows, notices


def machine_inspection(now, metrics, queues, expected):
    """Combine fresh mounted disk samples with reconciled machine counts without changing delivery state."""
    try:
        release = shared_release()
    except (OSError, ValueError, KeyError, TypeError):
        release = None
    try:
        day, observed, progress, notices = machine_progress(now, shared_active=release is not None)
    except (OSError, ValueError, KeyError, TypeError, OverflowError):
        day, observed, progress = None, None, {}
        notices = ["交付进度快照暂不可用，下一轮重新核对"]
    if release:
        try:
            day, progress, notices = merge_shared_progress(release, now, day, progress)
        except (*TIMEOUTS, TypeError, OverflowError):
            day, observed, progress = None, None, {}
            notices = ["共享父单只读快照暂不可用，下一轮重新核对"]
    stamp = datetime.fromtimestamp(now, SFTP.BUSINESS_TZ).strftime("%Y-%m-%d %H:%M:%S")
    lines = ["# 四机交付巡检", "", f"北京时间 {stamp} · 业务日 {day or '待核'} · 交付按包，磁盘按 GiB。"]
    if observed is not None:
        lines.append(f"{'原单' if release else '交付'}快照 {observed.astimezone(SFTP.BUSINESS_TZ):%H:%M:%S}。")
    lines.extend(["", "| 机器 | 全期规划 | 今日计划 | 今日已交 | 磁盘容量 | 可用空间 |",
                  "| --- | ---: | ---: | ---: | --- | --- |"])
    # 采集端已按文件系统去重。同机不同盘分别标出，缺失读数保留待采集状态。
    for entity in HOSTS:
        delivery = progress.get(entity, {})
        volumes = metrics.get(entity)
        disks = volumes["disks"] if volumes else ()
        amounts = [f"{delivery[key]:,}" if key in delivery and (key == "plannedTotal" or day) else "待核"
                   for key in ("plannedTotal", "plannedToday", "verifiedToday")]
        for key in ("total_bytes", "free_bytes"):
            cells = []
            for disk in disks:
                label = {"ftp": "FTP ", "worker": "工作卷 "}[disk["role"]] if len(disks) > 1 else ""
                cells.append(f"{label}{disk[key] / GIB:,.1f}")
            amounts.append(" / ".join(cells) if cells else "待采集")
        lines.append("| " + " | ".join((entity, *amounts)) + " |")
    notices.extend(f"{key} {value}" for key, value in observe(metrics, queues, expected).items() if value)
    if queues is not None:
        for entity, (_, group, _) in HOSTS.items():
            paused = queues.get(group, {}).get("paused", 0)
            if paused:
                notices.append(f"{entity}/任务暂停 {paused} 个")
    if notices:
        lines.extend(["", *(f"- {notice}" for notice in notices)])
    return "\n".join(lines) + "\n"


def publish_inspection(state_dir, now, message):
    """Publish one atomic latest table and one journal record while the group outbox is muted."""
    state_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=state_dir, prefix=".machine-inspection-", delete=False) as output:
        staged = Path(output.name)
        try:
            output.write(message.encode())
            output.flush()
            os.fsync(output.fileno())
            staged.replace(state_dir / "machine-inspection.md")
        finally:
            staged.unlink(missing_ok=True)
    print(json.dumps({"kind": "MACHINE_INSPECTION", "observed_at": now, "report": message}, ensure_ascii=False), flush=True)


@contextmanager
def history_directory(path, parent, *, private):
    """Anchor each directory lookup to an already trusted descriptor."""
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent)
    try:
        info = os.fstat(fd)
        if info.st_uid != 0 or info.st_mode & (0o077 if private else 0o022):
            raise ValueError("untrusted history directory")
        yield fd
    finally:
        os.close(fd)


def recent_completion(folder, job_id, start_ns, end_ns):
    """Read only a root-private checkpoint in the window, written after both external proofs."""
    try:
        fd = os.open("complete.json", os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=folder)
    except FileNotFoundError:
        return None
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_uid != 0 or info.st_mode & 0o077:
            raise ValueError("untrusted history completion")
        if not start_ns < info.st_mtime_ns <= end_ns:
            return None
        payload = stream.read(COMPLETION_LIMIT_BYTES + 1)
    if len(payload) > COMPLETION_LIMIT_BYTES:
        raise ValueError("history completion too large")
    row = json.loads(payload)
    if row["jobId"] != job_id:
        raise ValueError("history completion outside its job directory")
    if row["state"] not in ("verified", "partlyHeld"):
        return None
    delivery, packages, output = (row[key] for key in ("deliveryId", "deliveredPackages", "verifiedOutputBytes"))
    digest = row["verifiedReceiptSha256"]
    if (type(delivery) is not int or delivery <= 0 or type(packages) is not int or not 0 < packages <= MAX_WAVE_PACKAGES
            or type(output) is not int or not packages <= output <= packages * MAX_PACKAGE_BYTES
            or not isinstance(digest, str) or not SHA256.fullmatch(digest)):
        raise ValueError("invalid verified history completion")
    target = row.get("targetHost")
    if "targetHost" in row and target not in HOSTS:
        raise ValueError("invalid verified history target")
    return delivery, packages, output, digest, target


def recent_verified_output(gate, now) -> dict[str, tuple[int, int]] | None:
    """Return complete 30-minute package and byte counts per host, or unavailable."""
    plan = gate["planId"][:12]
    if HISTORY_JOBS.parent.name != f"history-recovery-{plan}":
        return None
    job_name = re.compile(rf"history-recovery-{plan}-(june(?:-[123])?)-[0-9]{{4}}")
    start_ns, end_ns = (now - REPORT_INTERVAL) * 10**9, now * 10**9
    deadline = time.monotonic() + JOBS_SCAN_SECONDS
    waves = {}
    try:
        with ExitStack() as stack:
            # /opt and its controller parent may be readable. Campaign state and its jobs must be private.
            parts = (HISTORY_JOBS.parents[2], HISTORY_JOBS.parents[1].name, HISTORY_JOBS.parent.name, HISTORY_JOBS.name)
            folder = None
            for level, part in enumerate(parts):
                folder = stack.enter_context(history_directory(part, folder, private=level >= 2))
            with os.scandir(folder) as entries:
                for count, entry in enumerate(entries, 1):
                    if count > JOBS_SCAN_LIMIT or time.monotonic() > deadline:
                        raise ValueError("history completion scan exceeded its budget")
                    job = job_name.fullmatch(entry.name)
                    if not job:
                        continue
                    with history_directory(entry.name, folder, private=True) as work:
                        receipt = recent_completion(work, entry.name, start_ns, end_ns)
                    if receipt is None:
                        continue
                    delivery, packages, output, digest, target = receipt
                    # 历史冻结回执用原波名称。调拨后的回执按验收任务实际实体计量。
                    record = (target or job[1], packages, output, digest)
                    if waves.setdefault(delivery, record) != record:
                        raise ValueError("conflicting verified receipts for one delivery")
            if time.monotonic() > deadline:
                raise ValueError("history completion scan exceeded its budget")
    except (OSError, ValueError, KeyError, TypeError):
        return None
    totals = dict.fromkeys(HOSTS, (0, 0))
    for entity, packages, output, _ in waves.values():
        previous_count, previous_bytes = totals[entity]
        totals[entity] = (previous_count + packages, previous_bytes + output)
    return totals


def recent_output_lines(recent):
    """Format decimal GB from verified output bytes only for the existing history message."""
    if recent is None:
        return ("近30分钟新成品验收数据暂不可用。",)
    packages = sum(row[0] for row in recent.values())
    size = sum(row[1] for row in recent.values())
    hosts = " · ".join(f"{entity} {count:,}包/{output / 10**9:.2f} GB"
                       for entity, (count, output) in recent.items())
    return (f"近30分钟新成品已验收 {packages:,} 包，{size / 10**9:.2f} GB。", hosts)


def host_status(entity, data, queues, expected):
    """Label unavailable host and queue data independently instead of substituting zero."""
    if queues is None:
        queue_text = "任务采样不可用"
    else:
        queue = queues.get(HOSTS[entity][1], dict.fromkeys(QUEUE_FIELDS, 0))
        queued = queue["ready"] + queue["waiting"] + queue["retry_wait"]
        queue_text = f"任务 运行{queue['running']:,}/排队{queued:,}/阻塞{queue['blocked']:,}/暂停{queue['paused']:,}"
    if data is None:
        return f"{entity} 机器采样不可用 · {queue_text}"
    free = min(disk["free_bytes"] for disk in data["disks"]) / GIB
    disk_busy = max((disk["io"]["busy_pct"] for disk in data["disks"] if disk["io"] is not None), default=None)
    disk_text = f"盘忙 {disk_busy:.0f}%" if disk_busy is not None else "盘忙采样不可用"
    if disk_busy is not None and any(disk["io"] is None for disk in data["disks"]):
        disk_text += "（部分盘未采到）"
    workers = f"{data['workers']}/{expected}" if expected is not None else str(data["workers"])
    return (f"{entity} Worker {workers} · CPU {data['cpu_busy_pct']:.0f}%/IO等 {data['cpu_iowait_pct']:.0f}%"
            f" · 内存余 {data['memory_available_bytes'] / GIB:.1f} GiB · 盘余 {free:.1f} GiB/{disk_text}"
            f" · {queue_text}")


def tuning_samples(now, metrics, queues):
    """Read a bounded window of existing one-minute samples, keeping the latest per minute."""
    rows = {}
    try:
        result = subprocess.run(["journalctl", "--unit", "archive-performance-monitor.service",
                                 "--since", f"@{now - REPORT_INTERVAL}", "--until", f"@{now}",
                                 "--no-pager", "--output=cat", "--lines=160"],
                                check=True, capture_output=True, text=True, timeout=4)
        for line in result.stdout.splitlines():
            if not line.startswith('{"observed_at":'):
                continue
            try:
                row = json.loads(line)
                stamp = row["observed_at"]
                if type(stamp) is int and now - REPORT_INTERVAL < stamp <= now:
                    rows[stamp // 60] = row
            except (ValueError, KeyError, TypeError):
                continue
    except (OSError, subprocess.SubprocessError):
        pass
    rows[now // 60] = {"observed_at": now, "hosts": metrics, "queues": queues}
    return list(rows.values())


def tuning_host(entity, expected, rows):
    """Infer one bottleneck only from paired, validated resource and queue snapshots."""
    counts = Counter()
    group = HOSTS[entity][1]
    for row in rows:
        try:
            data = validate_host_sample(entity, row["hosts"].get(entity))
            queue = validate_queues(row["queues"]).get(group, dict.fromkeys(QUEUE_FIELDS, 0))
        except (ValueError, TypeError, KeyError, AttributeError):
            continue
        counts["valid"] += 1
        counts["running"] += queue["running"] > 0
        counts["waiting"] += queue["waiting"] > 0
        counts["undispatched"] += queue["ready"] > 0 and queue["running"] == 0
        disk = max((item["io"]["busy_pct"] for item in data["disks"] if item["io"] is not None), default=0)
        free = min(item["free_bytes"] for item in data["disks"])
        memory = data["memory_available_bytes"]
        cpu, io = data["cpu_busy_pct"], data["cpu_iowait_pct"]
        counts["disk"] += disk >= 90 or io >= 25
        counts["space"] += free < DISK_GUARD
        counts["memory"] += memory * 10 <= data["memory_total_bytes"]
        counts["cpu"] += queue["running"] > 0 and cpu >= 90
        if expected is not None and queue["ready"] > 0 and queue["running"] >= expected:
            counts["full"] += 1
            counts["headroom"] += (data["workers"] == expected and cpu <= 75 and io <= 10 and disk <= 75
                                   and all(item["io"] is not None for item in data["disks"])
                                   and free >= DISK_GUARD and memory >= 4 * GIB
                                   and memory * 10 > data["memory_total_bytes"]
                                   and not queue["blocked"] and not queue["waiting"])
    if counts["valid"] < TUNING_MIN_SAMPLES:
        return "有效采样不足"
    for signal, label in (("space", "盘余偏低"), ("memory", "内存压力"), ("disk", "I/O 压力"),
                          ("cpu", "CPU 高负载"), ("undispatched", "待领无执行")):
        if counts[signal] >= CONSECUTIVE:
            return f"{label} {counts[signal]}次"
    if counts["headroom"] >= TUNING_MIN_SAMPLES and counts["headroom"] * 5 >= counts["full"] * 4:
        return f"可试加1槽（{counts['headroom']}次）"
    if not counts["running"]:
        return "任务等待中" if counts["waiting"] else "近30分钟无带载"
    if counts["running"] < TUNING_MIN_SAMPLES:
        return "带载样本不足"
    return "按当前槽位观察"


def history_message(gate, now, metrics, queues, workers):
    """Use the same validated live samples collected for anomaly detection."""
    done, progress = confirmed_history(gate, now)
    stamp = datetime.fromtimestamp(now, SFTP.BUSINESS_TZ).strftime("%m-%d %H:%M")
    lines = [f"历史补传进度与机器状态（北京时间 {stamp}）", progress]
    recent = recent_verified_output(gate, now) if done is not None else None
    lines.extend(recent_output_lines(recent))
    lines.extend(host_status(entity, metrics.get(entity), queues, workers.get(entity)) for entity in HOSTS)
    rows = tuning_samples(now, metrics, queues)
    findings = " · ".join(f"{entity} {tuning_host(entity, workers.get(entity), rows)}" for entity in HOSTS)
    lines.append(f"近30分钟调优判断 · {findings}")
    return done is True, "\n".join(lines)


def report_history(path, state, webhook, now, metrics, queues, workers):
    """Persist one report per Beijing half-hour, retrying the original message until WeCom confirms."""
    gate = history_gate()
    if gate is None:
        return "disabled"
    report = state.get("history_report")
    if report is None or report["plan"] != gate["planId"]:
        report = state["history_report"] = {"plan": gate["planId"], "last_ack_slot": -1,
                                            "closed": False, "pending": None}
    if not report["pending"]:
        # UTC+08:00 is aligned to the same :00/:30 tick boundaries. After downtime only the current slot starts.
        slot = now // REPORT_INTERVAL
        if report["closed"]:
            return "closed"
        if slot <= report["last_ack_slot"]:
            return "alreadyAcknowledged"
        done, message = history_message(gate, now, metrics, queues, workers)
        report["pending"] = {"slot": slot, "closed": done, "text": message}
        SFTP.save_state(path, state)
    pending = report["pending"]
    SFTP.send_wecom(webhook, pending["text"])
    report.update(last_ack_slot=pending["slot"], closed=pending["closed"], pending=None)
    SFTP.save_state(path, state)
    print("History progress WeCom notification acknowledged", flush=True)
    return "acknowledged"


def report_anomalies(path, state, webhook, now, metrics, queues, workers):
    """Retain independent performance anomaly retry and three-sample debounce."""
    retrying = bool(state["pending"])
    if retrying:
        SFTP.send_wecom(webhook, state["pending"])
        state["pending"] = None
        SFTP.save_state(path, state)
        print("Performance WeCom notification acknowledged", flush=True)
    gap = now - state["last"]
    if 0 <= gap < 30:
        return
    state["signals"], entered = transitions(state["signals"], observe(metrics, queues, workers), 30 <= gap <= 100)
    state["last"] = now
    if entered:
        stamp = datetime.fromtimestamp(now, SFTP.BUSINESS_TZ).strftime("%m-%d %H:%M")
        state["pending"] = "\n".join([f"归档交付性能异常（北京时间 {stamp}）", *entered])
    SFTP.save_state(path, state)
    if state["pending"] and not retrying:
        SFTP.send_wecom(webhook, state["pending"])
        state["pending"] = None
        SFTP.save_state(path, state)
        print("Performance WeCom notification acknowledged", flush=True)


def run(config_dir, state_dir, preview, *, report_now=False, inspect_machines=False):
    config = json.loads((config_dir / "coordinator.json").read_text())
    targets = config["targets"]
    workers = config.get("performance_expected_workers", {entity: values[2] for entity, values in HOSTS.items()})
    if not targets or set(targets) != set(workers) or set(targets) - HOSTS.keys() or any(
            type(value) is not int or value < 1 for value in workers.values()):
        raise ValueError("invalid performance monitor targets or worker baselines")
    with concurrent.futures.ThreadPoolExecutor(max_workers=len(targets) + 1) as pool:
        jobs = {name: pool.submit(fetch_sample, config_dir, name, address) for name, address in targets.items()}
        query = pool.submit(queue_counts)
        metrics = {}
        for name, job in jobs.items():
            try:
                metrics[name] = job.result()
            except TIMEOUTS:
                metrics[name] = None
        try:
            queues = query.result()
        except TIMEOUTS:
            queues = None
    now = int(time.time())
    print(json.dumps({"observed_at": now, "hosts": metrics, "queues": queues}, ensure_ascii=False), flush=True)
    if inspect_machines:
        publish_inspection(state_dir, now, machine_inspection(now, metrics, queues, workers))
    if preview:
        if report_now:
            gate = history_gate()
            if gate is None:
                raise ValueError("active history recovery release gate is unavailable")
            _, message = history_message(gate, now, metrics, queues, workers)
            print(message, flush=True)
        return int(None in metrics.values() or queues is None)
    # 日志采集和通知分别落盘。发送失败保留原文，下次重试，避免静默丢弃首次异常。
    webhook = SFTP.wecom_address(Path(config["api_env_file"]))
    state_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    path = state_dir / "state.json"
    with (state_dir / "run.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        state = json.loads(path.read_text()) if path.exists() else {"last": 0, "signals": {}, "pending": None}
        handlers = (report_history,) if report_now else (report_history, report_anomalies)
        failure = None
        for handler in handlers:
            try:
                status = handler(path, state, webhook, now, metrics, queues, workers)
                if report_now and status == "disabled":
                    raise ValueError("active history recovery release gate is unavailable")
                if report_now and status in ("closed", "alreadyAcknowledged"):
                    print(f"History progress report {status}; nothing sent", flush=True)
            except TIMEOUTS as error:
                # The other durable outbox still has a chance to send when one WeCom delivery fails.
                failure = failure or error
        if failure is not None:
            raise failure
    return 0


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=("sample", "run"))
    parser.add_argument("--entity", choices=HOSTS)
    parser.add_argument("--config-dir", type=Path, default=Path("/etc/archive-sftp-monitor"))
    parser.add_argument("--state-dir", type=Path, default=Path("/var/lib/archive-performance-monitor"))
    parser.add_argument("--preview", action="store_true")
    parser.add_argument("--machine-inspection", action="store_true", help="write the private four-machine inspection table")
    parser.add_argument("--report-now", action="store_true", help="send only the current half-hour report")
    args = parser.parse_args()
    try:
        if args.mode == "sample":
            if not args.entity:
                raise ValueError("sampler entity is required")
            print(json.dumps(sample(args.entity), separators=(",", ":")))
            return 0
        return run(args.config_dir, args.state_dir, args.preview, report_now=args.report_now,
                   inspect_machines=args.machine_inspection)
    except TIMEOUTS as error:
        print(f"Performance monitor failed ({type(error).__name__})", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
