#!/usr/bin/env python3
"""历史恢复在实际 Worker 上的容量、独立验收及精确回收。"""

from contextlib import redirect_stdout
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
import fcntl
import hashlib
import importlib.util
import io
import json
import os
from pathlib import Path, PurePosixPath
import re
import stat
import subprocess
import sys
import tempfile
import time
from urllib.parse import urlsplit
from uuid import UUID
from zoneinfo import ZoneInfo

# 受限 SSH 的 Python 安全路径不把脚本目录加到 sys.path，回执校验只读取已安装的固定同目录模块。
RECEIPT_SPEC = importlib.util.spec_from_file_location('production_history_receipts',
    Path(__file__).resolve().with_name('production_history_receipts.py'))
RECEIPTS = importlib.util.module_from_spec(RECEIPT_SPEC)
RECEIPT_SPEC.loader.exec_module(RECEIPTS)


GROUPS = {
    "group1": ("june-2", "archive_delivery_production", 3),
    "group2": ("june", "deploy", 3),
    "group3": ("june-1", "archive_jun1_worker", 2),
    "group4": ("june-3", "archive_jun3_worker", 2),
}
FTP_ROOT = Path("/srv/maas-sftp/maasData/archive")
SFTP_CONFIG = Path("/etc/archive-history-recovery/sftp")
WORKER_STATE = Path("/var/lib/archive-history-recovery-worker")
RECLAIMER = Path("/opt/archive-delivery-platform/scripts/production-remaining.py")
MAINTENANCE = RECLAIMER.with_name("production-ftp-maintenance.py")
VERIFIER = Path("/opt/archive-history-recovery/independent-verifier/remote-verify.py")
MANIFEST_BASE = "oss://sg-storage-20261013-6vmlk-01/internal/.archive-control/history-recovery-"
MAX_PACKAGES = 64
MAX_PACKAGE_BYTES = 100 * 1024**2
SOURCE_CACHE_LOW_BYTES = 75 * 1024**3
PACKAGE_NAME = re.compile(r"batch_[0-9]{7}\.tar\.gz")
SHA256 = re.compile(r"[0-9a-f]{64}")
REVIEWED_JOB = re.compile(r"history-recovery-([a-f0-9]{12})-june(?:-[123])?-[0-9]{4}")
RAW_URI = re.compile(r"oss://sg-storage-20261013-6vmlk-01/internal/(?![.]archive-control/)(?:[A-Za-z0-9._-]+/)+products/[A-Za-z0-9._-]+[.]tar[.]gz")
SFTP_PROMPT = "sftp> "
VERIFY_ROW = re.compile(r"^REAL VERIFIED deliveryId=(\d+) taskId=(\d+) sources=(\d+) size=(\d+) sha256=([a-f0-9]{64})$", re.M)
CONTENT_ROW = re.compile(r"^REAL CONTENT VERIFIED taskId=(\d+) entityCode=(june(?:-[123])?) requests=(\d+) sha256=([a-f0-9]{64}) bodySha256=([a-f0-9]{64})$", re.M)
VERIFY_END = re.compile(r"^REAL E2E PASSED deliveryId=(\d+) tasks=(\d+) sources=(\d+) maxPackageBytes=(\d+)$", re.M)


def require(condition, message):
    if not condition:
        raise ValueError(message)


def positive(value):
    require(re.fullmatch(r"[1-9][0-9]{0,18}", value) and int(value) <= 2**63 - 1,
            "Invalid positive identifier or count")
    return int(value)


def business_date(value):
    require(date.fromisoformat(value).isoformat() == value, "Date must use YYYY-MM-DD")
    return value


def docker(*arguments, timeout=12):
    return subprocess.run(["docker", *arguments], check=True, capture_output=True,
                          text=True, timeout=timeout).stdout


def workers(group):
    # Compose 项目固定到本机执行组，one-off 容器与其他服务不能充当在线 Worker。
    _, project, _ = GROUPS[group]
    rows = docker("ps", "--filter", f"label=com.docker.compose.project={project}",
                  "--filter", "label=com.docker.compose.oneoff=False",
                  "--format", '{{.ID}}\t{{.Label "com.docker.compose.service"}}\t{{.Image}}')
    entries = [row.split("\t") for row in rows.splitlines()]
    active = [(cid, service, image) for cid, service, image in entries
              if re.fullmatch(r"worker(?:-[1-9][0-9]*)?", service)]
    require(active and len({service for _, service, _ in active}) == len(active)
            and all(re.fullmatch(r"[0-9a-f]{12,64}", cid) for cid, _, _ in active),
            "Expected unique online production Worker services")
    return active


def actual_work_mount(active):
    # 核对所有运行 Worker 的真实 Docker /data 挂载，并返回共同的宿主目录。
    rows = docker("inspect", "--type", "container", "--format", "{{json .Mounts}}",
                  *(cid for cid, _, _ in active)).splitlines()
    volumes = set()
    for row in rows:
        mounts = [value for value in json.loads(row) if value["Destination"] == "/data"]
        require(len(mounts) == 1 and mounts[0]["Type"] == "volume" and mounts[0]["RW"],
                "Worker /data is not one writable named volume")
        volumes.add(Path(mounts[0]["Source"]))
    require(len(rows) == len(active) and len(volumes) == 1, "Worker /data mounts disagree")
    path = volumes.pop()
    require(path.is_absolute() and path.resolve() == path and path.is_dir(), "Invalid Worker host data mount")
    return path


def daily_packages(directory):
    # 同日期子树内正规文件及同包 .partial 归一为一个实际相对文件名。
    require(not directory.is_symlink(), "FTP date directory is redirected")
    if not directory.exists():
        return []
    pending = [directory]
    occupied = set()
    while pending:
        with os.scandir(pending.pop()) as entries:
            for entry in entries:
                if entry.is_dir(follow_symlinks=False):
                    pending.append(entry.path)
                else:
                    require(entry.is_file(follow_symlinks=False), "Unsupported FTP date directory entry")
                    name = Path(entry.path).relative_to(directory).as_posix().removesuffix(".partial")
                    if name.endswith(".tar.gz"):
                        occupied.add(name)
    return sorted(occupied)


def free_bytes(path):
    filesystem = os.statvfs(path)
    return filesystem.f_bavail * filesystem.f_frsize


def pressure(devices):
    # Linux disk busy time is milliseconds on each actual device; sum distinct devices only for sampling, not utilization.
    def sample_counters():
        cpu = tuple(map(int, Path("/proc/stat").read_text().splitlines()[0].split()[1:9]))
        disk = {}
        for device in devices:
            path = Path("/sys/dev/block") / f"{os.major(device)}:{os.minor(device)}" / "stat"
            if path.is_file():
                disk[device] = int(path.read_text().split()[9])
        return cpu, disk

    start = time.monotonic()
    a_cpu, a_disk = sample_counters()
    time.sleep(1)
    b_cpu, b_disk = sample_counters()
    elapsed_ms = (time.monotonic() - start) * 1000
    ticks = sum(b_cpu) - sum(a_cpu)
    require(ticks > 0, "CPU counters did not progress")
    idle = max(0, (b_cpu[3] - a_cpu[3]) + (b_cpu[4] - a_cpu[4]))
    metrics = {"cpuBusyPct": round(100 * max(0, ticks - idle) / ticks, 2)}
    if devices == a_disk.keys() == b_disk.keys():
        busy = max(b_disk[device] - a_disk[device] for device in devices)
        metrics["diskBusyPct"] = round(100 * min(1, max(0, busy) / elapsed_ms), 2)
    return metrics


def sample(group, day):
    # 磁盘空间来自 Worker 和 SFTP 实际目录，日期未创建时仍可计算卷剩余空间。
    entity, _, _ = GROUPS[group]
    active = workers(group)
    work = actual_work_mount(active)
    ftp = FTP_ROOT / entity
    require(ftp.is_dir() and ftp.resolve() == ftp, "SFTP entity root missing or redirected")
    available = next(line for line in Path("/proc/meminfo").read_text().splitlines()
                     if line.startswith("MemAvailable:")).split()
    require(len(available) == 3 and available[1].isdigit() and available[2] == "kB",
            "Host MemAvailable is missing")
    disks = {work.stat().st_dev, ftp.stat().st_dev}
    return {"workerGroup": group, "entityCode": entity, "deliveryDate": day,
            "observedAt": datetime.now(timezone.utc).timestamp(), "workers": len(active),
            "workerServices": sorted(service for _, service, _ in active),
            "workerImages": sorted({image for _, _, image in active}),
            "sharedVolume": work.stat().st_dev == ftp.stat().st_dev,
            "workFreeBytes": free_bytes(work), "ftpFreeBytes": free_bytes(ftp),
            "memoryAvailableBytes": int(available[1])*1024, "ftpPackageNames": daily_packages(ftp / day),
            **pressure(disks)}


def readonly_query(group, sql):
    # 在实际运行 Worker 网络内访问同一 PG，运行时凭据留在环境，查询始终只读。
    cid, _, _ = workers(group)[0]
    network, raw_env = docker("inspect", "--type", "container", "--format",
                              "{{.HostConfig.NetworkMode}}\n{{json .Config.Env}}", cid).splitlines()
    env = dict(value.split("=", 1) for value in json.loads(raw_env) if "=" in value)
    address = urlsplit(env["ARCHIVE_DB_URL"].removeprefix("jdbc:"))
    require(address.scheme == "postgresql" and address.hostname and address.path == "/archive_delivery"
            and not (address.username or address.password or address.fragment)
            and env.get("ARCHIVE_WORKER_GROUP") == group, "Invalid Worker database placement")
    child_env = dict(os.environ, PGHOST=address.hostname, PGPORT=str(address.port or 5432),
                     PGDATABASE="archive_delivery", PGUSER=env["ARCHIVE_DB_USER"],
                     PGPASSWORD=env["ARCHIVE_DB_PASSWORD"], PGCONNECT_TIMEOUT="5",
                     PGOPTIONS="-c default_transaction_read_only=on -c statement_timeout=8000")
    # 制作一次性受限客户端，共享 Worker 网络但不挂载业务卷。镜像预先登记在本机。
    command = ["docker", "run", "--pull=never", "--rm", "--log-driver", "none", "--read-only",
               "--network", network, "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
               "--user", "65534:65534", "--entrypoint", "psql"]
    for key in ("PGHOST", "PGPORT", "PGDATABASE", "PGUSER", "PGPASSWORD", "PGCONNECT_TIMEOUT", "PGOPTIONS"):
        command.extend(("-e", key))
    output = subprocess.run(command + ["postgres:16-alpine", "-XAtq", "-v", "ON_ERROR_STOP=1", "-c", sql],
                            env=child_env, check=True, text=True, capture_output=True, timeout=22)
    return json.loads(output.stdout)


def delivery_facts(group, delivery, count, *, query_group=None):
    # SSH 附带的数字仅用于查请求，本次恢复的父单清单路径及归属必须由中心 PG 证实。
    entity, _, _ = GROUPS[group]
    sql = f"""
    SELECT json_build_object('batchDeliveryId', parent.delivery_id, 'deliveryDate', s.delivery_date,
      'jobId', parent.delivery_batch,
      'files', (SELECT json_agg(json_build_object('filename', t.ftp_file_name,
                    'sizeBytes', t.size_bytes, 'sha256', n.output_locator->>'sha256',
                    'path', n.output_locator->>'downloadPath', 'taskId', t.task_id) ORDER BY t.task_id)
                FROM archive_delivery.delivery_task t
                JOIN LATERAL (SELECT output_locator FROM archive_delivery.delivery_node dn
                   WHERE dn.task_id=t.task_id AND dn.node_type='ftp.download-verify' AND dn.status='SUCCEEDED'
                   ORDER BY dn.attempt DESC, dn.process_id DESC LIMIT 1) n ON true
                WHERE t.delivery_id=s.delivery_id AND t.worker_group='{group}' AND t.entity_code='{entity}'
                  AND t.delivery_date=s.delivery_date AND t.execution_status='SUCCEEDED'))
    FROM archive_delivery.delivery_submit s
    JOIN archive_delivery.delivery_submit parent ON parent.delivery_id=s.batch_delivery_id
    JOIN archive_delivery.ingest_source src ON src.source_id=parent.source_id
    WHERE s.delivery_id={delivery} AND s.status='DELIVERED' AND s.submission_type='BATCH_SUBMIT'
      AND parent.submission_type='BATCH_CREATE'
      AND parent.delivery_batch ~ '^history-recovery-[a-f0-9]{{12}}-june(-[123])?-[0-9]{{4}}$'
      AND src.oss_uri='{MANIFEST_BASE}' || split_part(parent.delivery_batch, '-', 3)
          || '/' || parent.delivery_batch || '.archive-sources.json'
      AND (SELECT count(*) FROM archive_delivery.delivery_task t WHERE t.delivery_id=s.delivery_id
        AND t.execution_status NOT IN ('EXPIRED','CANCELLED'))={count}
    """
    facts = readonly_query(query_group or group, f"SELECT coalesce(({sql})::text, 'null')")
    require(isinstance(facts, dict) and isinstance(facts["files"], list) and len(facts["files"]) == count,
            "Submission has no complete final facts for this recovery Worker")
    return facts


def wave_files(rows, count):
    # 固定业务文件名、归档大小上限和真实摘要；客户端不得传可执行文本或路径。
    require(isinstance(rows, list) and len(rows) == count, "Expected exact file count")
    result = {}
    for row in rows:
        name, size, digest = (row.get(key) for key in ("filename", "sizeBytes", "sha256"))
        require(isinstance(name, str) and PACKAGE_NAME.fullmatch(name) and name not in result
                and type(size) is int and 0 < size <= MAX_PACKAGE_BYTES
                and isinstance(digest, str) and SHA256.fullmatch(digest), "Invalid or duplicate wave file")
        result[name] = {"filename": name, "sizeBytes": size, "sha256": digest}
    return result


def validate_log(log, group, delivery, facts):
    # 本机保留有独立真实外验任务凭据，逐任务对齐最终摘要及实体。
    expect = {str(row["taskId"]): (str(row["sizeBytes"]), row["sha256"]) for row in facts["files"]}
    checked = VERIFY_ROW.findall(log)
    content = CONTENT_ROW.findall(log)
    summary = VERIFY_END.findall(log)
    count = len(expect)
    require(len(checked) == len(content) == count and len(summary) == 1 and
            {task: (size, digest) for _, task, _, size, digest in checked} == expect and
            {task: digest for task, _, _, digest, _ in content} == {task: digest for task, (_, digest) in expect.items()}
            and all(int(id_) == delivery and int(sources) > 0 for id_, _, sources, _, _ in checked)
            and all(entity == GROUPS[group][0] and int(requests) > 0 for _, entity, requests, _, _ in content)
            and summary[0] == (str(delivery), str(count), str(sum(int(row[2]) for row in checked)), str(MAX_PACKAGE_BYTES)),
            "Actual verifier log differs from expected delivery facts")


def private_directory(delivery):
    path = WORKER_STATE / str(delivery)
    path.mkdir(mode=0o700, parents=True, exist_ok=True)
    require(path.resolve() == path and all(directory.stat().st_uid == 0
            and not directory.stat().st_mode & 0o077 for directory in (WORKER_STATE, path)),
            "Invalid local Worker evidence directory")
    return path


def json_bytes(document):
    return json.dumps(document, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode()


def durable_file(path, data):
    # 本地证据原子持久化，运行中断可依已保存的外验收据续跑。
    with tempfile.NamedTemporaryFile(dir=path.parent, prefix="proof-", delete=False) as stream:
        temporary = Path(stream.name)
        try:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
            os.replace(temporary, path)
            descriptor = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(descriptor)
            finally:
                os.close(descriptor)
        finally:
            temporary.unlink(missing_ok=True)


def verify(group, delivery, count):
    # SSH 外验只执行已装生产验收器，留存准确日志供中心独立复核和后续精确回收。
    facts = delivery_facts(group, delivery, count)
    wave_files(facts["files"], count)
    directory = private_directory(delivery)
    log_path = directory / f"external-{delivery}.log"
    if log_path.exists():
        log = log_path.read_text()
    else:
        require(VERIFIER.is_file() and VERIFIER.resolve() == VERIFIER, "Installed independent verifier unavailable")
        result = subprocess.run([sys.executable, str(VERIFIER), group, "--delivery", str(delivery),
                                 "--expected", str(count), "--parallelism", str(GROUPS[group][2])],
                                check=True, text=True, capture_output=True, timeout=1820)
        log = result.stdout
        validate_log(log, group, delivery, facts)
        durable_file(log_path, log.encode())
    validate_log(log, group, delivery, facts)
    receipt = {"deliveryId": delivery, "expected": count, "logSha256": hashlib.sha256(log.encode()).hexdigest()}
    durable_file(directory / f"verified-{delivery}.json", json_bytes(receipt))
    sys.stdout.write(log)


def settings_file(name, *, private=False):
    path = SFTP_CONFIG / name
    directory = SFTP_CONFIG.stat()
    info = path.lstat()
    require(directory.st_uid == 0 and not directory.st_mode & 0o022
            and path.resolve() == path and stat.S_ISREG(info.st_mode) and info.st_uid == 0
            and not info.st_mode & (0o077 if private else 0o022), "Unsafe local SFTP configuration")
    return path


def sftp_session():
    # 专项口令只进入关闭回显的本机终端，远端返回、进程参数和 SSH 原始诊断均不传口令。
    import pexpect

    password = settings_file("maas_reader.password", private=True).read_text().removesuffix("\n")
    require(password and len(password) <= 1024 and not any(c in password for c in "\r\n\0"),
            "Invalid local business SFTP credential")
    known = settings_file("known_hosts")
    child = pexpect.spawn("/usr/bin/sftp", ["-q", "-F", "/dev/null", "-P", "2222",
                          "-o", "StrictHostKeyChecking=yes", "-o", "GlobalKnownHostsFile=/dev/null",
                          "-o", f"UserKnownHostsFile={known}", "-o", "HostKeyAlgorithms=ssh-ed25519",
                          "-o", "PreferredAuthentications=password", "-o", "PubkeyAuthentication=no",
                          "-o", "NumberOfPasswordPrompts=1", "-o", "ConnectTimeout=8", "maas_reader@127.0.0.1"],
                         echo=False, timeout=30, encoding="utf-8", env=dict(os.environ, LC_ALL="C", TERM="dumb"))
    try:
        child.expect(r"(?i)password:\s*")
        child.sendline(password)
        child.expect_exact(SFTP_PROMPT)
        return child
    except BaseException:
        child.close(force=True)
        raise


def check_listing(child, folder, expected):
    # 在真实业务会话复查本波所需文件，其他已交付包可并存，本包任何 .partial 旁文件均阻止通过。
    command = "ls -1a " + folder
    child.sendline(command)
    child.expect_exact(SFTP_PROMPT, timeout=45)
    visible = set()
    for row in child.before.splitlines():
        text = row.strip()
        name = PurePosixPath(text).name
        if name and text in (name, folder + "/" + name):
            visible.add(name)
    require(set(expected) <= visible and not any(name.split(".partial", 1)[0] in expected
            for name in visible if ".partial" in name), "Incomplete business SFTP listing or partial present")


def stream_sha256(source):
    """Hash the opened file descriptor in bounded chunks for both endpoint probes and local verification."""
    checksum = hashlib.sha256()
    for block in iter(lambda: source.read(1024 * 1024), b''):
        checksum.update(block)
    return checksum.hexdigest()


def fetch_file(child, folder, scratch, row):
    # 业务 SFTP 真 GET 至单一私有临时槽，经确切 size/SHA 验收后立即释放。
    child.sendline(f"get {folder}/{row['filename']} {scratch}")
    child.expect_exact(SFTP_PROMPT, timeout=180)
    try:
        info = scratch.lstat()
        require(stat.S_ISREG(info.st_mode) and info.st_size == row["sizeBytes"],
                "Business SFTP GET size differs")
        with scratch.open("rb") as source:
            require(stream_sha256(source) == row["sha256"], "Business SFTP GET digest differs")
    finally:
        scratch.unlink(missing_ok=True)


def sftp(group, day, count, request):
    # 只回读经本次 PostgreSQL 完成记录确认的文件与业务日，输入输出只含公开交付事实。
    delivery = request.get("deliveryId")
    require(type(delivery) is int and 0 < delivery <= 2**63 - 1, "Invalid SFTP delivery identifier")
    expected = wave_files(request.get("files"), count)
    facts = delivery_facts(group, delivery, count)
    require(facts["deliveryDate"] == day and wave_files(facts["files"], count) == expected,
            "SFTP slice does not match final PostgreSQL facts")
    directory = private_directory(delivery)
    validate_log((directory / f"external-{delivery}.log").read_text(), group, delivery, facts)
    receipt = {"port": 2222, "account": "maas_reader", "files": list(expected.values())}
    proof_path = directory / "business-sftp.json"
    if proof_path.exists():
        saved = json.loads(proof_path.read_text())
        require(saved["account"] == receipt["account"] and saved["port"] == receipt["port"]
                and wave_files(saved["files"], count) == expected, "Retained SFTP receipt differs from final facts")
        return saved
    entity = GROUPS[group][0]
    folder = f"/maasData/archive/{entity}/{day}"
    with tempfile.TemporaryDirectory(prefix="archive-history-sftp-") as temp:
        scratch = Path(temp) / "package.tar.gz"
        require(free_bytes(scratch.parent) > max(row["sizeBytes"] for row in expected.values()),
                "Less than one package of free SFTP verification scratch")
        child = sftp_session()
        try:
            check_listing(child, folder, expected)
            for row in expected.values():
                fetch_file(child, folder, scratch, row)
            check_listing(child, folder, expected)
        finally:
            child.close(force=True)
    durable_file(proof_path, json_bytes(receipt))
    return receipt


def verify_local_files(folder, expected):
    """Hash the actual publication files directly through a pinned directory without making scratch copies."""
    require(folder.resolve() == folder, "Local FTP delivery directory traverses a symlink")
    descriptor = os.open(folder, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        def reject_partial():
            # 仅阻止同一验收范围内的半包，其他独立作业的暂存可以同时存在。
            with os.scandir(descriptor) as entries:
                require(not any('.partial' in entry.name and entry.name.split('.partial', 1)[0].lstrip('.') in expected
                                for entry in entries), "A temporary file remains for an accepted package")

        def identity(info):
            return (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns)

        reject_partial()
        before = os.fstat(descriptor)
        for name, record in expected.items():
            fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=descriptor)
            with os.fdopen(fd, 'rb') as stream:
                initial = os.fstat(stream.fileno())
                require(stat.S_ISREG(initial.st_mode) and initial.st_size == record['sizeBytes'],
                        "Local FTP file type or size differs")
                require(stream_sha256(stream) == record['sha256'],
                        "Local FTP file digest differs")
                require(identity(initial) == identity(os.fstat(stream.fileno())) == identity(
                    os.stat(name, dir_fd=descriptor, follow_symlinks=False)), "Local FTP file changed during verification")
        reject_partial()
        after = folder.stat(follow_symlinks=False)
        require((before.st_dev, before.st_ino) == (after.st_dev, after.st_ino), "Local FTP delivery directory was replaced")
    finally:
        os.close(descriptor)


def local_ftp_directory(group, day, count, request):
    """Validate a fully accepted wave on its actual deliverer and bind the receipt to the independent checks."""
    delivery = request['deliveryId']
    facts = delivery_facts(group, delivery, count)
    expected = wave_files(request.get('files'), count)
    require(facts['deliveryDate'] == day and wave_files(facts['files'], count) == expected,
            "Local directory verification differs from final PostgreSQL facts")
    proof_dir = private_directory(delivery)
    validate_log((proof_dir / f'external-{delivery}.log').read_text(), group, delivery, facts)
    entity = GROUPS[group][0]
    receipt = RECEIPTS.directory_receipt(delivery, entity, day, expected.values())
    proof = proof_dir / RECEIPTS.DIRECTORY_RECEIPT[0]
    if proof.exists():
        require(json.loads(proof.read_bytes()) == receipt, "Retained local directory receipt differs")
    else:
        verify_local_files(FTP_ROOT / entity / day, expected)
        durable_file(proof, json_bytes(receipt))
    return receipt


def reclaim_receipts(group, delivery, count, request, facts):
    # 证明绑定当前同一父批、子单、执行组、日期及 PG 的每一个最终文件，防止跨批或串组回收。
    verified = request["verified"]
    expected = wave_files(facts["files"], count)
    require(verified["deliveryId"] == delivery and verified["jobId"] == facts["jobId"]
            and verified["actualDeliveryDate"] == facts["deliveryDate"]
            and wave_files(verified["tasks"], count) == expected, "Reclaim wave disagrees with final PostgreSQL facts")
    require({row["taskId"]: row["filename"] for row in verified["tasks"]} ==
            {row["taskId"]: row["filename"] for row in facts["files"]}, "Reclaim task identities differ")
    independent_log = request["independentLog"]
    validate_log(independent_log, group, delivery, facts)
    require(verified["independentLogSha256"] == hashlib.sha256(independent_log.encode()).hexdigest(),
            "Local independent verification evidence differs")
    filename, digest, field = RECEIPTS.supplemental_receipt(verified)
    proof = request[field]
    evidence = json_bytes(proof)
    require(digest == hashlib.sha256(evidence).hexdigest(), "Local delivery verification evidence differs")
    if filename == RECEIPTS.DIRECTORY_RECEIPT[0]:
        require(proof == RECEIPTS.directory_receipt(delivery, GROUPS[group][0], facts['deliveryDate'], expected.values()),
                "Local directory verification evidence differs")
    else:
        require(proof['port'] == 2222 and proof['account'] == 'maas_reader'
                and wave_files(proof['files'], count) == expected, "Historical business SFTP proof differs")
    return independent_log, filename, evidence


def check_local_receipts(directory, delivery, log, filename, evidence):
    require((directory / f"external-{delivery}.log").read_bytes() == log.encode() and
            (directory / filename).read_bytes() == evidence,
            "Retained Worker proofs differ from center evidence")


def load_reclaimer():
    require(RECLAIMER.is_file() and RECLAIMER.resolve() == RECLAIMER, "Exact local copy reclaimer is unavailable")
    spec = importlib.util.spec_from_file_location("history_reclaim", RECLAIMER)
    runner = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(runner)
    return runner


def cleanup_copies(group, delivery, facts, directory, worker_mount, kind):
    # 始终保留其他未交付来源引用，且回收器只见本动作允许的单一副本类型。
    runner = load_reclaimer()

    def scoped_cleanup_query(sql):
        evidence = readonly_query(group, sql)
        selected = {}
        expected = {(row["path"], row["sizeBytes"], row["sha256"]) for row in facts["files"]}
        for copy in evidence["files"]:
            require(copy["kind"] in ("ftp", "source"), "Unknown local copy type")
            if copy["kind"] != kind:
                continue
            if kind == "ftp" and (copy["path"], copy["size"], copy["sha256"]) not in expected:
                continue
            prior = selected.setdefault(copy["path"], copy)
            require(prior == copy, "One local copy path has conflicting production facts")
        if kind == "ftp":
            require({(row["path"], row["size"], row["sha256"]) for row in selected.values()} == expected
                    and len(expected) == len(facts["files"]), "FTP copies differ from exact accepted tasks")
        return {**evidence, "files": list(selected.values())}

    runner.query = scoped_cleanup_query
    os.environ["PROD_EVICT_VERIFIED_SOURCE_CACHE"] = "false"
    captured = io.StringIO()
    with redirect_stdout(captured):
        runner.cleanup(delivery, facts["batchDeliveryId"], directory, worker_mount, include_sources=kind == "source")
    match = re.fullmatch(rf"FULL VERIFIED deliveryId={delivery} freedBytes=(\d+)\n", captured.getvalue())
    require(match, "Exact local copy reclaim receipt missing")
    return int(match.group(1))


def reclaim(group, delivery, count, request):
    # 执行机评估并回收已完成的 FTP 回验副本，同时需要中心和本机的两份证明。
    facts = delivery_facts(group, delivery, count)
    log, filename, evidence = reclaim_receipts(group, delivery, count, request, facts)
    directory = private_directory(delivery)
    check_local_receipts(directory, delivery, log, filename, evidence)
    freed = cleanup_copies(group, delivery, facts, directory, actual_work_mount(workers(group)), "ftp")
    return {"deliveryId": delivery, "intent": "FTP_VERIFY_COPIES_ONLY", "verifiedPackages": count,
            "freedBytes": freed}


def reclaim_source(group, delivery, count, request):
    # 专项准备机可在已验收后立即收尾，两种调用使用同一完整证据及引用检查。
    verify_tasks = request["verified"]["tasks"]
    targets = {task["targetHost"] for task in verify_tasks}
    require(len(verify_tasks) == count and len(targets) == 1, "Source reclaim must bind one actual target group")
    actual_group = next((name for name, values in GROUPS.items() if values[0] in targets), None)
    require(actual_group and (actual_group == group or group == "group2"), "Worker does not own this cache scope")
    mount = actual_work_mount(workers(group))
    observed_free = free_bytes(mount)
    after_verification = request.get("afterVerification", False)
    require(type(after_verification) is bool and (not after_verification or group == "group2"),
            "Verified source cleanup must run on the history preparer")
    result = {"deliveryId": delivery, "intent": "SOURCE_CACHE_COPIES_ONLY", "verifiedPackages": count,
              "freedBytes": 0, "thresholdApplied": observed_free < SOURCE_CACHE_LOW_BYTES,
              "observedWorkFreeBytes": observed_free, "afterVerification": after_verification}
    if not result["thresholdApplied"] and not after_verification:
        return result
    facts = delivery_facts(actual_group, delivery, count, query_group=group)
    log, filename, evidence = reclaim_receipts(actual_group, delivery, count, request, facts)
    directory = private_directory(delivery)
    if actual_group == group:
        check_local_receipts(directory, delivery, log, filename, evidence)
    else:
        # 异机中心证明已按真实任务严格对齐，留在准备机独立证据目录，供跨次核验。
        directory = directory / "source-evidence"
        directory.mkdir(mode=0o700, exist_ok=True)
        require(directory.resolve() == directory, "Invalid source evidence directory")
        durable_file(directory / f"external-{delivery}.log", log.encode())
        durable_file(directory / filename, evidence)
        receipt = {"deliveryId": delivery, "expected": count, "logSha256": hashlib.sha256(log.encode()).hexdigest()}
        durable_file(directory / f"verified-{delivery}.json", json_bytes(receipt))
    result["freedBytes"] = cleanup_copies(group, delivery, facts, directory, mount, "source")
    result["observedWorkFreeBytes"] = free_bytes(mount)
    return result


def prepared_source_facts(batch, count, job, source_shas):
    """Bind preparation copies to a frozen V34 manifest and the sole accepted remote target."""
    scope = REVIEWED_JOB.fullmatch(job)
    require(scope and isinstance(source_shas, list) and source_shas
            and all(isinstance(value, str) and SHA256.fullmatch(value) for value in source_shas)
            and len(source_shas) == len(set(source_shas)), "Invalid prepared source cleanup scope")
    plan, = scope.groups()
    # 其他未完成批次继续保护同源。本批只允许已登记到远程实体、不会从准备机读取本机副本的整包。
    sql = f"""
    SELECT COALESCE(json_agg(r),'[]') FROM (
      SELECT b.new_file_name AS package,b.entity_code AS entity,b.worker_group AS worker,
             b.source_locator->>'cachePath' AS path,b.source_locator->>'sourceUri' AS uri,
             b.source_locator->>'sourceVersion' AS version,sd.size_bytes AS size,sd.sha256,
             (NOT EXISTS(SELECT 1 FROM archive_delivery.delivery_batch other
                WHERE other.data_id=b.data_id AND other.batch_delivery_id<>p.delivery_id
                  AND other.status<>'DELIVERED')) AS eligible
      FROM archive_delivery.delivery_submit p
      JOIN archive_delivery.ingest_source src ON src.source_id=p.source_id
      JOIN archive_delivery.delivery_batch b ON b.batch_delivery_id=p.delivery_id
      JOIN archive_delivery.source_data sd ON sd.data_id=b.data_id
      WHERE p.delivery_id={batch} AND p.delivery_batch='{job}' AND p.pipeline_version_id=763
        AND p.submission_type='BATCH_CREATE' AND p.discovery_completed_at IS NOT NULL
        AND src.oss_uri='{MANIFEST_BASE}{plan}/{job}.archive-sources.json'
        AND 1=(SELECT count(*) FROM archive_delivery.delivery_submit s WHERE s.batch_delivery_id=p.delivery_id)
        AND b.entity_code IN ('june-1','june-2','june-3')
        AND EXISTS(SELECT 1 FROM archive_delivery.delivery_submit s WHERE s.batch_delivery_id=p.delivery_id
          AND s.submission_type='BATCH_SUBMIT' AND s.pipeline_version_id=760
          AND s.target_strategy->'targets'=jsonb_build_array(jsonb_build_object(
             'vendorCode','alibaba','entityCode',b.entity_code,'targetCount',{count})))
      ORDER BY b.new_file_name,b.source_seq
    ) r"""
    rows = readonly_query("group2", sql)
    owners = {(r["entity"], r["worker"]) for r in rows}
    require(len(rows) == len(source_shas) and {r["sha256"] for r in rows} == set(source_shas)
            and len({r["package"] for r in rows}) == count and len(owners) == 1
            and owners <= {(values[0], group) for group, values in GROUPS.items() if group != 'group2'},
            "Prepared manifest or remote owner differs")
    for row in rows:
        uri, version = row["uri"], row["version"]
        require(isinstance(uri, str) and RAW_URI.fullmatch(uri) and not {"..", "."}.intersection(uri.split("/"))
                and isinstance(version, str) and re.fullmatch(r"[a-fA-F0-9]{32}(?:-[0-9]+)?", version),
                "Invalid frozen original locator")
        # 与 Java 准备节点的 URI+版本目录一致，拒绝由数据库或调用方带来的随意路径。
        cache_id = UUID(bytes=hashlib.md5((uri + "#" + version).encode()).digest(), version=3)
        require(row["path"] == f"/data/work/source-cache/{cache_id}/{uri.rsplit('/', 1)[-1]}",
                "Prepared copy differs from the expected cache path")
        row["kind"] = "source"
    return rows


def reclaim_prepared(group, batch, count, request):
    """Delete exact cache copies after the remote child has been accepted by its approved owner."""
    require(group == "group2", "Prepared copies belong to the history preparer")
    job, source_shas = request["jobId"], request["sourceShas"]
    rows = prepared_source_facts(batch, count, job, source_shas)
    mount = actual_work_mount(workers(group))
    runner = load_reclaimer()

    def verified_copy(row):
        # 两次确认 inode，避免将校验后被替换的文件作为旧准备副本处理。
        path = runner.local_file(mount, row["path"], "source", batch)
        try:
            before = path.lstat()
            if runner.validate_cleanup_copy(mount, row, batch):
                return row, before
        except FileNotFoundError:
            return None

    # 逐文件校验 SHA 后重新读取 PG 的整包归属及其他引用，再只处理原路径上的同一 inode。
    with ThreadPoolExecutor(max_workers=2) as verify:
        verified = [entry for entry in verify.map(verified_copy, (r for r in rows if r["eligible"])) if entry]
    current = {row["sha256"]: row for row in prepared_source_facts(batch, count, job, source_shas)}
    audit = private_directory(batch) / f"prepared-source-reclaim-{time.time_ns()}.json"
    result = {"batchDeliveryId": batch, "jobId": job, "intent": "REMOTE_PREPARATION_COPIES_ONLY",
              "packageCount": count, "files": [row for row, _ in verified], "removed": [], "freedBytes": 0,
              "status": "PLANNED"}
    durable_file(audit, json_bytes(result))
    for row, before in verified:
        if row != current[row["sha256"]]:
            continue
        path = runner.local_file(mount, row["path"], "source", batch)
        try:
            after = path.lstat()
        except FileNotFoundError:
            continue
        if (before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns) != (
                after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns):
            continue
        path.unlink()
        result["removed"].append(row["path"])
        result["freedBytes"] += row["size"]
        durable_file(audit, json_bytes(result))
    result["status"] = "COMPLETE"
    durable_file(audit, json_bytes(result))
    return {key: result[key] for key in ("batchDeliveryId", "jobId", "intent", "packageCount", "freedBytes")}


def maintain_dates(group, day):
    """在目标执行机复用标准提交前的账户锁、窗口和精确旧目录策略。"""
    local = datetime.now(ZoneInfo("Asia/Shanghai"))
    require(day == (local.date() - timedelta(days=int(local.hour < 2))).isoformat(),
            "Maintenance date differs from the current business day")
    require(MAINTENANCE.is_file() and MAINTENANCE.resolve() == MAINTENANCE,
            "Installed FTP maintenance script unavailable")
    spec = importlib.util.spec_from_file_location("ftp_maintenance", MAINTENANCE)
    maintenance = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(maintenance)
    entity = GROUPS[group][0]
    scope = Path("/opt/archive-delivery-control") / f"ftp-date-maintenance-{day.replace('-', '')}"
    result = maintenance.maintain(entity, day, scope,
                                  read_account=lambda e, g: readonly_query(g, maintenance.account_sql(e, g)))
    return {key: result[key] for key in ("entity", "status", "dates", "files", "bytes", "auditSha256") if key in result}


def parse_action(arguments):
    # 同一解析同时服务本机与 SSH 两条入口；除了固定日期、组和整数，不接受调用方参数。
    require(len(arguments) in (3, 4), "Invalid worker action arguments")
    action, group = arguments[:2]
    require(group in GROUPS, "Unknown production Worker group")
    if action in ("sample", "maintain-dates") and len(arguments) == 3:
        return action, group, business_date(arguments[2]), None
    require(action in ("verify", "sftp", "ftp-directory", "reclaim", "reclaim-source", "reclaim-prepared")
            and len(arguments) == 4, "Unknown worker action")
    count = positive(arguments[3])
    require(count <= MAX_PACKAGES, "Wave exceeds verified package limit")
    subject = business_date(arguments[2]) if action in ("sftp", "ftp-directory") else positive(arguments[2])
    return action, group, subject, count


def ssh_action(arguments):
    # 强制命令的组由该机 authorized_keys 固定，SSH 客户端只能使用完整的受限动作字符串。
    require(len(arguments) == 2 and arguments[1] in GROUPS, "Unknown configured SSH worker")
    command = os.environ.get("SSH_ORIGINAL_COMMAND", "")
    require(len(command) <= 128 and re.fullmatch(r"[a-zA-Z0-9-]+(?: [a-zA-Z0-9-]+){3,4}", command),
            "Invalid restricted SSH request")
    verb, *action = command.split(" ")
    require(verb == "archive-history-worker" and action[1] == arguments[1], "SSH Worker group mismatch")
    return parse_action(action)


def stdin_request(limit):
    # 仅读取有界控制消息。超限或额外非 JSON 文本全部拒绝。
    raw = sys.stdin.buffer.read(limit + 1)
    require(len(raw) <= limit, "Worker request exceeds size limit")
    request = json.loads(raw)
    require(isinstance(request, dict), "Invalid worker request")
    return request


def main():
    # stderr 只输出受控校验信息或异常类型，回环 SSH 和 PostgreSQL 原始输出留在进程内。
    os.umask(0o077)
    arguments = sys.argv[1:]
    if arguments == ["--help"]:
        print("production-history-worker.py sample GROUP YYYY-MM-DD | maintain-dates GROUP YYYY-MM-DD | verify GROUP DELIVERY_ID COUNT | "
              "sftp GROUP YYYY-MM-DD COUNT | ftp-directory GROUP YYYY-MM-DD COUNT | reclaim GROUP DELIVERY_ID COUNT | "
              "reclaim-source GROUP DELIVERY_ID COUNT | reclaim-prepared GROUP BATCH_ID COUNT | ssh-guard GROUP")
        return
    action, group, subject, count = ssh_action(arguments) if arguments[:1] == ["ssh-guard"] else parse_action(arguments)
    if action == "sample":
        print(json.dumps(sample(group, subject), separators=(",", ":")))
        return
    if action == "maintain-dates":
        print(json.dumps(maintain_dates(group, subject), separators=(",", ":")))
        return
    request = stdin_request((4 * 1024**2) if action.startswith("reclaim") else 65536) if action != "verify" else None
    delivery = request.get("deliveryId") if action in ("sftp", "ftp-directory") else subject
    require(type(delivery) is int and 0 < delivery <= 2**63 - 1, "Invalid delivery identifier")
    # Serialize actual reads and release for each submission during restart or accidental duplicate invocation.
    descriptor = os.open(private_directory(delivery), os.O_RDONLY | os.O_DIRECTORY)
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if action == "verify":
            verify(group, delivery, count)
            return
        if action == "sftp":
            result = sftp(group, subject, count, request)
        elif action == "ftp-directory":
            result = local_ftp_directory(group, subject, count, request)
        else:
            operation = {"reclaim": reclaim, "reclaim-source": reclaim_source, "reclaim-prepared": reclaim_prepared}[action]
            result = operation(group, delivery, count, request)
    finally:
        os.close(descriptor)
    print(json.dumps(result, separators=(",", ":")))


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        # JSON、日期、OpenSSH 等库的异常正文可能携带请求内容，统一隐藏底层原始文本。
        print(f"History Worker failed ({type(error).__name__})", file=sys.stderr)
        sys.exit(1)
