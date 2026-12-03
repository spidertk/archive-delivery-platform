#!/usr/bin/env python3
"""Archive SFTP audit and notification on the delivery hosts."""

import argparse
import concurrent.futures
import csv
import fcntl
import http.client
import ipaddress
import json
import os
from pathlib import Path
import pwd
import re
import socket
import stat
import struct
import subprocess
import sys
import time
from datetime import date, datetime, time as clock_time, timedelta
from zoneinfo import ZoneInfo


BUSINESS_TZ = ZoneInfo("Asia/Shanghai")
ENTITIES = ("june", "june-1", "june-2", "june-3")
ACCOUNT = "maas_reader"
CHROOT = Path("/srv/maas-sftp")
DETAIL_DIR = Path("/var/lib/archive-sftp-audit")
DETAIL_FIELDS = ("read_at", "entity", "delivery_date", "file_name", "bytes", "file_bytes", "complete", "close", "source")
SESSION = re.compile(rb": session (opened|closed) for local user maas_reader from \[([^\]]+)\]\s*$")
CLOSE = re.compile(rb': (forced )?close "([A-Za-z0-9_./-]+)" bytes read ([0-9]{1,14}) written 0\s*$')
MAX_TRACKED_SESSIONS = 4096
WEBHOOK = re.compile(r"https://qyapi\.weixin\.qq\.com/cgi-bin/webhook/send\?key=[A-Za-z0-9-]+")


def transfer_event(datagram, entity, root=CHROOT):
    # 仅核对本实体的业务成品。强制关闭或大小无法证明时，保留读取明细供查账。
    match = CLOSE.search(datagram)
    if not match:
        return None
    name = match[2].decode("ascii").removeprefix("./").removeprefix("/")
    package = re.fullmatch(rf"maasData/archive/{entity}/(\d{{4}}-\d\d-\d\d)/(batch_\d+\.tar\.gz)", name)
    transferred = int(match[3])
    if not package or not transferred:
        return None
    file = root / name
    size = None
    try:
        info = file.stat()
        if file.resolve(strict=True) == file and stat.S_ISREG(info.st_mode):
            size = info.st_size
    except (OSError, RuntimeError):
        pass
    return {"entity": entity, "delivery_date": package[1], "file_name": package[2], "bytes": transferred,
            "file_bytes": size, "complete": not match[1] and transferred == size,
            "close": "forced" if match[1] else "normal"}


def connection_source(address):
    # IPv4 映射到 IPv6 的回环同样属于本机验收，地址本身不进入日志及 CSV。
    try:
        ip = ipaddress.ip_address(address)
    except ValueError:
        return "unknown"
    ip = getattr(ip, "ipv4_mapped", None) or ip
    return "loopback" if ip.is_loopback else "network"


def audit_event(datagram, entity, pid, sessions):
    # 成功打开 SFTP 会话作为登录证据。用相同内核进程身份关联关闭记录，区分本机回验。
    session = SESSION.search(datagram)
    if session:
        sessions.pop(pid, None)
        if session[1] == b"opened":
            if len(sessions) >= MAX_TRACKED_SESSIONS:
                sessions.pop(next(iter(sessions)))
            source = connection_source(session[2].decode("ascii", errors="replace"))
            sessions[pid] = source
            if source == "network":
                return {"entity": entity, "login_at": datetime.now(BUSINESS_TZ).isoformat()}
        return None
    event = transfer_event(datagram, entity)
    if event:
        event.update(source=sessions.get(pid, "unknown"), read_at=datetime.now(BUSINESS_TZ).isoformat())
    return event


def record_event(event, root=DETAIL_DIR):
    # 登录与逐包明细按北京时间分别追加。登录证据随审计落盘，定时汇总无需扫描全机系统日志。
    login = event.get("login_at")
    day = (login or event["read_at"])[:10]
    name = f"logins-{day}.jsonl" if login else f"{day}.jsonl"
    line = json.dumps(event, separators=(",", ":"))
    with (root / name).open("a", encoding="utf-8") as output:
        output.write(line + "\n")
    if not login:
        print(line, flush=True)


def audit(entity):
    # 通过 systemd 传入 chroot 内的 syslog socket。只接收内核标记为业务账号的进程报文。
    if os.environ.get("LISTEN_PID") != str(os.getpid()) or os.environ.get("LISTEN_FDS") != "1":
        raise RuntimeError("SFTP audit socket was not passed by systemd")
    reader_uid = pwd.getpwnam(ACCOUNT).pw_uid
    sessions = {}
    with socket.socket(fileno=3) as listener:
        while True:
            message, metadata, flags, _ = listener.recvmsg(8192, socket.CMSG_SPACE(12))
            if flags & (socket.MSG_TRUNC | socket.MSG_CTRUNC):
                continue
            owners = [struct.unpack("3i", raw) for level, kind, raw in metadata
                      if level == socket.SOL_SOCKET and kind == socket.SCM_CREDENTIALS and len(raw) == 12]
            if len(owners) == 1 and owners[0][1] == reader_uid:
                event = audit_event(message, entity, owners[0][0], sessions)
                if event:
                    record_event(event)


def validate_interval(start, end):
    # 受限 SSH 采集每次最多读取一个北京时间自然日。
    if not 0 < start <= end <= time.time() + 60 or end - start > 24 * 3600:
        raise ValueError("invalid collection interval")


def audit_rows(entity, start, end, root, prefix, stamp_field):
    # 查询只读取受控每日文件，跳过正在写入的尾行，按记录时刻应用左闭右开区间。
    validate_interval(start, end)
    day = datetime.fromtimestamp(start, BUSINESS_TZ).date()
    last_day = datetime.fromtimestamp(end, BUSINESS_TZ).date()
    while day <= last_day:
        path = root / f"{prefix}{day.isoformat()}.jsonl"
        day += timedelta(days=1)
        try:
            stream = path.open(encoding="utf-8")
        except FileNotFoundError:
            continue
        with stream:
            for line in stream:
                if not line.endswith("\n"):
                    break
                event = json.loads(line)
                stamp = datetime.fromisoformat(event[stamp_field]).timestamp()
                if event["entity"] == entity and start <= stamp < end:
                    yield event


def download_details(entity, start, end, root=DETAIL_DIR):
    for event in audit_rows(entity, start, end, root, "", "read_at"):
        yield {field: event[field] for field in DETAIL_FIELDS}


def collect(entity, start, end, root=DETAIL_DIR):
    # 只统计真正进入 SFTP 的网络会话及对应来源的整包读取，回环回验可在导出明细查到。
    validate_interval(start, end)
    subprocess.run(["systemctl", "is-active", "--quiet", "archive-sftp-audit.service"], check=True, timeout=4)
    result = {"entity": entity, "start": start, "end": end, "logins": 0, "downloads": 0, "bytes": 0}
    result["logins"] = sum(1 for _ in audit_rows(entity, start, end, root, "logins-", "login_at"))
    for event in download_details(entity, start, end, root):
        if event["complete"] and event["source"] == "network":
            result["downloads"] += 1
            result["bytes"] += event["bytes"]
    return result


def remote_collection(config_dir, address, arguments, timeout):
    # 同一受限公钥承载两类只读采样。固定对端公钥，禁用 SSH agent 和端口转发。
    ipaddress.IPv4Address(address)
    args = ["ssh", "-F", "/dev/null", "-T", "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=yes",
            "-o", f"UserKnownHostsFile={config_dir / 'known_hosts'}", "-o", "GlobalKnownHostsFile=/dev/null",
            "-o", "UpdateHostKeys=no", "-o", "ConnectTimeout=5", "-o", "IdentityAgent=none",
            "-o", "ClearAllForwardings=yes", "-o", "IdentitiesOnly=yes", "-i", str(config_dir / "id_ed25519"),
            f"root@{address}", *arguments]
    result = subprocess.run(args, stdin=subprocess.DEVNULL, capture_output=True, text=True, check=True, timeout=timeout)
    return json.loads(result.stdout)


def collect_target(config_dir, entity, address, interval):
    # 对端结果必须绑定目标实体和查询时间，缺采样会在告警中单独显示。
    if not address:
        return collect(entity, *interval)
    data = remote_collection(config_dir, address, tuple(map(str, interval)), 42)
    if (data.get("entity"), data.get("start"), data.get("end")) != (entity, *interval):
        raise ValueError("collector identity or interval mismatch")
    if any(type(data.get(key)) is not int or data[key] < 0 for key in ("logins", "downloads", "bytes")):
        raise ValueError("invalid collector totals")
    return data


def wecom_address(env_file):
    # 复用新中心 API 的受控配置。URL 仅在当前进程内解析，日志里不包含参数或响应正文。
    for line in env_file.read_text().splitlines():
        key, sep, value = line.partition("=")
        if sep and key.strip() == "ARCHIVE_INGEST_MONITOR_WEBHOOK_URL":
            address = value.strip().strip("\"'")
            if WEBHOOK.fullmatch(address):
                return address.removeprefix("https://qyapi.weixin.qq.com")
            break
    raise RuntimeError("controlled WeCom webhook is not configured")


def send_wecom(path, message):
    # 只请求企业微信固定域名，无重定向。HTTP 与整数 errcode=0 同时确认后才能推进通知游标。
    encoded = json.dumps({"msgtype": "text", "text": {"content": message}}, ensure_ascii=False).encode()
    connection = http.client.HTTPSConnection("qyapi.weixin.qq.com", timeout=15)
    try:
        connection.request("POST", path, body=encoded, headers={"Content-Type": "application/json; charset=utf-8"})
        response = connection.getresponse()
        if response.status != 200:
            raise RuntimeError("WeCom did not acknowledge notification")
        code = json.loads(response.read(8192)).get("errcode")
        if type(code) is not int or code != 0:
            raise RuntimeError("WeCom did not acknowledge notification")
    finally:
        connection.close()


def local_stamp(day, hour=0):
    return int(datetime.combine(day, clock_time(hour), BUSINESS_TZ).timestamp())


def coordinator(config_dir):
    # 固定四台及本机身份，避免把误配置或克隆带来的日志当作业务结果。
    config = json.loads((config_dir / "coordinator.json").read_text())
    targets = config["targets"]
    joined = config.get("joined", {})
    local_targets = {entity for entity, address in targets.items() if not address}
    if set(targets) != set(ENTITIES) or local_targets != {"june-2"}:
        raise ValueError("invalid SFTP monitor targets")
    if set(joined) - set(targets) or any(type(value) is not int or value < 0 for value in joined.values()):
        raise ValueError("invalid SFTP monitor onboarding time")
    return config, joined


def collect_hosts(config_dir, targets, intervals, collector):
    # 并行查询四台并保留已读结果。缺测由通知或导出入口按各自口径处理。
    rows = {}
    with concurrent.futures.ThreadPoolExecutor(max_workers=len(ENTITIES)) as pool:
        jobs = {entity: pool.submit(collector, config_dir, entity, targets[entity], interval)
                for entity, interval in intervals.items()}
        for entity, future in jobs.items():
            try:
                rows[entity] = future.result()
            except (KeyError, OSError, ValueError, RuntimeError, subprocess.SubprocessError):
                print(f"{entity}: SFTP audit collection failed", file=sys.stderr)
    return rows


def daily_report(day, end, deadline, rows):
    # 每台都要有登录及整包读取。到期时明确指出各台缺失的事实或采集故障。
    lines = []
    ready = 0
    for entity in ENTITIES:
        row = rows.get(entity)
        if row is None:
            lines.append(f"{entity} · 采集未确认")
        elif not row["logins"] or not row["downloads"]:
            labels = (("logins", "无登录"), ("downloads", "无整包下载"))
            missing = "、".join(label for key, label in labels if not row[key])
            lines.append(f"{entity} · {missing}")
        else:
            ready += 1
            gb = row["bytes"] / 1e9
            lines.append(f"{entity} · 登录 {row['logins']} 次 · 整包读取 {row['downloads']} 次 · {gb:.2f} GB")
    if ready < len(ENTITIES) and end < deadline:
        return None
    success = ready == len(ENTITIES)
    title = "SFTP 下载正常" if success else "SFTP 下载告警"
    cutoff = datetime.fromtimestamp(end, BUSINESS_TZ).strftime("%H:%M")
    text = "\n".join([f"{title} · {ready}/{len(ENTITIES)} 台", f"{day}  02:00–{cutoff}（北京时间）", *lines])
    return {"kind": "success" if success else "alert", "text": text}


def detail_target(config_dir, entity, address, interval):
    # 明细响应须绑定实体和时间。导出仅使用受控字段，异机查询沿用原受限密钥。
    if not address:
        return list(download_details(entity, *interval))
    result = remote_collection(config_dir, address, ("details", *map(str, interval)), 55)
    if (result.get("entity"), result.get("start"), result.get("end")) != (entity, *interval):
        raise ValueError("detail collector identity or interval mismatch")
    rows = result["details"]
    if not isinstance(rows, list) or any(row["entity"] != entity for row in rows):
        raise ValueError("invalid detail collector rows")
    return [{field: row[field] for field in DETAIL_FIELDS} for row in rows]


def export_details(config_dir, day, output):
    # 导出按北京时间读取日查询，四台均成功才输出，防止把缺机的明细当作零读取。
    config, joined = coordinator(config_dir)
    start, end = local_stamp(day), min(local_stamp(day + timedelta(days=1)), int(time.time()))
    validate_interval(start, end)
    intervals = {entity: (min(end, max(start, joined.get(entity, 0))), end) for entity in ENTITIES}
    rows = collect_hosts(config_dir, config["targets"], intervals, detail_target)
    if set(rows) != set(ENTITIES):
        raise RuntimeError("SFTP detail export incomplete")
    events = (item for entity in ENTITIES for item in rows[entity])
    writer = csv.DictWriter(output, fieldnames=DETAIL_FIELDS)
    writer.writeheader()
    writer.writerows(sorted(events, key=lambda item: (item["read_at"], item["entity"], item["file_name"])))


def save_state(path, state):
    # 同目录替换与落盘后再发送，确保进程重启时原待发内容仍可确认。
    temp = path.with_suffix(".tmp")
    with temp.open("w", encoding="utf-8") as output:
        json.dump(state, output, ensure_ascii=False)
        output.flush()
        os.fsync(output.fileno())
    temp.replace(path)


def flush_pending(path, state, webhook):
    # HTTP 与企业微信回执均确认才标记当日已报。失败保留同一份待发原文。
    pending = state["pending"]
    send_wecom(webhook, pending["text"])
    state["sent"] = pending["kind"]
    state["pending"] = None
    save_state(path, state)
    print("SFTP WeCom notification acknowledged", flush=True)


def run(config_dir, state_dir, preview):
    # 日结果由同一进程锁保护，按北京时间日期去重。加两秒日志余量，采样上界固定在 07:00。
    config, joined = coordinator(config_dir)
    state_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    path = state_dir / "daily-report.json"
    with (state_dir / "run.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        now = int(time.time()) - 2
        day = datetime.fromtimestamp(now, BUSINESS_TZ).date()
        start, deadline = local_stamp(day, 2), local_stamp(day, 7)
        end = min(now, deadline)
        if end <= start:
            return 0

        state = json.loads(path.read_text()) if path.exists() else {}
        if state.get("pending") and not preview:
            flush_pending(path, state, wecom_address(Path(config["api_env_file"])))
        sent_today = state.get("day") == day.isoformat() and state.get("sent")
        if sent_today and not preview:
            return 0

        intervals = {entity: (max(start, joined.get(entity, 0)), end)
                     for entity in ENTITIES if joined.get(entity, 0) < end}
        rows = collect_hosts(config_dir, config["targets"], intervals, collect_target)
        message = daily_report(day, end, deadline, rows)
        missing_host = len(rows) < len(ENTITIES)
        if preview:
            print(json.dumps({"targets": rows, "report": message, "sent": sent_today or None}, ensure_ascii=False))
            return int(missing_host)
        if message:
            state = {"day": day.isoformat(), "pending": message, "sent": None}
            save_state(path, state)
            flush_pending(path, state, wecom_address(Path(config["api_env_file"])))
        return int(missing_host and not message)


def dispatch_collection(entity, request):
    # 受限密钥仅能读取固定实体的时段汇总、明细或固定性能采样，任何输入都不转交 shell。
    if request == "performance":
        sampler = Path(__file__).with_name("archive-performance-monitor.py")
        subprocess.run([sys.executable, str(sampler), "sample", "--entity", entity],
                       stdin=subprocess.DEVNULL, check=True, timeout=14)
        return
    query = re.fullmatch(r"(details )?([0-9]{1,12}) ([0-9]{1,12})", request)
    if not query:
        raise ValueError("invalid collector request")
    start, end = int(query[2]), int(query[3])
    if query[1]:
        result = {"entity": entity, "start": start, "end": end, "details": list(download_details(entity, start, end))}
    else:
        result = collect(entity, start, end)
    print(json.dumps(result, separators=(",", ":")))


def main():
    # 发送入口和明细导出分开，读取明细无需读取机器人凭据或接触发送状态。
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=("audit", "collect", "run", "details"))
    parser.add_argument("--entity", choices=ENTITIES)
    parser.add_argument("--config-dir", type=Path, default=Path("/etc/archive-sftp-monitor"))
    parser.add_argument("--state-dir", type=Path, default=Path("/var/lib/archive-sftp-monitor"))
    parser.add_argument("--preview", action="store_true")
    parser.add_argument("--date", type=date.fromisoformat)
    args = parser.parse_args()
    try:
        if args.mode == "audit" and args.entity:
            audit(args.entity)
        elif args.mode == "collect" and args.entity:
            dispatch_collection(args.entity, os.environ.get("SSH_ORIGINAL_COMMAND", ""))
        elif args.mode == "run":
            return run(args.config_dir, args.state_dir, args.preview)
        elif args.mode == "details" and args.date:
            export_details(args.config_dir, args.date, sys.stdout)
        else:
            parser.error("audit and collect require --entity, details requires --date")
    except (KeyError, OSError, RuntimeError, ValueError, subprocess.SubprocessError, http.client.HTTPException) as error:
        print(f"SFTP monitor failed ({type(error).__name__})", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
