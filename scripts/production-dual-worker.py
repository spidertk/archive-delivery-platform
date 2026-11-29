#!/usr/bin/env python3
"""登记预检和批次规划之后的跨机协调：中心 API 提交，每组在实际执行机独立验收。"""
import argparse
import base64
import concurrent.futures
from contextlib import contextmanager
import datetime as dt
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import select
import shlex
import subprocess
import threading
import time
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parent.parent
REMOTE = '/opt/archive-delivery-platform'
PRIMARY = os.environ.get('ARCHIVE_COORDINATOR_PRIMARY_HOST', 'archive-primary')
TARGETS = {'jun-2': ('group1', PRIMARY),
           'jun': ('group2', os.environ.get('ARCHIVE_COORDINATOR_EXTENSION_HOST', 'archive-extension'))}
STOP = threading.Event()
REMOTE_LEASE_PROCESSES = []
REMOTE_LEASE_FAILED = threading.Event()
REMOTE_LEASE_LAST_ACK = 0.0


class CoordinatorLeaseLost(RuntimeError):
    """协调链路丢失只允许重新核对既有提交，不允许失去排他保护后继续 POST。"""


class CoordinatorLeaseUnavailable(RuntimeError):
    """锁尚未释放或连接不可用时，守护服务可稍后从真实提交与收据恢复。"""


def host_command(host, command):
    """线上协调器直接访问本机回环；异机只使用受控 SSH 配置，不依赖操作者电脑或代理。"""
    local = os.environ.get('ARCHIVE_COORDINATOR_LOCAL_HOST')
    if local and local not in {target[1] for target in TARGETS.values()}:
        raise ValueError('Unknown coordinator local host')
    if host == local:
        return ['bash', '-se'] if command is None else ['bash', '-c', command]
    ssh = ['ssh', '-o', 'ProxyJump=none', '-o', 'BatchMode=yes', '-o', 'ConnectTimeout=10',
           '-o', 'ServerAliveInterval=10', '-o', 'ServerAliveCountMax=2']
    config = os.environ.get('ARCHIVE_COORDINATOR_SSH_CONFIG')
    if config:
        ssh += ['-F', config]
    return ssh+[host, command or 'bash -se']


def remote(host, command, timeout=45):
    """仅使用已登记 SSH 主机，输入通过 stdin 传递；任何失败停止新增提交，POST 不自动重发。"""
    command_line = host_command(host, None)
    result = subprocess.run(command_line, input='set -o pipefail\n'+command+'\n', text=True,
                            capture_output=True, timeout=timeout)
    if result.returncode:
        raise RuntimeError(f'Remote operation failed on {host}: {result.stderr[-1500:]} {result.stdout[-1500:]}')
    return result.stdout


def api(path, payload=None):
    """所有业务写入仍走唯一 API；请求超时保留事实，重启后先从 PG 找到已接受的提交。"""
    if payload is not None and (REMOTE_LEASE_FAILED.is_set()
            or any(process.poll() is not None for process in REMOTE_LEASE_PROCESSES)
            or (REMOTE_LEASE_PROCESSES and time.monotonic()-REMOTE_LEASE_LAST_ACK > 30)):
        raise CoordinatorLeaseLost('Coordinator lease connection was lost; no new POST')
    request = "curl -fsS --connect-timeout 5 --max-time 30 -H 'Content-Type: application/json' "
    if payload is not None:
        request += '--data-binary '+shlex.quote(json.dumps(payload))+' '
    return json.loads(remote(PRIMARY, request+shlex.quote('http://127.0.0.1:8080/api/v1'+path)))


def query(sql):
    """协调器仅查询中心 PG；固定 SQL 的动态部分均为已校验 ID、枚举或本次业务键。"""
    command = f'cd {REMOTE}\ndocker compose -f deploy/docker-compose.production.yml --env-file deploy/.env '
    command += "exec -T postgres psql -U archive -d archive_delivery -v ON_ERROR_STOP=1 -Atq -c "+shlex.quote(sql)
    return json.loads(remote(PRIMARY, command))


def save(path, value):
    """收据和进度原子写入；中断后的半文件不能作为已通过验收。"""
    temp = path.with_suffix(path.suffix+'.tmp')
    temp.write_text(json.dumps(value, ensure_ascii=False, indent=2)+'\n')
    temp.replace(path)


def delivery_date(now=None):
    """本次用户授权只覆盖 25/26 两日，02:00 后新提交使用 26 日，不复制或重建原始来源。"""
    now = now or dt.datetime.now(ZoneInfo('Asia/Shanghai'))
    boundary = dt.datetime(2026, 11, 26, 2, tzinfo=ZoneInfo('Asia/Shanghai'))
    if now >= boundary+dt.timedelta(days=1):
        raise RuntimeError('The authorized delivery window has ended')
    return '2026-11-26' if now >= boundary else '2026-11-25'


def submissions(batch_id, entity):
    """每组只恢复自己的单实体提交；已有提交先完成并验收，再领取下一波。"""
    return query(f"""SELECT coalesce(json_agg(s ORDER BY delivery_id),'[]') FROM
      (SELECT delivery_id,status,(target_strategy->'targets'->0->>'targetCount')::int AS expected
       FROM archive_delivery.delivery_submit WHERE batch_delivery_id={batch_id}
       AND jsonb_array_length(target_strategy->'targets')=1
       AND target_strategy->'targets'->0->>'entityCode'='{entity}') s""")


def disk_free(host):
    """同时保护准备缓存和最终 FTP 所在根盘；低于 30 GiB 时禁止新增消费。"""
    return int(remote(host, "python3 -c 'import shutil; print(shutil.disk_usage(\"/\").free)'"))


def worker_action(action, host, group, submit, args):
    """真实外部 GET、SHA 和 manifest 检查在实际机器执行，不跨组挂载工作目录。"""
    values = [action, str(submit['delivery_id']), str(submit['expected']), str(args.batch_id), args.batch_name, group]
    command = f'cd {REMOTE}\n./scripts/production-worker-verification.sh '+shlex.join(values)
    return remote(host, command, timeout=7200)


def maintain_before_submit(host, entity, day, batch_name):
    """在实体的执行机检查日期留存和磁盘，为本波新增使用同机账户锁。"""
    ledger = f'docs/evidence/{batch_name}/ftp-date-maintenance'
    values = ['bash', 'scripts/production-ftp-maintenance.sh', entity, day, ledger]
    return remote(host, f'cd {REMOTE}\n' + shlex.join(values), timeout=180)


def read_receipt(host, delivery_id, args):
    """只取验收日志和脱敏收据；完整 Pipeline、受控环境和节点凭据始终留在执行机。"""
    base = f'{REMOTE}/docs/evidence/{args.batch_name}/full'
    log = remote(host, 'cat '+shlex.quote(f'{base}/external-{delivery_id}.log'))
    receipt = json.loads(remote(host, 'cat '+shlex.quote(f'{base}/verified-{delivery_id}.json')))
    if hashlib.sha256(log.encode()).hexdigest() != receipt['logSha256']:
        raise RuntimeError('Remote verification receipt has a different log SHA')
    return receipt, log


def copy_receipt_to_primary(delivery_id, receipt, log, args):
    """验收证据可复制用于主机白名单回收；实际任务目录和来源缓存从不跨机共享。"""
    payload = base64.b64encode(json.dumps({'receipt': receipt, 'log': log}).encode()).decode()
    code = f'''import base64,json,pathlib
p=json.loads(base64.b64decode({payload!r}))
root=pathlib.Path({(REMOTE+'/docs/evidence/'+args.batch_name+'/full')!r});root.mkdir(parents=True,exist_ok=True)
(root/'external-{delivery_id}.log').write_text(p['log'])
(root/'verified-{delivery_id}.json').write_text(json.dumps(p['receipt'],indent=2)+'\\n')
'''
    remote(PRIMARY, "python3 - <<'PY'\n"+code+'PY')


def wait_delivery(submit, args):
    """等待有效任务终态；BLOCKED 或暂停立即通知协调器停止新增提交，不改租约或伪造结果。"""
    delivery_id = submit['delivery_id']
    deadline = time.monotonic()+7200
    while time.monotonic() < deadline:
        summary = api(f'/dashboard/summary?deliveryId={delivery_id}')
        save(args.evidence/f'summary-{delivery_id}.json', summary)
        if summary['deliveryStatus'] == 'DELIVERED' and summary['succeeded'] == submit['expected']:
            return
        if summary['blocked'] or summary.get('paused') or summary['deliveryStatus'] in ('BLOCKED', 'CANCELLED'):
            raise RuntimeError(f'Delivery {delivery_id} requires normal repair/retry; no new submissions')
        print(f'DUAL PROGRESS deliveryId={delivery_id} succeeded={summary["succeeded"]}/{submit["expected"]}', flush=True)
        time.sleep(15)
    raise TimeoutError(f'Delivery {delivery_id} exceeded its observation window')


def verify_saved_receipt(delivery_id, expected, args):
    """只有真实验收收据与原日志字节 SHA 一致，才能恢复已完成提交或认可另一已完成组。"""
    receipt = json.loads((args.evidence/f'verified-{delivery_id}.json').read_text())
    log = args.evidence/f'external-{delivery_id}.log'
    if (receipt['deliveryId'] != delivery_id or receipt['expected'] != expected
            or hashlib.sha256(log.read_bytes()).hexdigest() != receipt['logSha256']):
        raise RuntimeError('Existing verification receipt is inconsistent')
    return receipt


def drain_requested(args):
    """运维只停止新增消费；已接受的提交必须先完成真实交付和独立验收。"""
    marker = getattr(args, 'drain_file', None)
    return marker is not None and marker.exists()


def run_group(entity, args):
    """两组独立推进各自最多 100 包的波次，任何一组验收失败会阻止两组继续创建提交。"""
    group, host = TARGETS[entity]
    handled = set()
    while not STOP.is_set():
        for submit in submissions(args.batch_id, entity):
            delivery_id = submit['delivery_id']
            if delivery_id in handled:
                continue
            wait_delivery(submit, args)
            local_receipt = args.evidence/f'verified-{delivery_id}.json'
            local_log = args.evidence/f'external-{delivery_id}.log'
            fresh_verification = not local_receipt.exists()
            if fresh_verification:
                worker_action('verify', host, group, submit, args)
                receipt, log = read_receipt(host, delivery_id, args)
                local_log.write_text(log)
                save(local_receipt, receipt)
            receipt = verify_saved_receipt(delivery_id, submit['expected'], args)
            # 已有收据仍先核对 DELIVERED/包数与日志 SHA；只有新验收才拉取大清单，避免恢复时让执行机空等旧快照。
            if fresh_verification:
                save(args.evidence/f'delivery-{delivery_id}.json', api(f'/deliveries/{delivery_id}'))
                save(args.evidence/f'tasks-{delivery_id}.json', api(f'/deliveries/{delivery_id}/tasks'))
            # 每个已独立验收的执行机回收本单 FTP 副本，是否回收源缓存由工作卷的实际余量决定。
            worker_action('cleanup', host, group, submit, args)
            # 初次准备遗留在主机的同 URI 缓存也必须等待相应包独立验收，之后才按同一策略回收。
            if host != PRIMARY and disk_free(PRIMARY) < 75*1024**3:
                copy_receipt_to_primary(delivery_id, receipt, local_log.read_text(), args)
                worker_action('cleanup', PRIMARY, 'group1', submit, args)
            print(f'DUAL VERIFIED entity={entity} deliveryId={delivery_id} tasks={submit["expected"]}', flush=True)
            handled.add(delivery_id)
        if STOP.is_set() or drain_requested(args):
            return
        day = delivery_date()
        capacity = query(f"""SELECT json_build_object('remaining',
          (SELECT count(DISTINCT new_file_name) FROM archive_delivery.delivery_batch WHERE batch_delivery_id={args.batch_id}
           AND delivery_id IS NULL AND entity_code='{entity}' AND worker_group='{group}'),
          'reserved',(SELECT count(*) FROM archive_delivery.delivery_task WHERE delivery_entity_id=(SELECT delivery_entity_id
           FROM archive_delivery.delivery_entity WHERE vendor_code='alibaba' AND entity_code='{entity}') AND delivery_date='{day}'))""")
        count = capacity['remaining']
        room = 6000-capacity['reserved']
        if not count:
            print(f'DUAL GROUP PASSED entity={entity} submissions={len(handled)}', flush=True)
            return
        if room <= 0:
            raise RuntimeError(f'{entity} reached 6000 reserved files; drain both groups and redistribute unconsumed packages')
        maintain_before_submit(host, entity, day, args.batch_name)
        if disk_free(host) < 30*1024**3:
            raise RuntimeError(f'{entity} has less than 30 GiB; no new packages consumed')
        # 新来源先各组两包走完整生产 DAG 和外部验收，再扩大波次；恢复已有验收单无需重复试跑。
        wave = args.wave_size if handled else args.trial_size
        payload = {'ossUri': args.source_uri, 'pipelineCode': 'archive-delivery', 'deliveryDate': day,
                   'deliveryBatch': args.batch_name,
                   'targets': [{'vendorCode': 'alibaba', 'entityCode': entity, 'targetCount': min(wave, count, room)}]}
        save(args.evidence/f'next-{entity}.json', payload)
        accepted = api('/deliveries', payload)
        save(args.evidence/f'accepted-{accepted["deliveryId"]}.json', accepted)
        print(f'DUAL SUBMITTED entity={entity} deliveryId={accepted["deliveryId"]} tasks={payload["targets"][0]["targetCount"]}', flush=True)


def run(args):
    """只接管已经生产登记入口预检的同一批次；等待完整规划后校验实体和执行组覆盖。"""
    args.evidence.mkdir(parents=True, exist_ok=True)
    while True:
        batch = api(f'/delivery-batches/{args.batch_id}')
        if batch['deliveryBatch'] != args.batch_name or batch['sourceUri'] != args.source_uri:
            raise ValueError('Batch differs from the authorized source or batch name')
        if batch['status'] == 'BLOCKED':
            raise RuntimeError('Batch preparation is blocked; repair it before coordinating delivery')
        if batch.get('discoveryCompletedAt'):
            break
        print(f'DUAL WAIT PLAN batchDeliveryId={args.batch_id} status={batch["status"]}', flush=True)
        time.sleep(20)
    entry = remote(PRIMARY, 'cat '+shlex.quote(f'{REMOTE}/docs/evidence/{args.batch_name}/production-plan-entry.log'))
    if 'REAL PREFLIGHT PASSED' not in entry:
        raise RuntimeError('The production registry preflight is missing')
    (args.evidence/'production-plan-entry.log').write_text(entry)
    allocation = query(f"""SELECT json_agg(s) FROM (SELECT entity_code,worker_group,count(DISTINCT new_file_name) AS packages
      FROM archive_delivery.delivery_batch WHERE batch_delivery_id={args.batch_id} GROUP BY 1,2) s""")
    if any(row['entity_code'] not in TARGETS or TARGETS[row['entity_code']][0] != row['worker_group'] for row in allocation):
        raise RuntimeError('Planning includes an unauthorized entity or group')
    save(args.evidence/'allocation.json', allocation)
    selected = list(TARGETS)
    errors = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        futures = {pool.submit(run_group, entity, args): entity for entity in selected}
        for future in concurrent.futures.as_completed(futures):
            try:
                future.result()
            except Exception as error:
                STOP.set()
                errors.append({'entity': futures[future], 'error': str(error),
                               'leaseLost': isinstance(error, CoordinatorLeaseLost)})
                print(f'DUAL STOP entity={futures[future]} error={error}', flush=True)
    if errors:
        if all(error['leaseLost'] for error in errors):
            raise CoordinatorLeaseLost('Coordinator connection lost; recover existing submissions before POST')
        save(args.evidence/'requires-attention.json', errors)
        raise RuntimeError('Production coordination stopped; review requires-attention.json')
    if drain_requested(args):
        print(f'DUAL COORDINATOR DRAINED batchDeliveryId={args.batch_id}; delivery remains pending', flush=True)
        return
    final = api(f'/dashboard/summary?deliveryId={args.batch_id}')
    save(args.evidence/'batch-final-summary.json', final)
    if final['deliveryStatus'] != 'DELIVERED':
        raise RuntimeError('Groups finished but the batch is not delivered')
    print(f'DUAL BATCH PASSED batchDeliveryId={args.batch_id}', flush=True)


def coordinator_lock_code(batch_id, timeout_seconds=60):
    """远端只接受心跳；控制器退出、断电或失联后有界释放进程持有的 OS 锁，锁文件和业务租约保留。"""
    path = f'{REMOTE}/.tools/production-dual-{batch_id}.lock'
    return f'''import fcntl,os,pathlib,select,sys,time
p=pathlib.Path({path!r});p.parent.mkdir(exist_ok=True)
with p.open('a') as lock:
 fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
 print('COORDINATOR_LOCKED',flush=True)
 pending=b'';deadline=time.monotonic()+{timeout_seconds!r}
 while select.select([sys.stdin],[],[],max(0,deadline-time.monotonic()))[0]:
  data=os.read(sys.stdin.fileno(),256)
  if not data or len(pending)+len(data)>256:
   break
  pending+=data
  while b'\\n' in pending:
   line,pending=pending.split(b'\\n',1)
   if line != b'PING':
    sys.exit(1)
   deadline=time.monotonic()+{timeout_seconds!r}
   print('COORDINATOR_ALIVE',flush=True)
'''


def coordinator_heartbeat(processes, stopped):
    """每十秒双端确认锁仍由当前连接持有；未收到确认先关闭 POST 门禁，不能凭 TCP 存活认定排他。"""
    global REMOTE_LEASE_LAST_ACK
    while not stopped.is_set():
        try:
            for process in processes:
                process.stdin.write('PING\n')
                process.stdin.flush()
                if (not select.select([process.stdout], [], [], 10)[0]
                        or process.stdout.readline().strip() != 'COORDINATOR_ALIVE'):
                    raise CoordinatorLeaseLost('No coordinator heartbeat acknowledgement')
            REMOTE_LEASE_LAST_ACK = time.monotonic()
        except (OSError, ValueError, CoordinatorLeaseLost):
            REMOTE_LEASE_FAILED.set()
            return
        stopped.wait(10)


@contextmanager
def remote_coordinator_lease(batch_id):
    """双机 OS 锁和心跳覆盖全部提交；失联后停止 POST，并由远端超时释放本进程的锁。"""
    global REMOTE_LEASE_LAST_ACK
    processes = []
    stopped = threading.Event()
    heartbeat = None
    REMOTE_LEASE_FAILED.clear()
    try:
        for host in sorted({target[1] for target in TARGETS.values()}):
            command = host_command(host, 'python3 -c '+shlex.quote(coordinator_lock_code(batch_id)))
            process = subprocess.Popen(command,stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
            processes.append(process)
            if (not select.select([process.stdout], [], [], 20)[0]
                    or process.stdout.readline().strip() != 'COORDINATOR_LOCKED'):
                raise CoordinatorLeaseUnavailable('Executor lock is occupied or SSH lock acquisition failed')
        REMOTE_LEASE_PROCESSES.extend(processes)
        REMOTE_LEASE_LAST_ACK = time.monotonic()
        heartbeat = threading.Thread(target=coordinator_heartbeat, args=(processes, stopped), daemon=True)
        heartbeat.start()
        yield
    finally:
        stopped.set()
        if heartbeat:
            heartbeat.join(timeout=25)
        REMOTE_LEASE_PROCESSES.clear()
        for process in reversed(processes):
            # 心跳写入失败后 close 也可能报告断管；仍必须继续回收另一主机的连接。
            try:
                process.stdin.close()
            except (OSError, ValueError):
                pass
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
            process.stdout.close()
            process.stderr.close()


def main():
    # 本机批次排他锁覆盖两个组，避免重启或重复启动造成额外的独立提交。
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('batch_id', type=int)
    parser.add_argument('batch_name')
    parser.add_argument('--wave-size', type=int, default=100)
    parser.add_argument('--trial-size', type=int, default=2)
    parser.add_argument('--drain-file', type=Path)
    args = parser.parse_args()
    if (args.batch_id <= 0 or not re.fullmatch(r'[A-Za-z0-9_-]+', args.batch_name)
            or not 1 <= args.wave_size <= 100 or not 1 <= args.trial_size <= args.wave_size):
        parser.error('Invalid batch identity or wave size')
    args.evidence = ROOT/'docs'/'evidence'/args.batch_name/'full'
    args.evidence.mkdir(parents=True, exist_ok=True)
    directory = ROOT/'.tools'
    directory.mkdir(exist_ok=True)
    args.drain_file = args.drain_file or directory/f'production-dual-{args.batch_id}.drain'
    # 业务/验收故障留存停写标记，systemd 重启也不得越过；只有链路故障允许恢复真实已有事实。
    if (args.evidence/'requires-attention.json').exists() or drain_requested(args):
        print('DUAL COORDINATOR STOPPED: attention or drain marker requires review', flush=True)
        return
    # 受控配置独立于中心批次，用于在协调器接管前核对获授权的来源。
    args.source_uri = os.environ.get('PROD_OSS_URI', '').strip()
    if not args.source_uri.startswith('oss://'):
        parser.error('PROD_OSS_URI must identify the authorized OSS source')
    print(f'DUAL COORDINATOR START at={dt.datetime.now(dt.timezone.utc).isoformat()}', flush=True)
    try:
        with (directory/f'production-dual-{args.batch_id}.lock').open('a') as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as error:
                raise CoordinatorLeaseUnavailable('Another local coordinator owns this batch') from error
            with remote_coordinator_lease(args.batch_id):
                run(args)
    except (CoordinatorLeaseLost, CoordinatorLeaseUnavailable):
        raise
    except Exception as error:
        if not (args.evidence/'requires-attention.json').exists():
            save(args.evidence/'requires-attention.json', {'errorType': type(error).__name__,
                 'message': 'Coordinator stopped; review logs and business facts before recovery'})
        raise


if __name__ == '__main__':
    main()
