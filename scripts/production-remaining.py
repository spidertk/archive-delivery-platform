#!/usr/bin/env python3
"""生产入口内部的全量续跑器：PG 只读，提交走 API，验收通过后回收当前批次的可重建副本。"""
import argparse
from concurrent.futures import ThreadPoolExecutor
import datetime
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path, PurePosixPath
import re
import shutil
import subprocess
import sys
import time
import urllib.request
import uuid

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / 'nodes' / 'python'))
from ftp_policy import archive_package, date_name, ftp_planning_policy

API = 'http://127.0.0.1:8080/api/v1'
COMPOSE = ['docker', 'compose', '-f', 'deploy/docker-compose.production.yml', '--env-file', 'deploy/.env']
MIN_WORK_BYTES = 31 * 1024**3
CUTOFF_BUFFER_SECONDS = 180


def recommend_wave(snapshot, wave_size):
    """按厂商和业务日复算波次及只读运维建议，旧目录仅作为候选信息。"""
    policy = ftp_planning_policy(snapshot['vendorCode'])
    delivery_date = snapshot['deliveryDate']
    if not date_name(delivery_date):
        raise ValueError('Invalid wave delivery date')
    remaining = snapshot['remaining']
    ftp_used = snapshot['ftpUsed']
    work_free = snapshot['workFreeBytes']
    ftp_free = snapshot['ftpFreeBytes']
    package_size = snapshot['maxPackageBytes']
    now = snapshot['observedAt']
    cutoff = snapshot['cutoffAt']
    if any(type(value) is not int or value < 0
           for value in (remaining, ftp_used, work_free, ftp_free, package_size)):
        raise ValueError('Wave counts and byte totals must be nonnegative integers')
    if not 0 < package_size <= 100 * 1024**2 or not 1 <= wave_size <= 100:
        raise ValueError('Invalid package byte limit or wave size')
    if not isinstance(snapshot['sharedVolume'], bool) or not all(
            isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)
            for value in (now, cutoff)):
        raise ValueError('Wave advice requires actual volume topology and epoch-second timestamps')

    # 同一批次、同一执行组只用近期已独立验收的正式波次；两包试跑不参与吞吐估计。
    recent = snapshot['recentWaves'][-8:]
    if any(type(item['packages']) is not int or item['packages'] < 1 or not math.isfinite(item['seconds'])
           or item['seconds'] <= 0 for item in recent):
        raise ValueError('Wave samples must have positive package counts and durations')
    rates = sorted(item['seconds'] / item['packages'] for item in recent if item['packages'] > 2)
    rate = rates[math.ceil(len(rates) * .9) - 1] if rates else 12
    disk_packages = ((min(work_free, ftp_free) - MIN_WORK_BYTES) // (2 * package_size)
                     if snapshot['sharedVolume']
                     else min((work_free - MIN_WORK_BYTES) // package_size, ftp_free // package_size))
    limits = {'waveSize': wave_size, 'remainingPackages': remaining,
              'ftpQuota': max(0, policy.max_daily_files - ftp_used),
              'disk': max(0, disk_packages), 'cutoff': max(0, math.floor((cutoff - now - CUTOFF_BUFFER_SECONDS) / rate))}
    # 暂停、未验收、锁失效等状态从调用方取事实；回放期间不会重新访问线上或提交。
    state = snapshot['state']
    count = min(limits.values()) if state == 'READY' else 0
    reasons = [key for key, value in limits.items() if value == count] if state == 'READY' else [state]
    return {'targetCount': count, 'limitingFactors': reasons, 'limits': limits,
            'ftpMaintenance': policy.maintenance_plan(delivery_date, snapshot['ftpDateDirectories'], now),
            'estimatedVerifiedAt': None if not count else datetime.datetime.fromtimestamp(
                now + math.ceil(count * rate), datetime.timezone.utc).isoformat()}


def ftp_reservations(target, day):
    """读取实体业务日已分配的 FTP 文件名，用于与该日期目录实物去重。"""
    vendor, entity = target['vendorCode'], target['entityCode']
    if not all(re.fullmatch(r'[A-Za-z0-9_-]+', code) for code in (vendor, entity)):
        raise ValueError('Invalid FTP target business code')
    return query(f"""SELECT coalesce(json_agg(t.ftp_file_name ORDER BY t.task_id),'[]')
      FROM archive_delivery.delivery_task t
      JOIN archive_delivery.delivery_entity e USING(delivery_entity_id)
      WHERE e.vendor_code='{vendor}' AND e.entity_code='{entity}' AND t.delivery_date=DATE '{day.isoformat()}'""")


def ftp_day_packages(day_root):
    """只遍历实际业务日目录，成品与同包暂存归一，防止重算配额。"""
    if day_root.is_symlink():
        raise ValueError('FTP delivery date directory cannot be a symbolic link')
    if not day_root.exists():
        return set()
    pending = [day_root]
    packages = set()
    while pending:
        with os.scandir(pending.pop()) as entries:
            for entry in entries:
                if entry.is_dir(follow_symlinks=False):
                    pending.append(entry.path)
                elif entry.is_file(follow_symlinks=False):
                    name = archive_package(Path(entry.path).relative_to(day_root).as_posix())
                    if name:
                        packages.add(name)
                else:
                    raise ValueError('Unsupported entry in the FTP delivery date directory')
    return packages


def current_wave_input(batch, target, volume, count, samples):
    """由不可变父单取得上限与截止，确认两个实际挂载后生成可离线复算的非 Secret 快照。"""
    day = datetime.date.fromisoformat(os.environ['PROD_DELIVERY_DATE'])
    batch_day = datetime.datetime.fromtimestamp(batch['deliveryDate'] / 1000, datetime.timezone.utc).date()
    if day != batch_day:
        raise RuntimeError('Adaptive continuation requires the original batch delivery date')
    ftp_volume = Path(target['hostRoot'])
    if not volume.is_dir() or not ftp_volume.is_dir() or ftp_volume.is_symlink():
        raise RuntimeError('Both work and FTP paths must exist for adaptive continuation')
    policy = ftp_planning_policy(target['vendorCode'])
    reserved = ftp_reservations(target, day)
    files = ftp_day_packages(policy.daily_directory(ftp_volume, day))
    with os.scandir(ftp_volume) as entries:
        dates = sorted(entry.name for entry in entries
                       if date_name(entry.name) and entry.is_dir(follow_symlinks=False))
    return {'state': 'READY', 'remaining': count, 'vendorCode': target['vendorCode'],
            'deliveryDate': day.isoformat(), 'ftpReserved': len(reserved), 'ftpFiles': len(files),
            'ftpUsed': max(len(reserved), len(files.union(reserved))), 'ftpDateDirectories': dates,
            'workFreeBytes': shutil.disk_usage(volume).free, 'ftpFreeBytes': shutil.disk_usage(ftp_volume).free,
            'sharedVolume': volume.stat().st_dev == ftp_volume.stat().st_dev,
            'maxPackageBytes': batch['batchExtension']['maxPackageBytes'], 'observedAt': time.time(),
            'cutoffAt': batch['cutoffAt'] / 1000, 'recentWaves': samples[-8:]}


def save(path, value):
    """证据先写临时文件再替换；中断不能留下看似完整的验收收据。"""
    partial = path.with_suffix(path.suffix + '.tmp')
    partial.write_text(json.dumps(value, ensure_ascii=False, indent=2) + '\n')
    partial.replace(path)


def api(path, payload=None):
    """POST 超时不自动重发；重新启动时从 PG 查询已接受的独立提交，避免多消费一批包。"""
    data = None if payload is None else json.dumps(payload).encode()
    request = urllib.request.Request(API + path, data=data, headers={'Content-Type': 'application/json'})
    with urllib.request.urlopen(request, timeout=30) as response:
        return json.load(response)


def query(sql):
    """查询只接受本模块固定 SQL 和已验证整数；普通输出不包含受控配置或完整 Pipeline。"""
    environment = os.environ.copy()
    environment.update(PGOPTIONS='-c default_transaction_read_only=on -c search_path=archive_delivery -c statement_timeout=30000', PGCONNECT_TIMEOUT='10')
    client_name = None
    if os.environ.get('PROD_REMOTE_PG_HOST'):
        # 扩展机使用有独立名字的只读临时客户端；超时只回收本次客户端，不能留下孤儿查询。
        environment.update(PGHOST=os.environ['PROD_REMOTE_PG_HOST'], PGPORT='5432', PGDATABASE='archive_delivery',
                           PGUSER=os.environ['ARCHIVE_DB_USER'], PGPASSWORD=os.environ['ARCHIVE_DB_PASSWORD'])
        client_name = 'archive-readonly-'+uuid.uuid4().hex
        command = ['docker', 'run', '--rm', '--name', client_name, '--network', 'host']
        for name in ('PGHOST', 'PGPORT', 'PGDATABASE', 'PGUSER', 'PGPASSWORD', 'PGOPTIONS', 'PGCONNECT_TIMEOUT'):
            command += ['-e', name]
        command += ['postgres:16-alpine', 'psql', '-v', 'ON_ERROR_STOP=1', '-Atq', '-c', sql]
    else:
        # 主机已有 PostgreSQL，复用其原生客户端，避免每次引用复查都创建一个额外容器。
        command = COMPOSE + ['exec', '-T', '-e', 'PGOPTIONS', '-e', 'PGCONNECT_TIMEOUT', 'postgres', 'psql',
                             '-v', 'ON_ERROR_STOP=1', '-U', os.environ['ARCHIVE_DB_USER'], '-d', 'archive_delivery', '-Atq', '-c', sql]
    for attempt in range(3):
        try:
            result = subprocess.run(command, env=environment, check=True, text=True, capture_output=True, timeout=45)
            return json.loads(result.stdout)
        except (subprocess.TimeoutExpired, subprocess.CalledProcessError) as error:
            # 只重试只读 SQL，绝不重发业务 POST；持续失败时不返回空事实，不放行任何缓存删除。
            if client_name:
                subprocess.run(['docker', 'rm', '-f', client_name], capture_output=True, timeout=10, check=False)
            if attempt == 2:
                raise RuntimeError('Read-only PG query failed after bounded retry: '+type(error).__name__) from None
            time.sleep(1 << attempt)


def submissions(batch_id):
    """按事实源重建提交顺序；已有提交必须先完成和核验，不能通过新 POST 代替恢复。"""
    return query(f"""SELECT coalesce(json_agg(s ORDER BY delivery_id),'[]') FROM
      (SELECT delivery_id,status,(SELECT sum((t->>'targetCount')::int)
       FROM jsonb_array_elements(target_strategy->'targets') t) AS expected
       FROM archive_delivery.delivery_submit WHERE batch_delivery_id={batch_id}) s""")


def remaining(batch_id):
    """只统计尚未被消费的包；repair 追加的完整来源包也会在后续轮次被重新发现。"""
    return query(f"""SELECT coalesce(json_agg(s),'[]') FROM
      (SELECT entity_code,worker_group,count(DISTINCT new_file_name) AS packages
       FROM archive_delivery.delivery_batch WHERE batch_delivery_id={batch_id} AND delivery_id IS NULL
       GROUP BY entity_code,worker_group) s""")


def wait_delivery(delivery_id, expected, directory):
    """等待真实业务终态；BLOCKED、暂停或超时立即停止新增提交，由正常 retry/resume 修复。"""
    deadline = time.monotonic() + int(os.environ.get('PROD_PIPELINE_OBSERVATION_SECONDS', '7200'))
    while time.monotonic() < deadline:
        summary = api(f'/dashboard/summary?deliveryId={delivery_id}')
        save(directory / f'summary-{delivery_id}.json', summary)
        if summary['deliveryStatus'] == 'DELIVERED' and summary['succeeded'] == expected:
            return
        if summary['blocked'] or summary.get('paused') or summary['deliveryStatus'] in ('BLOCKED', 'CANCELLED'):
            raise RuntimeError(f'Delivery {delivery_id} requires repair; no further submissions created')
        print(f'FULL PROGRESS deliveryId={delivery_id} succeeded={summary["succeeded"]}/{expected}', flush=True)
        time.sleep(10)
    raise TimeoutError(f'Delivery {delivery_id} did not finish within the observation limit')


def verify_delivery(delivery_id, expected, directory):
    """退出码、真实通过标记和日志 SHA 同时约束收据；skipped 不能触发后续回收或提交。"""
    receipt = directory / f'verified-{delivery_id}.json'
    log = directory / f'external-{delivery_id}.log'
    passed = re.compile(rf'^REAL E2E PASSED deliveryId={delivery_id} tasks={expected}\b', re.M)
    if receipt.exists():
        fact = json.loads(receipt.read_text())
        if (fact['deliveryId'] != delivery_id or fact['expected'] != expected
                or fact['logSha256'] != digest(log) or not passed.search(log.read_text())):
            raise RuntimeError('Existing verification receipt is inconsistent')
        return
    with log.open('w') as output:
        result = subprocess.run(['bash', '-c', 'run_external_test ARCHIVE_REAL_E2E "$1" verifyRealDelivery "$2"',
                                 'production-external', str(delivery_id), str(expected)], stdout=output,
                                stderr=subprocess.STDOUT, timeout=7200)
    if result.returncode:
        raise RuntimeError(f'Independent external verification failed for delivery {delivery_id}')
    record_verified_delivery(delivery_id, expected, directory)


def record_verified_delivery(delivery_id, expected, directory):
    """只接受当前提交的真实验收通过行，将原始日志摘要写入后续回收使用的收据。"""
    log = directory / f'external-{delivery_id}.log'
    if not re.search(rf'^REAL E2E PASSED deliveryId={delivery_id} tasks={expected}\b', log.read_text(), re.M):
        raise RuntimeError(f'Independent external verification failed for delivery {delivery_id}')
    receipt = directory / f'verified-{delivery_id}.json'
    save(receipt, {'deliveryId': delivery_id, 'expected': expected, 'logSha256': digest(log),
                   'verifiedAt': datetime.datetime.now(datetime.timezone.utc).isoformat()})


def digest(path):
    """大文件以有界缓冲计算真实 SHA，不按文件名或先前节点状态推定字节正确。"""
    checksum = hashlib.sha256()
    with path.open('rb') as stream:
        for block in iter(lambda: stream.read(8 * 1024 * 1024), b''):
            checksum.update(block)
    return checksum.hexdigest()


def local_file(volume, locator, kind, delivery_id):
    """只允许当前提交的 FTP 回验文件或 UUID 源缓存；拒绝符号链接、越界和业务成品路径。"""
    path = PurePosixPath(locator)
    prefix = PurePosixPath('/data/work/source-cache' if kind == 'source' else f'/data/ftp-verify/{delivery_id}')
    if not path.is_absolute() or '..' in path.parts:
        raise ValueError('Unsafe local copy locator')
    relative = path.relative_to(prefix)
    if kind == 'source':
        if len(relative.parts) != 2 or not re.fullmatch(r'[0-9a-f-]{36}', relative.parts[0]) or not relative.name.endswith('.tar.gz'):
            raise ValueError('Source cache locator does not match its fixed layout')
    elif len(relative.parts) != 3 or not re.fullmatch(r'\d{4}-\d{2}-\d{2}', relative.parts[0]) or not re.fullmatch(r'entity-\d+', relative.parts[1]) or not re.fullmatch(r'batch_\d{7}\.tar\.gz', relative.name):
        raise ValueError('FTP verification locator does not match its fixed layout')
    candidate = volume.joinpath(*path.relative_to('/data').parts)
    for parent in (candidate, *candidate.parents):
        if parent == volume:
            break
        if parent.is_symlink():
            raise ValueError('Local copy path contains a symbolic link')
    if not candidate.resolve().is_relative_to(volume.resolve()):
        raise ValueError('Local copy path escapes the selected Docker volume')
    return candidate


def cleanup_candidates_sql(delivery_id, batch_id, evict_verified_sources=False, *, include_sources=True):
    """授权可忽略其他批次的未消费规划引用；本批次未交付包及所有已建未完成任务始终保护。"""
    source_guard = "NOT EXISTS(SELECT 1 FROM archive_delivery.delivery_batch other WHERE other.data_id=sd.data_id AND other.status<>'DELIVERED')"
    if not include_sources:
        source_guard = 'FALSE'
    elif evict_verified_sources:
        source_guard = f"""NOT EXISTS(SELECT 1 FROM archive_delivery.delivery_batch other
          WHERE other.data_id=sd.data_id AND other.batch_delivery_id={batch_id} AND other.status<>'DELIVERED')
          AND NOT EXISTS(SELECT 1 FROM archive_delivery.delivery_batch other
            JOIN archive_delivery.delivery_task active ON active.delivery_id=other.delivery_id AND active.new_file_name=other.new_file_name
            WHERE other.data_id=sd.data_id AND active.execution_status NOT IN('SUCCEEDED','EXPIRED','CANCELLED'))"""
    return f"""SELECT json_build_object(
      'status',(SELECT status FROM archive_delivery.delivery_submit WHERE delivery_id={delivery_id} AND batch_delivery_id={batch_id}),
      'taskCount',(SELECT count(*) FROM archive_delivery.delivery_task WHERE delivery_id={delivery_id} AND execution_status NOT IN('EXPIRED','CANCELLED')),
      'unfinished',(SELECT count(*) FROM archive_delivery.delivery_task WHERE delivery_id={delivery_id} AND execution_status NOT IN('SUCCEEDED','EXPIRED','CANCELLED')),
      'files',coalesce((SELECT json_agg(f) FROM (
        SELECT DISTINCT 'source' AS kind,COALESCE(b.source_locator,sd.original_locator)->>'cachePath' AS path,sd.size_bytes AS size,sd.sha256
        FROM archive_delivery.delivery_batch b JOIN archive_delivery.source_data sd ON sd.data_id=b.data_id
        WHERE b.batch_delivery_id={batch_id} AND b.delivery_id={delivery_id}
          AND {source_guard}
        UNION ALL
        SELECT 'ftp',n.output_locator->>'downloadPath',(n.output_locator->>'sizeBytes')::bigint,n.output_locator->>'sha256'
        FROM archive_delivery.delivery_node n JOIN archive_delivery.delivery_task t ON t.task_id=n.task_id
        WHERE t.delivery_id={delivery_id} AND t.execution_status='SUCCEEDED' AND n.node_type='ftp.download-verify' AND n.status='SUCCEEDED'
      ) f),'[]'))"""


def validate_cleanup_copy(volume, fact, delivery_id):
    """只读核对一个白名单副本；缺失可跳过，路径/类型/size/SHA 不符直接失败，线程中不做删除。"""
    path = local_file(volume, fact['path'], fact['kind'], delivery_id)
    if not path.exists():
        return None
    if not path.is_file() or path.stat().st_size != fact['size'] or digest(path) != fact['sha256']:
        raise RuntimeError(f'Local copy differs from verified facts: {fact["path"]}')
    return fact


def cleanup(delivery_id, batch_id, directory, volume, *, include_sources=True):
    """回验副本验收后即清理；源缓存只在调用方确认低水位后加入白名单。"""
    cleanup_started = time.monotonic()
    evict_sources = include_sources and os.environ.get('PROD_EVICT_VERIFIED_SOURCE_CACHE', 'false') == 'true'
    sql = cleanup_candidates_sql(delivery_id, batch_id, evict_sources, include_sources=include_sources)
    facts = query(sql)
    if facts['status'] != 'DELIVERED' or facts['unfinished']:
        raise RuntimeError('Local copy cleanup requires an independently verified completed submission')
    receipt = json.loads((directory / f'verified-{delivery_id}.json').read_text())
    log = directory / f'external-{delivery_id}.log'
    verified = re.search(rf'^REAL E2E PASSED deliveryId={delivery_id} tasks={facts["taskCount"]}\b', log.read_text(), re.M)
    if (not verified or receipt['deliveryId'] != delivery_id or receipt['expected'] != facts['taskCount']
            or receipt['logSha256'] != digest(log)):
        raise RuntimeError('Local copy cleanup requires a matching independent verification receipt')
    verify_started = time.monotonic()
    # 已交付波次的执行槽已空闲，四路只读 SHA 核对利用空闲核；全部通过并再次查引用后才串行删除。
    with ThreadPoolExecutor(max_workers=4) as verifier:
        records = [fact for fact in verifier.map(lambda item: validate_cleanup_copy(volume, item, delivery_id), facts['files'])
                   if fact is not None]
    verify_seconds = time.monotonic()-verify_started
    # 先持久化完整白名单，再逐文件记录回收；中断后可按清单核对，而非盲目清空目录。
    audit = directory / f'local-copies-{delivery_id}-{time.time_ns()}.json'
    result = {'deliveryId': delivery_id, 'batchDeliveryId': batch_id, 'files': records, 'removed': [], 'skipped': [],
              'includedSourceCache': include_sources,
              'evictVerifiedSourceCache': evict_sources, 'verificationThreads': 4, 'verifyLocalCopiesSeconds': verify_seconds, 'status': 'PLANNED'}
    save(audit, result)
    # SHA 计算期间可能接受其他提交；删除前重查所有待删源的已建任务引用，避免影响在途作业。
    current = query(sql)
    if current['status'] != 'DELIVERED' or current['unfinished']:
        raise RuntimeError('Submission changed before local copy cleanup')
    eligible = {(fact['kind'], fact['path'], fact['size'], fact['sha256']) for fact in current['files']}
    for fact in records:
        if (fact['kind'], fact['path'], fact['size'], fact['sha256']) not in eligible:
            result['skipped'].append(fact['path'])
            save(audit, result)
            continue
        local_file(volume, fact['path'], fact['kind'], delivery_id).unlink()
        result['removed'].append(fact['path'])
        save(audit, result)
    result['status'] = 'COMPLETE'
    result['cleanupSeconds'] = time.monotonic() - cleanup_started
    save(audit, result)
    print(f'FULL VERIFIED deliveryId={delivery_id} freedBytes={sum(f["size"] for f in records if f["path"] in result["removed"])}', flush=True)


def run(args):
    """单个生产入口串行创建提交，各提交内部仍由八个 group1 Worker 满并发运行。"""
    os.chdir(ROOT)
    args.evidence.mkdir(parents=True, exist_ok=True)
    batch = api(f'/delivery-batches/{args.batch_id}')
    for key, name in [('deliveryBatch', 'PROD_DELIVERY_BATCH'), ('sourceUri', 'PROD_OSS_URI')]:
        if batch[key] != os.environ[name]:
            raise ValueError('Existing batch differs from the authorized source and batch')
    targets = json.loads((ROOT / 'deploy/golden-case.json').read_text())['targets']
    if len(targets) != 1:
        raise ValueError('Full continuation requires one explicit entity/worker target')
    target = targets[0]
    mount = subprocess.run(['docker', 'volume', 'inspect', '--format', '{{.Mountpoint}}', os.environ['DATA_VOLUME']],
                           check=True, text=True, capture_output=True, timeout=20).stdout.strip()
    volume = Path(mount)
    handled = set()
    samples = []
    adaptive = getattr(args, 'adaptive_waves', False)
    while True:
        for submit in submissions(args.batch_id):
            delivery_id = submit['delivery_id']
            if delivery_id in handled:
                continue
            wait_delivery(delivery_id, submit['expected'], args.evidence)
            verify_delivery(delivery_id, submit['expected'], args.evidence)
            delivery = api(f'/deliveries/{delivery_id}')
            save(args.evidence / f'delivery-{delivery_id}.json', delivery)
            if adaptive:
                receipt = json.loads((args.evidence / f'verified-{delivery_id}.json').read_text())
                seconds = datetime.datetime.fromisoformat(receipt['verifiedAt']).timestamp() - delivery['submittedAt'] / 1000
                samples.append({'packages': submit['expected'], 'seconds': seconds})
            save(args.evidence / f'tasks-{delivery_id}.json', api(f'/deliveries/{delivery_id}/tasks'))
            # FTP 回验完成后释放下载副本，源缓存仍在低水位才与之一起回收。
            cleanup(delivery_id, args.batch_id, args.evidence, volume,
                    include_sources=shutil.disk_usage(volume).free < 75 * 1024**3)
            handled.add(delivery_id)
        available = remaining(args.batch_id)
        if any(row['entity_code'] != target['entityCode'] or row['worker_group'] != target['workerGroup'] for row in available):
            raise RuntimeError('Remaining packages include an unauthorized entity or worker group')
        count = sum(row['packages'] for row in available)
        if not count:
            final = api(f'/dashboard/summary?deliveryId={args.batch_id}')
            save(args.evidence / 'batch-final-summary.json', final)
            save(args.evidence / 'batch-final-packages.json', api(f'/delivery-batches/{args.batch_id}/packages'))
            if final['deliveryStatus'] != 'DELIVERED':
                raise RuntimeError('No available packages but the batch is not delivered')
            print(f'FULL BATCH PASSED batchDeliveryId={args.batch_id} submissions={len(handled)}', flush=True)
            return
        # 在盘量计算前处理 Alibaba 已关闭的旧日目录，保护窗内帮助器直接返回。
        if target['vendorCode'] == 'alibaba':
            subprocess.run(['bash', 'scripts/production-ftp-maintenance.sh', target['entityCode'],
                            os.environ['PROD_DELIVERY_DATE'], str(args.evidence / 'ftp-date-maintenance')],
                           check=True, timeout=180)
        if not adaptive and shutil.disk_usage(volume).free < 30 * 1024**3:
            raise RuntimeError('Less than 30 GiB remains; no further packages consumed')
        wave = min(args.wave_size, count)
        if adaptive:
            snapshot = current_wave_input(batch, target, volume, count, samples)
            limit = args.wave_size if handled else min(args.wave_size, 2)
            recommendation = recommend_wave(snapshot, limit)
            save(args.evidence / f'wave-plan-{len(handled) + 1}.json', {'input': snapshot,
                  'waveSize': limit, 'decision': recommendation})
            wave = recommendation['targetCount']
            if not wave:
                raise RuntimeError('Adaptive continuation stopped: ' + ', '.join(recommendation['limitingFactors']))
        payload = {'ossUri': os.environ['PROD_OSS_URI'], 'pipelineCode': 'archive-delivery',
                   'deliveryDate': os.environ['PROD_DELIVERY_DATE'], 'deliveryBatch': os.environ['PROD_DELIVERY_BATCH'],
                   'targets': [{'vendorCode': target['vendorCode'], 'entityCode': target['entityCode'],
                                'targetCount': wave}]}
        save(args.evidence / f'next-submit-{len(handled) + 1}.json', payload)
        accepted = api('/deliveries', payload)
        save(args.evidence / f'accepted-{accepted["deliveryId"]}.json', accepted)
        print(f'FULL SUBMITTED deliveryId={accepted["deliveryId"]} targetCount={wave} remaining={count}', flush=True)


def main():
    # 批次级本机排他锁覆盖整个续跑，避免重复启动造成并行提交与副本回收竞争。
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('batch_id', type=int, nargs='?')
    parser.add_argument('evidence', type=Path, nargs='?')
    parser.add_argument('--wave-size', type=int, default=100)
    parser.add_argument('--adaptive-waves', action='store_true')
    parser.add_argument('--replay', type=Path, help='Read one wave-plan JSON file and print advice without production IO')
    args = parser.parse_args()
    if args.replay is not None:
        if args.batch_id is not None or args.evidence is not None or args.adaptive_waves:
            parser.error('Replay accepts only a local wave plan')
        recorded = json.loads(args.replay.read_text())
        print(json.dumps(recommend_wave(recorded['input'], recorded['waveSize']), ensure_ascii=False))
        return
    if args.batch_id is None or args.evidence is None or args.batch_id <= 0 or not 1 <= args.wave_size <= 100:
        parser.error('batch ID must be positive and wave-size must be 1..100')
    args.evidence = args.evidence.resolve()
    lock_path = ROOT / '.tools' / f'production-batch-{args.batch_id}.lock'
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    with lock_path.open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        run(args)


if __name__ == '__main__':
    main()
