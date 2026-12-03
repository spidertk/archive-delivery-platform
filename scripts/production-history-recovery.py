#!/usr/bin/env python3
"""Offline plan, read-only production preflight, and recoverable four-worker history delivery."""
import argparse
import base64
import collections
import concurrent.futures
from datetime import date, datetime, time as clock, timedelta
import email.utils
import fcntl
import hashlib
import hmac
import json
import os
from pathlib import Path
import re
import shutil
import signal
import stat
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from zoneinfo import ZoneInfo

from production_history_plan import (
    BASENAME, BUCKET, DAILY_LIMIT, GROUPS, HEX_SHA, LIMIT, create_plan,
    exact_source, json_bytes, json_lines, pack, require, routed_job, sha_bytes, sha_file,
)
from production_history_request_ledger import DuplicateRequestError, RecoveryRequestLedger, read_verified_archive
from production_history_receipts import DIRECTORY_RECEIPT, SFTP_RECEIPT, directory_receipt, supplemental_receipt

TZ = ZoneInfo('Asia/Shanghai')
PG = ['docker', 'exec', '-i', 'archive_delivery_production-postgres-1', 'psql', '-U', 'archive',
      '-d', 'archive_delivery', '-XqAt', '-v', 'ON_ERROR_STOP=1']
GROUP_PROJECTS = {'june-2': 'archive_delivery_production', 'june': 'deploy',
                  'june-1': 'archive_jun1_worker', 'june-3': 'archive_jun3_worker'}
MIN_FREE_BYTES = 30 * 1024**3
MIN_MEMORY_BYTES = 3 * 1024**3
PREPARER = 'june'
SOURCE_CACHE_LOW_WATERMARK = 75 * 1024**3
SOURCE_CACHE_LOCATOR_FIELD = 'delivery_batch.source_locator'
HOST_RETRY_SECONDS = 45
DRAIN_POLL_SECONDS = 2
DOWNLOAD_PROTECTION_START = clock(2)
DOWNLOAD_PROTECTION_END = clock(10)
EXPECTED_VERSIONS = {'archive-batch': 763, 'archive-delivery': 760}
EXPECTED_WORKER_IMAGE = 'archive-delivery-worker:20261130-provider-correction'
FINISHED = {'FAILED', 'BLOCKED', 'CANCELLED'}
JOB_NAME = re.compile(r'history-recovery-[a-f0-9]{12}-june(?:-[123])?-\d{4}')
OUTPUT_LOCK = threading.Lock()
PREPARATION_LOCK = threading.Lock()
RECLAIM_SOURCE_LOCK = threading.Lock()


class RejectRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, request, fp, code, message, headers, address):
        # Never forward a signed OSS or local management request to a redirected host.
        return None


OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}), RejectRedirect())


class Hold(RuntimeError):
    """A resource, date or explicit drain condition that can be retried by a later safe invocation."""

    def __init__(self, message, *, retry_at=None):
        super().__init__(message)
        self.retry_at = retry_at


class WorkerCallError(RuntimeError):
    """A checked Worker request did not return a usable process result."""


def now():
    return datetime.now(TZ)


def emit(kind, **facts):
    """Record only reviewed operational facts on standard output."""
    with OUTPUT_LOCK:
        print(json.dumps({'kind': kind, 'at': now().isoformat(), **facts}, ensure_ascii=False), flush=True)


def run_command(argv, *, data=None, timeout=40):
    result = subprocess.run(argv, input=data, text=True, capture_output=True, timeout=timeout, check=False)
    if result.returncode:
        raise RuntimeError(f'Required checked command failed (exit {result.returncode})')
    return result.stdout


def pg(sql):
    """Obtain production facts in bounded read-only transactions without recording server responses on error."""
    query = "BEGIN READ ONLY; SET LOCAL search_path TO archive_delivery, public; SET LOCAL statement_timeout=30000; "
    return json.loads(run_command(PG, data=query + sql + '; ROLLBACK;'))


def request_api(path, document=None):
    """The caller records a durable intention for each production API POST before invoking this function."""
    data = None if document is None else json_bytes(document)
    req = urllib.request.Request('http://127.0.0.1:8080/api/v1' + path, data=data,
                                 headers={'Content-Type': 'application/json'})
    try:
        with OPENER.open(req, timeout=40) as result:
            return json.load(result)
    except urllib.error.HTTPError as exc:
        raise RuntimeError(f'Production API returned HTTP {exc.code}') from None


def approval_settings():
    """Bind to the reviewed immutable versions, exact new production entities, and V34 locator support."""
    versions = pg("""SELECT jsonb_object_agg(pipeline_code,pipeline_version_id) FROM (
      SELECT DISTINCT ON(p.pipeline_code) p.pipeline_code,v.pipeline_version_id
      FROM pipeline p JOIN pipeline_version v USING(pipeline_id) WHERE v.status='PUBLISHED'
      AND p.pipeline_code IN ('archive-batch','archive-delivery') ORDER BY p.pipeline_code,v.version_no DESC) s""")
    require(versions == EXPECTED_VERSIONS, 'Published immutable PipelineVersion drift')
    entities = pg("""SELECT jsonb_object_agg(entity_code,worker_group) FROM delivery_entity
        WHERE vendor_code='alibaba' AND enabled""")
    require(entities == GROUPS, 'Active FTP entity/group map drift')
    migration = pg("""SELECT to_jsonb(max(version::int)) FROM flyway_schema_history
                    WHERE success AND version ~ '^[0-9]+$'""")
    require(migration is not None and migration >= 34, 'Production lacks V34 exact frozen locator support')
    conf = pg("""SELECT jsonb_agg(jsonb_build_object('zone',definition->'config'->>'businessTimezone',
          'cutoff',definition->'config'->>'deliveryCutoffTime'))
          FROM pipeline_version WHERE pipeline_version_id IN (763,760)""")
    require(len(conf) == 2 and all(r['zone'] == 'Asia/Shanghai' for r in conf), 'Unexpected timezone')
    delete_flags = pg("""SELECT COALESCE(jsonb_agg(n->'config'->'cleanupOtherDeliveryDates'),'[]')
          FROM pipeline_version p CROSS JOIN LATERAL jsonb_array_elements(p.definition->'nodes') n
          WHERE p.pipeline_version_id IN (763,760) AND n->'config' ? 'cleanupOtherDeliveryDates'""")
    require(all(flag in (None, False) for flag in delete_flags), 'Pinned pipeline could remove other business dates')
    return migration, min(clock.fromisoformat(r['cutoff']) for r in conf)


def business_day(stamp, cutoff):
    return stamp.date() - timedelta(days=int(stamp.time() < cutoff))


def minimum_cutoff(day, cutoff, seconds=900):
    # 每次新写入使用此刻的北京时间业务日。恢复计划开始日不能提前改变日切。
    stamp = now()
    if day != business_day(stamp, cutoff):
        raise Hold('The requested delivery date is outside the current Beijing business day')
    edge = datetime.combine(day + timedelta(days=1), cutoff, TZ)
    if stamp + timedelta(seconds=seconds) >= edge:
        raise Hold('Safe time to create or submit another bounded wave is exhausted', retry_at=edge)


def credentials(version, kind):
    """Resolve credentials in memory from the pinned Pipeline nodes, without logging the definition."""
    require(kind in ('oss.download', 'oss.upload'), 'Unsupported OSS credential kind')
    return pg(f"""SELECT item->'config' FROM pipeline_version p
      CROSS JOIN LATERAL jsonb_array_elements(p.definition->'nodes') item
      WHERE p.pipeline_version_id={int(version)} AND item->>'type'='{kind}'""")


class Oss:
    """Use only the existing pinned internal new-bucket route."""

    def __init__(self, config):
        endpoint = urllib.parse.urlsplit(config['endpoint'])
        require(endpoint.hostname == 'oss-ap-southeast-1-internal.aliyuncs.com' and endpoint.scheme == 'https',
                'Unexpected Singapore OSS route')
        self.base = 'https://' + BUCKET + '.' + endpoint.hostname
        self.key_id = config['accessKeyId']
        self.secret = config['accessKeySecret'].encode()

    def request(self, method, key, data=None, extra=None):
        """Sign a new-bucket path without exposing authorization or redirecting requests between buckets."""
        headers = {'Date': email.utils.formatdate(usegmt=True), **(extra or {})}
        vendor = ''.join(f'{k.lower()}:{v}\n' for k, v in sorted(headers.items(), key=lambda x: x[0].lower())
                         if k.lower().startswith('x-oss-'))
        text = '\n'.join([method, headers.get('Content-MD5', ''), headers.get('Content-Type', ''),
                          headers['Date'], vendor + '/' + BUCKET + '/' + key])
        signature = base64.b64encode(hmac.digest(self.secret, text.encode(), 'sha1')).decode()
        headers['Authorization'] = 'OSS ' + self.key_id + ':' + signature
        address = self.base + '/' + urllib.parse.quote(key, safe='/-_.~')
        return OPENER.open(urllib.request.Request(address, data=data, headers=headers, method=method), timeout=35)

    def read_original(self, item, path):
        """Conditionally GET one exact raw source; remove neither remote nor final local business files."""
        digest, size = hashlib.sha256(), 0
        expected_size = item['sizeBytes']
        quote_etag = '"' + item['etag'] + '"'
        with self.request('GET', item['objectKey'], extra={'If-Match': quote_etag}) as reply, path.open('xb') as out:
            require(reply.headers.get('ETag', '').strip('"').upper() == item['etag']
                    and int(reply.headers['Content-Length']) == expected_size, 'Conditional original GET metadata drift')
            for data in iter(lambda: reply.read(1024 * 1024), b''):
                size += len(data)
                require(size <= expected_size, 'Original GET exceeds reviewed size')
                out.write(data)
                digest.update(data)
        require((size, digest.hexdigest()) == (expected_size, item['sha256']), 'Original GET size/SHA mismatch')

    def stage(self, key, data):
        """Stage private exact manifests idempotently, then independently check the full bytes."""
        digest = sha_bytes(data)
        try:
            with self.request('HEAD', key) as result:
                require(int(result.headers['Content-Length']) == len(data), 'Existing private manifest differs')
        except urllib.error.HTTPError as exc:
            if exc.code != 404:
                raise
            headers = {'Content-MD5': base64.b64encode(hashlib.md5(data).digest()).decode(),
                       'Content-Type': 'application/json', 'x-oss-object-acl': 'private',
                       'x-oss-forbid-overwrite': 'true', 'x-oss-meta-sha256': digest}
            try:
                with self.request('PUT', key, data, headers) as result:
                    require(result.status == 200, 'Private manifest PUT lacked acknowledgment')
            except urllib.error.HTTPError as put:
                if put.code != 409:
                    raise
        with self.request('GET', key) as result:
            require(result.headers.get('x-oss-meta-sha256') == digest
                    and result.read(len(data) + 1) == data, 'Private manifest did not roundtrip exact bytes')


def manifest_for(directory, job):
    """Validate both the approved immutable file hash and the actual shape consumed by Java planning."""
    name = job['jobId']
    require(JOB_NAME.fullmatch(name) and job['manifestFilename'] == name + '.archive-sources.json',
            'Unsafe control manifest name')
    data = (directory / 'manifests' / job['manifestFilename']).read_bytes()
    require(sha_bytes(data) == job['manifestSha256'] and len(data) <= 8 * 1024**2, 'Source manifest drift')
    manifest = json.loads(data)
    require(set(manifest) == {'schemaVersion', 'sources'} and manifest['schemaVersion'] == 1, 'Wrong manifest schema')
    sources = manifest['sources']
    require(len(sources) == job['sourceCount'] and sum(x['sizeBytes'] for x in sources) == job['sourceBytes'],
            'Manifest sources differ from the plan')
    for src in sources:
        require(src == exact_source(f"oss://{BUCKET}/{src['objectKey']}", src['sizeBytes'], src['etag'], src['sha256']),
                'Unexpected manifest fields')
    require(len(list(pack(sources))) == job['packageCount'] == len(job['packageOriginalTaskIds']),
            'Manifest package assignment drift')
    return data, sources


def load_plan(directory):
    """Read and integrity-check every job and lineage file before accessing any external resource."""
    idx = json.loads((directory / 'index.json').read_bytes())
    require(idx['schemaVersion'] == 1 and HEX_SHA.fullmatch(idx['planId'])
            and idx['jobCount'] == len(idx['jobs']), 'Unexpected plan index')
    require(sha_bytes(json_bytes({'inputs': idx['inputFileHashes'], 'limits': idx['limits'],
                                  'schemaVersion': idx['schemaVersion']})) == idx['planId'], 'Plan ID drift')
    require(sha_file(directory / 'historical-targets.jsonl.gz') == idx['mappingSha256']
            and sha_file(directory / 'protected-sources.jsonl.gz') == idx['protectedSourceSha256'],
            'Plan crosswalk or exclusion digest drift')
    protected = list(json_lines(directory / 'protected-sources.jsonl.gz'))
    seen = {r['sha256'] for r in protected}
    require(len(seen) == len(protected), 'Repeated protected source')
    entities = set()
    slots = collections.Counter()
    job_names = set()
    for job in idx['jobs']:
        host = job['targetHost']
        name = job['jobId']
        require(name not in job_names and name.startswith(f"history-recovery-{idx['planId'][:12]}-{host}-")
                and host in GROUPS and job['targetWorkerGroup'] == GROUPS[host] and 1 <= job['plannedDay'] <= 4
                and 0 < job['packageCount'] <= min(64, idx['limits']['packagesPerWave']), 'Invalid wave assignment')
        job_names.add(name)
        _, sources = manifest_for(directory, job)
        for src in sources:
            require(src['sha256'] not in seen, 'Plan contains a duplicate/protected original source SHA')
            seen.add(src['sha256'])
        slots[job['plannedDay'], host] += job['packageCount']
        if job['phase'] == 'representative':
            require(job['plannedDay'] == 1 and job['packageCount'] == 2 and host not in entities,
                    'Unexpected representative wave size or duplicate target')
            entities.add(host)
    require(entities == set(GROUPS) and max(slots.values()) <= DAILY_LIMIT
            and len(seen) == idx['summary']['sourceCount'] + len(protected), 'Global source or date quota mismatch')
    return idx, protected


def durable_json(path, document):
    """Fsync state file and directory before irreversible API writes, so restart can reconcile safely."""
    with tempfile.NamedTemporaryFile(dir=path.parent, prefix='state-', delete=False) as fd:
        name = fd.name
        fd.write(json_bytes(document))
        fd.flush()
        os.fsync(fd.fileno())
    os.replace(name, path)
    directory = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)


def facts_for_protected():
    """Pin the actually accepted November 30 recovery plus eight independently validated earlier historical runs."""
    return pg("""SELECT COALESCE(jsonb_agg(DISTINCT sd.sha256),'[]'::jsonb)
      FROM delivery_batch b JOIN source_data sd USING(data_id)
      JOIN delivery_submit parent ON parent.delivery_id=b.batch_delivery_id
      WHERE b.delivery_id IN (1250,1251,1252,1253,1254,1255,1256,1257)
         OR (parent.delivery_id BETWEEN 1258 AND 1282 AND parent.pipeline_version_id=763)""")


def check_protected(sources):
    expected = {src['sha256'] for src in sources}
    require(set(facts_for_protected()) == expected, 'Live accepted/reserved original SHA coverage changed')


def private_state(path, plan):
    """A locked home remains on the center; exclude unlocked concurrent runners and local-state symlinks."""
    path.mkdir(parents=True, exist_ok=True, mode=0o700)
    require(path.is_dir() and not path.is_symlink() and path.stat().st_mode & 0o077 == 0
            and path.stat().st_uid == os.geteuid(), 'State directory must be private')
    descriptor = os.open(path / 'run.lock', os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    try:
        try:
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise Hold('Another authorized recovery run is still using this plan') from None
        binding = path / 'plan.json'
        body = {'planId': plan['planId'], 'mappingSha256': plan['mappingSha256']}
        if binding.exists():
            require(json.loads(binding.read_bytes()) == body, 'Durable state belongs to a different recovery plan')
        else:
            durable_json(binding, body)
    except Exception:
        os.close(descriptor)
        raise
    return descriptor


def read_admission_source(oss, item, scratch):
    """GET and validate the exact original bytes in private scratch without touching the request ledger."""
    with tempfile.TemporaryDirectory(dir=scratch, prefix='raw-check-') as folder:
        path = Path(folder) / 'source.tar.gz'
        oss.read_original(item, path)
        return read_verified_archive(path, item['sha256'], item['sizeBytes'])


def seed(oss, protected, ledger, directory, parallelism):
    """Pre-seed protected request IDs from real bytes, using bounded scratch and durable per-source progress."""
    before = ledger.stats()
    if shutil.disk_usage(directory).free < MIN_FREE_BYTES:
        raise Hold('Center scratch is below the 30 GiB reserve')
    def one(item):
        sha = item['sha256']
        previous = ledger.get(sha)
        return previous if previous is not None else ledger.record(sha, read_admission_source(oss, item, directory))
    with concurrent.futures.ThreadPoolExecutor(max_workers=parallelism) as pool:
        for step, _ in enumerate(pool.map(one, protected), 1):
            if step % 50 == 0:
                emit('SEED_PROGRESS', checked=step, total=len(protected), **ledger.stats())
    require(all(ledger.get(item['sha256']) is not None for item in protected), 'Protected request seed is incomplete')
    emit('PROTECTED_REQUEST_SEED_VERIFIED', protectedSources=len(protected), alreadyRecorded=before['source_count'],
         **ledger.stats())


def health():
    """Use the same loopback API readiness endpoint as the production registry scripts."""
    with OPENER.open('http://127.0.0.1:8080/actuator/health', timeout=5) as result:
        require(json.load(result).get('status') == 'UP', 'Center API is unhealthy')


def cli_parser():
    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_subparsers(dest='mode', required=True)
    create = actions.add_parser('plan')
    create.add_argument('--evidence', type=Path, required=True)
    create.add_argument('--output', type=Path, required=True)
    create.add_argument('--limits', type=Path, required=True)
    inspect = actions.add_parser('dry-preflight')
    inspect.add_argument('--plan', type=Path, required=True)
    inspect.add_argument('--live', action='store_true')
    inspect.add_argument('--ssh-config', type=Path)
    inspect.add_argument('--worker-program', default='/opt/archive-history-recovery/production-history-worker.py')
    protect = actions.add_parser('seed-protected')
    protect.add_argument('--plan', type=Path, required=True)
    protect.add_argument('--state', type=Path, required=True)
    protect.add_argument('--parallelism', type=int, choices=range(1, 5), default=3)
    deliver = actions.add_parser('run')
    deliver.add_argument('--plan', type=Path, required=True)
    deliver.add_argument('--state', type=Path, required=True)
    deliver.add_argument('--gate-file', type=Path, required=True)
    deliver.add_argument('--ssh-config', type=Path, required=True)
    deliver.add_argument('--wait-seconds', type=int, default=2700)
    deliver.add_argument('--source-check-parallelism', type=int, choices=(1, 2), default=2)
    deliver.add_argument('--worker-program', default='/opt/archive-history-recovery/production-history-worker.py')
    deliver.add_argument('--representative-sftp', type=Path, required=True)
    deliver.add_argument('--representative-independent', type=Path, required=True)
    deliver.add_argument('--one-current-wave', nargs='+', metavar='JOB',
                         help='Run explicitly authorized next Day 1 jobs once on the current business date')
    deliver.add_argument('--automatic-planning', action='store_true',
                         help='Dispatch untouched whole waves by live target capacity')
    return parser


def main():
    os.umask(0o077)
    args = cli_parser().parse_args()
    if args.mode == 'plan':
        result = create_plan(args.evidence, args.output, json.loads(args.limits.read_bytes()))
        emit('PLAN_CREATED', planId=result['planId'], **result['summary'])
        return 0
    plan, protected = load_plan(args.plan)
    if args.mode == 'dry-preflight':
        if args.live:
            health()
            migrate, cutoff = approval_settings()
            check_protected(protected)
            emit('LIVE_READONLY_CENTER_PREFLIGHT', flyway=migrate, cutoff=cutoff.isoformat(),
                 versions=EXPECTED_VERSIONS, protectedSources=len(protected))
            if args.ssh_config:
                day = business_day(now(), cutoff)
                for target in GROUPS:
                    emit('LIVE_READONLY_WORKER_PREFLIGHT', target=target, **worker_capacity(args, target, day))
        emit('DRY_PLAN_VERIFIED', planId=plan['planId'], mappingSha256=plan['mappingSha256'],
             planIndexSha256=sha_file(args.plan / 'index.json'),
             productionWrite=False, **plan['summary'])
        return 0
    health()
    _, cutoff = approval_settings()
    check_protected(protected)
    descriptor = private_state(args.state, plan)
    try:
        ledger = RecoveryRequestLedger(args.state / 'request-ledger.sqlite')
        oss = Oss(credentials(763, 'oss.download'))
        if args.mode == 'seed-protected':
            seed(oss, protected, ledger, args.state, args.parallelism)
        else:
            run_jobs(args, plan, protected, ledger, oss, cutoff)
    finally:
        os.close(descriptor)
    return 0


def entry():
    try:
        return main()
    except Hold as exc:
        emit('SAFE_HOLD', reason=str(exc))
        return 75
    except (ValueError, KeyError, RuntimeError, OSError, subprocess.SubprocessError) as exc:
        # Network exceptions may contain HTTP paths or headers. Keep error details on the allowlisted path.
        reason = str(exc) if type(exc) in (ValueError, RuntimeError, WorkerCallError) else type(exc).__name__
        emit('STOPPED', reason=reason, errorType=type(exc).__name__)
        return 1


def private_bytes(path):
    """Accept root-only operational review files and avoid reading through a symbolic link."""
    info = path.lstat()
    require(stat.S_ISREG(info.st_mode) and info.st_mode & 0o077 == 0
            and info.st_uid == os.geteuid(), 'Production gate or state file is not private')
    return path.read_bytes()


def read_private(path):
    return json.loads(private_bytes(path))


def approval_gate(args, plan):
    """The new campaign opens only after the prior 814 and the actual group notice independently finished."""
    gate = read_private(args.gate_file)
    require(gate.get('schemaVersion') == 1 and gate.get('planId') == plan['planId']
            and gate.get('mappingSha256') == plan['mappingSha256']
            and gate.get('planIndexSha256') == sha_file(args.plan / 'index.json'), 'Review gate does not match this plan')
    for key in ('priorAcceptedPackages', 'priorSftpVerifiedPackages', 'priorFiveChecksVerifiedPackages'):
        require(gate.get(key) == 814, 'The preceding 814 packages lack verified release evidence')
    for key in ('priorSftpEvidenceSha256', 'priorIndependentEvidenceSha256', 'groupMessageEvidenceSha256'):
        require(HEX_SHA.fullmatch(gate.get(key, '')), 'Review gate lacks a receipt digest')
    first = date.fromisoformat(gate['firstDeliveryDate'])
    require(first >= date(2026, 12, 1), 'History recovery cannot share the November 30 business day')
    return first


def worker_command(args, host, action, *params, document=None, timeout=40):
    """Use the center's private worker command or pinned command-only SSH key."""
    require(host in GROUPS and action in ('sample', 'verify', 'ftp-directory', 'reclaim', 'reclaim-source', 'reclaim-prepared',
                                           'maintain-dates')
            and all(re.fullmatch(r'[0-9-]+', str(param)) for param in params), 'Unsafe worker command')
    argv = [action, GROUPS[host], *(str(param) for param in params)]
    if host == 'june-2':
        command = ['python3', args.worker_program, *argv]
    else:
        config = args.ssh_config
        info = config.lstat()
        require(stat.S_ISREG(info.st_mode) and info.st_uid == os.geteuid()
                and info.st_mode & 0o077 == 0, 'Worker SSH config must be private')
        command = ['ssh', '-F', str(config), '-o', 'BatchMode=yes', '-o', 'ForwardAgent=no',
                   '-o', 'StrictHostKeyChecking=yes', '-o', 'ConnectTimeout=8',
                   '-o', 'ServerAliveInterval=8', '-o', 'ServerAliveCountMax=3',
                   host, 'archive-history-worker', *argv]
    payload = None if document is None else json_bytes(document).decode()
    # 同单验收和回收可有限重试。已落盘的验收与删除回执按原事实复用，校验错误仍须停止该波。
    attempts = {'sample': 3, 'reclaim-source': 3, 'reclaim-prepared': 3, 'maintain-dates': 3,
                'verify': 2, 'ftp-directory': 2, 'reclaim': 2}[action]
    for attempt in range(1, attempts + 1):
        try:
            return run_command(command, data=payload, timeout=timeout)
        except (RuntimeError, subprocess.TimeoutExpired) as error:
            if attempt == attempts:
                raise WorkerCallError(f'Worker {host}/{action} failed after {attempt} checked attempt(s)') from None
            emit('WORKER_CHECK_RETRY', target=host, action=action, subject=params[0],
                 attempt=attempt, errorType=type(error).__name__)
            time.sleep(attempt * 2)


def worker_capacity(args, host, day):
    """Combine real same-day FTP names with database reservations and report capacity without directory cleanup."""
    sample = json.loads(worker_command(args, host, 'sample', day.isoformat()))
    require((sample['workerGroup'], sample['entityCode'], sample['deliveryDate']) ==
            (GROUPS[host], host, day.isoformat()) and abs(time.time() - sample['observedAt']) <= 90,
            'Worker capacity facts have wrong placement, date or freshness')
    visible = sample.pop('ftpPackageNames')
    reserved = pg(f"""SELECT COALESCE(jsonb_agg(DISTINCT t.ftp_file_name),'[]')
      FROM delivery_task t JOIN delivery_entity e USING(delivery_entity_id)
      WHERE e.vendor_code='alibaba' AND e.entity_code='{host}' AND t.delivery_date=DATE '{day.isoformat()}'""")
    require(all(isinstance(name, str) and BASENAME.fullmatch(name) for name in [*visible, *reserved]),
            'Worker or PG emitted an invalid reserved FTP package name')
    return {**sample, 'ftpUsedPackages': len(set(visible) | set(reserved))}


def maintain_ftp_dates(args, stop, job, day):
    """新建子单前在实际目标机完成旧目录维护，已有提交从原记录继续。"""
    write_gate(args, stop)
    host = job['targetHost']
    try:
        row = json.loads(worker_command(args, host, 'maintain-dates', day.isoformat(), timeout=180))
    except WorkerCallError:
        raise Hold('FTP date maintenance could not be confirmed for this target') from None
    require(row['entity'] == host, 'FTP date maintenance returned a different entity')
    if row['status'] == 'DEFERRED':
        raise Hold('FTP date maintenance is waiting for the account lock or active tasks')
    require(row['status'] in ('NO_CANDIDATES', 'PROTECTED', 'COMPLETE'), 'Unexpected FTP date maintenance result')
    if row['status'] == 'COMPLETE':
        require(row['dates'] and all(date.fromisoformat(d) < day for d in row['dates']) and HEX_SHA.fullmatch(row['auditSha256']),
                'FTP date maintenance receipt does not bind older dates')
    emit('FTP_DATE_MAINTENANCE', jobId=job['jobId'], businessDate=day.isoformat(), **row)


def capacity_gate(args, job, day, cutoff, stop):
    """Check real worker space, pressure, open date, and 6,000-package daily ceiling before writes."""
    write_gate(args, stop)
    minimum_cutoff(day, cutoff)
    health()
    approval_settings()
    report = worker_capacity(args, job['targetHost'], day)
    demand = job['packageCount'] * LIMIT
    if (report['workerImages'] != [EXPECTED_WORKER_IMAGE]
            or report['workers'] < {'june': 8, 'june-1': 4, 'june-2': 8, 'june-3': 3}[job['targetHost']]
            or report['memoryAvailableBytes'] < MIN_MEMORY_BYTES):
        raise Hold('Worker group health or available memory is below the verified bound')
    if report['cpuBusyPct'] >= 97 or report['diskBusyPct'] >= 95:
        raise Hold('Worker CPU or disk pressure guard is active')
    if report['ftpUsedPackages'] + job['packageCount'] > DAILY_LIMIT:
        edge = datetime.combine(day + timedelta(days=1), cutoff, TZ)
        raise Hold('Worker business date has reached the 6,000-package ceiling', retry_at=edge)
    work_need = max(job['sourceBytes'], demand) * 3
    ftp_need = demand * 2
    if report['sharedVolume']:
        work_need += ftp_need
        ftp_need = work_need
    if (report['workFreeBytes'] < MIN_FREE_BYTES + work_need
            or report['ftpFreeBytes'] < MIN_FREE_BYTES + ftp_need):
        raise Hold('Worker volumes lack the 30 GiB reserve and this wave working space')
    emit('WORKER_PREFLIGHT_OK', jobId=job['jobId'], target=job['targetHost'], **report)


def draining(args, stop):
    """Share a file-requested drain with the existing signal and other target threads."""
    if (args.state / 'DRAIN').exists():
        stop.set()
    return stop.is_set()


def write_gate(args, stop):
    """Drain and business stop markers block all future control-plane writes."""
    if draining(args, stop):
        raise Hold('Coordinator is draining')
    if (args.state / 'requires-attention.json').exists():
        raise ValueError('Operator attention marker blocks production writes')


def wait_for_host_retry(args, stop, delay):
    """Sleep without PG/SSH work and wake on a signal or promptly on a new drain marker."""
    deadline = time.monotonic() + delay
    while not draining(args, stop):
        try:
            write_gate(args, stop)
        except Hold:
            return False
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return True
        stop.wait(min(DRAIN_POLL_SECONDS, remaining))
    return False


def reclaim_verified_preparer(args, folder, stop, *, low_water_only=False):
    """Remove already verified source copies from the preparation host using the original evidence."""
    with RECLAIM_SOURCE_LOCK:
        write_gate(args, stop)
        reclaim_path = folder / 'source-cache-reclaimed.json'
        verified_path = folder / 'verified.json'
        complete_path = folder / 'complete.json'
        if not verified_path.is_file() or not complete_path.is_file():
            return None
        previous = read_private(reclaim_path) if reclaim_path.exists() else None
        # 旧零字节回执用本批定位重查，已回收正值或已用新定位重查的回执可直接复用。
        if previous is not None and (previous['freedBytes'] > 0
                                      or previous.get('sourceLocatorField') == SOURCE_CACHE_LOCATOR_FIELD):
            return None
        verified = read_private(verified_path)
        if verified['jobId'].endswith(('-0001', '-0002', '-0003', '-0004')):
            return None
        digest = sha_file(verified_path)
        count = len(verified['tasks'])
        complete = read_private(complete_path)
        require(complete['deliveryId'] == verified['deliveryId'] and complete['jobId'] == folder.name
                and verified['jobId'] == folder.name and complete['deliveredPackages'] == count
                and complete['verifiedReceiptSha256'] == digest, 'Preparation cache completion proof changed')
        if previous is not None:
            require(previous['freedBytes'] == 0 and previous['thresholdApplied'] is True
                    and previous['intent'] == 'SOURCE_CACHE_COPIES_ONLY'
                    and previous['verifiedPackages'] == count and previous['deliveryId'] == verified['deliveryId']
                    and previous['verifiedSha256'] == digest, 'Old cache receipt does not bind to the verified wave')
            archived = folder / 'source-cache-reclaimed.before-v34.json'
            if archived.exists():
                require(read_private(archived) == previous, 'Old cache receipt archive differs')
            else:
                durable_json(archived, previous)
        request = {**reclaim_evidence(folder, verified), 'afterVerification': not low_water_only}
        try:
            output = worker_command(args, PREPARER, 'reclaim-source', verified['deliveryId'], count,
                                    document=request, timeout=480)
        except WorkerCallError:
            # 已完成的交付由独验和回执确认。清理传输失败时保留文件与旧回执，下次再核验回收。
            emit('PREPARER_SOURCE_CACHE_RECLAIM_DEFERRED', deliveryId=verified['deliveryId'])
            return {'thresholdApplied': False}
        result = json.loads(output)
        require(result['deliveryId'] == verified['deliveryId'] and result['verifiedPackages'] == count
                and result['intent'] == 'SOURCE_CACHE_COPIES_ONLY', 'Preparer reclaim receipt is incomplete')
        require(low_water_only or result.get('afterVerification') is True, 'Preparer did not confirm immediate verified cleanup')
        if not low_water_only or result['thresholdApplied']:
            durable_json(reclaim_path, {**result, 'verifiedSha256': digest,
                                        'sourceLocatorField': SOURCE_CACHE_LOCATOR_FIELD})
            emit('PREPARER_SOURCE_CACHE_RECLAIMED', deliveryId=verified['deliveryId'], freedBytes=result['freedBytes'])
        return result


def reclaim_preparer_at_low_watermark(args, observed, stop):
    """Bound work performed by the capacity gate if available disk drops while delivery is active."""
    if observed['workFreeBytes'] >= SOURCE_CACHE_LOW_WATERMARK:
        return
    attempted = 0
    for folder in sorted((args.state / 'jobs').glob('history-recovery-*')):
        if attempted >= 16:
            return
        result = reclaim_verified_preparer(args, folder, stop, low_water_only=True)
        if result is None:
            continue
        attempted += 1
        if not result['thresholdApplied'] or result.get('observedWorkFreeBytes', 0) >= SOURCE_CACHE_LOW_WATERMARK:
            return


def preparer_capacity(args, job, day, stop):
    """Pin the source preparation host's disk reserve independently of the assigned delivery group."""
    sample = worker_capacity(args, PREPARER, day)
    if sample['workFreeBytes'] < SOURCE_CACHE_LOW_WATERMARK:
        reclaim_preparer_at_low_watermark(args, sample, stop)
        sample = worker_capacity(args, PREPARER, day)
    if (sample['workFreeBytes'] < MIN_FREE_BYTES + 3 * job['sourceBytes']
            or sample['workerImages'] != [EXPECTED_WORKER_IMAGE]
            or sample['workers'] < 8
            or sample['memoryAvailableBytes'] < MIN_MEMORY_BYTES
            or sample['diskBusyPct'] >= 95 or sample['cpuBusyPct'] >= 97):
        raise Hold('Actual source preparation host lacks working space or is under pressure')


def parent_by_name(name):
    """Resolve only the stable reviewed job name against authoritative PostgreSQL."""
    require(JOB_NAME.fullmatch(name), 'Invalid planned parent name')
    rows = pg(f"""SELECT COALESCE(jsonb_agg(jsonb_build_object('id',p.delivery_id,'status',p.status,
         'ready',p.discovery_completed_at IS NOT NULL,'date',p.delivery_date,'version',p.pipeline_version_id,
         'ossUri',s.oss_uri)),'[]') FROM delivery_submit p JOIN ingest_source s USING(source_id)
         WHERE p.delivery_batch='{name}' AND p.submission_type='BATCH_CREATE'""")
    require(len(rows) <= 1, 'Multiple authoritative parents for a stable recovery wave')
    return next(iter(rows), None)


def planned_rows(parent_id):
    """Read frozen exact V34 locators in planning order and retain owner and child facts."""
    rows = pg(f"""SELECT COALESCE(jsonb_agg(to_jsonb(q) ORDER BY q.name,q.seq),'[]') FROM (
      SELECT b.new_file_name AS name,b.source_seq AS seq,b.data_id,s.size_bytes AS size,s.sha256,
             b.source_locator->>'sourceUri' AS uri,b.source_locator->>'sourceVersion' AS version,
             b.entity_code AS entity,b.worker_group AS worker,b.delivery_id AS claim,b.status
      FROM delivery_batch b JOIN source_data s USING(data_id) WHERE b.batch_delivery_id={int(parent_id)}
      ) q""")
    grouped = collections.OrderedDict()
    for row in rows:
        grouped.setdefault(row['name'], []).append(row)
    return list(grouped.values())


def child_by_parent(parent_id):
    rows = pg(f"""SELECT COALESCE(jsonb_agg(to_jsonb(q)),'[]') FROM (
      SELECT d.delivery_id AS id,d.pipeline_version_id AS version,d.status,d.delivery_date AS date,
        d.target_strategy->'targets' AS targets,
        count(DISTINCT b.new_file_name) AS packages
      FROM delivery_submit d LEFT JOIN delivery_batch b ON b.delivery_id=d.delivery_id
      WHERE d.submission_type='BATCH_SUBMIT' AND d.batch_delivery_id={int(parent_id)}
      GROUP BY d.delivery_id) q""")
    require(len(rows) <= 1, 'Unexpected second child for one recovery wave')
    return next(iter(rows), None)


def compare_planning(job, parent, *, owner=False):
    """Ensure Java actually planned exact package shapes, input identities and target placement."""
    groups = planned_rows(parent['id'])
    require(len(groups) == job['packageCount'], 'Production planning changed package boundaries')
    for expected, group in zip(pack(job['sources']), groups, strict=True):
        for sequence, (source, row) in enumerate(zip(expected, group, strict=True), 1):
            want = (sequence, source['sizeBytes'], source['sha256'],
                    f"oss://{BUCKET}/{source['objectKey']}", source['etag'])
            actual = (row['seq'], row['size'], row['sha256'], row['uri'], (row['version'] or '').strip('"').upper())
            require(actual == want, 'Frozen planned raw source differs in order or identity')
            if owner:
                require((row['entity'], row['worker']) == (job['targetHost'], job['targetWorkerGroup']),
                        'Frozen package landed on an unintended worker/entity')
    return groups


def authoritative_recovery_sha_guard(job, parent_id=None):
    """Reject newly accepted overlap by exact raw SHA across this history campaign and the prior cutover."""
    values = ','.join("'" + src['sha256'] + "'" for src in job['sources'])
    excluded = '' if parent_id is None else f'AND b.batch_delivery_id <> {int(parent_id)}'
    count = pg(f"""SELECT to_jsonb(count(*)) FROM delivery_batch b JOIN source_data s USING(data_id)
      JOIN delivery_submit p ON p.delivery_id=b.batch_delivery_id
      WHERE s.sha256 IN ({values}) {excluded} AND
       (p.delivery_batch LIKE 'history-recovery-%' OR b.delivery_id BETWEEN 1250 AND 1257
         OR (p.delivery_id BETWEEN 1258 AND 1282 AND p.pipeline_version_id=763))""")
    require(count == 0, 'Live history/protected scope already reserved a candidate original SHA')


def post_once(args, stop, journal, action, document, find, endpoint):
    """Reconcile from PG on restart; a POST timeout with no accepted fact stays stopped."""
    fact = find()
    if fact is not None:
        return fact
    intent = journal / (action + '-intent.json')
    if intent.exists():
        raise ValueError('Earlier production write has no authoritative committed fact: ' + action)
    write_gate(args, stop)
    durable_json(intent, {'action': action, 'digest': sha_bytes(json_bytes(document)), 'at': now().isoformat()})
    try:
        request_api(endpoint, document)
    except (RuntimeError, OSError, ValueError) as exc:
        # A network failure may happen after commit. A missing fact is never permission to re-POST.
        emit('POST_ACKNOWLEDGMENT_UNCLEAR', action=action, errorType=type(exc).__name__)
    fact = find()
    require(fact is not None, 'Production write acknowledgment is ambiguous: ' + action)
    return fact


def wait_fact(find, predicate, timeout, reason):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        fact = find()
        if fact is not None:
            require(fact['status'] not in FINISHED, reason + ' entered ' + fact['status'])
            if predicate(fact):
                return fact
        time.sleep(3)
    raise ValueError(reason + ' timed out')


def protected_child_retry(delivery_id, package_count, stamp):
    """Park a wave until the next bounded FTP protection recheck recorded by the workers."""
    local = stamp.astimezone(TZ)
    if not DOWNLOAD_PROTECTION_START <= local.time() < DOWNLOAD_PROTECTION_END:
        return None
    end = datetime.combine(local.date(), DOWNLOAD_PROTECTION_END, TZ)
    rows = pg(f"""SELECT COALESCE(jsonb_agg(jsonb_build_object(
        'execution',t.execution_status,'nodeType',n.node_type,'nodeStatus',n.status,
        'reason',n.output_locator->>'status','retryEpoch',EXTRACT(EPOCH FROM t.next_retry_at)
      )), '[]'::jsonb)
      FROM delivery_task t
      LEFT JOIN LATERAL (
          SELECT node_type,status,output_locator FROM delivery_node
          WHERE delivery_id=t.delivery_id AND task_id=t.task_id AND node_id=t.current_node_id
          ORDER BY attempt DESC, process_id DESC LIMIT 1
      ) n ON t.execution_status <> 'SUCCEEDED'
      WHERE t.delivery_id={int(delivery_id)}""")
    pending = [row for row in rows if row['execution'] != 'SUCCEEDED']
    if len(rows) != package_count or not pending:
        return None
    end_epoch = end.timestamp()
    retries = []
    for row in pending:
        # A worker may cap a single wait and recheck before the window closes. Only trust the exact FTP wait reason.
        retry = row['retryEpoch']
        if ((row['execution'], row['nodeType'], row['nodeStatus'], row['reason'])
                != ('WAITING', 'ftp.download-verify', 'WAITING', 'DOWNLOAD_WINDOW_WAIT')
                or type(retry) not in (int, float) or not local.timestamp() < retry <= end_epoch + 5):
            return None
        retries.append(retry)
    return datetime.fromtimestamp(min(retries) + 3, TZ)


def wait_for_child(parent_id, child_id, package_count, timeout):
    """Poll the existing child and park its target at the recorded window end without blocking other targets."""
    next_protection_check = 0

    def find():
        nonlocal next_protection_check
        fact = child_by_parent(parent_id)
        if fact is None or fact['status'] in FINISHED or fact['status'] == 'DELIVERED':
            return fact
        require(fact['id'] == child_id, 'Child identity changed while waiting')
        sampled_at = time.monotonic()
        if sampled_at >= next_protection_check:
            next_protection_check = sampled_at + 30
            retry_at = protected_child_retry(child_id, package_count, now())
            if retry_at is not None:
                raise Hold('FTP download protection is waiting on this wave', retry_at=retry_at)
        return fact

    return wait_fact(find, lambda child: child['status'] == 'DELIVERED', timeout, 'Child')


def ensure_parent(args, stop, job, journal, day, cutoff, upload):
    """Stage a private source manifest and dispatch the normal archive-batch API only when no parent exists."""
    existing = parent_by_name(job['jobId'])
    if existing is None:
        require(job['phase'] != 'representative', 'Externally owned representative parent has not appeared')
        capacity_gate(args, job, day, cutoff, stop)
        preparer_capacity(args, job, day, stop)
        write_gate(args, stop)
        minimum_cutoff(day, cutoff)
        authoritative_recovery_sha_guard(job)
        upload.stage(job['stageKey'], job['manifest'])
        minimum_cutoff(day, cutoff)
        fields = {'ossUri': job['ossUri'], 'pipelineCode': 'archive-batch', 'deliveryDate': day.isoformat(),
                  'deliveryBatch': job['jobId']}
        existing = post_once(args, stop, journal, 'create', fields, lambda: parent_by_name(job['jobId']),
                             '/delivery-batches')
    require(existing['version'] == EXPECTED_VERSIONS['archive-batch'] and existing['ossUri'] == job['ossUri']
            and date.fromisoformat(existing['date']) <= day, 'Existing parent differs from the approved scope')
    ready = wait_fact(lambda: parent_by_name(job['jobId']), lambda p: p['ready'], args.wait_seconds, 'Parent')
    groups = compare_planning(job, ready)
    owners_match = lambda rows: all((r['entity'], r['worker']) == (job['targetHost'], job['targetWorkerGroup'])
                                    for group in rows for r in group)
    if owners_match(groups):
        return ready
    require(job['phase'] != 'representative' and all(r['claim'] is None and r['status'] == 'PLANNED'
            for group in groups for r in group), 'Wrong owner on an already claimed or externally-owned wave')
    capacity_gate(args, job, day, cutoff, stop)
    fields = {'deliveryDate': ready['date'], 'expectedRemainingPackages': job['packageCount'],
              'targets': [request_target(job)], 'reason': 'History recovery exact original source admission'}
    post_once(args, stop, journal, 'redistribute', fields,
              lambda: ready if owners_match(compare_planning(job, ready)) else None,
              f"/delivery-batches/{ready['id']}/redistribute")
    compare_planning(job, ready, owner=True)
    return ready


def request_target(job):
    return {'vendorCode': 'alibaba', 'entityCode': job['targetHost'], 'targetCount': job['packageCount']}


def release_remote_preparation(args, stop, job, journal, parent):
    """Once the sole remote child is accepted, its originals remain durable in OSS without a local preparation copy."""
    if job['phase'] == 'representative' or job['targetHost'] == PREPARER or draining(args, stop):
        return
    path = journal / 'prepared-source-reclaimed.json'
    scope = {'batchDeliveryId': parent['id'], 'jobId': job['jobId'], 'packageCount': job['packageCount'],
             'intent': 'REMOTE_PREPARATION_COPIES_ONLY'}
    if path.exists():
        row = read_private(path)
        require(all(row[key] == value for key, value in scope.items()), 'Prepared cache receipt changed scope')
        return
    document = {'jobId': job['jobId'], 'sourceShas': [source['sha256'] for source in job['sources']]}
    # 提前回收和验后回收共用准备盘。一条 SSH 请求失败时，已受理远端波继续独验，来源副本留待复核。
    with RECLAIM_SOURCE_LOCK:
        if draining(args, stop):
            return
        write_gate(args, stop)
        try:
            output = worker_command(args, PREPARER, 'reclaim-prepared', parent['id'], job['packageCount'],
                                    document=document, timeout=240)
        except WorkerCallError:
            emit('REMOTE_PREPARATION_CACHE_RECLAIM_DEFERRED', **scope)
            return
    receipt = json.loads(output)
    require(all(receipt[key] == value for key, value in scope.items()) and type(receipt['freedBytes']) is int
            and receipt['freedBytes'] >= 0, 'Prepared cache receipt differs from the remote assignment')
    durable_json(path, receipt)
    emit('REMOTE_PREPARATION_CACHE_RECLAIMED', **receipt)


def ensure_child(args, stop, job, journal, parent, day, cutoff):
    """Adopt an exact earlier child. Plan-only parents follow the current allowed production business day."""
    child = child_by_parent(parent['id'])
    if child is None:
        if job['phase'] == 'representative':
            raise Hold('Representative child is still controlled by the approved first-wave operator')
        maintain_ftp_dates(args, stop, job, day)
        capacity_gate(args, job, day, cutoff, stop)
        authoritative_recovery_sha_guard(job, parent['id'])
        fields = {'ossUri': job['ossUri'], 'pipelineCode': 'archive-delivery', 'deliveryDate': day.isoformat(),
                  'deliveryBatch': job['jobId'], 'targets': [request_target(job)]}
        child = post_once(args, stop, journal, 'submit', fields, lambda: child_by_parent(parent['id']), '/deliveries')
    require(child['version'] == EXPECTED_VERSIONS['archive-delivery'] and child['targets'] == [request_target(job)]
            and parent['date'] <= child['date'] <= day.isoformat(), 'Existing child does not match production scope')
    release_remote_preparation(args, stop, job, journal, parent)
    final = wait_for_child(parent['id'], child['id'], job['packageCount'], args.wait_seconds)
    require(final['id'] == child['id'] and final['packages'] == job['packageCount'],
            'Delivered child did not claim the exact full wave')
    return final


def original_request_summary(item, ledger, verified, previous, future, stats):
    """Apply each completed read in manifest order, preserving atomic cross-worker request uniqueness."""
    if previous is not None:
        stats['reusedLedgerSources'] += 1
        return {'disposition': 'reserved', 'requests': previous['request_count']}
    try:
        records = future.result()
        stats['freshValidatedSources'] += 1
        stats['freshValidatedBytes'] += item['sizeBytes']
        result = ledger.classify(item['sha256'], records, verified_sources=verified, reserve_unique=True)
    except DuplicateRequestError:
        return {'disposition': 'held', 'reason': 'intraSourceConflict'}
    if result['reservation_created'] or result['already_recorded']:
        return {'disposition': 'reserved', 'requests': result['unique_count'] + result['equivalent_count']}
    return {'disposition': 'covered' if result['covered_by_verified_source'] else 'held',
            'reason': 'originalRequestOverlap', **result}


def admit_sources(sources, ledger, oss, scratch, verified, parallelism, stats):
    """Keep at most two unconsumed reads per worker, and write the ledger only from the caller thread."""
    require(parallelism in (1, 2), 'Raw source check supports one or two lanes per target')
    ordered = ((index, source) for index, package in enumerate(pack(sources), 1) for source in package)
    pending = collections.deque()
    admission = {}
    pool = concurrent.futures.ThreadPoolExecutor(max_workers=parallelism, thread_name_prefix='history-raw')

    def prefetch():
        for index, item in ordered:
            sha = item['sha256']
            previous = ledger.get(sha)
            future = None
            if previous is None:
                future = pool.submit(read_admission_source, oss, item, scratch)
                stats['scheduledReads'] += 1
            pending.append((index, item, previous, future))
            if len(pending) >= parallelism:
                return

    try:
        prefetch()
        while pending:
            index, item, previous, future = pending.popleft()
            result = original_request_summary(item, ledger, verified, previous, future, stats)
            admission.setdefault(str(index), {})[item['sha256']] = result
            # Release the consumed archive's parsed records before refilling the bounded window.
            del future
            prefetch()
        return admission
    finally:
        pool.shutdown(wait=True, cancel_futures=True)


def prepare_job(args, job, journal, ledger, oss, verified):
    """Keep the prior source-admission receipt format and measure the real preparation elapsed time."""
    started = time.monotonic()
    data, sources = manifest_for(args.plan, job)
    report_file = journal / 'source-admission.json'
    parallelism = args.source_check_parallelism
    outcome = 'failed'
    stats = dict(scheduledReads=0, freshValidatedSources=0, freshValidatedBytes=0, reusedLedgerSources=0)
    try:
        if report_file.exists():
            recorded = read_private(report_file)
            require(recorded['jobId'] == job['jobId'] and recorded['originalManifestSha256'] == job['manifestSha256'],
                    'Stored source admission belongs to another wave')
            state = 'existingReceipt'
        else:
            admission = admit_sources(sources, ledger, oss, args.state, verified, parallelism, stats)
            recorded = {'jobId': job['jobId'], 'originalManifestSha256': job['manifestSha256'], 'admission': admission}
            durable_json(report_file, recorded)
            state = 'admitted'
        result = admitted_job(job, data, sources, recorded)
        outcome = state
        return result
    finally:
        emit('RAW_SOURCE_ADMISSION_TIMING', jobId=job['jobId'], target=job['targetHost'], state=outcome,
             sourceCount=len(sources), sourceBytes=job['sourceBytes'], parallelism=parallelism,
             wallSeconds=round(time.monotonic() - started, 3), **stats)


def admitted_job(job, original_data, sources, recorded):
    """Keep the canonical admitted manifest and explicit historical package crosswalk stable across restarts."""
    accepted, task_by_source, held_sources, covered_sources, held_origins = [], {}, [], [], set()
    source_requests = {}
    for index, (package, original_tasks) in enumerate(zip(pack(sources), job['packageOriginalTaskIds'], strict=True), 1):
        results = recorded['admission'][str(index)]
        require(set(results) == {s['sha256'] for s in package}, 'Stored original source admission changed')
        for src in package:
            sha = src['sha256']
            entry = results[sha]
            if entry['disposition'] == 'held':
                held_sources.append(sha)
                held_origins.update(original_tasks)
                continue
            if entry['disposition'] == 'covered':
                covered_sources.append(sha)
                continue
            require(entry['disposition'] == 'reserved' and entry['requests'] > 0, 'Unverified source disposition')
            task_by_source[sha] = original_tasks
            source_requests[sha] = entry['requests']
            accepted.append(src)
    require(job['phase'] != 'representative' or len(accepted) == len(sources),
            'Previously reviewed representative wave had a request conflict')
    groups = list(pack(accepted))
    reassigned = [sorted({task for item in group for task in task_by_source[item['sha256']]}) for group in groups]
    request_counts = [sum(source_requests[item['sha256']] for item in group) for group in groups]
    name = job['jobId']
    stage_key = f"internal/.archive-control/history-recovery-{name.split('-')[2]}/{job['manifestFilename']}"
    data = original_data if len(accepted) == len(sources) else json_bytes({'schemaVersion': 1, 'sources': accepted})
    return {**job, 'sources': accepted, 'packageCount': len(groups), 'sourceCount': len(accepted),
            'sourceBytes': sum(s['sizeBytes'] for s in accepted), 'manifest': data,
            'activeManifestSha256': sha_bytes(data), 'stageKey': stage_key, 'ossUri': f'oss://{BUCKET}/{stage_key}',
            'actualOriginalTaskIds': reassigned, 'packageRequestCounts': request_counts, 'heldSources': held_sources,
            'coveredSources': covered_sources, 'heldOriginalTaskIds': sorted(held_origins)}


def package_terminals(job, parent, child):
    """Join each actual execution to exact source identities and production OSS/FTP result facts."""
    rows = pg(f"""SELECT COALESCE(jsonb_agg(to_jsonb(q) ORDER BY q.canonical),'[]') FROM (
      SELECT t.task_id,t.entity_code,t.worker_group,t.execution_status,t.ftp_file_name,
        t.size_bytes,t.new_file_name AS canonical,t.delivery_date AS date,
        jsonb_object_agg(n.node_type,n.output_locator) AS nodes
      FROM delivery_task t JOIN LATERAL (
        SELECT DISTINCT ON (h.node_type) h.node_type,h.output_locator
        FROM delivery_node h WHERE h.task_id=t.task_id AND h.status='SUCCEEDED'
        ORDER BY h.node_type,h.attempt DESC
      ) n ON true WHERE t.delivery_id={int(child['id'])} AND t.execution_status='SUCCEEDED'
      GROUP BY t.task_id) q""")
    groups = compare_planning(job, parent, owner=True)
    require(len(rows) == job['packageCount'] == child['packages'], 'Child lacks complete successful production tasks')
    for index, (row, planned) in enumerate(zip(rows, groups, strict=True)):
        yield terminal_row(job, parent, child, row, planned, index)


def terminal_row(job, parent, child, row, planned, index):
    """Validate the same DAG whose external readback is independently repeated on the executing worker."""
    require((row['entity_code'], row['worker_group'], row['date'], row['canonical']) ==
            (job['targetHost'], job['targetWorkerGroup'], child['date'], planned[0]['name']), 'Task owner or date drift')
    require(all(r['claim'] == child['id'] for r in planned), 'Unexpected claimed production package')
    nodes = row['nodes']
    require(set(nodes) == {'oss.download', 'package.merge', 'python.repair', 'manifest.qualify',
                           'oss.upload', 'ftp.download-verify'}, 'Task does not have all six real node results')
    actual = [(r['dataId'], r['uri'], r['sizeBytes'], r['sha256']) for r in nodes['oss.download']['sources']]
    expected = [(r['data_id'], r['uri'], r['size'], r['sha256']) for r in planned]
    require(actual == expected, 'Executed frozen source order/URI/SHA differs from the plan')
    repair = nodes['python.repair']
    require(repair['entityCode'] == job['targetHost'] and repair['requestCount'] == job['packageRequestCounts'][index],
            'Repair providerCode or exact original request count differs')
    target, ftp = nodes['oss.upload'], nodes['ftp.download-verify']
    size, sha, filename = target['sizeBytes'], target['sha256'], row['ftp_file_name']
    require((size, sha) == (ftp['sizeBytes'], ftp['sha256']) and size == row['size_bytes'] and 0 < size <= LIMIT
            and HEX_SHA.fullmatch(sha) and re.fullmatch(r'batch_\d{7}\.tar\.gz', filename),
            'Finished OSS and FTP outputs do not share the expected size and SHA')
    expected_oss_root = f"oss://{BUCKET}/root/{child['date']}-{job['jobId']}-root/alibaba/{job['targetHost']}/"
    require(target['uri'] == expected_oss_root + filename
            and urllib.parse.urlsplit(ftp['uri']).path == f"/{child['date']}/{filename}", 'Unexpected target output path')
    return {'batchDeliveryId': parent['id'], 'deliveryId': child['id'], 'taskId': row['task_id'],
            'targetHost': job['targetHost'], 'deliveryDate': child['date'], 'filename': filename,
            'sha256': sha, 'sizeBytes': size, 'ossUri': target['uri'], 'ftpUri': ftp['uri'],
            'sourceShas': [r['sha256'] for r in planned], 'sourceCount': len(planned),
            'requestCount': repair['requestCount'], 'originalTaskIds': job['actualOriginalTaskIds'][index]}


def strict_readback(args, job, child, tasks, journal):
    """Bind a real five-check Worker log to all authoritative task IDs, contents and provider codes."""
    path = journal / 'independent.log'
    if job['phase'] == 'representative':
        return representative_independent(args, job, child, tasks, path)
    if path.exists():
        output = path.read_text()
    else:
        output = worker_command(args, job['targetHost'], 'verify', child['id'], len(tasks), timeout=1850)
    checked = {}
    contents = {}
    completion = []
    for line in output.splitlines():
        verified = re.fullmatch(r'REAL VERIFIED deliveryId=(\d+) taskId=(\d+) sources=(\d+) size=(\d+) sha256=([a-f0-9]{64})', line)
        content = re.fullmatch(r'REAL CONTENT VERIFIED taskId=(\d+) entityCode=(june(?:-[123])?) requests=(\d+) sha256=([a-f0-9]{64}) bodySha256=([a-f0-9]{64})', line)
        done = re.fullmatch(r'REAL E2E PASSED deliveryId=(\d+) tasks=(\d+) sources=(\d+) maxPackageBytes=(\d+)', line)
        if verified:
            delivery, task, sources, size, sha = verified.groups()
            require(int(task) not in checked, 'Independent verifier repeated a task result')
            checked[int(task)] = (int(delivery), int(sources), int(size), sha)
        elif content:
            task, entity, requests, _, _ = content.groups()
            require(int(task) not in contents, 'Independent verifier repeated a content result')
            contents[int(task)] = (entity, int(requests))
        elif done:
            completion.append(tuple(map(int, done.groups())))
        else:
            require(line.startswith('REAL VERIFY TIMING '), 'Unexpected independent verifier log format')
    require(checked == {r['taskId']: (child['id'], r['sourceCount'], r['sizeBytes'], r['sha256']) for r in tasks}
            and contents == {r['taskId']: (r['targetHost'], r['requestCount']) for r in tasks}
            and completion == [(child['id'], len(tasks), job['sourceCount'], LIMIT)],
            'Independent real five-item receipt is incomplete or disagrees with PostgreSQL')
    if not path.exists():
        with path.open('x') as stream:
            stream.write(output)
            stream.flush()
            os.fsync(stream.fileno())
    return sha_file(path)


def representative_independent(args, job, child, tasks, path):
    """Preserve the real representative-run proof and independently match it to each PG task."""
    if path.exists():
        proof = [json.loads(line) for line in private_bytes(path).splitlines()]
    else:
        full = [json.loads(line) for line in private_bytes(args.representative_independent).splitlines()]
        done = [row for row in full if row['type'] == 'HISTORY_REPRESENTATIVE_COMPLETE']
        require(len(done) == 1 and done[0]['deliveryDate'] == child['date'] and done[0]['packages'] == 8
                and done[0]['sources'] == 26 and done[0]['protectFTPDateDirectories'] is True,
                'Representative independent evidence lacks final production completion')
        proof = [row for row in full if row['type'] == 'INDEPENDENT_HISTORY_REPRESENTATIVE_PASSED'
                 and row['newDeliveryId'] == child['id']]
    flags = ('sourceGet', 'targetGet', 'ftpGet', 'sizeSha', 'noPartial',
             'requestBodiesPreserved', 'requestMetadataPreserved')
    expected = {r['taskId']: (r['batchDeliveryId'], r['sizeBytes'], r['sha256'], r['requestCount'],
                             r['sourceCount'], r['filename'], r['ossUri'], r['ftpUri']) for r in tasks}
    actual = {}
    for row in proof:
        require(row['type'] == 'INDEPENDENT_HISTORY_REPRESENTATIVE_PASSED'
                and row['providerCode'] == row['target'] == job['targetHost'] and row['newDeliveryId'] == child['id']
                and row['workerGroup'] == job['targetWorkerGroup'] and row['pipelineVersionId'] == 760
                and all(row[key] is True for key in flags), 'Representative proof is incomplete or has a wrong target')
        actual[row['taskId']] = (row['batchDeliveryId'], row['sizeBytes'], row['sha256'], row['newRequestCount'],
                                 row['verifiedSources'], row['filename'], row['ossUri'], row['ftpUri'])
    require(len(proof) == len(tasks) and actual == expected, 'Representative independent evidence disagrees with PG receipts')
    if not path.exists():
        with path.open('x') as stream:
            for row in proof:
                stream.write(json_bytes(row).decode() + '\n')
            stream.flush()
            os.fsync(stream.fileno())
    return sha_file(path)


def business_sftp(args, job, child, tasks, journal):
    """Reconcile a saved business readback, including the separately approved representative waves."""
    expected = {r['filename']: {'filename': r['filename'], 'sha256': r['sha256'], 'sizeBytes': r['sizeBytes']}
                for r in tasks}
    saved = journal / SFTP_RECEIPT[0]
    if saved.exists():
        proof = read_private(saved)
    elif job['phase'] == 'representative':
        first = read_private(args.representative_sftp)
        session = first['businessSession']
        require(first['businessDate'] == child['date'] and first['businessSftpReadbackVerified'] is True
                and first['fileCount'] == 8 and session['port'] == 2222 and session['account'] == 'maas_reader',
                'Representative business SFTP did not pass on the new business account and date')
        files = [{'filename': r['name'], 'sizeBytes': r['size'], 'sha256': r['sha256']}
                 for r in first['files'][job['targetHost']] if r['providerCode'] == job['targetHost']]
        require({r['taskId'] for r in tasks} == {r['taskId'] for r in first['files'][job['targetHost']]},
                'Representative SFTP receipt does not match exact production task identities')
        proof = {'files': files, 'port': session['port'], 'account': session['account']}
    else:
        raise ValueError('The historical business SFTP receipt is missing')
    actual = {r['filename']: {key: r[key] for key in ('filename', 'sha256', 'sizeBytes')} for r in proof['files']}
    require(proof['port'] == 2222 and proof['account'] == 'maas_reader' and len(proof['files']) == len(tasks)
            and actual == expected, 'Business port 2222 did not independently read back every exact package')
    if not saved.exists():
        durable_json(saved, proof)
    return sha_file(saved)


def local_directory_evidence(args, job, child, tasks, journal):
    """Record the target machine's verified publication files without an additional SFTP transfer."""
    files = [{key: row[key] for key in ('filename', 'sha256', 'sizeBytes')} for row in tasks]
    expected = directory_receipt(child['id'], job['targetHost'], child['date'], files)
    saved = journal / DIRECTORY_RECEIPT[0]
    if saved.exists():
        require(read_private(saved) == expected, 'Saved directory receipt differs from accepted tasks')
        return sha_file(saved)
    started = time.monotonic()
    output = worker_command(args, job['targetHost'], 'ftp-directory', child['date'], len(tasks),
                            document={'deliveryId': child['id'], 'files': files}, timeout=300)
    require(json.loads(output) == expected, 'Target directory receipt differs from accepted tasks')
    durable_json(saved, expected)
    emit('FTP_DIRECTORY_VERIFIED', jobId=job['jobId'], target=job['targetHost'], deliveryId=child['id'],
         packages=len(files), sizeBytes=sum(row['sizeBytes'] for row in files),
         wallSeconds=round(time.monotonic() - started, 3))
    return sha_file(saved)


def reclaim_evidence(journal, verified):
    """Send the exact durable auxiliary proof referenced by this wave to the existing reclaimer."""
    filename, digest, field = supplemental_receipt(verified)
    path = journal / filename
    require(sha_file(path) == digest, 'Delivery receipt changed before reclaim')
    return {'verified': verified, 'independentLog': (journal / 'independent.log').read_text(), field: read_private(path)}


def receipts(args, job, parent, child, journal):
    """Persist the five external checks and exact publication evidence before reclaiming work copies."""
    record = journal / 'verified.json'
    recorded = read_private(record) if record.exists() else None
    tasks = list(package_terminals(job, parent, child))
    if child['date'] != parent['date']:
        emit('ROLLED_OVER_WAVE', jobId=job['jobId'], originalParentDay=parent['date'], actualChildDay=child['date'])
    independent_sha = strict_readback(args, job, child, tasks, journal)
    if recorded is not None:
        filename, digest, _ = supplemental_receipt(recorded)
        require(sha_file(journal / filename) == digest, 'Durable directory or SFTP proof changed')
    else:
        filename = SFTP_RECEIPT[0] if job['phase'] == 'representative' or (journal / SFTP_RECEIPT[0]).is_file() else DIRECTORY_RECEIPT[0]
    if filename == SFTP_RECEIPT[0]:
        evidence = {SFTP_RECEIPT[1]: business_sftp(args, job, child, tasks, journal)}
    else:
        evidence = {DIRECTORY_RECEIPT[1]: local_directory_evidence(args, job, child, tasks, journal)}
    verified = {'jobId': job['jobId'], 'deliveryId': child['id'], 'originalManifestSha256': job['manifestSha256'],
                'activeManifestSha256': job['activeManifestSha256'], 'actualDeliveryDate': child['date'], 'tasks': tasks,
                'independentLogSha256': independent_sha, **evidence,
                'heldSources': job['heldSources'], 'coveredSources': job['coveredSources'],
                'heldOriginalTaskIds': job['heldOriginalTaskIds']}
    if recorded is not None:
        require(recorded == verified, 'Durable verified receipt later changed')
    else:
        durable_json(record, verified)
    return verified


def reclaim_verified_copies(args, job, journal, verified):
    """Reclaim only local Docker ftpreadback copies after both independent proof files are durable."""
    path = journal / 'reclaimed.json'
    if path.exists():
        row = read_private(path)
        require(row['deliveryId'] == verified['deliveryId'] and row['verifiedSha256'] == sha_file(journal/'verified.json'),
                'Existing local reclaim receipt does not bind to the terminal wave')
        return
    if job['phase'] == 'representative':
        # The first-wave operator owns cleanup. Adopting an already delivered wave is read-only.
        return
    input_receipt = reclaim_evidence(journal, verified)
    output = worker_command(args, job['targetHost'], 'reclaim', verified['deliveryId'], len(verified['tasks']),
                            document=input_receipt, timeout=300)
    summary = json.loads(output)
    require(summary['deliveryId'] == verified['deliveryId'] and summary['intent'] == 'FTP_VERIFY_COPIES_ONLY'
            and summary['verifiedPackages'] == len(verified['tasks']), 'Local reclaim receipt is incomplete')
    durable_json(path, {**summary, 'verifiedSha256': sha_file(journal/'verified.json')})


def admitted_scope(args, job, journal, ledger, oss, verified_shas):
    """Adopt only the reviewed four prior waves and trace skipped or covered history separately."""
    report = prepare_job(args, job, journal, ledger, oss, verified_shas)
    if report['packageCount'] == 0:
        durable_json(journal / 'complete.json', {
            'jobId': report['jobId'], 'state': 'held' if report['heldSources'] else 'sourceCovered',
            'coveredSources': report['coveredSources'], 'heldSources': report['heldSources'],
            'heldOriginalTaskIds': report['heldOriginalTaskIds'], 'verifiedSources': [],
            'deliveredPackages': 0,
        })
        return None
    return report


def complete_wave(args, stop, reviewed, day, cutoff, ledger, download, upload, verified_shas, *, original=None):
    """Use scoped facts to resume from any durable checkpoint without duplicate production submission."""
    journal = args.state / 'jobs' / reviewed['jobId']
    journal.mkdir(parents=True, exist_ok=True, mode=0o700)
    completed = journal / 'complete.json'
    if completed.exists():
        result = read_private(completed)
        require(result['jobId'] == reviewed['jobId'], 'Completed receipt belongs to another wave')
        if result['deliveredPackages']:
            require(result['verifiedReceiptSha256'] == sha_file(journal / 'verified.json'),
                    'Completed wave proof drift')
            require(read_private(journal / 'verified.json')['deliveryId'] == result['deliveryId'],
                    'Completed wave delivery identity drift')
        return result
    if not (journal / 'source-admission.json').exists():
        if reviewed['phase'] == 'representative':
            _, originals = manifest_for(args.plan, reviewed)
            require(all(ledger.get(item['sha256']) is not None for item in originals),
                    'Representative request IDs are not yet in the durable ledger')
        else:
            maintain_ftp_dates(args, stop, reviewed, day)
            capacity_gate(args, reviewed, day, cutoff, stop)
            if shutil.disk_usage(args.state).free < MIN_FREE_BYTES:
                raise Hold('Center scratch is below the 30 GiB reserve')
            if original is not None:
                record_target_assignment(args, stop, day, journal, original, reviewed)
    job = admitted_scope(args, reviewed, journal, ledger, download, verified_shas)
    if job is None:
        return read_private(completed)
    with PREPARATION_LOCK:
        parent = ensure_parent(args, stop, job, journal, day, cutoff, upload)
    child = ensure_child(args, stop, job, journal, parent, day, cutoff)
    receipt = receipts(args, job, parent, child, journal)
    reclaim_verified_copies(args, job, journal, receipt)
    source_set = [source for row in receipt['tasks'] for source in row['sourceShas']]
    require(len(source_set) == len(set(source_set)) == job['sourceCount'], 'Receipt source set does not equal distinct admitted raw hashes')
    result = {'jobId': job['jobId'], 'state': 'partlyHeld' if job['heldSources'] else 'verified',
              'verifiedSources': source_set, 'deliveredPackages': job['packageCount'], 'deliveryId': child['id'],
              'targetHost': job['targetHost'],
              'verifiedOriginalBytes': job['sourceBytes'],
              'verifiedOutputBytes': sum(row['sizeBytes'] for row in receipt['tasks']),
              'verifiedReceiptSha256': sha_file(journal / 'verified.json'),
              'heldSources': job['heldSources'], 'coveredSources': job['coveredSources'],
              'heldOriginalTaskIds': job['heldOriginalTaskIds']}
    durable_json(completed, result)
    if job['phase'] != 'representative' and not draining(args, stop):
        reclaim_verified_preparer(args, journal, stop)
    return result


def authoritative_nov30():
    """Recheck the preceding release's accepted production terminal state after the group gate."""
    facts = pg("""SELECT jsonb_build_object('packages',count(t.task_id),'failures',
      count(*) FILTER (WHERE t.execution_status IS DISTINCT FROM 'SUCCEEDED' OR child.status IS DISTINCT FROM 'DELIVERED'))
      FROM delivery_submit child JOIN delivery_task t USING(delivery_id)
      WHERE child.batch_delivery_id BETWEEN 1258 AND 1282 AND child.pipeline_version_id=760""")
    require(facts == {'packages': 814, 'failures': 0}, 'Previous campaign production state lost its verified release scope')


def load_completed(args, plan, protected):
    """Recover completed and covered waves from private receipts, binding delivered sources to known job evidence."""
    complete = {}
    verified = {row['sha256'] for row in protected}
    completed_ids = []
    for job in plan['jobs']:
        folder = args.state / 'jobs' / job['jobId']
        path = folder / 'complete.json'
        if not path.exists():
            continue
        row = read_private(path)
        require(row['jobId'] == job['jobId'], 'Historical job checkpoint mismatch')
        if row['deliveredPackages']:
            proof = folder / 'verified.json'
            require(sha_file(proof) == row['verifiedReceiptSha256'], 'Finished wave receipt bytes changed')
            terminal = read_private(proof)
            name, digest, _ = supplemental_receipt(terminal)
            effective = routed_job(args.state, job)
            sources = {item for task in terminal['tasks'] for item in task['sourceShas']}
            require(sources == set(row['verifiedSources']) and terminal['deliveryId'] == row['deliveryId']
                    and {task['targetHost'] for task in terminal['tasks']} == {effective['targetHost']}
                    and sha_file(folder / 'independent.log') == terminal['independentLogSha256']
                    and sha_file(folder / name) == digest,
                    'Finished wave proof changed or has a source mismatch')
            require(not sources & verified, 'Earlier completed waves overlap by original SHA')
            verified.update(sources)
            completed_ids.append((row['deliveryId'], row['deliveredPackages'], job['jobId']))
        complete[job['jobId']] = row
    check_completed_truth(completed_ids)
    return complete, verified


def check_completed_truth(deliveries):
    """Verify all recovered completion receipts against PostgreSQL in one bounded read-only query."""
    if not deliveries:
        return
    values = []
    for child, count, job_id in deliveries:
        require(type(child) is int and child > 0 and type(count) is int and 0 < count <= 64
                and JOB_NAME.fullmatch(job_id), 'Invalid completed wave summary')
        values.append(f"({child},{count},'{job_id}')")
    fact = pg(f"""WITH supplied(delivery_id, task_count, job_name) AS (VALUES {','.join(values)})
      SELECT to_jsonb(count(*)) FROM supplied v
      JOIN delivery_submit s ON s.delivery_id=v.delivery_id AND s.pipeline_version_id=760
          AND s.submission_type='BATCH_SUBMIT' AND s.status='DELIVERED'
      JOIN delivery_submit p ON p.delivery_id=s.batch_delivery_id AND p.delivery_batch=v.job_name
          AND p.pipeline_version_id=763 AND p.submission_type='BATCH_CREATE'
      WHERE (SELECT count(*) FROM delivery_task t WHERE t.delivery_id=s.delivery_id
            AND t.execution_status='SUCCEEDED')=v.task_count""")
    require(fact == len(deliveries), 'Earlier verified waves no longer match authoritative terminal facts')


def current_wave_jobs(plan, done, requested):
    """Resolve explicit Day 1 jobs, allowing retries to reconcile the same finished targets."""
    eligible = [job for job in plan['jobs'] if job['phase'] == 'bulk' and job['plannedDay'] == 1]
    indexed = {job['jobId']: job for job in eligible}
    require(len(requested) == len(set(requested)) and all(job in indexed for job in requested),
            'A manual wave must use distinct reviewed Day 1 jobs')
    selected = [indexed[job] for job in requested]
    require(len(selected) == len({job['targetHost'] for job in selected}),
            'A manual wave allows one job per delivery host')
    for job in selected:
        if job['jobId'] in done:
            continue
        following = next((candidate for candidate in eligible
                          if candidate['targetHost'] == job['targetHost'] and candidate['jobId'] not in done), None)
        require(job == following, 'A manual wave must consume the next pending job for each host')
    return selected


def early_delivery_scope(state, plan):
    """Read a business-date authorization bound to the exact frozen plan and named targets."""
    path = state / 'advance-delivery.json'
    if not path.exists():
        return None, frozenset()
    approval = read_private(path)
    day = date.fromisoformat(approval['businessDate'])
    hosts = approval['targetHosts']
    # 提前只改变单个业务日的接单时机。各组仍按原清单顺序消费，沿用真实磁盘和当日包数校验。
    require(approval['schemaVersion'] == 1 and approval['planId'] == plan['planId']
            and day.isoformat() == approval['businessDate'] and isinstance(hosts, list)
            and 0 < len(hosts) <= len(GROUPS) and all(isinstance(host, str) and host in GROUPS for host in hosts)
            and len(set(hosts)) == len(hosts), 'Early delivery scope differs from the approved plan')
    return day, frozenset(hosts)


def job_started(state, job_id):
    """An admitted wave or a durable write intent reserves its target across process restarts."""
    folder = state / 'jobs' / job_id
    return any(os.path.lexists(folder / name) for name in ('target-assignment.json', 'source-admission.json',
               'create-intent.json', 'redistribute-intent.json', 'submit-intent.json'))


def select_wave(jobs, target, excluded, pinned, automatic):
    """Resume existing work first, then choose the oldest untouched slot that an idle target may consume."""
    available = [job for job in jobs if job['jobId'] not in excluded]
    for job in available:
        if job['jobId'] in pinned and pinned[job['jobId']]['targetHost'] == target:
            return job
    eligible = (job for job in available if job['jobId'] not in pinned and (automatic or job['targetHost'] == target))
    return min(eligible, key=lambda job: (job['plannedDay'], job['targetHost'] != target), default=None)


def record_target_assignment(args, stop, day, folder, original, target):
    """Pin a changed owner before any admissions or API writes, using the same approved manifest and job key."""
    write_gate(args, stop)
    require(original['phase'] == 'bulk' and original['jobId'] == target['jobId']
            and original['manifestSha256'] == target['manifestSha256'] and original['targetHost'] != target['targetHost']
            and target['targetHost'] in GROUPS and GROUPS[target['targetHost']] == target['targetWorkerGroup']
            and not job_started(args.state, original['jobId']) and parent_by_name(original['jobId']) is None,
            'Only an untouched reviewed wave can change target')
    durable_json(folder / 'target-assignment.json', {'schemaVersion': 1, 'jobId': original['jobId'],
                 'manifestSha256': original['manifestSha256'], 'originalTargetHost': original['targetHost'],
                 'targetHost': target['targetHost'], 'businessDate': day.isoformat()})
    emit('WAVE_TARGET_REASSIGNED', jobId=original['jobId'], originalTarget=original['targetHost'],
         target=target['targetHost'], deliveryDate=day.isoformat(), packages=target['packageCount'])


def run_jobs(args, plan, protected, ledger, download, cutoff):
    """Advance groups independently; stop all new writes on any unexpected or unverified outcome."""
    first = approval_gate(args, plan)
    authoritative_nov30()
    require(all(ledger.get(item['sha256']) is not None for item in protected), 'Protected request ledger remains incomplete')
    done, verified = load_completed(args, plan, protected)
    if (args.state / 'DRAIN').exists():
        emit('DRAINED', checkedWaves=len(done))
        return
    require(not (args.state / 'requires-attention.json').exists(), 'Operator attention marker blocks campaign resume')
    upload = Oss(credentials(760, 'oss.upload'))
    early_day, early_hosts = early_delivery_scope(args.state, plan)
    automatic = getattr(args, 'automatic_planning', False)
    require(not (automatic and args.one_current_wave), 'Single wave and automatic dispatch are mutually exclusive')
    stop = threading.Event()
    result_lock = threading.Lock()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())

    def adopt(job):
        if job['jobId'] in done:
            return None
        parent = parent_by_name(job['jobId'])
        if parent is None or child_by_parent(parent['id']) is None:
            raise Hold('Awaiting authoritative representative BATCH_CREATE and BATCH_SUBMIT')
        child = child_by_parent(parent['id'])
        require(parent['date'] == child['date'] == first.isoformat(),
                'Representative parent/child date differs from the approved first business day')
        return advance(job, first)

    def advance(job, actual_day, original=None):
        started = time.monotonic()
        with result_lock:
            snapshot = frozenset(verified)
        routing = {'original': original} if original is not None else {}
        state = complete_wave(args, stop, job, actual_day, cutoff, ledger, download, upload, snapshot, **routing)
        with result_lock:
            require(not (set(state['verifiedSources']) & verified), 'New receipt repeats already delivered raw sources')
            verified.update(state['verifiedSources'])
            done[job['jobId']] = state
        emit('WAVE_CHECKPOINTED', jobId=job['jobId'], target=job['targetHost'], state=state['state'],
             packages=state['deliveredPackages'], held=len(state['heldSources']),
             originalBytes=state.get('verifiedOriginalBytes', 0), outputBytes=state.get('verifiedOutputBytes', 0),
             wallSeconds=round(time.monotonic() - started, 3))
        return state

    def guarded(callback, items):
        error = []
        with concurrent.futures.ThreadPoolExecutor(max_workers=max(1, len(items))) as pool:
            futures = [pool.submit(callback, item) for item in items]
            for future in concurrent.futures.as_completed(futures):
                try:
                    future.result()
                except Hold as exc:
                    error.append(exc)
                except Exception as exc:
                    stop.set()
                    error.append(exc)
                    marker = args.state / 'requires-attention.json'
                    if not marker.exists():
                        durable_json(marker, {'errorType': type(exc).__name__, 'time': now().isoformat()})
        failure = next((e for e in error if not isinstance(e, Hold)), None)
        if failure is not None:
            raise failure
        if error:
            raise error[0]

    reps = [job for job in plan['jobs'] if job['phase'] == 'representative']
    guarded(adopt, reps)
    require(all(done[job['jobId']]['deliveredPackages'] == 2 for job in reps),
            'Eight real representative proofs must all pass before bulk')
    emit('REPRESENTATIVE_FOUR_WORKERS_VERIFIED', packages=8, checkedWaves=4)

    if args.one_current_wave:
        # A single authorization may advance Day 1 jobs on today's real business date before scheduled bulk starts.
        day = business_day(now(), cutoff)
        selected = [routed_job(args.state, job) for job in current_wave_jobs(plan, done, args.one_current_wave)]
        require(len(selected) == len({job['targetHost'] for job in selected}), 'Single-wave dispatch overlaps one target')
        pending = [job for job in selected if job['jobId'] not in done]
        if pending:
            minimum_cutoff(day, cutoff)
            guarded(lambda job: advance(job, day), pending)
        require(all(job['jobId'] in done for job in selected), 'Manual wave lacks completed checkpoints')
        emit('ONE_CURRENT_WAVE_COMPLETE', deliveryDate=day.isoformat(), jobs=[job['jobId'] for job in selected],
             packages=sum(done[job['jobId']]['deliveredPackages'] for job in selected),
             heldSources=sum(len(done[job['jobId']]['heldSources']) for job in selected))
        return

    bulk = tuple(job for job in plan['jobs'] if job['phase'] == 'bulk')
    claimed = set()
    pinned = {job['jobId']: routed_job(args.state, job) for job in bulk if job_started(args.state, job['jobId'])}

    def process_host(host):
        # 同一波只有一条推进线路。资源不足时释放未受理选择，其他可用机器仍可领取它。
        while not draining(args, stop):
            with result_lock:
                reviewed = select_wave(bulk, host, set(done) | claimed, pinned, automatic)
                if reviewed is not None:
                    name = reviewed['jobId']
                    job = pinned.get(name, reviewed)
                    reassign = job['targetHost'] != host
                    if reassign:
                        job = {**reviewed, 'targetHost': host, 'targetWorkerGroup': GROUPS[host]}
                    claimed.add(name)
                evaluating_other_target = automatic and bool(claimed - pinned.keys())
            if reviewed is None:
                if not evaluating_other_target or not wait_for_host_retry(args, stop, HOST_RETRY_SECONDS):
                    return
                continue
            delay = None
            try:
                write_gate(args, stop)
                day = business_day(now(), cutoff)
                earliest = first + timedelta(days=reviewed['plannedDay'] - 1)
                if earliest > day:
                    intent = args.state / 'jobs' / name / 'create-intent.json'
                    # 日切后先恢复已受理子单和父单。自动领取仍由实际当日配额、磁盘与截止时间控制。
                    authorized = (automatic and day >= first) or (day == early_day and host in early_hosts)
                    if not authorized and not (intent.is_file() and parent_by_name(name) is not None):
                        opens = datetime.combine(earliest, cutoff, TZ)
                        raise Hold('Future work is scheduled for its reviewed business day', retry_at=opens)
                    emit('ADVANCE_WAVE_FOR_BUSINESS_DATE', target=host, jobId=name,
                         deliveryDate=day.isoformat(), originalEarliestDate=earliest.isoformat())
                advance(job, day, reviewed if reassign else None)
            except Hold as exc:
                if draining(args, stop):
                    return
                delay = HOST_RETRY_SECONDS
                if exc.retry_at is not None:
                    delay = max(delay, (exc.retry_at - now()).total_seconds())
                emit('HOST_SAFE_HOLD', target=host, jobId=name, reason=str(exc), retrySeconds=round(delay, 3))
            finally:
                with result_lock:
                    if job_started(args.state, name):
                        pinned[name] = routed_job(args.state, reviewed)
                    claimed.discard(name)
            if delay is not None and not wait_for_host_retry(args, stop, delay):
                return

    earlier = tuple(args.state / 'jobs' / name for name, wave in sorted(done.items()) if wave['deliveredPackages'])

    def process_delivery_or_cleanup(host):
        # 启动时已验收的旧副本逐单补清，同时四个执行组继续按原计划受理。只扫描启动快照。
        if host is not None:
            return process_host(host)
        for folder in earlier:
            if draining(args, stop):
                return
            # 旧副本逐包校验会占用准备盘。只在准备锁内回收一单，然后让接单线程有一轮复查机会。
            with PREPARATION_LOCK:
                result = reclaim_verified_preparer(args, folder, stop)
            if result is not None and not wait_for_host_retry(args, stop, HOST_RETRY_SECONDS):
                return

    guarded(process_delivery_or_cleanup, (*GROUPS, None))
    if stop.is_set() or (args.state / 'DRAIN').exists():
        emit('DRAINED', checkedWaves=len(done))
        return
    require(len(done) == len(plan['jobs']), 'Some jobs did not reach a durable state')
    emit('CAMPAIGN_COMPLETE' if all(not state['heldSources'] for state in done.values()) else 'CAMPAIGN_HAS_HELD_SOURCES',
         inspectedWaves=len(done), deliveredPackages=sum(state['deliveredPackages'] for state in done.values()),
         heldSources=sum(len(state['heldSources']) for state in done.values()))


if __name__ == '__main__':
    raise SystemExit(entry())
