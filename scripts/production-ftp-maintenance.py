#!/usr/bin/env python3
"""Use the actual FTP account lock to retire older dates before a production wave."""

import argparse
from datetime import datetime
import fcntl
import hashlib
import json
import os
from pathlib import Path
import stat
import subprocess
import sys
import tempfile
from urllib.parse import urlparse

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / 'nodes/python'))
from ftp_policy import BEIJING, archive_package, date_name, download_window_retry_seconds, ftp_planning_policy
from ftp_retention import account_lock_path


TARGETS = {
    'jun': ('group2', 'june', 'deploy_archive_data'),
    'jun-1': ('group3', 'june-1', 'archive_jun1_worker_archive_data'),
    'jun-2': ('group1', 'june-2', 'archive_delivery_production_archive_data'),
}
POLICY = ftp_planning_policy('alibaba')
OPEN_DIRECTORY = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW


def account_state(entity, group):
    """只读核对同组实体、锁身份和未完成任务，连接凭据留在受控环境中。"""
    env = os.environ.copy()
    env.update(PGCONNECT_TIMEOUT='8', PGOPTIONS='-c default_transaction_read_only=on '
               '-c search_path=archive_delivery -c statement_timeout=15000')
    if group == 'group1':
        cmd = ['docker', 'exec', '-e', 'PGOPTIONS', 'archive_delivery_production-postgres-1']
    else:
        endpoint = urlparse(env['ARCHIVE_DB_URL'].removeprefix('jdbc:'))
        env.update(PGHOST=endpoint.hostname, PGPORT=str(endpoint.port or 5432), PGPASSWORD=env['ARCHIVE_DB_PASSWORD'])
        cmd = ['docker', 'run', '--rm', '--network', 'host']
        for key in ('PGHOST', 'PGPORT', 'PGPASSWORD', 'PGCONNECT_TIMEOUT', 'PGOPTIONS'):
            cmd.extend(('-e', key))
        cmd.append('postgres:16-alpine')
    sql = f"""SELECT json_build_object('host',e.endpoint_locator->>'host',
           'port',coalesce((e.endpoint_locator->>'port')::int,21),'username',e.account_name,
           'rootPath',coalesce(e.endpoint_locator->>'rootPath','/'),'active',
           (SELECT count(*) FROM delivery_task t WHERE t.delivery_entity_id=e.delivery_entity_id
            AND t.execution_status NOT IN ('SUCCEEDED','EXPIRED','CANCELLED')))
         FROM delivery_entity e WHERE e.vendor_code='alibaba' AND e.entity_code='{entity}'
            AND e.worker_group='{group}' AND e.enabled"""
    cmd.extend(['psql', '-X', '-v', 'ON_ERROR_STOP=1', '-Atq', '-U', env['ARCHIVE_DB_USER'],
                '-d', 'archive_delivery', '-c', sql])
    result = subprocess.run(cmd, env=env, text=True, capture_output=True, timeout=35)
    if result.returncode or not result.stdout.strip():
        raise RuntimeError('Could not confirm the FTP account in production PostgreSQL')
    return json.loads(result.stdout)


def candidate_dates(root, day):
    """按当前交付日及北京时间动态重算，仅接受 FTP 账户根目录下的真实日期目录。"""
    with os.scandir(root) as entries:
        dates = [entry.name for entry in entries if entry.is_dir(follow_symlinks=False)]
    return POLICY.maintenance_plan(day, dates, datetime.now(BEIJING).timestamp())


def signature(value):
    return value.st_dev, value.st_ino, value.st_size, value.st_mtime_ns


def snapshot(root, dates):
    """只接受旧日期中的正规交付包和同包暂存，固定删除对象的文件身份。"""
    result = {}
    for date in dates:
        descriptor = os.open(date, OPEN_DIRECTORY, dir_fd=root)
        try:
            rows = {}
            with os.scandir(descriptor) as entries:
                for entry in entries:
                    data = entry.stat(follow_symlinks=False)
                    if not stat.S_ISREG(data.st_mode) or not archive_package(entry.name):
                        raise RuntimeError(f'Unsupported entry in historical FTP date {date}')
                    rows[entry.name] = signature(data)
            result[date] = rows
        finally:
            os.close(descriptor)
    return result


def require_cleanup_window():
    if download_window_retry_seconds():
        raise RuntimeError('FTP download protection started during historical maintenance')


def remove(root, targets, evidence):
    """每次变更前复查保护窗口和目标文件，保留已删除条目的审计事实。"""
    with (evidence / 'removed.jsonl').open('x') as audit:
        for date, files in targets.items():
            descriptor = os.open(date, OPEN_DIRECTORY, dir_fd=root)
            try:
                for name, identity in sorted(files.items()):
                    require_cleanup_window()
                    if signature(os.stat(name, dir_fd=descriptor, follow_symlinks=False)) != identity:
                        raise RuntimeError('An old FTP file changed after the maintenance inventory')
                    os.unlink(name, dir_fd=descriptor)
                    audit.write(json.dumps({'date': date, 'name': name, 'bytes': identity[2]}) + '\n')
                    audit.flush()
                require_cleanup_window()
                os.rmdir(date, dir_fd=root)
            finally:
                os.close(descriptor)
        os.fsync(audit.fileno())
    os.fsync(root)


def maintain(entity, day, evidence):
    """在本地卷执行厂家日期策略，旧目录没有候选时不接触任务或 FTP 锁。"""
    if not date_name(day):
        raise ValueError('Invalid delivery date')
    group, directory, volume = TARGETS[entity]
    root_path = Path('/srv/maas-sftp/maasData/archive') / directory
    if root_path.resolve() != root_path:
        raise RuntimeError('FTP root contains a symlink')
    root = os.open(root_path, OPEN_DIRECTORY)
    try:
        plan = candidate_dates(root, day)
        if not plan['candidateDates']:
            return {'entity': entity, 'status': 'PROTECTED' if plan['downloadProtected'] else 'NO_CANDIDATES'}
        identity = account_state(entity, group)
        if identity['active']:
            return {'entity': entity, 'status': 'DEFERRED', 'activeTasks': identity['active']}
        if identity['rootPath'] != '/' or not identity['host'] or not identity['username']:
            raise RuntimeError('FTP endpoint no longer matches the deployed account root')
        mount = subprocess.check_output(['docker', 'volume', 'inspect', '--format', '{{.Mountpoint}}', volume],
                                        text=True, timeout=15).strip()
        work = Path(mount)
        if work != Path('/var/lib/docker/volumes') / volume / '_data' or work.resolve() != work:
            raise RuntimeError('Unexpected execution volume')
        path = account_lock_path({**identity, 'retentionRoot': work / 'ftp-verify/.retention'})
        if not path.is_file() or path.resolve() != path:
            raise RuntimeError('The live FTP account lock is unavailable')
        with path.open('r') as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                return {'entity': entity, 'status': 'DEFERRED', 'reason': 'FTP account is busy'}
            actual = account_state(entity, group)
            if actual != identity:
                return {'entity': entity, 'status': 'DEFERRED', 'reason': 'FTP account state changed'}
            dates = candidate_dates(root, day)['candidateDates']
            if not dates:
                return {'entity': entity, 'status': 'NO_CANDIDATES'}
            targets = snapshot(root, dates)
            ledger = evidence / entity
            ledger.mkdir(parents=True, exist_ok=True)
            operation = Path(tempfile.mkdtemp(prefix=f'{day}-', dir=ledger))
            (operation / 'inventory.json').write_text(json.dumps(targets, indent=2) + '\n')
            remove(root, targets, operation)
            result = {'entity': entity, 'status': 'COMPLETE', 'deliveryDate': day, 'dates': dates,
                      'files': sum(len(files) for files in targets.values()),
                      'bytes': sum(identity[2] for files in targets.values() for identity in files.values()),
                      'auditSha256': hashlib.sha256((operation / 'removed.jsonl').read_bytes()).hexdigest(),
                      'evidence': str(operation), 'at': datetime.now(BEIJING).isoformat()}
            (operation / 'result.json').write_text(json.dumps(result, indent=2) + '\n')
            return result
    finally:
        os.close(root)


def completed_reports(entity, evidence):
    """归档已完成的删除清单，终验据此确认已验收且按授权清掉的历史 FTP 路径。"""
    reports = []
    for path in sorted((evidence / entity).glob('*/result.json')):
        if path.resolve() != path.absolute():
            raise RuntimeError('Unexpected symlink in FTP maintenance receipts')
        result = json.loads(path.read_text())
        audit = path.with_name('removed.jsonl')
        if audit.resolve() != audit.absolute():
            raise RuntimeError('Unexpected symlink in FTP maintenance audit')
        raw = audit.read_bytes()
        entries = [json.loads(line) for line in raw.splitlines()]
        if (result['entity'] != entity or result['status'] != 'COMPLETE'
                or hashlib.sha256(raw).hexdigest() != result['auditSha256']
                or len(entries) != result['files'] or sum(item['bytes'] for item in entries) != result['bytes']):
            raise RuntimeError('FTP maintenance audit differs from its completed receipt')
        reports.append({'result': result, 'removed': entries})
    return reports


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('entity', choices=TARGETS)
    parser.add_argument('day')
    parser.add_argument('evidence', type=Path)
    parser.add_argument('--reports', action='store_true')
    args = parser.parse_args()
    print(json.dumps(completed_reports(args.entity, args.evidence) if args.reports else
                     maintain(args.entity, args.day, args.evidence)))
