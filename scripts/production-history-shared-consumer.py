#!/usr/bin/env python3
"""Consume one sealed historical batch independently by its four FTP execution groups."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import date, datetime, time as clock, timedelta
import fcntl
import importlib.util
import math
import os
from pathlib import Path
import re
import signal
import stat
import threading
import time

from production_history_plan import BUCKET, DAILY_LIMIT, GROUPS, HEX_SHA, LIMIT, PLANNED_LIMIT, exact_source, json_lines, require, sha_file

SPEC = importlib.util.spec_from_file_location('shared_history_operations', Path(__file__).with_name('production-history-recovery.py'))
ops = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(ops)

NAME = re.compile(r'history-recovery-([a-f0-9]{12})-june-0000')
PACKAGE = re.compile(r'batch_[0-9]{7}\.tar\.gz')
MIN_WORKERS = {'june': 8, 'june-1': 4, 'june-2': 8, 'june-3': 3}
WORKER_IMAGE = 'archive-delivery-worker:20261201-sha-shared-parent'
MAX_WAVE = 64  # Bound to the installed Worker independent verifier and exact local reclaimer.
CUTOFF = clock(2)
RESERVE = 30 * 1024**3
FAILURES = {'FAILED', 'BLOCKED', 'CANCELLED', 'COMPLETED_WITH_CANCELLATIONS'}


def private_directory(path):
    """The dispatcher only writes receipts or locks inside its owner-only release directory."""
    path.mkdir(mode=0o700, exist_ok=True)
    info = path.lstat()
    require(stat.S_ISDIR(info.st_mode) and info.st_uid == os.geteuid()
            and not info.st_mode & 0o077 and path.resolve() == path, 'Dispatcher directory must be private')
    return path


@contextmanager
def legacy_fence(state):
    """Retain the legacy coordinator's own lock for the entire shared-batch writing lifetime."""
    require(state.is_absolute() and state.resolve() == state and state.is_dir(), 'Legacy state has unsafe placement')
    ops.private_bytes(state / 'DRAIN')
    descriptor = os.open(state / 'run.lock', os.O_RDONLY | os.O_NOFOLLOW)
    try:
        info = os.fstat(descriptor)
        require(stat.S_ISREG(info.st_mode) and info.st_uid == os.geteuid()
                and not info.st_mode & 0o077, 'Legacy run lock must be private')
        fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield
    finally:
        os.close(descriptor)


def load_release(path, packages_path):
    """Validate the authorized parent coordinates and complete canonical mapping using metadata only."""
    release = ops.read_private(path)
    for key in ('parentId', 'parentPipelineVersion', 'deliveryPipelineVersion'):
        require(type(release[key]) is int and 0 < release[key] < 2**63, 'Invalid release identifier')
    name = NAME.fullmatch(release['parentBatch'])
    require(name and release['parentURI'] == f"oss://{BUCKET}/internal/.archive-control/history-recovery-{name[1]}/{release['parentBatch']}.archive-sources.json",
            'Shared parent must match the installed Worker acceptance scope')
    info = packages_path.lstat()
    require(stat.S_ISREG(info.st_mode) and info.st_uid == os.geteuid() and not info.st_mode & 0o077
            and release['packagesSha256'] == sha_file(packages_path), 'Frozen package mapping differs')
    packages, sources = {}, set()
    for package in json_lines(packages_path):
        key, entity = package['canonical'], package['plannedEntity']
        require(PACKAGE.fullmatch(key) and key not in packages and GROUPS.get(entity) == package['plannedGroup']
                and entity in GROUPS, 'Duplicate canonical package or unsupported owner')
        rows = package['sources']
        require(rows and sum(row['sizeBytes'] for row in rows) <= (LIMIT if len(rows) == 1 else PLANNED_LIMIT),
                'Frozen package exceeds the approved raw-byte limit')
        for raw in rows:
            exact_source(raw['ossUri'], raw['sizeBytes'], raw['etag'], raw['sha256'])
            require(raw['sha256'] not in sources, 'A source SHA occurs more than once in the shared parent')
            sources.add(raw['sha256'])
        require(all(type(ref['originalTaskId']) is int and ref['originalTaskId'] > 0
                    for ref in package['originalPackageRefs']), 'Frozen original-task linkage is invalid')
        packages[key] = package
    require(packages and {row['plannedEntity'] for row in packages.values()} == set(GROUPS),
            'Shared parent must contain all four execution groups')
    return release, packages


def check_release(release):
    """Recheck ordinary API, published child version, exact parent identity and the four live entity bindings."""
    ops.health()
    parent = ops.parent_by_name(release['parentBatch'])
    require(parent and parent['ready'] and (parent['id'], parent['version'], parent['ossUri']) == (
        release['parentId'], release['parentPipelineVersion'], release['parentURI']),
        'The exact shared batch is not sealed in production')
    latest = ops.pg("""SELECT jsonb_build_object('version',v.pipeline_version_id,
      'zone',v.definition->'config'->>'businessTimezone','cutoff',v.definition->'config'->>'deliveryCutoffTime',
      'unsafeDateCleanup',EXISTS(SELECT 1 FROM jsonb_array_elements(v.definition->'nodes') n
        WHERE n->'config'->>'cleanupOtherDeliveryDates'='true'),
      'entities',(SELECT jsonb_object_agg(entity_code,worker_group) FROM delivery_entity
        WHERE vendor_code='alibaba' AND enabled),
      'migration',(SELECT max(version::int) FROM flyway_schema_history WHERE success AND version ~ '^[0-9]+$'))
      FROM pipeline_version v JOIN pipeline p USING(pipeline_id)
      WHERE p.pipeline_code='archive-delivery' AND v.status='PUBLISHED' ORDER BY v.version_no DESC LIMIT 1""")
    require(latest and latest['version'] == release['deliveryPipelineVersion']
            and latest['entities'] == GROUPS and latest['zone'] == 'Asia/Shanghai'
            and clock.fromisoformat(latest['cutoff']) == CUTOFF and latest['migration'] >= 34
            and not latest['unsafeDateCleanup'], 'Published delivery configuration changed')
    return parent


def wave_capacity(sample, pending, edge, recent, *, pilot=False):
    """Compute the real local disk, daily allowance and independently verified throughput bounds."""
    work = max(0, sample['workFreeBytes'] - RESERVE)
    ftp = max(0, sample['ftpFreeBytes'] - RESERVE)
    disk = min(work, ftp) // (5 * LIMIT) if sample['sharedVolume'] else min(work // (3 * LIMIT), ftp // (2 * LIMIT))
    rates = sorted(row['seconds'] / row['packages'] for row in recent[-8:] if row['packages'] > 2)
    seconds_per_package = rates[math.ceil(len(rates) * .9) - 1] if rates else 20
    limits = {'available': pending, 'disk': disk, 'daily': max(0, DAILY_LIMIT - sample['ftpUsedPackages']),
              'cutoff': max(0, math.floor((edge.timestamp() - time.time() - 900) / seconds_per_package)),
              'verifier': 2 if pilot else MAX_WAVE}
    return min(limits.values()), limits


def worker_health(sample, entity):
    """Check the serving execution group and current pressure without inspecting any shared preparation host."""
    if (sample['workerImages'] != [WORKER_IMAGE] or sample['workers'] < MIN_WORKERS[entity]
            or sample['memoryAvailableBytes'] < ops.MIN_MEMORY_BYTES or sample['cpuBusyPct'] >= 97 or sample['diskBusyPct'] >= 95):
        raise ops.Hold('Actual group Worker, CPU, memory or disk pressure guard is active')


def child_rows(release, entity, after):
    """The accepted child can exist before asynchronous claim. Find it by stable group and cursor."""
    return ops.pg(f"""SELECT COALESCE(jsonb_agg(to_jsonb(q) ORDER BY q.id),'[]') FROM (
      SELECT d.delivery_id AS id,d.pipeline_version_id AS version,d.status,d.delivery_date AS date,
             d.target_strategy->'targets' AS targets,extract(epoch from d.submitted_at) AS submitted
      FROM delivery_submit d WHERE d.submission_type='BATCH_SUBMIT' AND d.batch_delivery_id={release['parentId']}
        AND d.delivery_id>{after} AND EXISTS (SELECT 1 FROM jsonb_array_elements(d.target_strategy->'targets') t
          WHERE t->>'vendorCode'='alibaba' AND t->>'entityCode'='{entity}') ORDER BY d.delivery_id LIMIT 2) q""")


def accepted_child(release, entity, intent):
    """Allow exactly one authoritative child for a previously fsynced group intent."""
    rows = child_rows(release, entity, intent['afterChildId'])
    if not rows:
        raise ops.Hold('Submission acknowledgement not yet found in PostgreSQL; original intent retained')
    require(len(rows) == 1, 'More than one child matches the same group submission intent')
    child = rows[0]
    require((child['targets'], child['date'], child['version']) ==
            (intent['payload']['targets'], intent['payload']['deliveryDate'], release['deliveryPipelineVersion']),
            'Accepted child does not match the exact original intent')
    return child


def planned_for_entity(release, entity):
    """Mirror repository canonical ordering on complete unassigned packs, with one bounded result page."""
    return ops.pg(f"""SELECT COALESCE(jsonb_agg(to_jsonb(q) ORDER BY q.name),'[]') FROM (
      SELECT b.new_file_name AS name,b.worker_group AS worker,count(*) AS sources,sum(s.size_bytes) AS bytes
      FROM delivery_batch b JOIN source_data s USING(data_id)
      WHERE b.batch_delivery_id={release['parentId']} AND b.entity_code='{entity}'
        AND b.delivery_id IS NULL AND b.status='PLANNED'
      GROUP BY b.new_file_name,b.worker_group ORDER BY b.new_file_name LIMIT {MAX_WAVE}) q""")


def start_child(args, release, packages, entity, after, recent, folder, stop, *, pilot=False):
    """Probe only the actual group, persist its exact package order, and make the initial POST once."""
    require(not child_rows(release, entity, after), 'There is an accepted child without a matching group intent')
    candidates = planned_for_entity(release, entity)
    if not candidates:
        return None
    ops.write_gate(args, stop)
    check_release(release)
    day = ops.business_day(ops.now(), CUTOFF)
    ops.minimum_cutoff(day, CUTOFF)
    job = {'jobId': release['parentBatch'], 'targetHost': entity}
    ops.maintain_ftp_dates(args, stop, job, day)
    sample = ops.worker_capacity(args, entity, day)
    worker_health(sample, entity)
    edge = datetime.combine(day + timedelta(days=1), CUTOFF, ops.TZ)
    count, limits = wave_capacity(sample, len(candidates), edge, recent, pilot=pilot)
    if not count:
        next_day = edge if limits['daily'] == 0 or limits['cutoff'] == 0 else None
        raise ops.Hold('Actual group capacity cannot safely admit another package', retry_at=next_day)
    names = [row['name'] for row in candidates[:count]]
    for row in candidates[:count]:
        item = packages.get(row['name'])
        require(item and row['worker'] == item['plannedGroup'] == GROUPS[entity] and item['plannedEntity'] == entity
                and row['sources'] == len(item['sources']) and row['bytes'] == sum(src['sizeBytes'] for src in item['sources']),
                'Next claimed package differs from the approved group mapping')
    payload = {'ossUri': release['parentURI'], 'pipelineCode': 'archive-delivery', 'deliveryDate': day.isoformat(),
               'deliveryBatch': release['parentBatch'],
               'targets': [{'vendorCode': 'alibaba', 'entityCode': entity, 'targetCount': count}]}
    intent = {'afterChildId': after, 'names': names, 'payload': payload, 'limits': limits}
    ops.write_gate(args, stop)
    ops.minimum_cutoff(day, CUTOFF)
    private_directory(folder)
    ops.durable_json(folder / 'intent.json', intent)
    try:
        response = ops.request_api('/deliveries', payload)
        require(type(response['deliveryId']) is int and response['batchDeliveryId'] == release['parentId'],
                'Delivery API returned an unexpected child')
        ops.durable_json(folder / 'accepted.json', {'deliveryId': response['deliveryId']})
    except (RuntimeError, OSError):
        # Timeout after commit is ambiguous. The fsynced intent permanently disallows another POST for these packages.
        ops.emit('SHARED_GROUP_ACK_PENDING', target=entity, targetCount=count)
    return intent


def child_progress(child_id):
    """Pause on integrity changes but let ordinary Worker retries continue with the existing child."""
    return ops.pg(f"""SELECT jsonb_build_object('state',s.status,'prepared',s.discovery_completed_at IS NOT NULL,
      'claims',COALESCE((SELECT jsonb_agg(q.name ORDER BY q.name) FROM (
        SELECT DISTINCT new_file_name AS name FROM delivery_batch WHERE delivery_id=s.delivery_id) q),'[]'),
      'errors',COALESCE((SELECT jsonb_agg(DISTINCT last_error_code) FROM delivery_task WHERE delivery_id=s.delivery_id
        AND execution_status NOT IN ('SUCCEEDED','EXPIRED','CANCELLED') AND last_error_code ~ '^[A-Z0-9_]+$'),'[]'),
      'tasks',COALESCE((SELECT jsonb_object_agg(q.state,q.count) FROM (
        SELECT execution_status AS state,count(*) FROM delivery_task WHERE delivery_id=s.delivery_id
          AND execution_status NOT IN ('EXPIRED','CANCELLED') GROUP BY execution_status) q),'{{}}'))
      FROM delivery_submit s WHERE s.delivery_id={child_id}""")


def terminal_rows(child):
    """Read effective successful task and immutable production node facts within this one child."""
    return ops.pg(f"""SELECT COALESCE(jsonb_agg(to_jsonb(q) ORDER BY q.canonical),'[]') FROM (
      SELECT t.task_id,t.entity_code,t.worker_group,t.execution_status,t.ftp_file_name,t.size_bytes,
        t.new_file_name AS canonical,t.delivery_date AS date,jsonb_object_agg(n.node_type,n.output_locator) AS nodes
      FROM delivery_task t JOIN LATERAL (
        SELECT DISTINCT ON (h.node_type) h.node_type,h.output_locator
        FROM delivery_node h WHERE h.task_id=t.task_id AND h.status='SUCCEEDED'
        ORDER BY h.node_type,h.attempt DESC,h.process_id DESC
      ) n ON true WHERE t.delivery_id={child['id']} AND t.execution_status='SUCCEEDED' GROUP BY t.task_id) q""")


def released_source_rows(child):
    """Resolve executed immutable source locators and data IDs only for the accepted child's bounded claims."""
    return ops.pg(f"""SELECT COALESCE(jsonb_agg(to_jsonb(q) ORDER BY q.name,q.seq),'[]') FROM (
      SELECT b.new_file_name AS name,b.source_seq AS seq,b.data_id,s.size_bytes AS size,s.sha256,
        b.source_locator->>'sourceUri' AS uri,b.source_locator->>'sourceVersion' AS version,
        b.entity_code AS entity,b.worker_group AS worker,b.delivery_id AS claim
      FROM delivery_batch b JOIN source_data s USING(data_id) WHERE b.delivery_id={child['id']}) q""")


def proof_tasks(release, packages, entity, intent, child):
    """Build five-check inputs by intersecting exact task facts with the originally authorized source mapping."""
    rows = terminal_rows(child)
    require([row['canonical'] for row in rows] == intent['names'], 'Terminal tasks differ from the accepted package order')
    actual = {}
    for row in released_source_rows(child):
        actual.setdefault(row['name'], []).append(row)
    require(set(actual) == set(intent['names']), 'Child source claims differ from its exact intent')
    job = {'jobId': release['parentBatch'], 'phase': 'bulk', 'targetHost': entity, 'targetWorkerGroup': GROUPS[entity],
           'sourceCount': 0, 'packageRequestCounts': [], 'actualOriginalTaskIds': []}
    tasks = []
    for index, row in enumerate(rows):
        key = row['canonical']
        source_plan, claimed = packages[key]['sources'], actual[key]
        expected = [(seq, item['ossUri'], item['etag'].upper(), item['sizeBytes'], item['sha256'], entity, GROUPS[entity])
                    for seq, item in enumerate(source_plan, 1)]
        observed = [(item['seq'], item['uri'], (item['version'] or '').strip('"').upper(), item['size'], item['sha256'],
                     item['entity'], item['worker']) for item in claimed]
        require(observed == expected, 'Executed source location, identity or order changed after initialization')
        requests = row['nodes']['python.repair']['requestCount']
        require(type(requests) is int and requests > 0, 'Missing observed positive repair request count')
        require(row['nodes']['ftp.download-verify'].get('workCopyCleaned') is True,
                'Verified task did not clean its working copies')
        job['sourceCount'] += len(claimed)
        job['packageRequestCounts'].append(requests)
        job['actualOriginalTaskIds'].append([ref['originalTaskId'] for ref in packages[key]['originalPackageRefs']])
        require(row['date'] == child['date'], 'A rollover task needs explicit cross-date directory proof for the existing child')
        tasks.append(ops.terminal_row(job, {'id': release['parentId']}, child, row, claimed, index))
    require(len({row['sha256'] for row in tasks}) == len(tasks), 'Repeated output SHA within the child')
    return job, tasks


def close_child(args, release, packages, entity, folder, intent, child):
    """Preserve trusted worker evidence and reclaim only the verified local copies for this child."""
    job, tasks = proof_tasks(release, packages, entity, intent, child)
    independent = ops.strict_readback(args, job, child, tasks, folder)
    local = ops.local_directory_evidence(args, job, child, tasks, folder)
    result = {'jobId': release['parentBatch'], 'deliveryId': child['id'], 'actualDeliveryDate': child['date'],
              'originalManifestSha256': release['packagesSha256'], 'activeManifestSha256': release['packagesSha256'],
              'tasks': tasks, 'independentLogSha256': independent, 'ftpDirectoryReceiptSha256': local}
    receipt = folder / 'verified.json'
    if receipt.exists():
        require(ops.read_private(receipt) == result, 'Shared child verification facts later changed')
    else:
        ops.durable_json(receipt, result)
    ops.reclaim_verified_copies(args, job, folder, result)
    return {'deliveryId': child['id'], 'packages': len(tasks), 'verifiedSha256': sha_file(receipt),
            'seconds': max(1, time.time() - child['submitted']),
            'sizeBytes': sum(row['sizeBytes'] for row in tasks)}


def group_status(folder, entity, state, **facts):
    """Publish one atomic per-group progress record without storing any runtime credentials."""
    record = {'target': entity, 'group': GROUPS[entity], 'state': state, 'observedAt': ops.now().isoformat(), **facts}
    ops.durable_json(folder / 'status.json', record)
    ops.emit('SHARED_GROUP_PROGRESS', **record)


def group_loop(args, release, packages, entity, stop):
    """Resume known children first. Block only this group's writes on an unresolved acknowledgement or mismatch."""
    state = private_directory(args.state / entity)
    fd = os.open(state / 'run.lock', os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, 'w') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        seq, after, recent = 1, 0, []
        while True:
            folder = state / f'{seq:06d}'
            result = folder / 'complete.json'
            if not result.exists():
                break
            row = ops.read_private(result)
            require(row['deliveryId'] > after and row['verifiedSha256'] == sha_file(folder / 'verified.json'),
                    'Completed child receipt drifted')
            after = row['deliveryId']
            recent.append(row)
            seq += 1
        planned_count = sum(item['plannedEntity'] == entity for item in packages.values())
        verified_count = sum(row['packages'] for row in recent)
        verified_bytes = sum(row['sizeBytes'] for row in recent)

        def report(stage, **facts):
            # Keep cumulative independently verified delivery visible even while a different child is executing.
            group_status(state, entity, stage, plannedPackages=planned_count, verifiedPackages=verified_count,
                         verifiedOutputBytes=verified_bytes, lastVerifiedDeliveryId=after, **facts)

        if args.one_wave and recent:
            report('PILOT_VERIFIED')
            return True
        while not ops.draining(args, stop):
            folder = state / f'{seq:06d}'
            pending = folder / 'intent.json'
            try:
                intent = (ops.read_private(pending) if pending.exists() else
                          start_child(args, release, packages, entity, after, recent, folder, stop, pilot=not recent))
                if intent is None:
                    require(verified_count == planned_count, 'No unclaimed packages remain but verified plan is incomplete')
                    report('EXHAUSTED')
                    return not args.one_wave
                require(intent['afterChildId'] == after, 'Durable intent is outside this group cursor')
                child = accepted_child(release, entity, intent)
                accepted = folder / 'accepted.json'
                if accepted.exists():
                    require(ops.read_private(accepted)['deliveryId'] == child['id'], 'Child acknowledgement ID changed')
                else:
                    ops.durable_json(accepted, {'deliveryId': child['id']})
                check = child_progress(child['id'])
                if check['prepared']:
                    require(check['claims'] == intent['names'], 'Child actual claims differ from the selected whole packages')
                if check['state'] in FAILURES:
                    report('CHILD_NEEDS_ATTENTION', deliveryId=child['id'], tasks=check['tasks'],
                           childState=check['state'], errorCodes=check['errors'])
                    stop.wait(30)
                    continue
                if check['state'] != 'DELIVERED':
                    protected = (ops.protected_child_retry(child['id'], len(intent['names']), ops.now())
                                 if check['state'] == 'WAITING' else None)
                    if protected:
                        report('FTP_PROTECTION_HOLD', deliveryId=child['id'], retryAt=protected.isoformat(), tasks=check['tasks'])
                        ops.wait_for_host_retry(args, stop, max(2, (protected - ops.now()).total_seconds()))
                        continue
                    report('EXECUTING', deliveryId=child['id'], tasks=check['tasks'],
                           claims=len(check['claims']), expected=len(intent['names']), errorCodes=check['errors'])
                    stop.wait(10)
                    continue
                report('VERIFYING', deliveryId=child['id'], tasks=check['tasks'])
                row = close_child(args, release, packages, entity, folder, intent, child)
                ops.durable_json(folder / 'complete.json', row)
                after = row['deliveryId']
                recent.append(row)
                seq += 1
                verified_count += row['packages']
                verified_bytes += row['sizeBytes']
                report('VERIFIED', packagesInLastChild=row['packages'], seconds=row['seconds'])
                if args.one_wave:
                    return True
            except ops.Hold as error:
                if ops.draining(args, stop):
                    break
                report('CAPACITY_HOLD', reason=str(error))
                wait = max(30, (error.retry_at - ops.now()).total_seconds()) if error.retry_at else 30
                # Poll the drain marker through longer daily-quota holds without querying PostgreSQL.
                ops.wait_for_host_retry(args, stop, wait)
            except ops.WorkerCallError:
                report('WORKER_RECHECK', reason='Checked Worker action did not complete')
                stop.wait(60)
            except (OSError, RuntimeError):
                report('OPERATION_RECHECK', reason='Production facts or API unavailable')
                stop.wait(45)
            except (ValueError, KeyError, TypeError) as error:
                report('INTEGRITY_HOLD', reason=str(error) if type(error) is ValueError else type(error).__name__)
                return False
        report('DRAINED')
        return False


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--release', type=Path, required=True)
    parser.add_argument('--packages', type=Path, required=True)
    parser.add_argument('--state', type=Path, required=True)
    parser.add_argument('--legacy-state', type=Path, help='Drained legacy coordinator state required for new writes')
    parser.add_argument('--ssh-config', type=Path, required=True)
    parser.add_argument('--worker-program', default='/opt/archive-history-recovery/production-history-worker.py')
    parser.add_argument('--entity', choices=tuple(GROUPS), action='append')
    parser.add_argument('--run', action='store_true', help='Enable writes after verified release and required cutover gates')
    parser.add_argument('--one-wave', action='store_true')
    args = parser.parse_args()
    release, packages = load_release(args.release, args.packages)
    check_release(release)
    targets = tuple(dict.fromkeys(args.entity or GROUPS))
    if not args.run:
        day = ops.business_day(ops.now(), CUTOFF)
        failures = []
        for entity in targets:
            sample = ops.worker_capacity(args, entity, day)
            try:
                worker_health(sample, entity)
            except ops.Hold:
                failures.append(entity)
            ops.emit('SHARED_GROUP_PREFLIGHT', target=entity, workerReady=entity not in failures, **sample)
        require(not failures, 'Worker image, capacity or load not ready for ' + ', '.join(failures))
        return
    require(args.legacy_state is not None and args.state.resolve() != args.legacy_state.resolve(),
            'Shared production writes require the separate drained legacy state')
    with legacy_fence(args.legacy_state):
        args.state = private_directory(args.state.absolute())
        binding = args.state / 'release-binding.json'
        if binding.exists():
            require(ops.read_private(binding) == release, 'Shared group state belongs to another release')
        else:
            ops.durable_json(binding, release)
        stop = threading.Event()
        for signum in (signal.SIGINT, signal.SIGTERM):
            signal.signal(signum, lambda *_: stop.set())
        with ThreadPoolExecutor(max_workers=len(targets)) as pool:
            futures = [pool.submit(group_loop, args, release, packages, entity, stop) for entity in targets]
            results = [future.result() for future in futures]
            require(all(results) or stop.is_set(), 'A shared group did not complete the requested run')


if __name__ == '__main__':
    main()
