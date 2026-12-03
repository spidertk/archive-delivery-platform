#!/usr/bin/env python3
"""Read-only progress for the original archived orders in the approved history recovery plan."""
import argparse
import collections
from datetime import date, datetime, time, timedelta
import fcntl
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo

from production_history_plan import (
    BUCKET, DAILY_LIMIT, GROUPS, HEX_SHA, json_bytes, json_lines, read_history, require, routed_job, sha_bytes, sha_file,
)
from production_history_receipts import supplemental_receipt

TZ = ZoneInfo('Asia/Shanghai')
BUSINESS_CUTOFF = time(2)
PG = ['docker', 'exec', '-i', 'archive_delivery_production-postgres-1', 'psql', '-U', 'archive',
      '-d', 'archive_delivery', '-XqAt', '-v', 'ON_ERROR_STOP=1']
BEFORE = '2026-11-30'
LABELS = (
    ('verified', '独验与交付核验齐备'),
    ('awaitingVerification', '生产终态待独验'),
    ('inProgress', '已受理或正在处理'),
    ('held', '暂停待处理'),
    ('pending', '待受理'),
    ('tracePending', '原料待追溯'),
    ('excludedAcceptanceReplay', '已剔除的验收复验包'),
)
TERMINAL_FAILURE = {'BLOCKED', 'FAILED', 'CANCELLED', 'PAUSED'}
PACKAGE_PHASE = {'BATCH_PARENT_PREPARING': 'inProgress', 'BATCH_PLAN_READY': 'inProgress',
                 'BATCH_CHILD_ACCEPTED': 'inProgress', 'PACKAGE_EXECUTING': 'inProgress',
                 'PACKAGE_EXTERNALLY_UNVERIFIED': 'awaitingVerification', 'PACKAGE_BLOCKED': 'held'}
TRACE_CATALOG = (
    {'historicalDirectoryLabel': '2026-11-19', 'originalEntity': 'jun-1', 'knownPackages': 852,
     'knownBytes': 57884832835, 'reason': '有删除清单，缺逐包原提单和原料映射',
     'evidence': '20261128-jayden-ge5-three-host/ftp-maintenance-jun-1/inventory.json'},
    {'historicalDirectoryLabel': '2026-11-19', 'originalEntity': 'jun-2', 'knownPackages': 814,
     'knownBytes': 55266493356, 'reason': '有删除清单，缺逐包原提单和原料映射',
     'evidence': 'JUN2-20261121-REDO/deleted-ftp-inventory.json'},
    {'historicalDirectoryLabel': '2026-11-20', 'originalEntity': 'jun', 'knownPackages': None,
     'knownBytes': None, 'reason': '只有目录删除回执，尚未定位包数或原提单',
     'evidence': '20261125-response-dual/ftp-seven-executed.json'},
    {'historicalDirectoryLabel': '2026-11-22', 'originalEntity': None, 'knownPackages': 27,
     'knownBytes': 1811580689, 'reason': '历史清理目录标签，实际业务归属和原料待核',
     'evidence': 'JUN2-20261121-REDO/deleted-ftp-inventory.json'},
)


def read_json(path):
    return json.loads(path.read_bytes())


def query_snapshot(plan_id):
    """Collect parent, child, terminal and source facts in one direct read-only PostgreSQL statement."""
    require(HEX_SHA.fullmatch(plan_id), 'Invalid history plan digest')
    prefix = plan_id[:12]
    statement = f"""
      BEGIN READ ONLY;
      SET LOCAL search_path TO archive_delivery, public;
      SET LOCAL statement_timeout=20000;
      WITH campaign AS MATERIALIZED (
        SELECT p.delivery_id AS "parentId", p.delivery_batch AS "jobId", p.status AS "parentStatus",
          p.delivery_date AS "parentDate", p.discovery_completed_at IS NOT NULL AS "parentReady"
        FROM delivery_submit p
        WHERE p.submission_type='BATCH_CREATE' AND p.pipeline_version_id=763
          AND p.delivery_batch ~ '^history-recovery-{prefix}-june(-[123])?-[0-9]{{4}}$'
      ), effective_tasks AS MATERIALIZED (
        SELECT DISTINCT ON (t.delivery_id,t.new_file_name) t.delivery_id,t.new_file_name,
               t.task_id,t.execution_status,t.delivery_date,t.entity_code,t.ftp_file_name,t.size_bytes,
               n.result->>'sha256' AS sha256, o.result->>'uri' AS oss_uri
        FROM campaign p JOIN delivery_submit child ON child.batch_delivery_id=p."parentId"
        JOIN delivery_task t ON t.delivery_id=child.delivery_id
        LEFT JOIN LATERAL (SELECT h.output_locator AS result FROM delivery_node h
          WHERE h.task_id=t.task_id AND h.node_type='ftp.download-verify' AND h.status='SUCCEEDED'
          ORDER BY h.attempt DESC,h.process_id DESC LIMIT 1) n ON true
        LEFT JOIN LATERAL (SELECT h.output_locator AS result FROM delivery_node h
          WHERE h.task_id=t.task_id AND h.node_type='oss.upload' AND h.status='SUCCEEDED'
          ORDER BY h.attempt DESC,h.process_id DESC LIMIT 1) o ON true
        WHERE t.execution_status NOT IN ('EXPIRED','CANCELLED')
        ORDER BY t.delivery_id,t.new_file_name,t.task_id DESC
      ), previous AS (
        SELECT DISTINCT sd.sha256 FROM delivery_batch b JOIN source_data sd USING(data_id)
        JOIN delivery_submit d ON d.delivery_id=b.delivery_id
        JOIN delivery_submit parent ON parent.delivery_id=b.batch_delivery_id
        WHERE b.status='DELIVERED' AND d.status='DELIVERED' AND (b.delivery_id BETWEEN 1250 AND 1257
          OR (parent.delivery_id BETWEEN 1258 AND 1282 AND parent.pipeline_version_id=763 AND d.pipeline_version_id=760))
      ), snapshot AS (
        SELECT p.*,
          COALESCE((SELECT jsonb_agg(jsonb_build_object('deliveryId',d.delivery_id,'status',d.status,
             'deliveryDate',d.delivery_date,'version',d.pipeline_version_id,
             'tasks',COALESCE((SELECT jsonb_agg(jsonb_build_object('taskId',t.task_id,
               'state',t.execution_status,'deliveryDate',t.delivery_date,'targetHost',t.entity_code,
               'filename',t.ftp_file_name,'sizeBytes',t.size_bytes,'sha256',t.sha256,'ossUri',t.oss_uri))
               FROM effective_tasks t WHERE t.delivery_id=d.delivery_id),'[]')))
            FROM delivery_submit d WHERE d.batch_delivery_id=p."parentId" AND d.submission_type='BATCH_SUBMIT'),'[]') AS children,
          COALESCE((SELECT jsonb_agg(jsonb_build_object('sha256',sd.sha256,'claimedBy',b.delivery_id,
                'batchStatus',b.status,'taskState',t.execution_status,'taskId',t.task_id))
            FROM delivery_batch b JOIN source_data sd USING(data_id)
            LEFT JOIN effective_tasks t ON t.delivery_id=b.delivery_id AND t.new_file_name=b.new_file_name
            WHERE b.batch_delivery_id=p."parentId"),'[]') AS sources
        FROM campaign p
      ) SELECT jsonb_build_object('observedAt',statement_timestamp(),
          'verifiedProtection', COALESCE((SELECT jsonb_agg(sha256) FROM previous),'[]'),
          'jobs', COALESCE((SELECT jsonb_agg(to_jsonb(snapshot) ORDER BY "jobId") FROM snapshot),'[]'));
      ROLLBACK;
    """
    result = subprocess.run(PG, input=statement, capture_output=True, text=True, timeout=27)
    if result.returncode:
        raise RuntimeError('Center PostgreSQL read-only progress snapshot failed')
    return json.loads(result.stdout)


def index_rows(rows, field):
    """Reject duplicate keys before a later row can hide evidence or inflate historical counts."""
    result = {}
    for row in rows:
        key = row[field]
        require(key not in result, 'Repeated progress evidence key: ' + field)
        result[key] = row
    return result


def read_input(plan_path, evidence_path, gate_path):
    """Link approved original files and the execution crosswalk to one immutable published plan."""
    index_path = plan_path / 'index.json'
    plan, gate = read_json(index_path), read_json(gate_path)
    require(plan['schemaVersion'] == gate['schemaVersion'] == 1 and HEX_SHA.fullmatch(plan['planId'])
            and gate['planId'] == plan['planId'] and gate['planIndexSha256'] == sha_file(index_path)
            and gate['mappingSha256'] == plan['mappingSha256']
            and gate['priorFiveChecksVerifiedPackages'] == gate['priorSftpVerifiedPackages'] == 814,
            'Progress inventory does not match the verified release gate')
    mapping_path = plan_path / 'historical-targets.jsonl.gz'
    protected_path = plan_path / 'protected-sources.jsonl.gz'
    require(sha_file(mapping_path) == plan['mappingSha256']
            and sha_file(protected_path) == plan['protectedSourceSha256'], 'Crosswalk or protected sources changed')
    for name in ('重跑任务分日清单.jsonl.gz', '原可直补5830包原料对账.jsonl.gz', 'june-3扩容后分配调整.json.gz'):
        require(sha_file(evidence_path / name) == plan['inputFileHashes'][name],
                'Original raw lineage digest changed: ' + name)
    origins = index_rows(read_history(evidence_path), 'originalTaskId')
    mapping = index_rows(json_lines(mapping_path), 'originalTaskId')
    jobs = index_rows(plan['jobs'], 'jobId')
    protected = {r['sha256'] for r in json_lines(protected_path)}
    require(origins.keys() == mapping.keys() and len(protected) == plan['summary']['protectedSources']
            and len(jobs) == plan['jobCount'], 'Approved histories, mapped job IDs or protection scope differ')
    return plan, date.fromisoformat(gate['firstDeliveryDate']), origins, mapping, jobs, protected


def snapshot_rows(snapshot, jobs):
    """Validate the authority and bounded scope of accepted production rows."""
    db_jobs = index_rows(snapshot['jobs'], 'jobId')
    require(db_jobs.keys() <= jobs.keys(), 'Production contains an unreviewed job in this recovery plan')
    for key, fact in db_jobs.items():
        require(len(fact['children']) <= 1 and all(c['version'] == 760 for c in fact['children']),
                'Unexpected duplicate or changed recovery submit: ' + key)
        require(len(fact['sources']) == len({r['sha256'] for r in fact['sources']}),
                'One job has repeated original source hashes')
    return db_jobs


def read_job_admission(folder, job):
    """A local preflight reservation alone stays pending; only a PG parent or deliberate hold advances progress."""
    path = folder / 'source-admission.json'
    if not path.is_file():
        return {}
    report = read_json(path)
    require(report['jobId'] == job['jobId'] and report['originalManifestSha256'] == job['manifestSha256'],
            'Stored source admission differs from execution plan')
    sources = {}
    for group in report['admission'].values():
        require(not (sources.keys() & group.keys()), 'One source is reserved more than once')
        sources.update(group)
    return sources


def planned_shas(plan_path, job):
    """Read only the approved local manifest when reconciling a started or examined wave."""
    filename = job['jobId'] + '.archive-sources.json'
    require(job['manifestFilename'] == filename, 'Unexpected plan manifest name')
    payload = (plan_path / 'manifests' / filename).read_bytes()
    require(sha_bytes(payload) == job['manifestSha256'], 'Reviewed wave manifest bytes changed')
    return {source['sha256'] for source in json.loads(payload)['sources']}


def package_stage(fact, child, source):
    if source['taskState'] == 'SUCCEEDED' or source['batchStatus'] == 'DELIVERED':
        return 'PACKAGE_EXTERNALLY_UNVERIFIED'
    if fact['parentStatus'] in TERMINAL_FAILURE or (child and child['status'] in TERMINAL_FAILURE):
        return 'PACKAGE_BLOCKED'
    if source['taskState'] in TERMINAL_FAILURE or source['batchStatus'] in TERMINAL_FAILURE:
        return 'PACKAGE_BLOCKED'
    if source['taskState'] is not None:
        return 'PACKAGE_EXECUTING'
    return 'BATCH_CHILD_ACCEPTED' if child else 'BATCH_PLAN_READY'


def submission_sources(fact, admission):
    """Use accepted PG state; bridge preparation before PostgreSQL has created the frozen source rows."""
    if fact is None:
        return {}
    child = next(iter(fact['children']), None)
    result = {r['sha256']: package_stage(fact, child, r) for r in fact['sources']}
    if not fact['parentReady']:
        stage = 'PACKAGE_BLOCKED' if fact['parentStatus'] in TERMINAL_FAILURE else 'BATCH_PARENT_PREPARING'
        result.update({sha: stage for sha, r in admission.items() if r['disposition'] == 'reserved' and sha not in result})
    return result


def corroborate_receipt(job, folder, fact):
    """Confirm exact worker output and both durable proofs; PG success alone remains pending verification."""
    end_path = folder / 'verified.json'
    if not end_path.is_file() or fact is None or not fact['children']:
        return {}, set(), None
    end = read_json(end_path)
    child, = fact['children']
    if child['status'] != 'DELIVERED' or child['deliveryId'] != end['deliveryId']:
        return {}, set(), None
    require(end['jobId'] == job['jobId'] and end['originalManifestSha256'] == job['manifestSha256'],
            'Independent receipt does not bind the original approved job')
    filename, digest, _ = supplemental_receipt(end)
    require(sha_file(folder / 'independent.log') == end['independentLogSha256']
            and sha_file(folder / filename) == digest, 'Independent or delivery receipt bytes changed')
    slots = ('taskId', 'targetHost', 'deliveryDate', 'filename', 'sizeBytes', 'sha256', 'ossUri')
    proof = {tuple(r[k] for k in slots) for r in end['tasks']}
    current = {tuple(r[k] for k in slots) for r in child['tasks'] if r['state'] == 'SUCCEEDED'}
    require(proof == current and len(proof) == len(end['tasks']) and current, 'PG tasks or file digests changed since verification')
    require(all(row['batchDeliveryId'] == fact['parentId'] and row['deliveryId'] == child['deliveryId']
                for row in end['tasks']), 'Verification receipt has incorrect parent or submit ID')
    raw = {sha: {k: task[k] for k in (*slots, 'deliveryId')} for task in end['tasks'] for sha in task['sourceShas']}
    expected = {s['sha256']: s['taskId'] for s in fact['sources'] if s['claimedBy'] == child['deliveryId']}
    require({sha: task['taskId'] for sha, task in raw.items()} == expected
            and len(raw) == sum(len(task['sourceShas']) for task in end['tasks']),
            'PG raw source coverage differs from independent verification')
    return raw, set(end.get('coveredSources', ())), child['deliveryId']


def run_source_progress(jobs, state, db_jobs, protected, plan_path):
    """Derive per-source facts and finished waves without output from the same campaign receipts."""
    truth = {sha: ('verified', 'PRIOR_EXTERNAL_VERIFIED', None) for sha in protected}
    covers = {}
    artifacts = {}
    resolved_without_output = set()
    for key, job in jobs.items():
        folder = state / 'jobs' / key
        fact = db_jobs.get(key)
        if fact is None and not folder.is_dir():
            continue
        admission = read_job_admission(folder, job)
        stages = submission_sources(fact, admission)
        require(admission.keys() | stages.keys() <= planned_shas(plan_path, job),
                'Ledger or PostgreSQL added a raw SHA outside this exact wave manifest')
        for sha, stage in stages.items():
            require(sha not in truth, 'A production wave repeats an already protected or accepted original SHA')
            delivery = fact['children'][0]['deliveryId'] if fact['children'] else None
            truth[sha] = (PACKAGE_PHASE[stage], stage, delivery)
        exact, covered, delivery = corroborate_receipt(job, folder, fact)
        artifacts.update(exact)
        for sha in exact:
            truth[sha] = ('verified', 'CURRENT_EXTERNAL_VERIFIED', delivery)
        finished = folder / 'complete.json'
        if finished.is_file():
            complete = read_json(finished)
            require(complete['jobId'] == key, 'Local completed wave scope drift')
            if complete['deliveredPackages']:
                if not exact:
                    continue  # Files can arrive just after the authoritative PG observation.
                require(set(complete['verifiedSources']) == exact.keys()
                        and complete['verifiedReceiptSha256'] == sha_file(folder / 'verified.json'),
                        'Completed wave marker differs from independent proofs')
            else:
                require(complete['state'] in ('held', 'sourceCovered'),
                        'Unexpected no-package completed wave state')
                resolved_without_output.add(key)
            covered.update(complete.get('coveredSources', ()))
        for sha in covered:
            source = admission.get(sha, {})
            require(source.get('disposition') == 'covered' and source.get('covered_by_verified_source') is True
                    and source.get('verified_equivalent_count', 0) > 0
                    and source['verified_equivalent_count'] == source['equivalent_count'] and source['unique_count'] == 0
                    and source['conflicting_count'] == 0, 'Coverage lacks all-equivalent accepted request evidence')
            covers[sha] = source['matched_source_sha256_prefixes']
        for sha, r in admission.items():
            if r['disposition'] == 'held':
                require(sha not in truth, 'Held input has an unexpected production claim')
                truth[sha] = ('held', 'REQUEST_OVERLAP_HELD', None)
    verified_prefix = {sha[:16] for sha, (state, _, _) in truth.items() if state == 'verified'}
    for sha, matches in covers.items():
        require(sha not in truth and matches and set(matches) <= verified_prefix,
                'Equivalent-source receipt no longer matches independently verified originals')
        truth[sha] = ('verified', 'VERIFIED_BY_EQUIVALENT_REQUESTS', None)
    return truth, artifacts, resolved_without_output


def machine_delivery(jobs, db_jobs, artifacts, resolved_without_output, first_day, observed):
    """Project frozen waves and current PG task dates into a per-host package count for the business day."""
    local = observed.astimezone(TZ)
    day = local.date() - timedelta(days=int(local.time() < BUSINESS_CUTOFF))
    date_label = day.isoformat()
    schedule_day = (day - first_day).days + 1
    hosts = {host: dict(plannedTotal=0, plannedToday=0, verifiedToday=0) for host in GROUPS}
    for key, job in jobs.items():
        host = job['targetHost']
        counts = hosts[host]
        counts['plannedTotal'] += job['packageCount']
        fact = db_jobs.get(key)
        tasks = fact['children'][0]['tasks'] if fact and fact['children'] else ()
        if tasks:
            require(all(task['targetHost'] == host for task in tasks), 'Planned wave has a different execution host')
            # 已受理波按实际业务日计包，补入提前或跨日任务，扣除已计入更早业务日的任务。
            counts['plannedToday'] += sum(task['deliveryDate'] == date_label for task in tasks)
        elif key not in resolved_without_output and (job['plannedDay'] <= schedule_day
                or (fact and fact['parentDate'] == date_label)):
            # 未建任务的到期波及已建父单，暂按获准清单估算包数。
            counts['plannedToday'] += job['packageCount']
    # 一个新成品可能覆盖多个原料 SHA。只将相同的已验收任务计一次。
    verified = {}
    for artifact in artifacts.values():
        require(verified.setdefault(artifact['taskId'], artifact) == artifact, 'Verified task has conflicting output')
    for artifact in verified.values():
        if artifact['deliveryDate'] == date_label:
            hosts[artifact['targetHost']]['verifiedToday'] += 1
    for counts in hosts.values():
        # 前日积压仍按现有业务配额推进，超出单机日上限的未受理部分留到后续业务日。
        counts['plannedToday'] = min(counts['plannedToday'], DAILY_LIMIT)
    return {'businessDate': date_label,
            'dayEndsAt': datetime.combine(day + timedelta(days=1), BUSINESS_CUTOFF, TZ).isoformat(),
            'hosts': hosts}


def historical_inputs(evidence, origins, mapping):
    """Preserve the formal original orders and explicitly identify six nonbusiness acceptance replays."""
    catalog = read_json(evidence / '逐单恢复清单.json')
    orders = index_rows(catalog['candidates'], 'delivery_id')
    require(catalog['exclusive_business_end'] == BEFORE and len(orders) == catalog['candidate_orders'],
            'Historical order catalog does not match the target date scope')
    tasks = index_rows(json_lines(evidence / '逐包恢复清单.jsonl.gz'), 'task_id')
    require(len(tasks) == catalog['candidate_packages'] and origins.keys() <= tasks.keys(),
            'Historical package count or plan inclusion drift')
    for task_id, origin in origins.items():
        old, planned = tasks[task_id], mapping[task_id]
        require((origin['originalDeliveryId'], origin['originalBatchDeliveryId'], origin['originalBusinessDate'],
                 origin['originalEntity'], origin['originalArtifactBytes'], origin['originalArtifactSha256']) ==
                (old['delivery_id'], old['batch_delivery_id'], old['business_date'], old['entity'], old['bytes'], old['sha256']),
                'Raw lineage and original portfolio disagree')
        require(all(origin[key] == planned[key] for key in
                    ('originalDeliveryId', 'originalBatchDeliveryId', 'originalBusinessDate',
                     'originalEntity', 'originalArtifactBytes', 'originalArtifactSha256')),
                'Raw lineage and approved assignment disagree')
    return catalog, orders, tasks


def task_progress(item, origin, source_truth):
    """A historical package is fully covered only when every immutable original SHA is independently covered."""
    if origin is None:
        if item['review_status'] == 'hold_acceptance_replay':
            return 'excludedAcceptanceReplay', set(), {}, {}, []
        return 'tracePending', set(), {}, {}, []
    shas = {src['sha256'] for src in origin['raw']}
    states = collections.Counter()
    stages = collections.Counter()
    submitted_ids = set()
    for sha in shas:
        state, stage, submit = source_truth.get(sha, ('pending', 'NOT_ACCEPTED', None))
        states[state] += 1
        stages[stage] += 1
        if submit is not None:
            submitted_ids.add(submit)
    if states['verified'] == len(shas):
        status = 'verified'
    else:
        # Keep active mixed orders visible; per-source counters preserve concurrent hold and verification states.
        status = next(state for state in ('inProgress', 'awaitingVerification', 'held', 'pending') if states[state])
    return status, shas, states, stages, sorted(submitted_ids)


def describe_orders(orders, tasks, origins, mapping, jobs, truth, artifacts, manual, observed_at):
    """Combine original package progress by delivery order while counting shared raw SHA only once per order."""
    by_order = collections.defaultdict(list)
    for task in tasks.values():
        by_order[task['delivery_id']].append(task)
    require(by_order.keys() == orders.keys(), 'Original delivery ID catalog and package records disagree')
    output = []
    totals = collections.Counter()
    for delivery_id, original in sorted(orders.items(), key=lambda item: (item[1]['business_date'], item[0])):
        packages, order_sources, production_submits, target_hosts = (collections.Counter(), set(), set(), set())
        covered_bytes = 0
        original_bytes = 0
        partial = 0
        for task in by_order[delivery_id]:
            task_id = task['task_id']
            require(task['business_date'] < BEFORE and task['batch_delivery_id'] == original['batch_delivery_id'],
                    'A historical package is outside its order or requested date scope')
            status, shas, counts, _, submits = task_progress(task, origins.get(task_id), truth)
            packages[status] += 1
            original_bytes += task['bytes']
            if status == 'verified':
                covered_bytes += task['bytes']
            elif counts.get('verified'):
                partial += 1
            order_sources.update(shas)
            production_submits.update(submits)
            target_hosts.update(jobs[key]['targetHost'] for key in mapping.get(task_id, {}).get('jobIds', ()))
        require(sum(packages.values()) == original['packages'] and original_bytes == original['bytes'],
                'Original historical order package count or byte total drift')
        source_states = collections.Counter(truth.get(sha, ('pending', 'NOT_ACCEPTED', None))[0]
                                            for sha in order_sources)
        source_stages = collections.Counter(truth.get(sha, ('pending', 'NOT_ACCEPTED', None))[1]
                                            for sha in order_sources)
        output_files = {artifacts[sha]['taskId']: artifacts[sha] for sha in order_sources if sha in artifacts}
        totals.update(packages)
        output.append({
            'observedAt': observed_at, 'originalDeliveryId': delivery_id,
            'originalBatchDeliveryId': original['batch_delivery_id'],
            'originalOrder': original['delivery_batch'], 'originalBusinessDate': original['business_date'],
            'originalEntity': original['entity'], 'originalPackageCount': original['packages'],
            'originalBytes': original_bytes, 'coveredOriginalBytes': covered_bytes,
            'packages': {status: packages[status] for status, _ in LABELS},
            'partiallyCoveredPackages': partial, 'distinctOriginalSources': len(order_sources),
            'originalSources': {status: source_states[status] for status, _ in LABELS if status in
                                ('verified', 'inProgress', 'awaitingVerification', 'held', 'pending')},
            'sourceStages': dict(source_stages), 'plannedTargetHosts': sorted(target_hosts),
            'actualHistoryRecoveryDeliveryIds': sorted(production_submits),
            'verifiedNewArtifacts': [output_files[key] for key in sorted(output_files)],
            'manualOssEntries': manual.get(delivery_id, []),
        })
    return output, dict(totals)


def markdown_cell(value):
    return str(value).replace('|', '\\|').replace('\r', ' ').replace('\n', ' ')


def manual_entries(path, orders):
    """Attach separately reviewed order-level OSS locators without creating or counting production delivery."""
    result = collections.defaultdict(list)
    if path is None or not path.exists():
        return result
    with path.open() as source:
        for line in source:
            row = json.loads(line)
            order_id, uri = row['originalDeliveryId'], row['oss_uri']
            location = urlsplit(uri)
            require(order_id in orders and location.scheme == 'oss'
                    and location.netloc in (BUCKET, 'sg-storage-20261013-6vmlk')
                    and location.path != '/' and location.path.startswith('/')
                    and not (location.query or location.fragment), 'Invalid manual OSS order link')
            if uri not in {entry['oss_uri'] for entry in result[order_id]}:
                result[order_id].append({'oss_uri': uri, 'scope': '人工关联，待核验'})
    return result


def display_md(metadata, rows):
    """Show the business portfolio, acceptance-only exclusions and separately recorded unlinked deletions."""
    lines = ['# 11 月 30 日前历史交付逐单进度', '',
             f"北京时间 {metadata['observedAtBeijing']} · 数据来源 {metadata['snapshotMode']}", '',
             f"业务口径 {metadata['orders']} 单 · {metadata['historicalPackages']} 个原历史包。"]
    for status, title in LABELS:
        if status != 'excludedAcceptanceReplay':
            lines.append(f"- {title} {metadata['packages'].get(status, 0):,} 包")
    lines.extend([
        f"- 另有 {metadata['excludedAcceptanceReplayOrders']} 张验收复验单、"
        f"{metadata['packages'].get('excludedAcceptanceReplay', 0)} 个试包已剔除业务进度。",
        '', 'PG 已成功的包仍须核对独立验收与实际交付成品证据。等价请求覆盖仅在已有完整验收时计入。',
        '一个原历史包可以拆到多次重打。已覆盖量以原历史包全部原料都有证据为准。', '',
        '| 原交付单 | 批次 | 原业务日 | 原实体 | 原历史包 | 独验与交付核验 | 终态待验 | 在途 | 暂停 | 待受理 | 原料待追溯 | 新交付单 | 独验 OSS 成品 |',
        '| --- | --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- | ---: |',
    ])
    for row in rows:
        packages = row['packages']
        if packages['excludedAcceptanceReplay'] == row['originalPackageCount']:
            continue
        fields = [row['originalDeliveryId'], row['originalOrder'], row['originalBusinessDate'], row['originalEntity'],
                  row['originalPackageCount'], *(packages[key] for key, _ in LABELS[:-1]),
                  ', '.join(map(str, row['actualHistoryRecoveryDeliveryIds'])) or '—', len(row['verifiedNewArtifacts'])]
        lines.append('| ' + ' | '.join(markdown_cell(value) for value in fields) + ' |')
    lines.extend(['', '## 账外原料待追溯', '',
                  '| 历史目录标签 | 原实体 | 有记录包数 | 有记录字节 | 证据范围 |',
                  '| --- | --- | ---: | ---: | --- |'])
    for item in metadata['unlinkedTraceEvidence']:
        values = [item['historicalDirectoryLabel'], item['originalEntity'] or '待核',
                  item['knownPackages'] if item['knownPackages'] is not None else '未知',
                  item['knownBytes'] if item['knownBytes'] is not None else '未知', item['reason']]
        lines.append('| ' + ' | '.join(markdown_cell(value) for value in values) + ' |')
    lines.extend(['', '账外记录缺原提单关联，单独保留，待核对后才能进入逐单进度。', ''])
    return '\n'.join(lines).encode()


def write_atomic(path, payload):
    """Replace generated snapshots without disturbing last good outputs on input or PG errors."""
    with tempfile.NamedTemporaryFile(dir=path.parent, prefix='.history-progress-', delete=False) as stage:
        tmp = Path(stage.name)
        try:
            stage.write(payload)
            stage.flush()
            os.fsync(stage.fileno())
            os.replace(tmp, path)
        finally:
            tmp.unlink(missing_ok=True)


def generate(args):
    """Join read-only facts to immutable plan inputs and update only the isolated report state."""
    plan, first_day, origins, mapping, jobs, protected = read_input(args.plan, args.evidence, args.release_gate)
    catalog, orders, tasks = historical_inputs(args.evidence, origins, mapping)
    snapshot = query_snapshot(plan['planId']) if args.production else read_json(args.snapshot)
    observed = datetime.fromisoformat(snapshot['observedAt'].replace('Z', '+00:00'))
    require(observed.tzinfo is not None, 'Progress observation timestamp must include timezone')
    # 任何已受理的异机波在 PG 写入前已有不可变调拨回执，汇总沿用其实际归属。
    jobs = {key: routed_job(args.controller_state, job) for key, job in jobs.items()}
    require(set(snapshot['verifiedProtection']) == protected,
            'Read-only PG snapshot does not corroborate protected prior delivery coverage')
    db_jobs = snapshot_rows(snapshot, jobs)
    truth, artifacts, resolved_without_output = run_source_progress(jobs, args.controller_state, db_jobs, protected, args.plan)
    all_sources = {src['sha256'] for row in origins.values() for src in row['raw']}
    require(set(truth) <= all_sources | protected, 'Read-only facts contain an original SHA outside the approved plan')
    rows, totals = describe_orders(orders, tasks, origins, mapping, jobs, truth, artifacts,
                                   manual_entries(args.manual_oss, orders), observed.astimezone(TZ).isoformat())
    filtered = totals.get('excludedAcceptanceReplay', 0)
    filtered_orders = sum(row['packages']['excludedAcceptanceReplay'] > 0 for row in rows)
    require(filtered == catalog['known_acceptance_replays']['packages']
            and filtered_orders == catalog['known_acceptance_replays']['orders'], 'Acceptance replay exclusion has drifted')
    metadata = {'schemaVersion': 1, 'planId': plan['planId'], 'planIndexSha256': sha_file(args.plan / 'index.json'),
                'snapshotMode': '生产只读' if args.production else '本地回放',
                'observedAt': observed.isoformat(), 'observedAtBeijing': observed.astimezone(TZ).isoformat(),
                'beforeBusinessDate': BEFORE, 'catalogOrders': len(rows), 'orders': len(rows) - filtered_orders,
                'catalogPackages': len(tasks), 'historicalPackages': len(tasks) - filtered,
                'excludedAcceptanceReplayOrders': filtered_orders,
                'controllerHasAttentionMarker': (args.controller_state / 'requires-attention.json').is_file(),
                'controllerDrainRequested': (args.controller_state / 'DRAIN').is_file(),
                'packages': {key: totals.get(key, 0) for key, _ in LABELS},
                'machineDelivery': machine_delivery(jobs, db_jobs, artifacts, resolved_without_output, first_day, observed),
                'unlinkedTraceEvidence': list(TRACE_CATALOG)}
    files = {'orders.jsonl': b''.join(json_bytes(row) + b'\n' for row in rows),
             'progress.md': display_md(metadata, rows)}
    for name, payload in files.items():
        write_atomic(args.output / name, payload)
    metadata['fileSha256'] = {name: sha_file(args.output / name) for name in files}
    write_atomic(args.output / 'summary.json', json_bytes(metadata) + b'\n')
    descriptor = os.open(args.output, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)
    return metadata


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--plan', type=Path, required=True)
    parser.add_argument('--evidence', type=Path, required=True)
    parser.add_argument('--release-gate', type=Path, required=True)
    parser.add_argument('--controller-state', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--manual-oss', type=Path)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument('--production', action='store_true')
    mode.add_argument('--snapshot', type=Path)
    args = parser.parse_args()
    output = args.output.resolve()
    for protected in (args.plan, args.evidence, args.controller_state):
        require(not output.is_relative_to(protected.resolve())
                and not protected.resolve().is_relative_to(output), 'Report output must be separate from source or controller state')
    os.umask(0o077)
    args.output.mkdir(parents=True, exist_ok=True, mode=0o700)
    require(output == args.output.absolute() and args.output.stat().st_mode & 0o077 == 0
            and args.output.stat().st_uid == os.geteuid(), 'Progress output must be private and not redirected')
    descriptor = os.open(output / 'progress.lock', os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        metadata = generate(args)
        print(json_bytes({key: metadata[key] for key in ('orders', 'packages', 'observedAtBeijing', 'snapshotMode')}).decode())
    finally:
        os.close(descriptor)


if __name__ == '__main__':
    try:
        main()
    except (ValueError, RuntimeError, KeyError, OSError, subprocess.SubprocessError) as exc:
        detail = str(exc) if type(exc) in (ValueError, RuntimeError) else type(exc).__name__
        print(f'History progress stopped ({detail})', file=sys.stderr)
        raise SystemExit(1)
