"""Build an exact raw-source recovery schedule from frozen history and exclusion facts."""
import collections
from datetime import date
import gzip
import hashlib
import json
import os
import re
import stat
from pathlib import Path

BUCKET = 'sg-storage-20261013-6vmlk-01'
RAW_ROOT = f'oss://{BUCKET}/internal/'
MANIFEST_ROOT = 'internal/.archive-control/20261201-history-recovery-v1/'
GROUPS = {'june': 'group2', 'june-1': 'group3', 'june-2': 'group1', 'june-3': 'group4'}
LIMIT = 100 * 1024 * 1024
PLANNED_LIMIT = 95 * 1024 * 1024
DAILY_LIMIT = 6000
HEX_SHA = re.compile(r'[0-9a-f]{64}')
OBJECT_PART = re.compile(r'[A-Za-z0-9._-]+')
BASENAME = re.compile(r'[A-Za-z0-9._-]+\.tar\.gz')


def require(condition, message):
    if not condition:
        raise ValueError(message)


def routed_job(state, job):
    """Read the one durable dispatch decision while keeping the reviewed name, manifest and package boundary."""
    path = state / 'jobs' / job['jobId'] / 'target-assignment.json'
    try:
        info = path.lstat()
    except FileNotFoundError:
        return job
    require(stat.S_ISREG(info.st_mode) and info.st_uid == os.geteuid() and not info.st_mode & 0o077,
            'Historical dispatch receipt is not private')
    row = json.loads(path.read_bytes())
    target = row['targetHost']
    require(set(row) == {'schemaVersion', 'jobId', 'manifestSha256', 'originalTargetHost', 'targetHost', 'businessDate'}
            and row['schemaVersion'] == 1 and row['jobId'] == job['jobId'] and row['manifestSha256'] == job['manifestSha256']
            and job['phase'] == 'bulk' and row['originalTargetHost'] == job['targetHost']
            and target in GROUPS and target != job['targetHost']
            and date.fromisoformat(row['businessDate']).isoformat() == row['businessDate'],
            'Historical dispatch receipt does not bind this approved wave')
    return {**job, 'targetHost': target, 'targetWorkerGroup': GROUPS[target]}


def json_bytes(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), ensure_ascii=False).encode()


def sha_bytes(value):
    return hashlib.sha256(value).hexdigest()


def sha_file(path):
    digest = hashlib.sha256()
    with path.open('rb') as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b''):
            digest.update(chunk)
    return digest.hexdigest()


def json_lines(path):
    with gzip.open(path, 'rt', encoding='utf-8') as source:
        for line in source:
            yield json.loads(line)


def write_json_lines(path, rows):
    with path.open('xb') as raw, gzip.GzipFile(fileobj=raw, mode='wb', mtime=0) as output:
        for row in rows:
            output.write(json_bytes(row) + b'\n')


def exact_source(uri, size, etag, sha):
    """Only an exact new OSS original pack locator may reach a control manifest."""
    require(isinstance(uri, str) and uri.startswith(RAW_ROOT), 'Source is outside the new-bucket raw prefix')
    key = 'internal/' + uri[len(RAW_ROOT):]
    parts = key.split('/')
    require(all(OBJECT_PART.fullmatch(p) and p not in ('.', '..') for p in parts)
            and len(parts) >= 4 and parts[-2] == 'products' and BASENAME.fullmatch(parts[-1])
            and parts[1] != '.archive-control', 'Invalid original-pack object key')
    require(type(size) is int and 0 < size <= LIMIT, 'Invalid original-pack size')
    require(isinstance(etag, str) and re.fullmatch(r'[A-Fa-f0-9]{32}(?:-[0-9]+)?', etag), 'Invalid original-pack ETag')
    require(isinstance(sha, str) and HEX_SHA.fullmatch(sha), 'Invalid original-pack SHA')
    return {'objectKey': key, 'sizeBytes': size, 'etag': etag.upper(), 'sha256': sha}


def read_protected(path, source_get_path):
    """Track protected active and completed raw identities for request-namespace seeding."""
    actual = {r['sha256']: r for r in json_lines(source_get_path)
              if r.get('type') == 'SOURCE_GET' and r.get('status') == 'VERIFIED'}
    protected = {}
    for row in json_lines(path):
        require(row['submitted'] or row['delivered'], 'Protected input has no accepted or delivered reference')
        slots = sorted(row['locations'], key=lambda item: (not item['uri'].startswith(RAW_ROOT), item['uri']))
        chosen = next((item for item in slots if item['uri'].startswith(RAW_ROOT)), None)
        if row['sha256'] in actual:
            fact = actual[row['sha256']]
            require(fact['bytes'] == row['bytes'], 'Protected GET and database size differ')
            chosen = {'uri': f"oss://{BUCKET}/{fact['objectKey']}", 'etag': fact['etag']}
        require(chosen is not None, 'Protected source lacks new-bucket exact GET/locator evidence')
        src = exact_source(chosen['uri'], row['bytes'], chosen['etag'].strip('"'), row['sha256'])
        require(src['sha256'] not in protected, 'Duplicate protected source row')
        protected[src['sha256']] = src
    return protected


def read_history(evidence):
    """Join both inventories by original task ID; prior product locators never enter the source whitelist."""
    patch = json.loads(gzip.decompress((evidence / 'june-3扩容后分配调整.json.gz').read_bytes()))
    moves = {item['originalTaskId']: item for item in patch['moves']}
    old_rows = list(json_lines(evidence / '重跑任务分日清单.jsonl.gz'))
    extra_rows = list(json_lines(evidence / '原可直补5830包原料对账.jsonl.gz'))
    for row in old_rows:
        task = row['original_task_id']
        day, host = row['planned_rebuild_day'], row['target_host']
        if task in moves:
            move = moves.pop(task)
            require((day, host) == (move['day'], move['oldHost']), 'Expansion override and reviewed plan differ')
            host = move['host']
        raw = [exact_source(r['oss_uri'], r['bytes'], r['etag'].strip('"'), r['sha256']) for r in row['sources']]
        yield make_origin(task, row['original_batch_delivery_id'], row['original_delivery_id'],
                          row['original_business_date'], row['original_entity'], row['original_filename'],
                          row['original_artifact_bytes'], row['original_artifact_sha256'], raw, host, day)
    require(not moves, 'Expansion override references a non-existent history row')
    for row in extra_rows:
        require(row['state'] == 'all_sources_size_etag_match', 'Additional original pack failed locator check')
        raw = []
        for record in row['sources']:
            require(record['status'] == 'size_etag_match', 'Additional source lacks exact OSS identity')
            raw.append(exact_source(record['candidate_oss_uri'], record['expected_size'],
                                    record['object_history_etag'].strip('"'), record['expected_sha256']))
        yield make_origin(row['task_id'], row['original_batch_delivery_id'], row['original_delivery_id'],
                          row['business_date'], row['original_entity'], row['original_ftp_filename'],
                          row['expected_artifact_bytes'], row['expected_artifact_sha256'], raw)


def make_origin(task, original_batch, original_delivery, date, entity, filename, size, sha, raw,
                host=None, day=None):
    require(all(type(i) is int and i > 0 for i in (task, original_batch, original_delivery, size)),
            'Invalid historical task lineage')
    require(raw and HEX_SHA.fullmatch(sha) and BASENAME.fullmatch(filename), 'Incomplete historical origin')
    return {'originalTaskId': task, 'originalBatchDeliveryId': original_batch,
            'originalDeliveryId': original_delivery, 'originalBusinessDate': date,
            'originalEntity': entity, 'originalFilename': filename, 'originalArtifactBytes': size,
            'originalArtifactSha256': sha, 'preferredHost': host, 'preferredDay': day, 'raw': raw}


def pack(sources):
    """Match DeliveryBatchService greedy 95% planning and 100 MiB standalone safety."""
    current_size = 0
    current = []
    for source in sources:
        size = source['sizeBytes']
        if current and current_size + size > PLANNED_LIMIT:
            yield current
            current_size, current = 0, []
        current.append(source)
        current_size += size
    if current:
        yield current


def connected_origins(origins, protected):
    """Link all origins sharing an unprotected source so each origin has exactly one target owner/day."""
    owner = {}
    locator = {}
    object_hash = {}
    links = list(range(len(origins)))

    def leader(index):
        while index != links[index]:
            links[index] = links[links[index]]
            index = links[index]
        return index

    for index, row in enumerate(origins):
        for src in row['raw']:
            sha, key = src['sha256'], src['objectKey']
            require(object_hash.setdefault(key, sha) == sha, 'One new object key has different source SHA values')
            if sha in protected:
                continue
            first_src = locator.setdefault(sha, src)
            require(first_src['sizeBytes'] == src['sizeBytes'], 'One raw SHA has inconsistent sizes')
            if sha in owner:
                links[leader(index)] = leader(owner[sha])
            else:
                owner[sha] = index
    groups = collections.defaultdict(list)
    for index, original in enumerate(origins):
        if any(r['sha256'] in locator for r in original['raw']):
            groups[leader(index)].append(original)
    return groups.values(), locator


def origins_to_blocks(origins, protected):
    """Place shared inputs together; retain original rows, hashes and path names for result mapping."""
    groups, locator = connected_origins(origins, protected)
    blocks = []
    for group in groups:
        shas = dict.fromkeys(s['sha256'] for row in group for s in row['raw'] if s['sha256'] in locator)
        sources = [locator[sha] for sha in shas]
        order = min((row['preferredDay'] or 4, row['originalTaskId']) for row in group)
        blocks.append({'rows': group, 'sources': sources, 'bytes': sum(s['sizeBytes'] for s in sources),
                       'preferred': group[0]['preferredHost'], 'order': order})
    return blocks


def schedule(blocks, weights, representative_packages, working_bytes_per_day):
    """Rebalance four days using raw work rather than the superseded prior-product copy allocation."""
    slots = {(day, host): [] for day in range(1, 5) for host in GROUPS}
    recorded = collections.Counter()
    source_counts = collections.Counter()
    remaining = {id(block): block for block in blocks}
    representatives = {}
    sample_budget = min(100 * 1024 * 1024 * representative_packages, 1024**3)
    for host in GROUPS:
        safe = (b for b in blocks if len(b['rows']) == 1 and b['preferred'] == host
                and PLANNED_LIMIT // 2 < b['bytes'] <= PLANNED_LIMIT and id(b) in remaining)
        subset = []
        for block in sorted(safe, key=lambda b: (b['order'], b['bytes'])):
            if len(subset) >= representative_packages:
                break
            if sum(b['bytes'] for b in subset) + block['bytes'] > sample_budget:
                continue
            subset.append(remaining.pop(id(block)))
        require(len(subset) == representative_packages, f'Insufficient representative inputs for {host}')
        representatives[host] = subset
        recorded[(1, host)] += sum(b['bytes'] for b in subset)
        source_counts[(1, host)] += sum(len(b['sources']) for b in subset)
    for block in sorted(remaining.values(), key=lambda b: (-b['bytes'], b['order'])):
        day, host = min(slots, key=lambda slot: (
            (recorded[slot] + block['bytes']) / min(working_bytes_per_day[slot[1]], weights[slot[1]]),
            slot[1] != block['preferred'], abs(slot[0] - block['order'][0]), slot[0], slot[1]))
        slots[day, host].append(block)
        recorded[day, host] += block['bytes']
        source_counts[day, host] += len(block['sources'])
    return representatives, slots


def create_plan(evidence, output, limits):
    """Create reproducible manifests and an explicit per-history-task crosswalk under one digest."""
    require(not output.exists(), 'Plan output directory already exists')
    sources_files = ('重跑任务分日清单.jsonl.gz', '原可直补5830包原料对账.jsonl.gz',
                     '重跑已交付及在途源排除.jsonl.gz', 'june-3扩容后分配调整.json.gz')
    source_files = {name: sha_file(evidence / name) for name in sources_files}
    protected_get = evidence.parent / '20261201-1130-provider-code-rebuild/860原料实际GET实测.jsonl.gz'
    source_files[protected_get.name] = sha_file(protected_get)
    protected = read_protected(evidence / sources_files[2], protected_get)
    origins = sorted(read_history(evidence), key=lambda item: item['originalTaskId'])
    require(len(origins) == len({r['originalTaskId'] for r in origins}), 'Duplicate historical original task')
    blocks = origins_to_blocks(origins, protected)
    representatives, slots = schedule(blocks, limits['scheduledWeights'], 2, limits['workingBytesPerDay'])
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    (output / 'manifests').mkdir(mode=0o700)
    assignments = collections.defaultdict(list)
    jobs = []
    rows_by_slot = collections.defaultdict(lambda: collections.Counter())
    digest = sha_bytes(json_bytes({'inputs': source_files, 'limits': limits, 'schemaVersion': 1}))
    job_number = 0

    def emit(block_group, day, host, phase):
        # Packaging is fixed by the original source order in each staged manifest, independent of output names.
        nonlocal job_number
        if not block_group:
            return
        all_sources = [s for block in block_group for s in block['sources']]
        task_by_source = collections.defaultdict(set)
        for block in block_group:
            for row in block['rows']:
                for src in row['raw']:
                    if src['sha256'] not in protected:
                        task_by_source[src['sha256']].add(row['originalTaskId'])
        packages = list(pack(all_sources)) if phase == 'bulk' else [
            group for block in block_group for group in pack(block['sources'])]
        # Pilot uses the same real merger: enforce that the two inputs actually become two packages.
        require(packages == list(pack(all_sources)), 'Representative sources would combine into a single package')
        # One PUT/parent/child scope per small shard and full verification before the next wave.
        for first in range(0, len(packages), limits['packagesPerWave']):
            current = packages[first:first + limits['packagesPerWave']]
            manifest_sources = [s for group in current for s in group]
            manifest = json_bytes({'schemaVersion': 1, 'sources': manifest_sources})
            require(len(manifest) <= 8 * 1024 * 1024 and current == list(pack(manifest_sources)),
                    'Manifest cannot reproduce the approved package boundaries')
            job_number += 1
            name = f'history-recovery-{digest[:12]}-{host}-{job_number:04}'
            filename = f'{name}.archive-sources.json'
            source_count = len(manifest_sources)
            (output / 'manifests' / filename).write_bytes(manifest)
            refs = []
            for number, package in enumerate(current, 1):
                tasks = sorted({task for s in package for task in task_by_source[s['sha256']]})
                refs.append(tasks)
                for task in tasks:
                    assignments[task].append((day, host, phase, name, number))
            raw_bytes = sum(s['sizeBytes'] for s in manifest_sources)
            job = {'jobId': name, 'manifestFilename': filename, 'manifestSha256': sha_bytes(manifest),
                   'plannedDay': day, 'targetHost': host, 'targetWorkerGroup': GROUPS[host], 'phase': phase,
                   'sourceCount': source_count, 'sourceBytes': raw_bytes, 'packageCount': len(current),
                   'packageOriginalTaskIds': refs}
            jobs.append(job)
            slot = rows_by_slot[day, host]
            slot.update({'sourceCount': source_count, 'sourceBytes': raw_bytes,
                         'packageCount': len(current), 'jobs': 1})

    for host, group in representatives.items():
        emit(group, 1, host, 'representative')
    for (day, host), group in slots.items():
        emit(group, day, host, 'bulk')

    def mapping():
        for row in origins:
            original = {k: v for k, v in row.items() if k.startswith('original')}
            task = row['originalTaskId']
            locations = assignments.get(task, [])
            owners = {(r[0], r[1]) for r in locations}
            require(len(owners) <= 1, f'One original task was assigned to multiple targets: {task}')
            (day, host), = owners or {(None, None)}
            protected_count = sum(src['sha256'] in protected for src in row['raw'])
            state = 'protected_already_delivered' if not locations else 'planned_' + locations[0][2]
            if host:
                rows_by_slot[day, host]['historicalTasks'] += 1
            yield {**original, 'targetHost': host, 'targetWorkerGroup': GROUPS.get(host), 'plannedDay': day,
                   'state': state, 'pendingSourceCount': len(row['raw']) - protected_count,
                   'protectedSourceCount': protected_count,
                   'jobIds': list(dict.fromkeys(loc[3] for loc in locations)),
                   'plannedPackageIndexes': [{'jobId': loc[3], 'packIndex': loc[4]} for loc in locations]}

    write_json_lines(output / 'historical-targets.jsonl.gz', mapping())
    write_json_lines(output / 'protected-sources.jsonl.gz', (protected[key] for key in sorted(protected)))
    slot_rows = []
    for (day, host), amounts in sorted(rows_by_slot.items()):
        require(amounts['packageCount'] <= DAILY_LIMIT, 'Planned day exceeds the per-entity package limit')
        slot_rows.append({'plannedDay': day, 'targetHost': host, **amounts})
    summary = {'historicalCandidates': len(origins), 'pendingHistoricalCandidates': len(assignments),
               'alreadyCoveredHistoricalCandidates': len(origins) - len(assignments),
               'protectedSources': len(protected), 'sourceCount': sum(job['sourceCount'] for job in jobs),
               'sourceBytes': sum(job['sourceBytes'] for job in jobs),
               'packageCount': sum(job['packageCount'] for job in jobs), 'rows': slot_rows}
    index = {'schemaVersion': 1, 'planId': digest, 'inputFileHashes': source_files, 'limits': limits,
             'jobCount': len(jobs), 'jobs': jobs, 'summary': summary,
             'mappingSha256': sha_file(output / 'historical-targets.jsonl.gz'),
             'protectedSourceSha256': sha_file(output / 'protected-sources.jsonl.gz')}
    (output / 'index.json').write_bytes(json_bytes(index))
    return index
