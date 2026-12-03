#!/usr/bin/env python3
"""Seal the reviewed metadata for one history parent after fencing the old writer."""

import argparse
from collections import Counter
from contextlib import contextmanager, nullcontext
from datetime import datetime
import fcntl
import gzip
import importlib
import json
import os
from pathlib import Path
import re
import stat
import subprocess
import tempfile

from production_history_plan import (
    BUCKET, GROUPS, HEX_SHA, PLANNED_LIMIT, exact_source, json_bytes, json_lines, require, sha_bytes, sha_file,
)


RECOVERY = importlib.import_module('production-history-recovery')
STATE = Path('/opt/archive-delivery-control/history-recovery-2badbbd793e5')
APPROVED = STATE / 'reconciliations/20261201-140422'
APPROVED_SHA = 'c8f2d65eacf7993185eabacabfc155b7c423e300599f85afa985a6bb098dc98a'
CUTOFF = '2026-11-30T00:00:00+08:00'
OLD_UNIT = 'archive-history-recovery.service'
CONTROL = 'internal/.archive-control'
MAX_PART_BYTES = 4 * 1024 * 1024
PACKS_PER_PART = 1024
OLD_WRITES = ('create-intent.json', 'redistribute-intent.json', 'submit-intent.json')


def private_file(path):
    # 对账原件和停写文件只能由当前生产操作者维护，防止从链接读取其他路径。
    info = path.lstat()
    require(stat.S_ISREG(info.st_mode) and info.st_uid == os.geteuid() and not info.st_mode & 0o077,
            'Expected a private operator-owned file')
    return path


def approved_preview(folder, digest):
    # 复用人工审阅过的镜像映射和血缘。摘要从审批输入取得，避免同目录文件与摘要一起漂移。
    archive = private_file(folder / 'pending-packages.jsonl.gz')
    summary = json.loads(private_file(folder / 'summary.json').read_bytes())
    require(HEX_SHA.fullmatch(digest) and summary['artifacts'][archive.name] == digest
            and sha_file(archive) == digest, 'Approved preview SHA does not match')
    require(summary['declaredMirrorFromUser'] is True and summary['ossRequests'] == 0
            and summary['bucket'] == BUCKET and datetime.fromisoformat(summary['cutoff']) == datetime.fromisoformat(CUTOFF)
            and HEX_SHA.fullmatch(summary['planId']), 'Unexpected approved mirror or SHA cutoff')
    return summary, archive


@contextmanager
def stopped_writer(state):
    # 旧进程和 watchdog 均尊重 DRAIN。持相同文件锁跨越最终快照、清单生成和可选控制对象上传。
    info = state.lstat()
    require(stat.S_ISDIR(info.st_mode) and info.st_uid == os.geteuid() and not info.st_mode & 0o077,
            'Invalid campaign state directory')
    private_file(state / 'DRAIN')
    descriptor = os.open(private_file(state / 'run.lock'), os.O_RDONLY | os.O_NOFOLLOW)
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        info = os.fstat(descriptor)
        require(os.path.samestat(info, (state / 'run.lock').lstat()), 'Old writer lock path changed')
        service = subprocess.check_output(['systemctl', 'show', OLD_UNIT, '--property=ActiveState', '--value'],
                                          text=True, timeout=8).strip()
        require(service == 'inactive', 'Old history writer must finish its graceful drain')
        require(not os.path.lexists(state / 'requires-attention.json'), 'Old writer has an unresolved stop marker')
        private_file(state / 'DRAIN')
        yield
    finally:
        os.close(descriptor)


def live_snapshot(plan_id):
    # 单条只读 SQL 返回 Java 正式导入排除规则命中的 SHA 及旧活动单据状态。
    require(HEX_SHA.fullmatch(plan_id), 'Invalid reviewed plan identifier')
    prefix = plan_id[:12]
    return RECOVERY.pg(f"""
        WITH recent AS MATERIALIZED (
            SELECT delivery_id,batch_delivery_id FROM delivery_submit
            WHERE submission_type='BATCH_SUBMIT' AND submitted_at>=TIMESTAMPTZ '{CUTOFF}'
        ), old_parents AS MATERIALIZED (
            SELECT delivery_id,delivery_batch,status,discovery_completed_at
            FROM delivery_submit WHERE submission_type='BATCH_CREATE'
            AND delivery_batch ~ '^history-recovery-{prefix}-june(-[123])?-[0-9]{{4}}$'
        ), scoped AS MATERIALIZED (
            SELECT DISTINCT b.data_id FROM delivery_batch b
            JOIN delivery_submit p ON p.delivery_id=b.batch_delivery_id
            LEFT JOIN recent child ON child.delivery_id=b.delivery_id
            WHERE child.delivery_id IS NOT NULL
                OR (p.delivery_batch LIKE 'history-recovery-%' AND p.created_at>=TIMESTAMPTZ '{CUTOFF}')
                OR (b.delivery_id IS NULL AND EXISTS (SELECT 1 FROM recent r WHERE r.batch_delivery_id=p.delivery_id))
        )
        SELECT jsonb_build_object(
            'at',statement_timestamp(),'lastChild',(SELECT max(delivery_id) FROM recent),
            'excluded',COALESCE((SELECT jsonb_agg(s.sha256) FROM scoped x JOIN source_data s USING(data_id)),'[]'),
            'old',COALESCE((SELECT jsonb_object_agg(p.delivery_batch, jsonb_build_array(p.delivery_id,p.status,
                p.discovery_completed_at IS NOT NULL,COALESCE((SELECT jsonb_agg(jsonb_build_array(
                    c.delivery_id,c.status,c.discovery_completed_at IS NOT NULL))
                    FROM delivery_submit c WHERE c.batch_delivery_id=p.delivery_id AND c.submission_type='BATCH_SUBMIT'),
                    '[]'))) FROM old_parents p),'{{}}')
        )
    """)


def confirm_old_receipts(state, snapshot, prefix):
    # 原协调器一父一子。所有已受理单需已完成，未确认的 POST 意图禁止进入新父单。
    old = snapshot['old']
    for name, (_, _, ready, children) in old.items():
        require(ready and len(children) == 1, f'Old parent still lacks a proven child: {name}')
        child, status, planned = children[0]
        require(planned and status == 'DELIVERED', f'Old child is still open: {child}')
        folder = state / 'jobs' / name
        evidence = json.loads(private_file(folder / 'complete.json').read_bytes())
        require(evidence['jobId'] == name and evidence['deliveryId'] == child and evidence['deliveredPackages'] > 0
                and sha_file(private_file(folder / 'verified.json')) == evidence['verifiedReceiptSha256'],
                f'Old child has no bound completion receipt: {child}')
    for folder in (state / 'jobs').iterdir():
        if folder.name.startswith(f'history-recovery-{prefix}-') and folder.name not in old:
            require(not any(os.path.lexists(folder / item) for item in OLD_WRITES),
                    f'Old write intention requires operator reconciliation: {folder.name}')


def build_bundle(output, archive, approved, snapshot):
    # 逐包维护固定顺序与原单映射。仅移除已占用的完整源，幸存源重新编号并保留原序号。
    excluded = set(snapshot['excluded'])
    seen, keys, legacy_packages = set(), set(), set()
    parts, current = [], []
    empty_part_bytes = len(json_bytes({'schemaVersion': 1, 'packages': []}))
    part_bytes = empty_part_bytes
    packages, sources, dropped = 0, 0, 0
    totals = {entity: Counter(packages=0, sources=0, bytes=0) for entity in GROUPS}
    map_path = output / 'packages.jsonl.gz'
    with map_path.open('xb') as raw, gzip.GzipFile(fileobj=raw, mode='wb', mtime=0) as crosswalk:
        for row in json_lines(archive):
            entity, previous = row['plannedEntity'], row['packageKey']
            require(entity in GROUPS and row['plannedGroup'] == GROUPS[entity], 'Approved entity/group drift')
            require(previous not in legacy_packages and row['sourceCount'] == len(row['sources'])
                    and bool(row['originalPackageRefs']), 'Approved package order or lineage is incomplete')
            legacy_packages.add(previous)
            kept, manifest = [], []
            for item in row['sources']:
                src = exact_source(item['ossUri'], item['sizeBytes'], item['etag'], item['sha256'])
                sha, key = src['sha256'], src['objectKey']
                require(sha not in seen and key not in keys and '..' not in key and len(key) <= 1023,
                        'Repeated or invalid approved source key/SHA')
                seen.add(sha)
                keys.add(key)
                if sha in excluded:
                    dropped += 1
                    continue
                kept.append({**item, 'originalSourceSeq': item['sourceSeq'], 'sourceSeq': len(kept) + 1})
                manifest.append(src)
            if not kept:
                continue
            size = sum(item['sizeBytes'] for item in kept)
            require(len(kept) == 1 or size <= PLANNED_LIMIT, 'Approved package exceeds the planning size')
            packages += 1
            sources += len(kept)
            totals[entity].update(packages=1, sources=len(kept), bytes=size)
            name = f'batch_{packages:07}.tar.gz'
            crosswalk.write(json_bytes({**row, 'canonical': name, 'sourceCount': len(kept), 'sources': kept}) + b'\n')
            pack = {'entityCode': entity, 'sources': manifest}
            pack_bytes = len(json_bytes(pack))
            if current and (len(current) == PACKS_PER_PART or part_bytes + pack_bytes + 1 > MAX_PART_BYTES):
                parts.append(write_part(output, len(parts) + 1, current))
                current = []
                part_bytes = empty_part_bytes
            part_bytes += pack_bytes + bool(current)
            current.append(pack)
        if current:
            parts.append(write_part(output, len(parts) + 1, current))
    require(len(legacy_packages) == approved['pendingPackages'] and len(seen) == approved['counts']['pending']['sources']
            and sources + dropped == len(seen), 'Approved and cutover counts do not reconcile')
    require(0 < len(parts) <= 256 and 0 < sources <= 120_000 and all(c['packages'] for c in totals.values()),
            'Cutover would leave no work or omit a delivery group')
    index = json_bytes({'schemaVersion': 1, 'submittedSince': CUTOFF, 'sourceCount': sources,
                        'packageCount': packages, 'parts': parts})
    digest = sha_bytes(index)
    parent = f'history-recovery-{digest[:12]}-june-0000'
    root = f'{parent}.archive-sources.json'
    (output / root).write_bytes(index)
    return {'schemaVersion': 1, 'deliveryBatch': parent, 'indexFile': root, 'indexSha256': digest,
            'ossUri': f'oss://{BUCKET}/{CONTROL}/history-recovery-{digest[:12]}/{root}',
            'packageCount': packages, 'sourceCount': sources, 'parts': parts, 'bindingSha256': sha_file(map_path),
            'byEntity': totals, 'excludedSincePreview': dropped, 'snapshot': snapshot['at'],
            'lastOldChildId': snapshot['lastChild']}


def write_part(output, number, packs):
    # 中心只读取有界元数据对象。摘要覆盖整个分片，放入总索引校验。
    name = f'{number:04}.archive-packages.json'
    data = json_bytes({'schemaVersion': 1, 'packages': packs})
    require(0 < len(data) <= MAX_PART_BYTES, 'Control manifest part exceeds 4 MiB')
    (output / name).write_bytes(data)
    return {'file': name, 'sha256': sha_bytes(data)}


def stage_bundle(output, bundle, version):
    # 已激活的 Java 入口必须明确允许本镜像桶。只上载控制对象，索引最后发布。
    RECOVERY.health()
    approved = RECOVERY.pg(f"""
        SELECT to_jsonb(
            (SELECT max(version::int) FROM flyway_schema_history WHERE success AND version ~ '^[0-9]+$')>=35
            AND (SELECT v.definition->'config'->>'reconciledSourceBucket'
                 FROM pipeline p JOIN pipeline_version v USING(pipeline_id)
                 WHERE p.pipeline_code='archive-batch' AND v.status='PUBLISHED'
                 ORDER BY v.version_no DESC LIMIT 1)='{BUCKET}'
            AND (SELECT v.pipeline_version_id FROM pipeline p JOIN pipeline_version v USING(pipeline_id)
                 WHERE p.pipeline_code='archive-delivery' AND v.status='PUBLISHED'
                 ORDER BY v.version_no DESC LIMIT 1)={version}
        )
    """)
    require(approved is True, 'Production Pipeline/migration does not allow the reconciled mirror')
    client = RECOVERY.Oss(RECOVERY.credentials(version, 'oss.upload'))
    prefix = f'{CONTROL}/history-recovery-{bundle["indexSha256"][:12]}'
    for part in [*bundle['parts'], {'file': bundle['indexFile'], 'sha256': bundle['indexSha256']}]:
        data = (output / part['file']).read_bytes()
        require(sha_bytes(data) == part['sha256'], 'Control file changed before staging')
        client.stage(f'{prefix}/{part["file"]}', data)


def main():
    # 预览与正式清单使用同一数据逻辑。仅明确请求的正式模式可以置放控制 OSS 对象。
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('mode', choices=('preview', 'final'))
    parser.add_argument('--state', type=Path, default=STATE)
    parser.add_argument('--approved', type=Path, default=APPROVED)
    parser.add_argument('--approved-sha256', default=APPROVED_SHA)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--stage', action='store_true')
    parser.add_argument('--delivery-version', type=int, default=760)
    args = parser.parse_args()
    require(not args.stage or args.mode == 'final', 'Preview cannot stage control objects')
    require(not os.path.lexists(args.output) and args.output.parent.is_dir(), 'Expected a new output path')
    approved, archive = approved_preview(args.approved, args.approved_sha256)
    guard = stopped_writer(args.state) if args.mode == 'final' else nullcontext()
    with guard, tempfile.TemporaryDirectory(prefix='.history-plan-', dir=args.output.parent) as temporary:
        snapshot = live_snapshot(approved['planId'])
        if args.mode == 'final':
            confirm_old_receipts(args.state, snapshot, approved['planId'][:12])
        output = Path(temporary) / 'bundle'
        output.mkdir()
        bundle = build_bundle(output, archive, approved, snapshot)
        bundle.update(mode=args.mode, staged=args.stage)
        if args.mode == 'final':
            private_file(args.state / 'DRAIN')
        if args.stage:
            stage_bundle(output, bundle, args.delivery_version)
        RECOVERY.durable_json(output / 'plan.json', bundle)
        os.rename(output, args.output)
    print(json.dumps(bundle, ensure_ascii=False, sort_keys=True))


if __name__ == '__main__':
    try:
        main()
    except (BlockingIOError, FileNotFoundError):
        raise SystemExit('Cannot seal while the old writer or one of its required checkpoints is unavailable') from None
    except (ValueError, RuntimeError) as exc:
        raise SystemExit(str(exc)) from None
