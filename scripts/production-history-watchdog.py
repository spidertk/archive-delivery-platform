#!/usr/bin/env python3
"""Restore an unexpectedly stopped history coordinator from its existing production checkpoints."""

import argparse
import fcntl
import importlib
import os
from pathlib import Path
import stat
import subprocess
from types import SimpleNamespace


RECOVERY = importlib.import_module('production-history-recovery')
SERVICE = 'archive-history-recovery.service'
HOME = Path('/opt/archive-history-recovery')
STATE = Path('/opt/archive-delivery-control/history-recovery-2badbbd793e5')
STATUS_FIELDS = ('LoadState', 'ActiveState', 'Result', 'ExecMainStartTimestampMonotonic')


def systemd(*arguments):
    return subprocess.run(['systemctl', *arguments], check=True, capture_output=True, text=True, timeout=8).stdout


def service_state():
    raw = systemd('show', SERVICE, *(f'--property={field}' for field in STATUS_FIELDS))
    result = dict(line.split('=', 1) for line in raw.splitlines())
    RECOVERY.require(result.keys() == set(STATUS_FIELDS) and result['LoadState'] == 'loaded',
                     'Unexpected installed recovery unit')
    return result


def stopped_unexpectedly(status):
    # 已正常停下的服务保持停下。主机重启后尚未执行的服务使用既有审批和状态恢复。
    return status['ActiveState'] == 'failed' or (status['ActiveState'] == 'inactive'
           and (status['Result'] != 'success' or status['ExecMainStartTimestampMonotonic'] == '0'))


def pause_reason(state):
    if os.path.lexists(state / 'DRAIN'):
        return 'operator_drain'
    if os.path.lexists(state / 'requires-attention.json'):
        return 'production_stop_marker'
    return None


def check_pending_intents(args, jobs, completed):
    """Apply the same PostgreSQL reconciliation as the live coordinator without any API POST."""
    for item in jobs:
        name = item['jobId']
        if name in completed:
            continue
        folder = args.state / 'jobs' / name
        actions = {action for action in ('create', 'redistribute', 'submit')
                   if os.path.lexists(folder / f'{action}-intent.json')}
        if not actions:
            continue
        item = RECOVERY.routed_job(args.state, item)
        # 一个既有意图只能匹配原单，无法确认受理或归属时保留停写现场。
        parent = RECOVERY.parent_by_name(name)
        RECOVERY.require(parent is not None and parent['status'] not in RECOVERY.FINISHED,
                         f'Unreconciled parent for {name}')
        data, sources = RECOVERY.manifest_for(args.plan, item)
        approved = RECOVERY.admitted_job(item, data, sources, RECOVERY.read_private(folder / 'source-admission.json'))
        RECOVERY.require(parent['ossUri'] == approved['ossUri'] and parent['version'] == RECOVERY.EXPECTED_VERSIONS['archive-batch'],
                         f'Parent differs from approved manifest for {name}')
        if actions & {'redistribute', 'submit'}:
            RECOVERY.require(parent['ready'], f'Parent has unconfirmed preparation for {name}')
            RECOVERY.compare_planning(approved, parent, owner=True)
        if 'submit' in actions:
            child = RECOVERY.child_by_parent(parent['id'])
            RECOVERY.require(child is not None and child['status'] not in RECOVERY.FINISHED
                             and child['version'] == RECOVERY.EXPECTED_VERSIONS['archive-delivery']
                             and child['targets'] == [RECOVERY.request_target(approved)],
                             f'Unreconciled child for {name}')


def recover(state, home, *, preview=False):
    """Start the same unit only when its frozen plan, receipts and pending writes can be reconciled."""
    paused = pause_reason(state)
    if paused:
        return paused
    status = service_state()
    if not stopped_unexpectedly(status):
        return status['ActiveState']
    if not (state / 'plan.json').is_file():
        return 'not_initialized'
    descriptor = os.open(state / 'run.lock', os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        info = os.fstat(descriptor)
        RECOVERY.require(stat.S_ISREG(info.st_mode) and info.st_uid == os.geteuid() and not info.st_mode & 0o077,
                         'Recovery lease is not private')
        try:
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return 'coordinator_lease_held'
        args = SimpleNamespace(state=state, plan=home / 'plan', gate_file=state / 'release-gate.json')
        plan, protected = RECOVERY.load_plan(args.plan)
        RECOVERY.require(RECOVERY.read_private(state / 'plan.json') == {
            'planId': plan['planId'], 'mappingSha256': plan['mappingSha256']}, 'Recovery lease belongs to another plan')
        first = RECOVERY.approval_gate(args, plan)
        RECOVERY.health()
        _, cutoff = RECOVERY.approval_settings()
        if RECOVERY.business_day(RECOVERY.now(), cutoff) < first:
            return 'before_first_business_date'
        RECOVERY.early_delivery_scope(state, plan)
        RECOVERY.check_protected(protected)
        RECOVERY.authoritative_nov30()
        completed, _ = RECOVERY.load_completed(args, plan, protected)
        if len(completed) == len(plan['jobs']):
            return 'plan_complete'
        check_pending_intents(args, plan['jobs'], completed)
    finally:
        os.close(descriptor)
    # 正常服务启动后自己持有运行锁。再次查状态，避免与 systemd 原有重启及人工停写争抢。
    paused = pause_reason(state)
    if paused:
        return paused
    if not stopped_unexpectedly(service_state()):
        return 'coordinator_state_changed'
    if preview:
        return 'recovery_ready'
    systemd('start', '--no-block', SERVICE)
    return 'restart_requested'


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--preview', action='store_true', help='check recovery conditions without starting the unit')
    args = parser.parse_args()
    try:
        RECOVERY.emit('HISTORY_WATCHDOG', status=recover(STATE, HOME, preview=args.preview))
    except (ValueError, KeyError, RuntimeError, OSError, subprocess.SubprocessError) as error:
        # 连接错误的详情可能包含外部端点。日志记录失败类型和可复核的业务条件。
        fields = {'errorType': type(error).__name__}
        if type(error) is ValueError and str(error).startswith(('Unreconciled parent for history-recovery-',
                                                             'Unreconciled child for history-recovery-')):
            fields['reason'] = str(error)
        RECOVERY.emit('HISTORY_WATCHDOG_DEFERRED', **fields)
        return 1
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
