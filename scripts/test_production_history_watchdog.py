"""Exercise the timed recovery boundary without changing any production state."""

from datetime import date, time
import importlib
from pathlib import Path
import tempfile
from unittest import TestCase
from unittest.mock import Mock, patch


WATCHDOG = importlib.import_module('production-history-watchdog')
RECOVERY = WATCHDOG.RECOVERY
FAILED = {'ActiveState': 'failed', 'Result': 'exit-code', 'ExecMainStartTimestampMonotonic': '123'}
IDLE = {'ActiveState': 'inactive', 'Result': 'success', 'ExecMainStartTimestampMonotonic': '123'}
PLAN = {'planId': 'a' * 64, 'mappingSha256': 'b' * 64,
        'jobs': [{'jobId': 'history-recovery-2badbbd793e5-june-0101'}]}


class HistoryWatchdogTest(TestCase):
    def test_stop_markers_and_successful_stop_do_not_restart(self):
        """Respect intentional stops and business review before consulting production readiness."""
        with tempfile.TemporaryDirectory() as directory, patch.object(WATCHDOG, 'systemd') as control:
            state = Path(directory)
            for marker, reason in (('DRAIN', 'operator_drain'), ('requires-attention.json', 'production_stop_marker')):
                path = state / marker
                path.touch()
                self.assertEqual(reason, WATCHDOG.recover(state, state))
                path.unlink()
            with patch.object(WATCHDOG, 'service_state', return_value=IDLE):
                self.assertEqual('inactive', WATCHDOG.recover(state, state))
            control.assert_not_called()

    def test_only_reconciled_unexpected_exit_starts_same_unit(self):
        """Dry checks use the same prerequisites and a competing systemd start wins cleanly."""
        with tempfile.TemporaryDirectory() as directory:
            state = Path(directory)
            (state / 'run.lock').touch(mode=0o600)
            RECOVERY.durable_json(state / 'plan.json', {key: PLAN[key] for key in ('planId', 'mappingSha256')})
            hooks = {'load_plan': Mock(return_value=(PLAN, [])), 'approval_gate': Mock(return_value=date(2026, 12, 1)),
                     'health': Mock(), 'approval_settings': Mock(return_value=(34, time(2))),
                     'business_day': Mock(return_value=date(2026, 12, 1)), 'check_protected': Mock(),
                     'authoritative_nov30': Mock(), 'load_completed': Mock(return_value=({}, set()))}
            with patch.multiple(RECOVERY, **hooks), patch.object(WATCHDOG, 'systemd') as control:
                with patch.object(WATCHDOG, 'service_state', return_value=FAILED):
                    self.assertEqual('recovery_ready', WATCHDOG.recover(state, state, preview=True))
                    control.assert_not_called()
                    self.assertEqual('restart_requested', WATCHDOG.recover(state, state))
                    control.assert_called_once_with('start', '--no-block', WATCHDOG.SERVICE)
                control.reset_mock()
                with patch.object(WATCHDOG, 'service_state', side_effect=[FAILED, {**FAILED, 'ActiveState': 'active'}]):
                    self.assertEqual('coordinator_state_changed', WATCHDOG.recover(state, state))
                control.assert_not_called()

    def test_unreconciled_write_intent_halts_before_start(self):
        """No automatic start occurs when a prior create intent has no authoritative parent."""
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            name = PLAN['jobs'][0]['jobId']
            folder = root / 'jobs' / name
            folder.mkdir(parents=True)
            RECOVERY.durable_json(folder / 'create-intent.json', {'action': 'create'})
            args = WATCHDOG.SimpleNamespace(state=root)
            with patch.object(RECOVERY, 'parent_by_name', return_value=None), patch.object(WATCHDOG, 'systemd') as control:
                with self.assertRaisesRegex(ValueError, 'Unreconciled parent'):
                    WATCHDOG.check_pending_intents(args, PLAN['jobs'], {})
                control.assert_not_called()
