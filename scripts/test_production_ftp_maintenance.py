"""Cover the automatic FTP date cleanup boundaries without production IO."""

from datetime import datetime
import hashlib
import importlib.util
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch


spec = importlib.util.spec_from_file_location('ftp_maintenance', Path(__file__).with_name('production-ftp-maintenance.py'))
maintenance = importlib.util.module_from_spec(spec)
spec.loader.exec_module(maintenance)


class FtpMaintenanceTest(unittest.TestCase):
    def test_policy_keeps_previous_date_until_protection_ends(self):
        """The first November 30 submission at or after 10:00 may retire November 29."""
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            for name in ('2026-11-28', '2026-11-29', '2026-11-30', 'manual'):
                (root / name).mkdir()
            with patch.object(maintenance, 'datetime') as clock:
                for time, expected in (('02:00:00', []), ('07:00:00', []), ('09:59:59', []),
                                       ('10:00:00', ['2026-11-28', '2026-11-29'])):
                    clock.now.return_value = datetime.fromisoformat(f'2026-11-30T{time}+08:00')
                    self.assertEqual(expected, maintenance.candidate_dates(root, '2026-11-30')['candidateDates'])

    def test_remove_acts_only_on_reviewed_date(self):
        """Archive files, including closed-date partials, remain scoped to the reviewed directory."""
        with TemporaryDirectory() as tmp, patch.object(maintenance, 'require_cleanup_window'):
            root = Path(tmp)
            for date in ('2026-11-29', '2026-11-30'):
                (root / date).mkdir()
                (root / date / 'batch_0000001.tar.gz').write_bytes(b'archive')
            (root / '2026-11-29' / 'batch_0000002.tar.gz.partial').write_bytes(b'partial')
            audit = root / 'evidence'
            audit.mkdir()
            fd = os.open(root, maintenance.OPEN_DIRECTORY)
            try:
                target = maintenance.snapshot(fd, ['2026-11-29'])
                maintenance.remove(fd, target, audit)
            finally:
                os.close(fd)
            self.assertFalse((root / '2026-11-29').exists())
            self.assertEqual(b'archive', (root / '2026-11-30' / 'batch_0000001.tar.gz').read_bytes())
            self.assertEqual(2, len((audit / 'removed.jsonl').read_text().splitlines()))

    def test_protection_is_rechecked_after_inventory(self):
        """A window change between inventory and unlink must keep the target file."""
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / '2026-11-29').mkdir()
            path = root / '2026-11-29' / 'batch_0000001.tar.gz'
            path.write_bytes(b'archive')
            audit = root / 'evidence'
            audit.mkdir()
            fd = os.open(root, maintenance.OPEN_DIRECTORY)
            try:
                target = maintenance.snapshot(fd, ['2026-11-29'])
                with patch.object(maintenance, 'download_window_retry_seconds', return_value=10), self.assertRaises(RuntimeError):
                    maintenance.remove(fd, target, audit)
            finally:
                os.close(fd)
            self.assertEqual(b'archive', path.read_bytes())

    def test_completed_receipts_require_exact_removed_transcript(self):
        """The final acceptance cannot treat an absent FTP file as retired without a matching audit."""
        with TemporaryDirectory() as tmp:
            evidence = Path(tmp).resolve()
            operation = evidence / 'jun' / '2026-11-30-k1'
            operation.mkdir(parents=True)
            removed = {'date': '2026-11-29', 'name': 'batch_0000001.tar.gz', 'bytes': 7}
            audit = operation / 'removed.jsonl'
            audit.write_text(json.dumps(removed) + '\n')
            receipt = {'entity': 'jun', 'status': 'COMPLETE', 'files': 1, 'bytes': 7,
                       'auditSha256': hashlib.sha256(audit.read_bytes()).hexdigest()}
            (operation / 'result.json').write_text(json.dumps(receipt))
            self.assertEqual([removed], maintenance.completed_reports('jun', evidence)[0]['removed'])
            audit.write_text(json.dumps({**removed, 'bytes': 8}) + '\n')
            with self.assertRaises(RuntimeError):
                maintenance.completed_reports('jun', evidence)
