"""Synthetic filesystem guards; no Docker, database, or historical volume access."""
from pathlib import Path
import os
import shutil
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from scripts import operational_stage1_copy as copy


class ColdCopyGuards(unittest.TestCase):
    def test_existing_target_is_refused_before_source_access(self):
        with tempfile.TemporaryDirectory() as directory:
            target = Path(directory)
            existing = target / 'user-data'
            existing.write_bytes(b'keep me')
            with patch.object(copy, 'inspect_source') as inspect:
                with self.assertRaisesRegex(ValueError, 'new and empty'):
                    copy.copy_and_verify(Path('/unused-source'), target, target)
                inspect.assert_not_called()
            self.assertEqual(existing.read_bytes(), b'keep me')

    def test_writable_source_is_refused(self):
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaisesRegex(ValueError, 'read-only'):
                copy.inspect_source(Path(directory))

    def test_external_links_are_refused_without_following_them(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'external-tablespace').symlink_to('/not-a-real-tablespace')
            with self.assertRaisesRegex(ValueError, 'link or special file'):
                copy.inventory(root)

    def run_synthetic_copy(self, *, corrupt=False, enough_space=True):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source, target, evidence = [root / name for name in ('source', 'target', 'evidence')]
            for path in (source, target, evidence):
                path.mkdir()
            (source / 'page').write_bytes(b'canonical-page')

            def clone(*args, **kwargs):
                shutil.copytree(source, target, dirs_exist_ok=True, copy_function=shutil.copy2)
                if corrupt:
                    page = target / 'page'
                    original = page.stat()
                    page.write_bytes(b'canonical-pagX')
                    os.utime(page, ns=(original.st_atime_ns, original.st_mtime_ns))

            free = 1000 * copy.GIB if enough_space else copy.FREE_FLOOR
            with patch.object(copy, 'inspect_source', side_effect=lambda p: copy.inventory(p)), \
                    patch.object(copy.subprocess, 'run', side_effect=clone) as copier, \
                    patch.object(copy.shutil, 'disk_usage', return_value=SimpleNamespace(free=free)):
                if corrupt or not enough_space:
                    reason = 'checksum mismatch' if corrupt else 'Insufficient space'
                    with self.assertRaisesRegex(ValueError, reason):
                        copy.copy_and_verify(source, target, evidence)
                    self.assertFalse((target / '.operational-copy-verified.json').exists())
                    if not enough_space:
                        copier.assert_not_called()
                else:
                    copy.copy_and_verify(source, target, evidence)
                    self.assertTrue((target / '.operational-copy-verified.json').exists())
                    self.assertTrue((evidence / 'copy-result.json').exists())
                    self.assertEqual((target / 'page').read_bytes(), b'canonical-page')
            self.assertEqual((source / 'page').read_bytes(), b'canonical-page')

    def test_equal_size_corruption_prevents_verified_marker(self):
        self.run_synthetic_copy(corrupt=True)

    def test_insufficient_capacity_prevents_copy(self):
        self.run_synthetic_copy(enough_space=False)

    def test_complete_byte_verification_publishes_marker(self):
        self.run_synthetic_copy()


if __name__ == '__main__':
    unittest.main()
