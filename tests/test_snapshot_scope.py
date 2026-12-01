"""Snapshot orchestration keeps graph I/O exclusively inside combined scope."""
from types import SimpleNamespace
from pathlib import Path
import unittest
from unittest.mock import AsyncMock, patch
from sqlalchemy.engine import URL

from tests import test_database_snapshot as fixtures
from chessism_api.operations import database_backups as b, database_snapshot as s
from chessism_api.database.neo4j import backup as graph


class SnapshotScopeTests(unittest.IsolatedAsyncioTestCase):
    setUp = fixtures.SnapshotTests.setUp

    async def test_both_scopes_publish_matching_manifest_and_graph_calls(self):
        session = AsyncMock()
        session.bind = SimpleNamespace(url=URL.create('postgresql+asyncpg', username='synthetic', database='synthetic'))
        metadata = {'database_bytes': 100, 'matrices': {'count': 0, 'bytes_added': 0},
                    'matrix_definitions': {}}
        async def dump(*args, **kwargs):
            path = next(str(arg).split('=',1)[1] for arg in args if str(arg).startswith('--file='))
            Path(path).write_bytes(b'synthetic dump')
        with patch.object(b, 'require_storage', return_value={'application_bytes': 0}), \
             patch.object(s, 'snapshot_metadata', AsyncMock(side_effect=lambda *_: dict(metadata))), \
             patch.object(s, 'run_progress_command', side_effect=dump), \
             patch.object(b, '_run_command_capture', AsyncMock()), \
             patch.object(graph, 'request', AsyncMock(return_value={'archives': {'neo4j': {'bytes': 4}, 'system': {'bytes': 3}}})) as request:
            for scope in ('postgresql', 'combined'):
                with self.subTest(scope=scope):
                    b._write_catalog([], updated_at='synthetic')
                    release = AsyncMock()
                    result = await s.run_snapshot_backup({'job_id': 'scope-test', 'graph_backup_release': release}, session, scope=scope)
                    manifest = b._read_json(b.MANIFEST_DIRECTORY/(result['backup_id']+'.json'), {})
                    self.assertEqual(manifest['backup_scope'], scope)
                    self.assertEqual(manifest['databases'], ['postgresql'] if scope == 'postgresql' else ['postgresql','neo4j'])
                    if scope == 'postgresql':
                        request.assert_not_awaited()
                        release.assert_not_awaited()
                        self.assertNotIn('neo4j', manifest)
                    else:
                        self.assertEqual(request.await_args.args, ('dump', result['backup_id']))
                        release.assert_awaited_once()
                        self.assertEqual(manifest['total_archive_bytes'], len(b'synthetic dump')+7)
