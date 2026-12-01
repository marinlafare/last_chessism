"""Real canonical snapshots and full restore jobs, private PG15 clusters only.

Run as postgres in a network-none container. All paths and credentials are
synthetic. Only removable-volume admission and Redis transport are test doubles;
the backup job, exported snapshot, pg_dump/restore, schema and integrity checks
execute unchanged. No Neo4j service is present or permitted.
"""
import asyncio
from contextlib import ExitStack
import copy
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import AsyncMock, patch

import asyncpg
from sqlalchemy.engine import URL
from sqlalchemy.ext.asyncio import create_async_engine

from chessism_api.database.postgresql import canonical
from chessism_api.database.postgresql.engine import AsyncDBSession
from chessism_api.database.neo4j import backup as graph
from chessism_api.operations import database_backups as b
from chessism_api.operations import database_restore_tests as r
from chessism_api.operations import database_snapshot as s
from chessism_api.operations.database_backup_job import run_database_backup_job
from chessism_api.operations.database_snapshot_restore import prepare_cluster, restore_archive
from tests.canonical_schema_fixture import seed, GAME_SQL, PLAYED


class CanonicalSnapshotTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.stack = ExitStack()
        self.addCleanup(self.stack.close)
        self.root = Path(self.stack.enter_context(tempfile.TemporaryDirectory(prefix='chessism-stage-d-backup-')))
        volume = self.root/'backup'
        app, db = volume/'chessism', volume/'chessism/database'
        db.mkdir(parents=True)
        workspace = self.root/'restore'
        workspace.mkdir()
        marker = volume/'.chessism-backup-volume'
        marker.write_text('stage-d-synthetic')
        settings = {'BACKUP_VOLUME_ROOT': volume, 'APP_BACKUP_ROOT': app,
            'DATABASE_BACKUP_ROOT': db, 'BACKUP_CATALOG_PATH': db/'catalog.json',
            'BACKUP_STATUS_PATH': app/'backup-status.json', 'BACKUP_USAGE_PATH': app/'backup-usage.json',
            'MANIFEST_DIRECTORY': db/'manifests', 'PGBACKREST_BACKUP_DIRECTORY': db/'pgbackrest/backup',
            'PGBACKREST_ARCHIVE_DIRECTORY': db/'pgbackrest/archive',
            'FEN_ANALYSIS_BACKUP_ROOT': app/'fen-analysis', 'RESEARCH_BACKUP_ROOT': app/'research',
            'FREE_FLOOR_BYTES': 0, 'STOP_MARGIN_BYTES': 0, 'EXPECTED_VOLUME_UUID': 'stage-d-synthetic'}
        for module in (b, r):
            for key, value in settings.items():
                if hasattr(module, key):
                    self.stack.enter_context(patch.object(module, key, value))
        for key, value in {'RESTORE_TEST_ROOT': workspace, 'VOLUME_MARKER': marker,
                          'RESTORE_TEST_STATUS_PATH': app/'restore-status.json',
                          'RESTORE_TEST_HEADROOM_BYTES': 0}.items():
            self.stack.enter_context(patch.object(r, key, value))
        self.stack.enter_context(patch.object(b, 'require_storage', return_value={'application_bytes': 0}))
        self.stack.enter_context(patch.object(b, 'storage_snapshot', return_value={'marker_matches': True}))
        self.graph_request = self.stack.enter_context(patch.object(graph, 'request',
            AsyncMock(side_effect=AssertionError('PostgreSQL-only must never request Neo4j'))))
        self.redis = AsyncMock()
        self.redis.get.return_value = None
        self.redis.set.return_value = True
        self.source, self.socket = self.root/'source', self.root/'source-socket'
        self.socket.mkdir(mode=0o700)
        await r._run_command_capture(str(Path(r.PG_CTL).with_name('initdb')), '-D', str(self.source),
                                    '--username=chessism_user', '--auth-local=trust', '--auth-host=reject', '--locale=C')
        await r._run_command_capture(r.PG_CTL, '-D', str(self.source), '-l', str(self.root/'source.log'), '-w',
            '-o', f"-c listen_addresses='' -c unix_socket_directories='{self.socket}' -c port=55433", 'start')
        self.addAsyncCleanup(r._stop_restored_postgres, self.source)
        admin = await asyncpg.connect(host=str(self.socket), port=55433, user='chessism_user', database='postgres')
        try:
            await admin.execute('CREATE DATABASE chessism_db TEMPLATE template0')
        finally:
            await admin.close()
        self.db = await asyncpg.connect(host=str(self.socket), port=55433, user='chessism_user', database='chessism_db')
        self.addAsyncCleanup(self.db.close)
        await canonical.initialize(self.db)
        self.engine = create_async_engine(URL.create('postgresql+asyncpg', host=str(self.socket),
            port=55433, username='chessism_user', database='chessism_db'))
        AsyncDBSession.configure(bind=self.engine)
        self.addAsyncCleanup(self.engine.dispose)
        self.sequence = 0

    async def backup(self):
        self.sequence += 1
        result = await run_database_backup_job({'job_id': f'backup-{self.sequence}', 'redis': self.redis}, scope='postgresql')
        self.assertEqual(result['databases'], ['postgresql'])
        self.assertEqual(result['backup_scope'], 'postgresql')
        self.assertEqual(result['neo4j_bytes'], 0)
        self.assertNotIn('neo4j', result)
        self.graph_request.assert_not_awaited()
        return result

    async def restore(self, result):
        return await r.run_database_restore_test_job({'job_id': f'restore-{self.sequence}', 'redis': self.redis},
            backup_id=result['backup_id'], retire_previous=False)

    async def inventory(self, connection):
        tables = await connection.fetch("SELECT schemaname,tablename FROM pg_tables WHERE schemaname IN ('public','graph_sync','graph_map') ORDER BY 1,2")
        counts = {}
        for row in tables:
            name = '.'.join('"'+part.replace('"','""')+'"' for part in row.values())
            counts[name] = await connection.fetchval('SELECT count(*) FROM '+name)
        scores = [list(row) for row in await connection.fetch('SELECT fen_id,fen,score,analysis_source,analyzed_at,tablebase_wdl,tablebase_dtz FROM fen ORDER BY fen_id')]
        return counts, scores

    async def test_empty_partial_and_populated_roundtrips(self):
        original_validation = r._validate_fen_identity
        observed = []
        expected = None
        async def validate(socket, manifest):
            validation = await original_validation(socket, manifest)
            connection = await asyncpg.connect(host=str(socket), port=55432, user=r.RESTORE_USER, database=r.RESTORE_DATABASE)
            try:
                self.assertEqual(await self.inventory(connection), expected)
                self.assertEqual(await canonical.validate(connection), canonical.VERSION)
                with self.assertRaises(asyncpg.ForeignKeyViolationError):
                    await connection.execute("INSERT INTO fen_continuation(fen_id,rank,move,score) VALUES(999,1,'e2e4',10)")
            finally:
                await connection.close()
            observed.append(manifest['backup_id'])
            return validation
        with patch.object(r, '_validate_fen_identity', side_effect=validate):
            for phase in ('empty', 'partial', 'populated'):
                with self.subTest(phase=phase):
                    if phase == 'partial':
                        player = await self.db.fetchval("INSERT INTO player(player_name) VALUES('partial') RETURNING id")
                        await self.db.execute(GAME_SQL, 201, player, player, PLAYED, 0, 'chess', None)
                    if phase == 'populated':
                        async with self.db.transaction():
                            fixture = await seed(self.db)
                            await self.db.execute("""UPDATE fen SET score=CASE fen_id WHEN $1 THEN -2147483648
                                WHEN $2 THEN 2147483647 ELSE 19999 END,analysis_source='stockfish',analyzed_at=now()""",
                                fixture['fens'][0], fixture['fens'][1])
                    expected = await self.inventory(self.db)
                    result = await self.backup()
                    restored = await self.restore(result)
                    self.assertTrue(restored['restore_tested'])
                    self.assertEqual(restored['validation']['neo4j']['status'], 'not_included')
                    self.assertEqual(await self.inventory(self.db), expected, 'Source data must remain unchanged')
        self.assertEqual(len(observed), 3)
        self.assertFalse(list(r.RESTORE_TEST_ROOT.glob('rehearsal-*')))
        self.graph_request.assert_not_awaited()

    async def test_corruption_missing_archive_and_missing_manifest_fail_closed(self):
        result = await self.backup()
        archive = s.snapshot_path(result['backup_id'])
        original = archive.read_bytes()
        manifest_path = b.MANIFEST_DIRECTORY/(result['backup_id']+'.json')
        original_manifest = manifest_path.read_bytes()
        for defect in ('checksum', 'truncated', 'missing', 'manifest'):
            with self.subTest(defect=defect):
                if defect == 'checksum': archive.write_bytes(bytes([original[0]^1])+original[1:])
                elif defect == 'truncated': archive.write_bytes(original[:50])
                elif defect == 'missing': archive.unlink()
                else: manifest_path.unlink()
                try:
                    with self.assertRaises(RuntimeError):
                        await self.restore(result)
                    self.assertFalse(b._read_json(b.BACKUP_CATALOG_PATH,{})['backups'][0]['restore_tested'])
                finally:
                    archive.write_bytes(original)
                    manifest_path.write_bytes(original_manifest)
        self.assertTrue((await self.restore(result))['restore_tested'])

    async def test_incompatible_source_schema_and_restored_identity_rejected(self):
        result = await self.backup()
        path = b.MANIFEST_DIRECTORY/(result['backup_id']+'.json')
        manifest = b._read_json(path,{})
        changed = copy.deepcopy(manifest)
        changed['canonical_schema']['version'] += 1
        b._atomic_write_json(path, changed)
        with self.assertRaisesRegex(canonical.SchemaMismatch, 'identity differs'):
            await self.restore(result)
        b._atomic_write_json(path, manifest)
        await self.restore(result)
        await self.db.execute('UPDATE canonical_schema_version SET version=version+1')
        with self.assertRaisesRegex(canonical.SchemaMismatch, 'Incompatible'):
            await self.backup()
        self.assertEqual(len(b._read_json(b.BACKUP_CATALOG_PATH,{})['backups']), 1)

    async def test_existing_database_and_wrong_socket_target_are_untouched(self):
        result = await self.backup()
        target = r.RESTORE_TEST_ROOT/'occupied'/'pgdata'
        target.mkdir(parents=True)
        socket = r._create_restore_socket_directory()
        try:
            await prepare_cluster(result, b._read_json(Path(result['manifest']),{}), target, AsyncMock())
            await r._run_command_capture(r.PG_CTL, '-D', str(target), '-l', str(target.parent/'postgres.log'),
                                        '-o', r._postgres_start_options(socket), '-w', 'start')
            admin = await asyncpg.connect(host=str(socket), port=55432, user=r.RESTORE_USER, database='postgres')
            try:
                await admin.execute('CREATE DATABASE chessism_db')
                with self.assertRaisesRegex(RuntimeError, 'overwrite'):
                    await restore_archive(result['backup_id'], socket, target, AsyncMock())
                self.assertTrue(await admin.fetchval("SELECT EXISTS(SELECT 1 FROM pg_database WHERE datname='chessism_db')"))
            finally:
                await admin.close()
            sentinel = await asyncpg.connect(host=str(socket), port=55432, user=r.RESTORE_USER, database='chessism_db')
            try:
                self.assertIsNone(await sentinel.fetchval("SELECT to_regclass('public.fen')"))
            finally:
                await sentinel.close()
            with self.assertRaisesRegex(RuntimeError, 'different cluster'):
                await restore_archive(result['backup_id'], socket, target.parent/'other', AsyncMock())
            with self.assertRaisesRegex(RuntimeError, 'empty disposable'):
                await prepare_cluster(result, b._read_json(Path(result['manifest']),{}), target, AsyncMock())
        finally:
            await r._stop_restored_postgres(target)
            socket.rmdir()
