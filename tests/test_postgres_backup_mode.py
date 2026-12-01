"""PostgreSQL-only backups must not acquire or call the graph boundary."""
from contextlib import asynccontextmanager
import unittest
from unittest.mock import AsyncMock, patch
import httpx
from fastapi import FastAPI

from chessism_api.operations import database_backup_job as jobs
from chessism_api.operations import database_restore_tests as restore
from chessism_api.database.neo4j import backup as graph


def probe(games=0, positions=0, parsed=0, extracted=0, tablebase=0):
    return {'database': restore.RESTORE_DATABASE, 'server_version_num': 150015,
            'missing_relations': [], 'fen_primary_key_valid': True,
            'redundant_fen_index_present': False,
            'database_summary': {'games': games, 'positions': positions},
            'pipeline_summary': {'parsed_games': parsed, 'fen_extracted_games': extracted,
                                 'tablebase_marked_games': tablebase},
            'scored_summary': {'total_positions': positions}}


class PostgresBackupModeTests(unittest.IsolatedAsyncioTestCase):
    async def test_http_scope_is_validated_and_carried_to_the_worker(self):
        from chessism_api.routers import backups as routes
        app = FastAPI()
        app.include_router(routes.router)
        redis = AsyncMock()
        app.dependency_overrides[routes.get_redis_pool] = lambda: redis
        with patch.object(routes, 'require_storage'), \
             patch.object(routes, 'reserve_backup', AsyncMock(return_value=(True, 'owned'))), \
             patch.object(routes, 'database_backup_overview', return_value={'storage': {'database_location': 'synthetic'}}):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://synthetic') as client:
                for query, scope in (('', 'postgresql'), ('?scope=postgresql', 'postgresql'), ('?scope=combined', 'combined')):
                    response = await client.post('/database'+query)
                    self.assertEqual(response.status_code, 202, response.text)
                    self.assertEqual(response.json()['scope'], scope)
                    self.assertEqual(redis.enqueue_job.await_args.kwargs['scope'], scope)
                before = redis.enqueue_job.await_count
                self.assertEqual((await client.post('/database?scope=unknown')).status_code, 422)
                self.assertEqual(redis.enqueue_job.await_count, before)

    async def test_postgres_job_never_enters_graph_barrier(self):
        session = object()
        @asynccontextmanager
        async def lock(**kwargs):
            self.assertEqual(kwargs, {'repeatable_read': True})
            yield session
        with patch.object(jobs, 'ensure_backup_reservation', AsyncMock()), \
             patch.object(jobs, 'release_backup', AsyncMock()) as release, \
             patch.object(jobs, 'matrix_catalog_lock', lock), \
             patch('chessism_api.database.neo4j.sync_backup.publication_barrier',
                   side_effect=AssertionError('PostgreSQL-only requested Neo4j')), \
             patch('chessism_api.operations.database_snapshot.run_snapshot_backup', AsyncMock(return_value={'saved': True})) as save:
            result = await jobs.run_database_backup_job({'job_id': 'synthetic'}, scope='postgresql')
        self.assertEqual(result, {'saved': True})
        self.assertEqual(save.await_args.args[1], session)
        self.assertEqual(save.await_args.kwargs, {'scope': 'postgresql'})
        release.assert_awaited_once_with(None, 'synthetic')

    async def test_combined_job_still_holds_and_releases_graph_barrier(self):
        events = []
        @asynccontextmanager
        async def graph_lock():
            events.append('graph entered')
            try:
                yield AsyncMock()
            finally:
                events.append('graph exited')
        @asynccontextmanager
        async def lock(**kwargs):
            self.assertEqual(events, ['graph entered'])
            yield object()
        with patch.object(jobs, 'ensure_backup_reservation', AsyncMock()), \
             patch.object(jobs, 'release_backup', AsyncMock()) as release, \
             patch.object(jobs, 'matrix_catalog_lock', lock), \
             patch('chessism_api.database.neo4j.sync_backup.publication_barrier', graph_lock), \
             patch('chessism_api.operations.database_snapshot.run_snapshot_backup', AsyncMock(side_effect=OSError('dump failed'))):
            with self.assertRaisesRegex(OSError, 'dump failed'):
                await jobs.run_database_backup_job({'job_id': 'synthetic'}, scope='combined')
        self.assertEqual(events, ['graph entered', 'graph exited'])
        release.assert_awaited_once()

    async def test_invalid_scope_rejected_before_reserving(self):
        with patch.object(jobs, 'ensure_backup_reservation', AsyncMock()) as reserve:
            with self.assertRaises(ValueError):
                await jobs.run_database_backup_job({}, scope='unknown')
        reserve.assert_not_awaited()

    def test_empty_canonical_probe_is_valid(self):
        restore._validate_probe(probe())

    def test_partial_canonical_probe_is_valid_without_analyzed_fens(self):
        restore._validate_probe(probe(games=2, parsed=1))

    def test_probe_still_rejects_negative_counts_and_impossible_coverage(self):
        for invalid in (probe(games=-1), probe(positions=-1), probe(parsed=-1),
                        probe(parsed=1, extracted=2), probe(parsed=1, tablebase=1)):
            with self.subTest(invalid=invalid), self.assertRaises(RuntimeError):
                restore._validate_probe(invalid)

    def test_missing_summary_row_is_not_treated_as_empty(self):
        for key in ('database_summary', 'pipeline_summary', 'scored_summary'):
            invalid = probe()
            invalid[key] = None
            with self.subTest(key=key), self.assertRaisesRegex(RuntimeError, 'missing'):
                restore._validate_probe(invalid)

    async def test_explicit_postgres_manifest_has_no_graph_dependency(self):
        with patch.object(graph, 'request', AsyncMock(side_effect=AssertionError('Unexpected graph'))) as request:
            result = await graph.test_companion({'backup_format_version': 5,
                'backup_scope': 'postgresql', 'databases': ['postgresql']}, AsyncMock())
        self.assertEqual(result['status'], 'not_included')
        request.assert_not_awaited()

    async def test_missing_combined_companion_and_inconsistent_scope_fail(self):
        for manifest in ({'backup_format_version': 5, 'backup_scope': 'combined', 'databases': ['postgresql','neo4j']},
                         {'backup_format_version': 5, 'backup_scope': 'postgresql', 'databases': ['postgresql','neo4j']},
                         {'backup_format_version': 5}, {'backup_format_version': 6}):
            with self.subTest(manifest=manifest), self.assertRaises(RuntimeError):
                await graph.test_companion(manifest, AsyncMock())
