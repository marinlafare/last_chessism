"""Startup policy checks with no application services or database connections."""
import asyncio
import os
import unittest
from contextlib import ExitStack, nullcontext
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from fastapi import HTTPException

import main
from chessism_api.operations import tablebase
from chessism_api.operations.ingestion_pipeline import fen_orchestrator as fens
from chessism_api.routers import analysis


class StartupPolicyTests(unittest.IsolatedAsyncioTestCase):
    async def test_default_api_startup_initializes_runtime_without_enqueuing_tablebase(self):
        with patch.dict(os.environ, {}, clear=True), \
                patch.object(main, 'init_runtime_db', AsyncMock()) as db, \
                patch.object(main, 'get_redis_pool', AsyncMock()) as redis, \
                patch.object(main, 'close_redis_pool', AsyncMock()) as close, \
                patch.object(main, '_queue_automatic_tablebase_cache', AsyncMock()) as queue:
            app = SimpleNamespace(state=SimpleNamespace())
            async with main.lifespan(app):
                self.assertIsNone(app.state.tablebase_startup_task)
            db.assert_awaited_once()
            redis.assert_awaited_once()
            close.assert_awaited_once()
            queue.assert_not_called()

    async def test_explicit_enable_enqueues_and_shutdown_cancels_pending_sweep(self):
        started = asyncio.Event()
        finished = asyncio.Event()

        async def queue(redis):
            started.set()
            try:
                await asyncio.Future()
            finally:
                finished.set()

        with patch.dict(os.environ, {'CHESSISM_TABLEBASE_ENABLED': 'true'}), \
                patch.object(main, 'init_runtime_db', AsyncMock()), \
                patch.object(main, 'get_redis_pool', AsyncMock()), \
                patch.object(main, 'close_redis_pool', AsyncMock()), \
                patch.object(main, '_queue_automatic_tablebase_cache', queue):
            app = SimpleNamespace(state=SimpleNamespace())
            async with main.lifespan(app):
                await asyncio.wait_for(started.wait(), 1)
            self.assertTrue(finished.is_set())
            self.assertTrue(app.state.tablebase_startup_task.cancelled())

    async def test_disabled_admission_does_not_scan_or_touch_redis(self):
        with patch.dict(os.environ, {'CHESSISM_TABLEBASE_ENABLED': 'false'}), \
                patch.object(tablebase, 'has_tablebase_candidates', AsyncMock()) as scan:
            redis = AsyncMock()
            for run in (None, 'ingestion-run'):
                result = await tablebase.ensure_tablebase_analysis_enqueued(redis, ingestion_run_id=run)
                self.assertEqual(result, {'status': 'disabled', 'job_id': None, 'pending': None})
            self.assertEqual(redis.mock_calls, [])
            scan.assert_not_called()

    async def test_invalid_enable_setting_is_rejected(self):
        with patch.dict(os.environ, {'CHESSISM_TABLEBASE_ENABLED': 'typo'}):
            with self.assertRaises(ValueError):
                tablebase.tablebase_enabled()

    async def test_manual_api_request_reports_disabled_without_queuing(self):
        with patch.dict(os.environ, {'CHESSISM_TABLEBASE_ENABLED': 'false'}):
            redis = AsyncMock()
            with self.assertRaises(HTTPException) as error:
                await analysis.api_queue_tablebase_analysis(analysis.TablebaseAnalysisRequest(), redis)
            self.assertEqual(error.exception.status_code, 503)
            self.assertEqual(redis.mock_calls, [])

    async def test_disabled_ingestion_finishes_without_claiming_tablebase_is_current(self):
        with ExitStack() as stack:
            stack.enter_context(patch.dict(os.environ, {'CHESSISM_TABLEBASE_ENABLED': 'false'}))
            mocks = {name: stack.enter_context(patch.object(fens, name, AsyncMock())) for name in (
                '_run_fen_pipeline', '_write_fen_pipeline_progress', '_release_fen_pipeline_coordination',
                'reset_stage_progress', 'increment_stage_progress', 'refresh_scored_rating_summary',
                'start_ingestion_run', 'start_ingestion_stage', 'finish_ingestion_run',
                'finish_ingestion_stage', 'enqueue_stale_player_salience_jobs')}
            stack.enter_context(patch.object(fens, 'ensure_fen_pipeline_enqueued', AsyncMock(
                return_value={'status': 'up_to_date', 'job_id': None, 'pending_games': 0})))
            mocks['_run_fen_pipeline'].return_value = {
                'successful_games': 1, 'failed_games': 0, 'game_links': [7], 'successful_game_links': [7]}
            mocks['enqueue_stale_player_salience_jobs'].return_value = []
            reporter = SimpleNamespace(step=lambda *a, **kw: nullcontext(), advance=AsyncMock())
            stack.enter_context(patch(
                'chessism_api.operations.ingestion_pipeline.steps.StepReporter',
                side_effect=lambda *a, **kw: nullcontext(reporter)))
            redis = AsyncMock()
            result = await fens.run_fen_pipeline({'redis': redis, 'job_id': 'fixture'},
                total_games_to_process=1, batch_size=500, num_workers=1, ingestion_run_id='run')
            self.assertEqual(result['successful_games'], 1)
            mocks['finish_ingestion_run'].assert_awaited_once_with('run')
            self.assertEqual(mocks['finish_ingestion_stage'].await_args.kwargs['status'], 'skipped')
            mocks['refresh_scored_rating_summary'].assert_awaited_once()
            redis.enqueue_job.assert_not_awaited()


if __name__ == '__main__':
    unittest.main()
