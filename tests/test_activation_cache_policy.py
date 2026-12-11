"""Optional caches stay read-only during the bounded local activation."""
from contextlib import asynccontextmanager
import os
import unittest
from unittest.mock import AsyncMock, patch

from chessism_api.operations import home_summary, pending_repetitions, common_positions, common_position_pages
from chessism_api.operations.cache_refresh_policy import automatic_cache_refresh_enabled, DISABLED_MESSAGE


@asynccontextmanager
async def read_only(*args):
    yield None


@patch.dict(os.environ, {'CHESSISM_AUTO_CACHE_REFRESH':'false'})
class ActivationCachePolicyTests(unittest.IsolatedAsyncioTestCase):
    async def test_analysis_completion_does_not_rebuild_historical_projections(self):
        from chessism_api.operations import analysis
        with patch.object(analysis,'refresh_scored_position_summary',AsyncMock()) as positions, \
             patch.object(analysis,'refresh_scored_rating_summary',AsyncMock()) as ratings:
            await analysis._refresh_scored_projections_after_analysis('bounded-fixture',1)
        positions.assert_not_awaited()
        ratings.assert_not_awaited()

    async def test_frozen_game_tablebase_phase_respects_disabled_setting(self):
        from chessism_api.operations import tablebase
        with patch.dict(os.environ,{'CHESSISM_TABLEBASE_ENABLED':'false'}), \
             patch.object(tablebase,'_analyze_tablebase_positions',AsyncMock()) as analyze:
            result=await tablebase.analyze_tablebase_positions({},game_links=[1])
        self.assertEqual(result['solved'],0)
        analyze.assert_not_awaited()

    async def test_home_keeps_snapshot_and_does_not_admit_refresh(self):
        meta = dict(refreshed_at=None,last_error=None,source_revision=0,current_revision=1,
                    total_fens=0,titled_players=0,titled_fens=0,titled_games=0,players=[])
        redis = AsyncMock()
        with patch.object(home_summary,'read_transaction',read_only), \
             patch.object(home_summary.storage,'read_snapshot',AsyncMock(return_value=meta)), \
             patch.object(home_summary.storage,'untitled_players',AsyncMock(return_value=[])), \
             patch.object(home_summary.storage,'game_players',AsyncMock(return_value=[])):
            result = await home_summary.get_home_summary(redis)
        self.assertTrue(result['stale'])
        self.assertEqual(result['refresh_error'],DISABLED_MESSAGE)
        redis.enqueue_job.assert_not_awaited()

    async def test_appearance_and_commonness_keep_reads_without_rebuilds(self):
        rows = [dict(refreshed_at=None,last_error=None,appearances=2,total_fens=3,
                     unscored_fens=1,current_source_at=None)]
        redis = AsyncMock()
        with patch.object(pending_repetitions,'read_transaction',read_only), \
             patch.object(common_positions,'read_transaction',read_only), \
             patch.object(pending_repetitions.persistence,'read_bins',AsyncMock(return_value=rows)), \
             patch.object(common_positions.persistence,'read_common',AsyncMock(return_value=[dict(rank=None)])):
            result = await pending_repetitions.get_fen_appearances(redis)
        self.assertEqual(result['rows'],[dict(appearances=2,total_fens=3,unscored_fens=1)])
        self.assertEqual(result['refresh_error'],DISABLED_MESSAGE)
        self.assertEqual(result['commonness']['refresh_error'],DISABLED_MESSAGE)
        redis.enqueue_job.assert_not_awaited()

    async def test_uncached_page_does_not_admit_work_and_cached_page_survives(self):
        cursor = common_position_pages.page_cursor(dict(fen='8/8/8/8/8/8/2K5/k7 w - -',appearances=3,rank=10),None)
        redis = AsyncMock(); redis.get.return_value=None
        with patch.object(common_position_pages,'read_transaction',read_only), \
             patch.object(common_position_pages,'current_snapshot',AsyncMock(return_value=None)):
            result=await common_position_pages.get_common_position_page(redis,cursor)
            self.assertEqual(result['detail'],DISABLED_MESSAGE)
            redis.get.return_value='{"status":"complete","rows":[{"rank":11}]}'
            cached=await common_position_pages.get_common_position_page(redis,cursor)
            self.assertEqual(cached['rows'],[{'rank':11}])
            redis.get.return_value='{"status":"error","detail":"previous failure"}'
            await common_position_pages.get_common_position_page(redis,cursor,retry=True)
        redis.enqueue_job.assert_not_awaited()
        redis.delete.assert_not_awaited()

    def test_configuration_requires_a_valid_boolean(self):
        self.assertFalse(automatic_cache_refresh_enabled())
        with patch.dict(os.environ,{'CHESSISM_AUTO_CACHE_REFRESH':'true'}):
            self.assertTrue(automatic_cache_refresh_enabled())
        with patch.dict(os.environ,{'CHESSISM_AUTO_CACHE_REFRESH':'typo'}):
            with self.assertRaises(ValueError):automatic_cache_refresh_enabled()
