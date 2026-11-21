"""Real private HTTP/API/ARQ/Redis/PostgreSQL/Stockfish integration, no mocks.

Run only inside the marked Stage D stack. Chess.com alone is a controlled HTTP
fixture; no production network, credentials, historical data or GCP are used.
"""
import asyncio
import json
import time
import unittest
from contextlib import suppress

import asyncpg
import httpx

from tests.stage_d_runtime import DATABASE, require_isolation


class StageDApplicationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        require_isolation()
        self.db = await asyncpg.connect(DATABASE.replace('+asyncpg', ''))
        self.addAsyncCleanup(self.db.close)
        marker = await self.db.fetchval("SELECT shobj_description(oid,'pg_database') FROM pg_database WHERE datname=current_database()")
        self.assertEqual(marker, 'stage-d-integration-20261121')
        self.http = httpx.AsyncClient(base_url='http://api:8000', timeout=30)
        self.addAsyncCleanup(self.http.aclose)
        await self.login(self.http, 'alice')

    async def request(self, client, method, path, *, expected=200, **kwargs):
        response = await client.request(method, path, **kwargs)
        self.assertEqual(response.status_code, expected, path+': '+response.text[:1500])
        return response.json()

    async def login(self, client, name):
        await self.request(client, 'POST', '/auth/gate', json={'code': 'synthetic-stage-d-only'})
        body = await self.request(client, 'POST', '/auth/admins/login',
            json={'email': name+'@example.invalid', 'password': 'synthetic-password'})
        self.assertEqual(body['account']['id'], 'stage-d-'+name)

    async def job(self, job_id, *, success):
        deadline = time.monotonic()+90
        while time.monotonic() < deadline:
            body = await self.request(self.http, 'GET', '/jobs/'+job_id)
            if body.get('result') is not None:
                self.assertIs(body['result']['success'], success, json.dumps(body))
                return body
            await asyncio.sleep(.25)
        self.fail('ARQ job did not finish: '+job_id)

    async def test_01_actual_ingestion_extraction_analysis_and_reads(self):
        # This gate starts with a newly initialized database, not already scored fixtures.
        self.assertEqual(await self.db.fetchval('SELECT count(*) FROM game'), 0)
        queued = await self.request(self.http, 'POST', '/games', expected=202,
                                    json={'player_name': 'alice'})
        imported = await self.job(queued['job_id'], success=True)
        self.assertEqual(imported['result']['result']['committed_games'], 1)
        self.assertEqual(await self.db.fetchval('SELECT count(*) FROM game'), 1)
        deadline = time.monotonic()+90
        while not await self.db.fetchval('SELECT fens_done FROM game WHERE link=91001'):
            self.assertLess(time.monotonic(), deadline, 'Queued FEN pipeline did not finish')
            await asyncio.sleep(.25)
        positions = await self.db.fetchval('SELECT count(*) FROM fen')
        self.assertGreater(positions, 0)
        self.assertEqual(await self.db.fetchval('SELECT count(score) FROM fen'), 0)
        self.assertEqual(await self.db.fetchval('SELECT sum(n_games) FROM fen'),
                         await self.db.fetchval('SELECT count(*) FROM game_fen_association'))
        queued = await self.request(self.http, 'POST', '/analysis/run_job', expected=202,
            json={'total_fens_to_process': positions, 'batch_size': 2, 'nodes_limit': 100000})
        await self.job(queued['job_id'], success=True)
        self.assertEqual(await self.db.fetchval('SELECT count(score) FROM fen'), positions)
        self.assertEqual(await self.db.fetchval("SELECT count(*) FROM fen WHERE analysis_source='stockfish' AND analyzed_at IS NOT NULL"), positions)
        self.assertGreater(await self.db.fetchval('SELECT count(*) FROM fen_continuation'), 0)
        for path in ('/games/91001/score', '/players/alice/fen_counts',
                     '/games/alice/summary', '/players/main_characters/top?time_control=rapid&limit=10'):
            await self.request(self.http, 'GET', path)
        # Duplicate ingestion crosses the same HTTP and ARQ boundary and commits no new game.
        queued = await self.request(self.http, 'POST', '/games/update', expected=202,
                                    json={'player_name': 'alice'})
        duplicate = await self.job(queued['job_id'], success=True)
        self.assertEqual(duplicate['result']['result']['committed_games'], 0)
        self.assertEqual(await self.db.fetchval('SELECT count(*) FROM game'), 1)
        self.assertEqual(await self.db.fetchval('SELECT count(*) FROM fen'), positions)

    async def test_02_http_archive_failure_is_failed_arq_and_preserves_commits(self):
        before = await self.db.fetchval('SELECT count(*) FROM game')
        self.assertGreater(before, 0, 'Preservation check requires an earlier committed game')
        async with httpx.AsyncClient(base_url='http://archives:8080') as upstream:
            await self.request(upstream, 'POST', '/control/alice', json={'status': 503})
            try:
                queued = await self.request(self.http, 'POST', '/games/update', expected=202,
                                            json={'player_name': 'alice'})
                failure = await self.job(queued['job_id'], success=False)
                self.assertIn('Incomplete archive download', json.dumps(failure['result']))
                self.assertEqual(await self.db.fetchval('SELECT count(*) FROM game'), before)
            finally:
                await self.request(upstream, 'POST', '/control/alice', json={})

    async def test_03_authentication_sessions_are_independent(self):
        async with httpx.AsyncClient(base_url='http://api:8000') as bob:
            await self.request(bob, 'GET', '/players/current_players', expected=401)
            await self.request(bob, 'POST', '/auth/gate', expected=401, json={'code': 'wrong'})
            await self.login(bob, 'bob')
            self.assertEqual((await self.request(bob, 'GET', '/auth/me'))['account']['id'], 'stage-d-bob')
            self.assertEqual((await self.request(self.http, 'GET', '/auth/me'))['account']['id'], 'stage-d-alice')
            await self.request(self.http, 'POST', '/auth/logout')
            await self.request(self.http, 'GET', '/auth/me', expected=401)
            self.assertEqual((await self.request(bob, 'GET', '/auth/me'))['account']['id'], 'stage-d-bob')

    async def test_04_variant_custom_zero_selfplay_and_repeated_fen_relationships(self):
        from tests.test_archive_download_outcomes import game
        standard = game(91002)
        standard['black']['username'] = 'alice'
        variant = game(91003)
        variant['rules'] = 'chess960'
        custom = game(91004)
        custom['pgn'] = custom['pgn'].split('\n\n')[0] + (
            '\n[SetUp "1"]\n[FEN "8/8/8/8/8/4K3/8/6k1 w - - 0 1"]\n\n'
            '1. Ke4 {[%clk 0:10:00]} Kf2 {[%clk 0:09:59]} 1-0')
        custom['initial_setup'] = '8/8/8/8/8/4K3/8/6k1 w - - 0 1'
        zero = game(91005)
        zero['pgn'] = zero['pgn'].split('\n\n')[0]+'\n\n1-0'
        before = await self.db.fetchval('SELECT count(*) FROM fen')
        async with httpx.AsyncClient(base_url='http://archives:8080') as upstream:
            await self.request(upstream, 'POST', '/control/alice',
                json={'games': [game(91001), standard, variant, custom, zero]})
        queued = await self.request(self.http, 'POST', '/games/update', expected=202,
                                    json={'player_name': 'alice'})
        imported = await self.job(queued['job_id'], success=True)
        self.assertEqual(imported['result']['result']['committed_games'], 4)
        deadline = time.monotonic()+90
        while not await self.db.fetchval('SELECT fens_done FROM game WHERE link=91002'):
            self.assertLess(time.monotonic(), deadline, 'Self-play FEN extraction did not finish')
            await asyncio.sleep(.25)
        self.assertTrue(await self.db.fetchval('SELECT white_player_id=black_player_id FROM game WHERE link=91002'))
        self.assertEqual(await self.db.fetchval('SELECT count(*) FROM game_player WHERE game_link=91002'), 2)
        self.assertFalse(await self.db.fetchval('SELECT is_standard FROM game WHERE link=91003'))
        self.assertFalse(await self.db.fetchval('SELECT is_standard FROM game WHERE link=91004'))
        self.assertEqual(await self.db.fetchval('SELECT n_moves FROM game WHERE link=91005'), 0)
        self.assertFalse(await self.db.fetchval('SELECT bool_or(fens_done OR fens_processing) FROM game WHERE link IN (91003,91004,91005)'))
        self.assertEqual(await self.db.fetchval('SELECT count(*) FROM fen'), before)
        self.assertFalse(await self.db.fetchval('''SELECT EXISTS(SELECT 1 FROM fen f LEFT JOIN
            (SELECT fen_id,count(*) n FROM game_fen_association GROUP BY fen_id) a USING(fen_id)
            WHERE f.n_games<>coalesce(a.n,0))'''))

    async def test_05_selection_database_failure_reaches_arq_without_losing_scores(self):
        from chessism_api.database.postgresql import canonical
        before = await self.db.fetch('SELECT fen_id,score,analysis_source,analyzed_at FROM fen ORDER BY fen_id')
        self.assertTrue(before)
        # Deliberate SQL fault only in the positively marked disposable database.
        await self.db.execute('ALTER TABLE fen RENAME TO stage_d_fault_fen')
        try:
            queued = await self.request(self.http, 'POST', '/analysis/run_job', expected=202,
                json={'total_fens_to_process': 1, 'batch_size': 1, 'nodes_limit': 100000})
            failure = await self.job(queued['job_id'], success=False)
            self.assertIn('fen', json.dumps(failure['result']))
        finally:
            await self.db.execute('ALTER TABLE stage_d_fault_fen RENAME TO fen')
        self.assertEqual(await canonical.validate(self.db), 17)
        self.assertEqual(await self.db.fetch('SELECT fen_id,score,analysis_source,analyzed_at FROM fen ORDER BY fen_id'), before)

    async def test_06_real_redis_attempt_isolation_and_late_engine_updates(self):
        import redis.asyncio as redis
        from chessism_api.operations.analysis import _reset_job_progress, _write_job_progress
        client = redis.Redis(host='redis')
        self.addAsyncCleanup(client.aclose)
        ident = 'stage-d-attempt-isolation'
        ctx = {'redis': client}
        first = await _reset_job_progress(ctx, ident)
        second = await _reset_job_progress(ctx, ident)
        self.assertNotEqual(first, second)
        key = 'chessism:job_progress:'+ident
        fen = await self.db.fetchval('SELECT fen FROM fen ORDER BY fen_id LIMIT 1')
        async with httpx.AsyncClient(base_url='http://stockfish-service:9999', timeout=30) as engine:
            payload = {'fens': [fen], 'nodes_limit': 1000, 'multipv': 1,
                       'progress_job_id': ident, 'progress_attempt_id': first, 'progress_total': 1}
            await self.request(engine, 'POST', '/analyze', json=payload)
            self.assertIsNone(await client.get(key))
            self.assertEqual(await client.scard('chessism:job_progress_fens:'+ident), 0)
            for phase in ('processing', 'complete'):
                await _write_job_progress(ctx, ident, attempt_id=second, total=1,
                                          processed=0, failed=0, phase=phase)
                before = await client.get(key)
                await self.request(engine, 'POST', '/analyze', json=payload)
                self.assertEqual(await client.get(key), before)
            payload['progress_attempt_id'] = second
            await self.request(engine, 'POST', '/analyze', json=payload)
            self.assertEqual(json.loads(await client.get(key))['phase'], 'complete')

    async def test_07_real_engine_disconnect_releases_worker(self):
        async with httpx.AsyncClient(base_url='http://stockfish-service:9999', timeout=30) as engine:
            fen = await self.db.fetchval('SELECT fen FROM fen ORDER BY fen_id LIMIT 1')
            request = asyncio.create_task(engine.post('/analyze', json={
                'fens': [fen], 'nodes_limit': 100000000, 'multipv': 4}))
            try:
                deadline = time.monotonic()+10
                while (await self.request(engine, 'GET', '/status'))['workers']['busy'] == 0:
                    self.assertLess(time.monotonic(), deadline, 'Engine request never acquired a worker')
                    self.assertFalse(request.done(), 'Long request ended before cancellation')
                    await asyncio.sleep(.05)
            finally:
                request.cancel()
                with suppress(asyncio.CancelledError):
                    await request
            deadline = time.monotonic()+15
            while (await self.request(engine, 'GET', '/status'))['workers']['busy']:
                self.assertLess(time.monotonic(), deadline, 'Disconnected request leaked its worker')
                await asyncio.sleep(.1)

    async def test_08_frozen_game_preview_confirms_exact_selection(self):
        from tests.test_archive_download_outcomes import game
        import redis.asyncio as redis
        row = game(91006)
        row['pgn'] = row['pgn'].replace(' 1-0', ' 2. Nf3 {[%clk 0:09:58]} Nc6 {[%clk 0:09:57]} 1-0')
        async with httpx.AsyncClient(base_url='http://archives:8080') as upstream:
            await self.request(upstream, 'POST', '/control/alice', json={'games': [row]})
        queued = await self.request(self.http, 'POST', '/games/update', expected=202, json={'player_name': 'alice'})
        await self.job(queued['job_id'], success=True)
        deadline = time.monotonic()+90
        while not await self.db.fetchval('SELECT fens_done FROM game WHERE link=91006'):
            self.assertLess(time.monotonic(), deadline)
            await asyncio.sleep(.25)
        preview = await self.request(self.http, 'POST', '/analysis/player_games/preview',
            json={'player_name': 'alice', 'selection_mode': 'latest', 'game_limit': 1})
        self.assertGreater(preview['fens_to_analyze'], 0)
        client = redis.Redis(host='redis')
        self.addAsyncCleanup(client.aclose)
        plan = json.loads(await client.get('chessism:player_game_analysis_plan:'+preview['plan_id']))
        self.assertEqual(plan['game_links'], [91006])
        queued = await self.request(self.http, 'POST', '/analysis/player_games/run_job', expected=202,
            json={'plan_id': preview['plan_id'], 'batch_size': 2, 'cool_off': 0})
        await self.job(queued['job_id'], success=True)
        self.assertEqual(await self.db.fetchval('SELECT count(*) FROM fen WHERE score IS NULL'), 0)
        await self.request(self.http, 'POST', '/analysis/player_games/run_job', expected=404,
                           json={'plan_id': 'nonexistent-stage-d-preview'})

    async def test_09_partial_and_malformed_archives_do_not_commit_games(self):
        from datetime import datetime, timezone
        from tests.test_archive_download_outcomes import game
        row = game(91090)
        row['white']['username'] = 'partial'
        before = await self.db.fetchval('SELECT count(*) FROM game')
        async with httpx.AsyncClient(base_url='http://archives:8080') as upstream:
            for mode in ({'joined_previous_month': True, 'games': [row],
                          'status_by_month': {str(datetime.now(timezone.utc).month): 503}},
                         {'malformed': True}):
                await self.request(upstream, 'POST', '/control/partial', json=mode)
                queued = await self.request(self.http, 'POST', '/games', expected=202,
                                            json={'player_name': 'partial'})
                await self.job(queued['job_id'], success=False)
                self.assertEqual(await self.db.fetchval('SELECT count(*) FROM game'), before)
                self.assertFalse(await self.db.fetchval('SELECT EXISTS(SELECT 1 FROM game WHERE link=91090)'))

    async def test_10_synthetic_raw_score_and_tablebase_metadata_remain_exact(self):
        rows = [('7k/6Q1/6K1/8/8/8/8/8 b - -', 19999, 'stockfish', None, None),
                ('8/8/8/8/8/4K3/8/6k1 w - -', 0, 'tablebase', 0, 0),
                ('7k/8/6K1/8/8/8/8/R7 w - -', -2147483648, 'stockfish', None, None),
                ('7k/8/6K1/8/8/8/8/R7 b - -', 2147483647, 'stockfish', None, None)]
        async with self.db.transaction():
            await self.db.executemany('''INSERT INTO fen(fen,score,analysis_source,tablebase_wdl,tablebase_dtz,analyzed_at)
                VALUES($1,$2,$3,$4,$5,clock_timestamp())''', rows)
        for fen, score, source, wdl, dtz in rows:
            record = await self.db.fetchrow('SELECT score,analysis_source,tablebase_wdl,tablebase_dtz FROM fen WHERE fen=$1', fen)
            self.assertEqual(tuple(record), (score, source, wdl, dtz))
        with self.assertRaises(asyncpg.UniqueViolationError):
            await self.db.execute('INSERT INTO fen(fen) VALUES($1)', rows[0][0])
        with self.assertRaises(asyncpg.CheckViolationError):
            await self.db.execute('''INSERT INTO game_fen_association(game_link,fen_id,n_move,is_white)
                SELECT 91003,fen_id,0,true FROM fen WHERE fen=$1''', rows[0][0])


if __name__ == '__main__':
    unittest.main(verbosity=2)
