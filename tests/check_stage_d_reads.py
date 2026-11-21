"""Actual authenticated analytics/research/export requests on the Stage D corpus."""
import asyncio
import hashlib
import io
import sys
import unittest
import uuid

import httpx
import pyarrow.parquet as pq

from tests import check_stage_d_application as application


class StageDReadTests(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = application.StageDApplicationTests.asyncSetUp
    request = application.StageDApplicationTests.request
    login = application.StageDApplicationTests.login

    async def test_analytics_pagination_and_research_preview(self):
        prefix = '/players/alice/analysis/behavioural/catalog?kind=opponents&limit=1'
        first = await self.request(self.http, 'GET', prefix+'&page=1')
        beyond = await self.request(self.http, 'GET', prefix+'&page=100')
        self.assertEqual(len(first['rows']), 1)
        self.assertGreater(first['rows'][0]['games'], 1)
        self.assertEqual(first['rows'][0]['rank'], 1)
        self.assertEqual(beyond['rows'], [])
        self.assertEqual(beyond['pagination']['page'], 100)
        self.assertFalse(beyond['pagination']['has_more'])
        self.assertEqual(first['total_games'], beyond['total_games'])
        definition = {'name': 'Synthetic Stage D', 'row_type': 'game_player',
                      'feature_columns': ['rating', 'opponent_rating'],
                      'label_columns': [], 'filters': {'players': ['alice'], 'max_rows': 100}}
        preview = await self.request(self.http, 'POST', '/research/matrices/preview', json=definition)
        self.assertTrue(preview['rows'], preview)
        saved = await self.request(self.http, 'POST', '/research/matrices',
                                   expected=201, json=definition)
        recipe = {'name': 'Synthetic relationship', 'matrix_definition_id': saved['id'],
                  'columns': ['rating', 'opponent_rating'], 'x': 'rating', 'y': 'opponent_rating', 'max_rows': 100}
        result = await self.request(self.http, 'POST', '/research/algorithms/preflight', json=recipe)
        self.assertFalse(result['materialized'])
        self.assertEqual(result['backend'], 'numpy_cpu')
        saved_algorithm = await self.request(self.http, 'POST', '/research/algorithms/definitions',
                                             expected=201, json=recipe)
        self.assertEqual(saved_algorithm['name'], recipe['name'])
        self.assertEqual(await self.db.fetchval('SELECT created_by FROM algorithm_definition WHERE id=$1',
                                                saved_algorithm['id']), 'stage-d-alice')

    async def test_export_preview_arq_parquet_and_owner_isolation(self):
        token = 'chx_'+uuid.uuid4().hex
        client_id = uuid.uuid4().hex
        await self.db.execute('''INSERT INTO export_client
            (id,name,token_hash,allowed_sources,max_rows,expires_at)
            VALUES($1,'Stage D',$2,ARRAY['positions'],100,now()+interval '1 hour')''',
            client_id, hashlib.sha256(token.encode()).hexdigest())
        async with httpx.AsyncClient(base_url='http://api:8000') as client:
            await self.request(client, 'GET', '/exports/v1/catalog', expected=401)
            client.headers['Authorization'] = 'Bearer '+token
            spec = {'source': 'positions', 'select': ['fen_id', 'score_cp'], 'limit': 100}
            preview = await self.request(client, 'POST', '/exports/v1/preview', json=spec)
            expected = [list(row) for row in await self.db.fetch('SELECT fen_id,score FROM fen ORDER BY fen_id')]
            self.assertEqual(preview['rows'], expected)
            self.assertIn(-2147483648, [row[1] for row in preview['rows']])
            await self.request(client, 'POST', '/exports/v1/preview', expected=403,
                               json={'source': 'games', 'select': ['game_id'], 'limit': 100})
            key = uuid.uuid4().hex
            job = await self.request(client, 'POST', '/exports/v1', expected=202,
                                     headers={'Idempotency-Key': key}, json=spec)
            repeated = await self.request(client, 'POST', '/exports/v1', expected=202,
                                          headers={'Idempotency-Key': key}, json=spec)
            self.assertEqual(job['id'], repeated['id'])
            # Run the real isolated ARQ export worker in this container so its
            # tmpfs artifact directory is shared with the API, never host data.
            worker = await asyncio.create_subprocess_exec(sys.executable, '-B', '-m', 'arq',
                'chessism_api.operations.exports.jobs.WorkerSettings', '--burst',
                stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT)
            try:
                output, _ = await asyncio.wait_for(worker.communicate(), 30)
            finally:
                if worker.returncode is None:
                    worker.terminate()
                    await worker.wait()
            self.assertEqual(worker.returncode, 0, output.decode())
            result = await self.request(client, 'GET', '/exports/v1/'+job['id'])
            self.assertEqual(result['status'], 'complete', result)
            artifact = await client.get('/exports/v1/'+job['id']+'/file')
            self.assertEqual(artifact.status_code, 200, artifact.text[:200] if artifact.status_code != 200 else '')
            self.assertEqual(hashlib.sha256(artifact.content).hexdigest(), result['file_sha256'])
            table = pq.read_table(io.BytesIO(artifact.content))
            self.assertEqual(list(zip(table['fen_id'].to_pylist(), table['score_cp'].to_pylist())),
                             [tuple(row) for row in expected])
            other_token = 'chx_'+uuid.uuid4().hex
            await self.db.execute('''INSERT INTO export_client
                (id,name,token_hash,allowed_sources,max_rows,expires_at)
                VALUES($1,'Other Stage D',$2,ARRAY['positions'],100,now()+interval '1 hour')''',
                uuid.uuid4().hex, hashlib.sha256(other_token.encode()).hexdigest())
            await self.request(client, 'GET', '/exports/v1/'+job['id']+'/manifest',
                               headers={'Authorization': 'Bearer '+other_token}, expected=404)
            await self.db.execute('UPDATE export_client SET revoked_at=now() WHERE id=$1', client_id)
            await self.request(client, 'GET', '/exports/v1/'+job['id']+'/manifest', expected=401)
