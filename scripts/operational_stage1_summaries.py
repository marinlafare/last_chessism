"""Bounded preparation of the isolated canonical candidate; no engine or ARQ jobs.

Uses existing application refreshes and revision-aware queue acknowledgement.
The helper has no FEN/account write privileges, Docker socket or source volume.
"""
import argparse
import asyncio
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time

REPO = Path('/home/jon/Desktop/workshop/last_chessism')
DATABASE = 'chessism_canonical_stage_d_20261120_retry'
DOCKER = ['docker', '--host', 'unix:///var/run/docker.sock']
IMAGE = 'sha256:de8cb01ecfc6059d896ff1866ebbb2a886d7fa87920607b52158371789d1d5dc'
NETWORK = 'chessism-v1-local_candidate'
PG = 'chessism-v1-local-pg-1'
CONTAINER = 'chessism-v1-stage1-summaries'
BATCH = 500
FREE_FLOOR = 80 * 1024**3


def save(path, data):
    temporary = path.with_suffix('.tmp')
    with temporary.open('w') as output:
        json.dump(data, output, indent=2, default=str)
        output.write('\n')
        output.flush()
        os.fsync(output.fileno())
    temporary.replace(path)


def require_space(evidence):
    free = shutil.disk_usage(evidence).free
    if free < FREE_FLOOR:
        raise RuntimeError('80 GiB free-space floor reached; committed batches retained')
    return free


async def inside(phase, evidence):
    from sqlalchemy import text
    from sqlalchemy.ext.asyncio import async_sessionmaker
    from chessism_api.database.postgresql.runtime import bind_runtime_engine
    from chessism_api.database.postgresql.transactions import read_transaction, write_transaction, driver_connection
    from chessism_api.database.postgresql import summary_refresh
    from chessism_api.operations.game_analysis_summary import refresh_game_analysis_summary

    password = Path('/run/secrets/pg_password').read_text().strip()
    engine = await bind_runtime_engine(f'postgresql+asyncpg://chessism_candidate:{password}@pg/{DATABASE}',
        connect_args={'server_settings':{'plan_cache_mode':'force_custom_plan',
                                        'application_name':'chessism-operational-stage1'}})
    factory = async_sessionmaker(engine)
    started = time.time()
    progress = {'phase': phase, 'phase_started_at': started}

    def update(**values):
        progress.update(values, checked_at=time.time(), free_bytes=require_space(evidence))
        save(evidence / 'progress.json', progress)

    async def fetch(query, **params):
        async with read_transaction(factory) as session:
            return [dict(row) for row in (await session.execute(text(query), params)).mappings()]

    async def refresh(links):
        # Capture the exact queue revisions before publishing either projection.
        captured = await fetch('SELECT game_link,revision FROM public.fen_summary_refresh WHERE game_link=ANY(CAST(:links AS bigint[]))', links=links)
        await refresh_game_analysis_summary(links, factory=factory)
        async with write_transaction(factory) as session:
            await summary_refresh.finish_batch(await driver_connection(session), captured)

    async def raw_sample(link):
        return await fetch('''SELECT to_jsonb(f) AS record FROM public.fen f WHERE fen_id IN (
            SELECT DISTINCT fen_id FROM public.game_fen_association WHERE game_link=:link
            ORDER BY fen_id LIMIT 8) ORDER BY fen_id''',link=link)

    try:
        identity = (await fetch("""SELECT current_database() AS database,current_user AS role,
            (SELECT count(*) FROM public.account WHERE is_active) AS active_accounts,
            has_any_column_privilege('public.fen','UPDATE') AS fen_write,
            has_any_column_privilege('public.account','UPDATE') AS account_write,
            (SELECT manual FROM public.cuda_summary_control WHERE id) AS manual"""))[0]
        if identity != {'database':DATABASE,'role':'chessism_candidate','active_accounts':0,
                        'fen_write':False,'account_write':False,'manual':False}:
            raise RuntimeError('Candidate identity, access restrictions or CPU summary mode mismatch')

        if phase == 'probe':
            link = (await fetch('SELECT game_link FROM public.game_fen_association ORDER BY game_link LIMIT 1'))[0]['game_link']
            sample_sql = """SELECT to_jsonb(f) AS record FROM public.fen f
                WHERE fen_id IN (SELECT fen_id FROM public.game_fen_association WHERE game_link=:link LIMIT 8)
                ORDER BY fen_id"""
            before = await fetch(sample_sql, link=link)
            await asyncio.wait_for(refresh([link]), timeout=120)
            after = await fetch(sample_sql, link=link)
            if before != after:
                raise RuntimeError('Raw FEN records changed during the probe')
            coverage = await fetch('SELECT * FROM public.game_analysis_coverage WHERE link=:link', link=link)
            if not coverage:
                raise RuntimeError('Probe did not publish source game coverage')
            sides = await fetch('SELECT is_white,analyzed_player_moves,game_efficiency FROM public.game_player_engine_summary WHERE game_link=:link ORDER BY is_white', link=link)
            # Verify permission denial with a no-row statement, leaving no writes.
            from sqlalchemy.exc import DBAPIError
            try:
                async with write_transaction(factory) as session:
                    await session.execute(text('UPDATE public.fen SET score=score WHERE false'))
            except DBAPIError as error:
                if getattr(error.orig, 'sqlstate', None) != '42501':
                    raise
            else:
                raise RuntimeError('Raw score write was unexpectedly permitted')
            save(evidence / 'probe.json', {'identity':identity,'game_link':link,
                'coverage':coverage, 'engine_sides':sides,
                'raw_sample_sha256':hashlib.sha256(json.dumps(before,sort_keys=True).encode()).hexdigest(),
                'raw_sample_unchanged':True,'raw_write_rejected':True})
            print('Schema 17, restricted login and one real coverage/engine refresh passed.', flush=True)
            return

        if phase == 'games':
            totals = (await fetch('SELECT count(*) AS games,max(link) AS maximum FROM public.game'))[0]
            baseline = evidence / 'raw-sample-before.json'
            if not baseline.exists():
                sample_link=(await fetch('SELECT game_link FROM public.game_fen_association ORDER BY game_link LIMIT 1'))[0]['game_link']
                save(baseline,{'game_link':sample_link,'rows':await raw_sample(sample_link)})
            checkpoint = evidence / 'games-checkpoint.json'
            state = json.loads(checkpoint.read_text()) if checkpoint.exists() else {'cursor':0,'processed':0}
            resumed = state['processed']
            update(phase='Game coverage and player engine summaries', total=totals['games'], **state)
            while True:
                require_space(evidence)
                links = [r['link'] for r in await fetch('SELECT link FROM public.game WHERE link>:cursor ORDER BY link LIMIT :limit', cursor=state['cursor'], limit=BATCH)]
                if not links:
                    break
                batch_started = time.time()
                await refresh(links)
                state.update(cursor=links[-1], processed=state['processed']+len(links))
                save(checkpoint, state)
                with (evidence / 'batches.jsonl').open('a') as log:
                    log.write(json.dumps({**state,'games':len(links),'seconds':time.time()-batch_started})+'\n')
                update(**state, games_per_second=(state['processed']-resumed)/(time.time()-started))
            if state['processed'] != totals['games']:
                raise RuntimeError('Committed game count differs from the source census')
            save(evidence / 'games-result.json', {**state,'total':totals['games'],'finished_at':time.time()})
            return

        from chessism_api.operations.global_summaries import refresh_database_summary, refresh_fen_pipeline_summary
        from chessism_api.operations.mode_summary import refresh_main_character_mode_summary
        from chessism_api.operations.scored_rating_summary import refresh_scored_rating_summary
        results = {}
        for name, operation in (
            ('Global game, FEN and scored-position totals', refresh_database_summary),
            ('Pipeline totals', refresh_fen_pipeline_summary),
            ('Ranking and mode projections', refresh_main_character_mode_summary),
            ('Scored-rating chart', refresh_scored_rating_summary),
        ):
            update(phase=name)
            result = await operation(session_factory=factory)
            if name == 'Scored-rating chart':
                result = {'rating_basis':result['rating_basis'], 'groups':result['groups'],
                          'rating_points':len(result['ratings'])}
            results[name] = result
            save(evidence / 'global-results.json', results)

        update(phase='Source/projection reconciliation and representative reads')
        counts = (await fetch('''SELECT
            (SELECT count(*) FROM public.game_analysis_coverage) AS coverage_games,
            (SELECT sum(total_positions) FROM public.game_analysis_coverage) AS associated_positions,
            (SELECT count(*) FROM public.game g WHERE EXISTS(SELECT 1 FROM public.game_fen_association a WHERE a.game_link=g.link)) AS source_games_with_positions,
            (SELECT count(*) FROM public.game g WHERE EXISTS(SELECT 1 FROM public.game_fen_association a WHERE a.game_link=g.link)
                AND NOT EXISTS(SELECT 1 FROM public.game_analysis_coverage c WHERE c.link=g.link)) AS missing_coverage,
            (SELECT count(*) FROM public.game_analysis_coverage c WHERE NOT EXISTS(
                SELECT 1 FROM public.game_fen_association a WHERE a.game_link=c.link)) AS unexpected_coverage,
            (SELECT count(*) FROM public.fen_summary_refresh) AS pending_refreshes,
            (SELECT count(*) FROM public.game_player_engine_summary) AS engine_sides,
            (SELECT count(*) FROM public.game_player gp JOIN public.game g ON g.link=gp.game_link
                JOIN public.game_analysis_coverage c ON c.link=g.link
                WHERE g.is_standard AND g.n_moves>0 AND c.is_fully_analyzed AND c.total_positions>0) AS expected_engine_sides,
            (SELECT count(*) FROM public.game_player gp JOIN public.game g ON g.link=gp.game_link
                JOIN public.game_analysis_coverage c ON c.link=g.link
                WHERE g.is_standard AND g.n_moves>0 AND c.is_fully_analyzed AND c.total_positions>0
                AND NOT EXISTS(SELECT 1 FROM public.game_player_engine_summary e
                    WHERE e.game_link=gp.game_link AND e.is_white=gp.is_white)) AS missing_engine_sides,
            (SELECT count(*) FROM public.account WHERE is_active) AS active_accounts'''))[0]
        if counts['coverage_games'] != counts['source_games_with_positions'] or counts['associated_positions'] != 95484935:
            raise RuntimeError('Coverage differs from imported source relationships')
        if counts['missing_coverage'] or counts['unexpected_coverage'] or counts['missing_engine_sides']:
            raise RuntimeError('Source/projection identity reconciliation failed')
        if counts['pending_refreshes'] or counts['engine_sides'] != counts['expected_engine_sides'] or counts['active_accounts']:
            raise RuntimeError('Queue, per-side projections or disabled accounts mismatch')
        totals = (await fetch('SELECT * FROM public.scored_position_summary WHERE id=1'))[0]
        if totals['total_positions'] != 77981967 or totals['analyzed_fens'] != 75408203 or totals['score_sum'] != 2531014333:
            raise RuntimeError('FEN aggregates differ from verified historical import')
        baseline=json.loads((evidence/'raw-sample-before.json').read_text())
        if await raw_sample(baseline['game_link']) != baseline['rows']:
            raise RuntimeError('Raw FEN sample or provenance changed during preparation')
        from chessism_api.database.postgresql import game_analysis_reads, player_game_reads, dashboard_reads
        async with read_transaction(factory) as session:
            page = await game_analysis_reads.coverage_page(session, 'all', 1, 3)
            ranking = await dashboard_reads.ranked_players(session, 'rapid', 3, 'all')
            if not page['rows'] or not ranking:
                raise RuntimeError('Representative historical page or ranking is empty')
            player = ranking[0]['player_name']
            statistics = await player_game_reads.summary(session, player)
            games = await player_game_reads.games(session, player, limit=3, offset=0)
            if not games or statistics['total_games'] <= 0:
                raise RuntimeError('Representative historical player has missing source data')
        save(evidence / 'verification.json', {'counts':counts, 'fen_totals':totals,
            'coverage_page_rows':len(page['rows']), 'ranked_players':len(ranking),
            'representative_player':player,'player_statistics':statistics,
            'player_game_rows':len(games), 'raw_sample_and_provenance_unchanged':True,
            'deferred':['CUDA research','Neo4j graph',
                'complete Stockfish histograms','optional metadata/homepage warming']})
        update(phase='Required summary preparation verified')
    finally:
        await engine.dispose()


def host(evidence, phase):
    if Path.cwd().resolve() != REPO:
        raise ValueError('Wrong repository')
    evidence.mkdir(parents=True, exist_ok=True)
    status = evidence / 'status.json'
    if status.exists():
        raise ValueError('Existing attempt evidence; automatic overwrite refused')
    state = {'started_at':time.time(),'pid':os.getpid(),'status':'running','stage':'Preflight'}
    save(status,state)

    def step(name, filename, args):
        state.update(stage=name,stage_started_at=time.time())
        save(status,state)
        start=time.time()
        with (evidence/filename).open('x') as log:
            result=subprocess.run(args,stdout=log,stderr=subprocess.STDOUT)
        with (evidence/'commands.jsonl').open('a') as log:
            log.write(json.dumps({'stage':name,'command':args,'started_at':start,
                'finished_at':time.time(),'exit_code':result.returncode,'log':filename})+'\n')
        if result.returncode:
            raise RuntimeError(f'{name} failed (exit {result.returncode}); see {filename}')

    def helper(inside_phase):
        return DOCKER+['run','--rm','--pull','never','--name',CONTAINER,
            '--label','chessism.owner=operational-stage1','--network',NETWORK,
            '--read-only','--user',f'{os.getuid()}:{os.getgid()}', '--cpus','2','--memory','4g',
            '--stop-signal','SIGINT','--stop-timeout','300','--tmpfs','/tmp:rw,nosuid,size=128m',
            '--mount',f'type=bind,src={REPO / "scripts/operational_stage1_summaries.py"},dst=/operation.py,readonly',
            '--mount',f'type=bind,src={evidence},dst=/evidence',
            '--mount',f'type=bind,src={REPO / ".local-secrets/operational-stage1/password"},dst=/run/secrets/pg_password,readonly',
            '--env','PYTHONPATH=/app','--env','PYTHONDONTWRITEBYTECODE=1',
            '--env','OPENBLAS_NUM_THREADS=1','--env','OMP_NUM_THREADS=1',
            '--entrypoint','python',IMAGE,'-B','/operation.py','--inside',inside_phase,'--evidence','/evidence']

    def analyze(tables):
        return DOCKER+['exec','--user','postgres',PG,'psql','-X','-q','-v','ON_ERROR_STOP=1',
                      '-U','stage_d_target_admin','-d',DATABASE,'-c','ANALYZE '+','.join('public.'+t for t in tables)+';']
    try:
        require_space(evidence)
        details=json.loads(subprocess.check_output(DOCKER+['inspect',PG],text=True))[0]
        if details['Config']['Labels'].get('com.docker.compose.project')!='chessism-v1-local':
            raise ValueError('Unexpected PostgreSQL owner')
        if not any(m.get('Name')=='chessism_v1_operational_pg' for m in details['Mounts']):
            raise ValueError('Unexpected PostgreSQL volume')
        if phase=='probe':
            step('Restricted-role schema and single-game probe','probe.log',helper('probe'))
        else:
            step('1/4 — Analyze source relations','analyze-source.log',analyze([
                'player','game','game_mode','fen','game_fen_association','fen_summary_refresh']))
            step('2/4 — Bounded coverage and engine summaries','games.log',helper('games'))
            step('3/4 — Analyze refreshed projections','analyze-projections.log',analyze([
                'game_analysis_coverage','game_player_engine_summary','fen_summary_refresh']))
            step('4/4 — Global summaries and reconciliation','finish.log',helper('finish'))
        state.update(status='finished',exit_code=0,stage='Probe passed' if phase=='probe' else 'Required summaries verified — final Stage 1 evidence review pending')
    except Exception as error:
        state.update(status='failed',exit_code=1,message=str(error))
    state['finished_at']=time.time()
    save(status,state)
    return state['exit_code']


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--inside',choices=['probe','games','finish'])
    parser.add_argument('--phase',choices=['probe','rebuild'],default='probe')
    parser.add_argument('--evidence',type=Path,required=True)
    args=parser.parse_args()
    if args.inside:
        asyncio.run(inside(args.inside,args.evidence))
    else:
        raise SystemExit(host(args.evidence.resolve(),args.phase))
