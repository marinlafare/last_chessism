"""One-time historical-to-canonical import into an empty isolated target.

The caller supplies both connections and owns their lifetime. This operation owns
one read-only source snapshot and bounded target transactions. A failed import
leaves a visibly incomplete disposable target; it never repairs or resumes one.
There are no application imports of this tool and no historical runtime adapter.
"""
import json
from pathlib import Path

from chessism_api.database.postgresql import canonical


BATCH_SIZE = 20_000
IMPORT_LOCK = 6975310202
ECO_PREFIX = 'https://www.chess.com/openings/'
PLAYER = 'id player_name name url title avatar followers country location timezone timezone_source joined status is_streamer twitch_url verified league deleted_at'.split()
STATS = ('player_id last_updated chess_rapid_last_rating chess_rapid_best_rating chess_rapid_games '
         'chess_rapid_wins chess_rapid_losses chess_rapid_draws chess_rapid_last_percentile '
         'chess_blitz_last_rating chess_blitz_best_rating chess_blitz_games chess_blitz_wins '
         'chess_blitz_losses chess_blitz_draws chess_blitz_last_percentile chess_bullet_last_rating '
         'chess_bullet_best_rating chess_bullet_games chess_bullet_wins chess_bullet_losses '
         'chess_bullet_draws chess_bullet_last_percentile fide puzzle_rush_best_score '
         'tactics_highest_rating tactics_lowest_rating').split()
GAME = ('link white_player_id black_player_id mode_id played_at white_elo black_elo white_result '
        'black_result white_str_result black_str_result time_control eco time_elapsed n_moves '
        'rules initial_setup fens_done fens_processing').split()
MOVE = 'link n_move white_move black_move white_reaction_time black_reaction_time white_time_left black_time_left'.split()
FEN = ('fen_id fen n_games moves_counter next_moves score wdl_win wdl_draw wdl_loss piece_count '
       'analysis_source tablebase_wdl tablebase_dtz analyzed_at').split()
ACCOUNT = 'id name email password_hash chess_com_nickname role is_active created_at updated_at last_login_at'.split()
SUPPORT = {
    'appearance_preset': 'id name name_key schema_version created_by updated_at',
    'appearance_override': 'preset_id scope target property color_value number_value text_value',
    'appearance_setting': 'id revision active_preset_id',
    'matrix_definition': 'id name row_type config created_by created_at',
    'algorithm_definition': 'id name matrix_definition_id config created_by created_at',
    'algorithm_run': 'id definition_id name config status cancel_requested progress result error created_by created_at started_at finished_at',
    'coefficient_research_experiment': 'id status job_id created_by config dataset_summary result error decision decision_config decision_notes created_at started_at finished_at decided_at',
    'opening_book_move': 'position_key move_uci result_position_key opening_labels source_revision importer_version imported_at',
}
TERMINAL = "status IN ('complete','failed','cancelled')"


def write_json(path, data):
    temporary = path.with_suffix('.tmp')
    temporary.write_text(json.dumps(data, indent=2, default=str) + '\n')
    temporary.replace(path)


def game_audit_sql(schema):
    # schema is chosen only from the two hard-coded source schemas below.
    return f'''SELECT g.link,array_remove(ARRAY[
        CASE WHEN g.link<=0 THEN 'invalid_identity' END,
        CASE WHEN g.time_elapsed<0 THEN 'negative_duration' END,
        CASE WHEN g.n_moves<0 THEN 'negative_move_count' END,
        CASE WHEN g.played_at IS NULL THEN 'missing_played_at' END,
        CASE WHEN g.white_result NOT IN (0,0.5,1) OR g.black_result NOT IN (0,0.5,1)
             THEN 'invalid_result' END,
        CASE WHEN g.n_moves<>coalesce(m.moves,0) OR
             (g.n_moves>0 AND (m.first<>1 OR m.last<>g.n_moves)) THEN 'incomplete_moves' END
        ],NULL) AS reasons
        FROM {schema}.game g LEFT JOIN (SELECT link,count(*) AS moves,min(n_move) AS first,
            max(n_move) AS last FROM {schema}.moves GROUP BY link) m USING(link)'''


async def audit_source(source):
    release = await source.fetch('SELECT version,application_ready,rehearsal_only FROM public.relational_storage_release')
    if [tuple(row) for row in release] != [('relational_v3', True, False)]:
        raise ValueError('Expected the verified relational_v3 historical source')
    if await source.fetchval('''SELECT EXISTS(SELECT 1 FROM public.game g
            JOIN chessism_archive.game a USING(link))'''):
        raise ValueError('Overlapping historical game identities; no precedence can be inferred')
    if await source.fetchval("SELECT EXISTS(SELECT 1 FROM public.player WHERE player_name<>lower(btrim(player_name)) OR player_name='')"):
        raise ValueError('Historical player identities need explicit resolution')
    if await source.fetchval('''SELECT EXISTS(SELECT 1 FROM chessism_archive.game a
        LEFT JOIN public.player w ON w.player_name=a.white LEFT JOIN public.player b ON b.player_name=a.black
        LEFT JOIN public.game_mode m ON m.name=a.mode
        WHERE w.id IS NULL OR b.id IS NULL OR (a.mode IS NOT NULL AND m.id IS NULL))'''):
        raise ValueError('Archived game ownership or mode cannot be resolved')
    sources = {row['analysis_source'] for row in await source.fetch('SELECT DISTINCT analysis_source FROM public.fen')}
    if sources - {None, 'stockfish', 'stockfish_legacy_assumed', 'tablebase', 'tablebase_unavailable'}:
        raise ValueError('Unknown historical evaluation provenance; explicit mapping required')
    rejected = {}
    for schema in ('public', 'chessism_archive'):
        rows = await source.fetch('SELECT * FROM (' + game_audit_sql(schema) + ') audit WHERE cardinality(reasons)>0 ORDER BY link')
        rejected[schema] = [dict(row) for row in rows]
    return rejected


def datasets(rejected):
    """Fixed, reviewable mappings. Retain numeric identities and native score units."""
    public = [row['link'] for row in rejected['public']]
    archived = [row['link'] for row in rejected['chessism_archive']]
    def direct(table, columns, *, where='', expressions=None):
        fields = columns.split() if isinstance(columns, str) else columns
        expressions = expressions or {}
        return (table, table, fields, 'SELECT ' + ','.join(expressions.get(c, c) + ' AS ' + c for c in fields)
                + ' FROM public.' + table + (' WHERE ' + where if where else ''), [])
    result = [direct('player', PLAYER), direct('player_stats', STATS), direct('game_mode', 'id name')]
    shared = '''g.played_at,g.white_elo,g.black_elo,g.white_result,g.black_result,g.white_str_result,
        g.black_str_result,g.time_control'''
    result.extend([
        ('standard_games', 'game', GAME, f'''SELECT g.link,g.white_player_id,g.black_player_id,g.mode_id,{shared},
            CASE WHEN g.eco='no_eco' THEN g.eco ELSE '{ECO_PREFIX}'||g.eco END,
            g.time_elapsed::float8,g.n_moves,'chess'::text,NULL::text,
            g.fens_done AND g.n_moves>0,false FROM public.game g WHERE NOT(g.link=ANY($1::bigint[]))''', [public]),
        ('archived_games', 'game', GAME, f'''SELECT g.link,w.id,b.id,m.id,{shared},g.eco,g.time_elapsed::float8,
            g.n_moves,g.rules,g.initial_setup,false,false FROM chessism_archive.game g
            JOIN public.player w ON w.player_name=g.white JOIN public.player b ON b.player_name=g.black
            LEFT JOIN public.game_mode m ON m.name=g.mode WHERE NOT(g.link=ANY($1::bigint[]))''', [archived]),
        ('standard_moves', 'moves', MOVE, 'SELECT '+','.join(MOVE)+' FROM public.moves WHERE NOT(link=ANY($1::bigint[]))', [public]),
        ('archived_moves', 'moves', MOVE, 'SELECT '+','.join(MOVE)+' FROM chessism_archive.moves WHERE NOT(link=ANY($1::bigint[]))', [archived]),
        direct('opening_sequence', 'id opening'),
        ('game_opening', 'game_opening', 'link n_moves opening_id'.split(),
         'SELECT link,n_moves,opening_id FROM public.game_opening WHERE NOT(link=ANY($1::bigint[]))', [public]),
        direct('months', 'player_id year month n_games'),
        ('fen', 'fen', FEN, '''SELECT f.fen_id,f.fen,f.n_games-coalesce(excluded.occurrences,0),
            f.moves_counter,f.next_moves,f.score,f.wdl_win,f.wdl_draw,f.wdl_loss,f.piece_count,
            nullif(f.analysis_source,'stockfish_legacy_assumed'),f.tablebase_wdl,f.tablebase_dtz,f.analyzed_at
            FROM public.fen f LEFT JOIN (SELECT fen_id,count(*) AS occurrences FROM public.game_fen_association
                WHERE game_link=ANY($1::bigint[]) GROUP BY fen_id) excluded USING(fen_id)''', [public]),
        direct('fen_continuation', 'fen_id rank move score'),
        ('game_fen_association', 'game_fen_association', 'game_link fen_id n_move is_white'.split(),
         'SELECT game_link,fen_id,n_move,is_white FROM public.game_fen_association WHERE NOT(game_link=ANY($1::bigint[]))', [public]),
        direct('account', ACCOUNT, expressions={'password_hash':"'!historical-account-disabled!'::text", 'is_active':'false'}),
    ])
    for table, columns in SUPPORT.items():
        result.append(direct(table, columns, where=TERMINAL if table in ('algorithm_run','coefficient_research_experiment') else ''))
    return result


async def copy_dataset(source, target, dataset, *, batch_size, progress):
    name, table, columns, query, arguments = dataset
    count = 0
    cursor = await source.cursor(query, *arguments)
    while records := await cursor.fetch(batch_size):
        # COPY constraint failure/cancellation rolls back this entire batch.
        async with target.transaction():
            await target.copy_records_to_table(table, schema_name='public', columns=columns, records=records)
        count += len(records)
        progress(name, count)
    return count


async def preserve_exceptions(source, directory, rejected):
    for schema in ('public', 'chessism_archive'):
        ids = [row['link'] for row in rejected[schema]]
        tables = [('game','link'), ('moves','link')]
        if schema == 'public':
            tables += [('game_opening','link'), ('game_fen_association','game_link')]
        for table, key in tables:
            query = f'SELECT row_to_json(r)::text FROM {schema}.{table} r WHERE {key}=ANY($1::bigint[])'
            with (directory / f'excluded-{schema}-{table}.jsonl').open('w') as output:
                async for row in source.cursor(query, ids, prefetch=1000):
                    output.write(row[0]+'\n')
    # This legacy ledger has no players, results or moves: preserve it without inventing games.
    with (directory / 'legacy-zero-move-ledger.jsonl').open('w') as output:
        async for row in source.cursor('SELECT row_to_json(r)::text FROM public.no_moves_games r ORDER BY game_id', prefetch=1000):
            output.write(row[0]+'\n')


async def finish_storage(target):
    async with target.transaction():
        for table, key in [('player','id'),('game_mode','id'),('opening_sequence','id'),('fen','fen_id'),('appearance_setting','id')]:
            await target.execute(f'''SELECT setval(pg_get_serial_sequence('public.{table}','{key}'),
                coalesce(max({key}),1),count(*)>0) FROM public.{table}''')
        # Retain the fetched-month ledger but recount membership under canonical policy.
        await target.execute('''UPDATE public.months m SET n_games=totals.n_games FROM (
            SELECT m.player_id,m.year,m.month,count(g.link)::int AS n_games FROM public.months m
            LEFT JOIN public.game g ON (g.white_player_id=m.player_id OR g.black_player_id=m.player_id)
              AND g.is_standard AND g.n_moves>0
              AND g.played_at >= make_date(m.year,m.month,1)::timestamp AT TIME ZONE 'UTC'
              AND g.played_at < (make_date(m.year,m.month,1)+interval '1 month')::timestamp AT TIME ZONE 'UTC'
            GROUP BY m.player_id,m.year,m.month) totals
            WHERE (m.player_id,m.year,m.month)=(totals.player_id,totals.year,totals.month)''')


async def verify_evaluations(source, target):
    aggregates = '''count(*) AS positions,count(score) AS scored,min(score) AS minimum,
        max(score) AS maximum,sum(score::bigint) AS score_sum,
        count(tablebase_wdl) AS tablebase_positions,sum(tablebase_dtz::bigint) AS dtz_sum'''
    expected = dict(await source.fetchrow('SELECT '+aggregates+' FROM public.fen'))
    actual = dict(await target.fetchrow('SELECT '+aggregates+' FROM public.fen'))
    if expected != actual:
        raise ValueError('Raw evaluation totals differ from the source')
    # Extremal identities from every provenance group check actual values, not just sums.
    ids = []
    for row in await source.fetch('SELECT min(fen_id),max(fen_id) FROM public.fen GROUP BY analysis_source'):
        ids.extend(value for value in row if value is not None)
    columns = 'fen_id,fen,score,wdl_win,wdl_draw,wdl_loss,tablebase_wdl,tablebase_dtz,analyzed_at'
    expected_rows = await source.fetch('SELECT '+columns+",nullif(analysis_source,'stockfish_legacy_assumed') AS analysis_source"
        +' FROM public.fen WHERE fen_id=ANY($1::bigint[]) ORDER BY fen_id',ids)
    actual_rows = await target.fetch('SELECT '+columns+',analysis_source FROM public.fen WHERE fen_id=ANY($1::bigint[]) ORDER BY fen_id',ids)
    if [tuple(row) for row in expected_rows] != [tuple(row) for row in actual_rows]:
        raise ValueError('Evaluation identity, metadata or provenance differs from the explicit mapping')
    if await target.fetchval('''SELECT EXISTS(SELECT 1 FROM public.fen f LEFT JOIN
        (SELECT fen_id,count(*) AS occurrences FROM public.game_fen_association GROUP BY fen_id) a USING(fen_id)
        WHERE f.n_games<>coalesce(a.occurrences,0))'''):
        raise ValueError('FEN frequencies do not match imported references')
    return {'raw_totals':actual,'sampled_identities':len(actual_rows),'fen_frequencies_match':True}


async def import_history(source, target, directory, *, batch_size=BATCH_SIZE, progress=lambda stage, count: None):
    if not 1 <= batch_size <= 50_000:
        raise ValueError('Historical import requires bounded batches of 1..50000 rows')
    if source.is_in_transaction() or target.is_in_transaction():
        raise ValueError('Importer owns its source snapshot and target batch transactions')
    await canonical.validate(target)
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True)
    report_path = directory / 'import-result.json'
    if report_path.exists():
        raise ValueError('Existing import evidence; automatic overwrite refused')
    if not await target.fetchval('SELECT pg_try_advisory_lock($1)', IMPORT_LOCK):
        raise ValueError('Another importer owns this target')
    report = {'status':'incomplete','datasets':{},'raw_scores_clamped':False,'historical_accounts_active':False,
              'policies':{'assumed_provenance':'stockfish_legacy_assumed becomes unattributed; raw scores and available timestamps are preserved',
                          'legacy_zero_move_ledger':'preserved unchanged as JSON rows; no invented full game records',
                          'rejected_games':'original metadata and dependent rows preserved in exception files',
                          'accounts':'retain ownership identity; disable login and replace credential hash; no sessions or export credentials',
                          'transient_work':'do not reactivate historical queues, cloud claims or active research jobs'}}
    try:
        async with source.transaction(isolation='repeatable_read', readonly=True):
            rejected = await audit_source(source)
            report['rejected_games'] = rejected
            mappings = datasets(rejected)
            for table in sorted({row[1] for row in mappings} | {'auth_session','export_client','export_job'}):
                if await target.fetchval('SELECT EXISTS(SELECT 1 FROM public.'+table+')'):
                    raise ValueError('Historical import requires an empty target; found rows in '+table)
            await preserve_exceptions(source, directory, rejected)
            report['legacy_zero_move_ledger_rows'] = await source.fetchval('SELECT count(*) FROM public.no_moves_games')
            write_json(report_path, report)
            for dataset in mappings:
                progress(dataset[0], 0)
                expected = await source.fetchval('SELECT count(*) FROM ('+dataset[3]+') selected', *dataset[4])
                report['active_dataset'] = dataset[0]
                report['datasets'][dataset[0]] = {'table':dataset[1],'expected':expected,'copied':0}
                write_json(report_path, report)
                def committed_batch(name, count):
                    report['datasets'][name]['copied'] = count
                    write_json(report_path, report)
                    progress(name, count)
                copied = await copy_dataset(source, target, dataset, batch_size=batch_size, progress=committed_batch)
                if expected != copied:
                    raise ValueError('Source count changed for '+dataset[0])
                report['datasets'][dataset[0]] = {'table':dataset[1],'expected':expected,'copied':copied}
                write_json(report_path, report)
            progress('Final counts and sequence positions', 0)
            for table in {row[1] for row in mappings}:
                expected = sum(row['copied'] for row in report['datasets'].values() if row['table']==table)
                if await target.fetchval('SELECT count(*) FROM public.'+table) != expected:
                    raise ValueError('Target count mismatch for '+table)
            await finish_storage(target)
            progress('Evaluation and FEN-reference integrity', 0)
            report['evaluations'] = await verify_evaluations(source, target)
            await canonical.validate(target)
        report['active_dataset'] = None
        report['status'] = 'imported_pending_derived_refresh'
        write_json(report_path, report)
        return report
    except BaseException as error:
        report['status'] = 'failed'
        report['error'] = type(error).__name__+': '+str(error)
        write_json(report_path, report)
        raise
    finally:
        await target.execute('SELECT pg_advisory_unlock($1)', IMPORT_LOCK)
