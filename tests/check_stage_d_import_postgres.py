"""Actual PostgreSQL historical mappings, partial failure and identity contracts."""
import asyncio
from datetime import datetime, timezone
import json
from pathlib import Path
import tempfile
from uuid import uuid4

import asyncpg

from chessism_api.database.postgresql import canonical
from scripts.stage_d_import import import_history, ECO_PREFIX
from tests.canonical_postgres_case import CanonicalDatabaseTestCase
from tests.canonical_schema_fixture import FENS


NOW = datetime(2026, 1, 15, tzinfo=timezone.utc)


async def seed_history(db):
    await db.execute(Path(__file__).with_name('stage_d_legacy_fixture.sql').read_text())
    await db.execute("""INSERT INTO relational_storage_release(version,application_ready,rehearsal_only)
        VALUES('relational_v3',true,false);
        INSERT INTO player(id,player_name,joined) VALUES(10,'white',1),(20,'black',1);
        INSERT INTO game_mode VALUES(1,'rapid');
        INSERT INTO months VALUES(1,2026,1,99,10);
        INSERT INTO opening_sequence VALUES(11,'1. e4 e5');
        INSERT INTO no_moves_games VALUES(999,'2026-01-15T00:00:00Z');
        INSERT INTO account(id,name,email,password_hash,role,is_active) VALUES
          ('account-1','Synthetic','test@example.invalid','old-secret-hash','admin',true);
        INSERT INTO appearance_preset VALUES('preset-1','Synthetic','synthetic',1,'account-1',now());
        INSERT INTO appearance_setting VALUES(1,3,'preset-1');
        INSERT INTO appearance_override VALUES('preset-1','home','title','color','#112233',NULL,NULL);
        INSERT INTO algorithm_run(id,name,config,status,cancel_requested,progress,created_by) VALUES
          ('saved','Saved','{}','complete',false,'{}','account-1'),
          ('active','Old running work','{}','running',false,'{}','account-1');""")
    base = dict(year=2026,month=1,day=15,hour=0,minute=0,second=0,played_at=NOW,
                white_elo=1500,black_elo=1600,white_result=1.,black_result=0.,white_str_result='win',
                black_str_result='resigned',time_control='600',eco='Kings-Pawn-Game',time_elapsed=60,
                fens_done=True,fens_processing=False)
    for link, moves, black, duration in [(101,1,20,60),(102,1,10,60),(103,0,20,60),(104,1,20,-5)]:
        row = dict(base,link=link,n_moves=moves,white_player_id=10,black_player_id=black,mode_id=1,time_elapsed=duration)
        await db.copy_records_to_table('game',columns=list(row),records=[tuple(row.values())])
    for link, moves, rules, setup in [(201,1,'chess960',FENS[0]+' 0 1'),
                                      (202,1,'chess',FENS[4]+' 0 1'),
                                      (203,0,'unsupported_variant',None),(204,2,'crazyhouse',None)]:
        row = dict(base,link=link,n_moves=moves,white='white',black='black',mode='rapid',rules=rules,
                   initial_setup=setup,eco=ECO_PREFIX+'Kings-Pawn-Game')
        await db.copy_records_to_table('game',schema_name='chessism_archive',columns=list(row),records=[tuple(row.values())])
    for schema, links in [('public',[101,102,104]),('chessism_archive',[201,202,204])]:
        for link in links:
            await db.execute(f'INSERT INTO {schema}.moves VALUES($1,1,$2,$3,0,1,600,599)',
                             link,'Ke4' if link==202 else 'e4','Kf2' if link==202 else 'e5')
    await db.execute('INSERT INTO game_opening VALUES(101,1,11),(102,1,11),(104,1,11)')
    for index, fen in enumerate(FENS, 1):
        score, source, stamp, wdl, dtz = {
            1:(-2147483648,'stockfish',NOW,None,None),
            2:(-19999,None,None,None,None),
            3:(19999,'stockfish_legacy_assumed',None,None,None),
            4:(1000,'tablebase',NOW,-2,-1),
            5:(None,None,None,None,None),
        }[index]
        await db.execute('''INSERT INTO fen(fen_id,fen,n_games,moves_counter,score,analysis_source,
            analyzed_at,tablebase_wdl,tablebase_dtz) VALUES($1,$2,$3,'', $4,$5,$6,$7,$8)''',
            index,fen,4 if index==1 else 1 if index==2 else 0,score,source,stamp,wdl,dtz)
    await db.execute("""INSERT INTO game_fen_association VALUES
        (1,101,1,0,true),(2,101,2,0,false),(3,101,1,1,true),(4,102,1,0,true),(5,104,1,0,true);
        INSERT INTO fen_continuation VALUES(1,1,2,'d2d4',-2147483648),(2,1,3,'c2c4',2147483647)""")


class HistoricalImportTests(CanonicalDatabaseTestCase):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        await canonical.initialize(self.db)
        self.history_name = 'chessism_canonical_history_'+uuid4().hex
        await self.admin.execute('CREATE DATABASE '+self.history_name)
        self.source = await asyncpg.connect(database=self.history_name,**self.settings)
        self.addAsyncCleanup(self.close_source)
        self.temp = tempfile.TemporaryDirectory(prefix='chessism-stage-d-import-')
        self.addCleanup(self.temp.cleanup)
        self.output = Path(self.temp.name)/'import'
        await seed_history(self.source)

    async def close_source(self):
        await self.source.close()
        await self.admin.execute('DROP DATABASE '+self.history_name)

    async def run_import(self, **options):
        options.setdefault('batch_size',2)
        return await import_history(self.source,self.db,self.output,**options)

    async def test_native_identities_variants_custom_starts_zero_moves_and_self_play(self):
        result = await self.run_import()
        rows = await self.db.fetch('SELECT link,is_standard,n_moves,fens_done FROM game ORDER BY link')
        self.assertEqual([tuple(r) for r in rows],[(101,True,1,True),(102,True,1,True),(103,True,0,False),
            (201,False,1,False),(202,False,1,False),(203,False,0,False)])
        self.assertEqual(await self.db.fetchval('SELECT initial_setup FROM game WHERE link=202'),FENS[4]+' 0 1')
        self.assertEqual(await self.db.fetchval('SELECT count(*) FROM game_player WHERE game_link=102'),2)
        self.assertEqual(await self.db.fetchval('SELECT eco FROM game WHERE link=101'),ECO_PREFIX+'Kings-Pawn-Game')
        self.assertEqual(await self.db.fetchval('SELECT played_at FROM game WHERE link=101'),NOW)
        self.assertEqual(await self.db.fetchval('SELECT white_player_id FROM game WHERE link=101'),10)
        self.assertEqual(await self.db.fetchval('SELECT count(*) FROM moves'),4)
        self.assertEqual(await self.db.fetchval('SELECT n_games FROM months'),2)
        self.assertEqual(result['status'],'imported_pending_derived_refresh')
        self.assertEqual(await canonical.validate(self.db),canonical.VERSION)

    async def test_raw_extreme_scores_repeated_fens_and_provenance_are_preserved(self):
        await self.run_import()
        rows = await self.db.fetch('SELECT fen_id,score,analysis_source,analyzed_at,tablebase_wdl,tablebase_dtz FROM fen ORDER BY fen_id')
        self.assertEqual([tuple(row) for row in rows],[(1,-2147483648,'stockfish',NOW,None,None),
            (2,-19999,None,None,None,None),(3,19999,None,None,None,None),
            (4,1000,'tablebase',NOW,-2,-1),(5,None,None,None,None,None)])
        self.assertEqual(await self.db.fetchval('SELECT count(*) FROM game_fen_association WHERE fen_id=1'),3)
        self.assertEqual(await self.db.fetchval('SELECT n_games FROM fen WHERE fen_id=1'),3)
        self.assertEqual(await self.db.fetchval('SELECT abs(score::bigint) FROM fen WHERE fen_id=1'),2147483648)
        self.assertEqual([r['score'] for r in await self.db.fetch('SELECT score FROM fen_continuation ORDER BY rank')],
                         [-2147483648,2147483647])
        original = await self.source.fetchrow('SELECT score,analysis_source FROM fen WHERE fen_id=3')
        self.assertEqual(tuple(original),(19999,'stockfish_legacy_assumed'))

    async def test_account_ownership_retained_without_credentials_sessions_or_active_jobs(self):
        await self.run_import()
        row=await self.db.fetchrow('SELECT id,is_active,password_hash FROM account')
        self.assertEqual(tuple(row),('account-1',False,'!historical-account-disabled!'))
        self.assertEqual(await self.db.fetchval('SELECT created_by FROM appearance_preset'),'account-1')
        self.assertEqual(await self.db.fetchval('SELECT count(*) FROM auth_session'),0)
        self.assertEqual(await self.db.fetchval('SELECT count(*) FROM algorithm_run'),1)
        self.assertEqual(await self.db.fetchval('SELECT id FROM algorithm_run'),'saved')
        self.assertEqual(await self.source.fetchval('SELECT password_hash FROM account'),'old-secret-hash')

    async def test_rejected_bundles_and_incomplete_zero_move_ledger_are_preserved(self):
        report=await self.run_import()
        self.assertEqual(report['rejected_games'],{'public':[{'link':104,'reasons':['negative_duration']}],
            'chessism_archive':[{'link':204,'reasons':['incomplete_moves']}]})
        preserved=json.loads((self.output/'excluded-public-game.jsonl').read_text())
        self.assertEqual((preserved['link'],preserved['time_elapsed']),(104,-5))
        ledger=json.loads((self.output/'legacy-zero-move-ledger.jsonl').read_text())
        self.assertEqual(ledger['game_id'],999)
        self.assertFalse(await self.db.fetchval('SELECT EXISTS(SELECT 1 FROM game WHERE link IN (104,204,999))'))
        self.assertEqual(await self.db.fetchval('SELECT count(*) FROM game_opening'),2)

    async def test_repeated_or_nonempty_target_is_refused_without_changing_committed_rows(self):
        await self.run_import()
        with self.assertRaisesRegex(ValueError,'Existing import evidence'):
            await self.run_import()
        self.output=self.output.parent/'retry'
        with self.assertRaisesRegex(ValueError,'empty target'):
            await self.run_import()
        self.assertEqual(await self.db.fetchval('SELECT count(*) FROM game'),6)

    async def test_constraint_failure_rolls_back_current_batch_and_marks_target_incomplete(self):
        await self.source.execute('UPDATE fen SET wdl_win=100 WHERE fen_id=1')
        with self.assertRaises(asyncpg.CheckViolationError):
            # Keep every FEN in the failing batch, independent of source scan order.
            await self.run_import(batch_size=10)
        self.assertEqual(await self.db.fetchval('SELECT count(*) FROM fen'),0)
        self.assertEqual(await self.db.fetchval('SELECT count(*) FROM player'),2)
        self.assertFalse(self.source.is_in_transaction())
        self.assertFalse(self.db.is_in_transaction())
        self.assertEqual(json.loads((self.output/'import-result.json').read_text())['status'],'failed')

    async def test_cancellation_propagates_preserving_prior_batches_and_releasing_lock(self):
        def cancel(stage,count):
            if stage=='standard_games' and count:
                raise asyncio.CancelledError()
        with self.assertRaises(asyncio.CancelledError):
            await self.run_import(progress=cancel)
        self.assertEqual(await self.db.fetchval('SELECT count(*) FROM game'),2)
        self.assertFalse(self.source.is_in_transaction())
        self.assertFalse(self.db.is_in_transaction())
        other=await self.connect()
        self.assertTrue(await other.fetchval('SELECT pg_try_advisory_lock(6975310202)'))
        await other.execute('SELECT pg_advisory_unlock(6975310202)')
        self.assertEqual(json.loads((self.output/'import-result.json').read_text())['status'],'failed')

    async def test_unknown_provenance_and_conflicting_game_identity_fail_before_population(self):
        await self.source.execute("UPDATE fen SET analysis_source='unknown' WHERE fen_id=1")
        with self.assertRaisesRegex(ValueError,'Unknown historical evaluation'):
            await self.run_import()
        self.assertEqual(await self.db.fetchval('SELECT count(*) FROM player'),0)
        await self.source.execute("UPDATE fen SET analysis_source='stockfish' WHERE fen_id=1")
        await self.source.execute('UPDATE chessism_archive.game SET link=101 WHERE link=201')
        self.output=self.output.parent/'conflict'
        with self.assertRaisesRegex(ValueError,'Overlapping historical game'):
            await self.run_import()
        self.assertEqual(await self.db.fetchval('SELECT count(*) FROM game'),0)

    async def test_identity_sequences_advance_and_foreign_keys_remain_enforced(self):
        await self.run_import()
        self.assertEqual(await self.db.fetchval("INSERT INTO player(player_name) VALUES('new') RETURNING id"),21)
        self.assertEqual(await self.db.fetchval("INSERT INTO opening_sequence(opening) VALUES('1. d4') RETURNING id"),12)
        with self.assertRaises(asyncpg.ForeignKeyViolationError):
            await self.db.execute('INSERT INTO moves VALUES(999,1,\'e4\',\'e5\',0,0,1,1)')

    async def test_incorrect_historical_frequency_cannot_be_marked_verified(self):
        await self.source.execute('UPDATE fen SET n_games=77 WHERE fen_id=1')
        with self.assertRaisesRegex(ValueError,'frequencies do not match'):
            await self.run_import()
        self.assertEqual(json.loads((self.output/'import-result.json').read_text())['status'],'failed')
        self.assertEqual(await self.source.fetchval('SELECT n_games FROM fen WHERE fen_id=1'),77)

    async def test_empty_historical_source_is_valid_and_leaves_initialized_zero_totals(self):
        tables=await self.source.fetch("SELECT schemaname,tablename FROM pg_tables WHERE schemaname IN ('public','chessism_archive')")
        for table in tables:
            await self.source.execute('TRUNCATE '+table['schemaname']+'.'+table['tablename'])
        await self.source.execute("INSERT INTO relational_storage_release VALUES('relational_v3',true,false,now())")
        result=await self.run_import()
        self.assertEqual(result['status'],'imported_pending_derived_refresh')
        self.assertEqual(result['evaluations']['raw_totals']['positions'],0)
        self.assertEqual(await self.db.fetchval('SELECT n_games_in_db FROM database_summary'),0)
        self.assertEqual(await self.db.fetchval('SELECT count(*) FROM game'),0)
