"""Small canonical PostgreSQL-only dump/restore through the accepted backup code.

Two private clusters in temporary storage, no candidate/historical mounts or Redis.
Run as the postgres OS user in the backup image, with network disabled.
"""
import asyncio
from contextlib import ExitStack
import json
from pathlib import Path
import tempfile
from unittest.mock import patch

import asyncpg
from sqlalchemy import text, URL
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine

from chessism_api.database.postgresql import canonical
from chessism_api.database.postgresql.canonical import backup as contract
from chessism_api.operations import database_backups as b, database_restore_tests as r, database_snapshot as s
from chessism_api.operations.database_snapshot_restore import prepare_cluster, restore_archive
from tests.canonical_schema_fixture import seed


async def main():
    with tempfile.TemporaryDirectory(prefix='activation-recovery-') as tmp, ExitStack() as patches:
        root = Path(tmp)
        source, target = root/'source', root/'restore'/'pgdata'
        source_socket, target_socket = root/'source-socket', root/'target-socket'
        backup_root = root/'backups'
        app = backup_root/'chessism-v1-local'
        database_root = app/'database'
        for p in (source, target, source_socket, target_socket, database_root): p.mkdir(parents=True)
        for key, value in {
            'APP_ID':'chessism-v1-local', 'BACKUP_VOLUME_ROOT':backup_root, 'APP_BACKUP_ROOT':app,
            'DATABASE_BACKUP_ROOT':database_root, 'BACKUP_CATALOG_PATH':database_root/'catalog.json',
            'MANIFEST_DIRECTORY':database_root/'manifests', 'BACKUP_STATUS_PATH':app/'backup-status.json',
            'BACKUP_USAGE_PATH':app/'backup-usage.json',
            'PGBACKREST_BACKUP_DIRECTORY':database_root/'pgbackrest'/'backup',
            'PGBACKREST_ARCHIVE_DIRECTORY':database_root/'pgbackrest'/'archive',
            'FEN_ANALYSIS_BACKUP_ROOT':app/'fen-analysis', 'RESEARCH_BACKUP_ROOT':app/'research',
            'FREE_FLOOR_BYTES':0, 'STOP_MARGIN_BYTES':0,
        }.items(): patches.enter_context(patch.object(b, key, value))
        patches.enter_context(patch.object(b, 'require_storage', return_value={'application_bytes':0}))
        patches.enter_context(patch.object(b, 'storage_snapshot', return_value={'marker_matches':True}))
        patches.enter_context(patch.object(r, 'RESTORE_TEST_ROOT', root/'restore'))
        patches.enter_context(patch.object(r, 'RESTORE_DATABASE', 'activation_recovery_fixture'))
        patches.enter_context(patch.object(r, 'RESTORE_USER', 'fixture_owner'))
        connections=[]; engine=None
        try:
            await r._run_command_capture(str(Path(r.PG_CTL).with_name('initdb')), '-D', str(source),
                '--username=fixture_owner', '--auth-local=trust', '--auth-host=reject', '--locale=C')
            await r._run_command_capture(r.PG_CTL, '-D', str(source), '-l', str(root/'source.log'),
                '-o', f"-c listen_addresses='' -c unix_socket_directories='{source_socket}' -c port=55433", '-w', 'start')
            admin = await asyncpg.connect(host=str(source_socket), port=55433, user='fixture_owner', database='postgres')
            connections.append(admin)
            await admin.execute('CREATE DATABASE activation_recovery_fixture TEMPLATE template0')
            db = await asyncpg.connect(host=str(source_socket), port=55433, user='fixture_owner', database='activation_recovery_fixture')
            connections.append(db)
            await canonical.initialize(db)
            await seed(db)
            await db.execute(Path('docker/operational/runtime-grants.sql').read_text())
            await db.execute("CREATE ROLE chessism_candidate NOINHERIT; ALTER ROLE chessism_api LOGIN PASSWORD 'synthetic-test-only'")
            url = URL.create('postgresql+asyncpg', username='fixture_owner', host=str(source_socket),
                             port=55433, database='activation_recovery_fixture')
            engine = create_async_engine(url)
            async with AsyncSession(engine) as session, session.begin():
                await session.execute(text('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ'))
                result = await s.run_snapshot_backup({'job_id':'fixture','redis':None}, session, scope='postgresql')
            manifest = json.loads(Path(result['manifest']).read_text())
            assert manifest['database_support_roles']['version'] == 2
            assert manifest['databases'] == ['postgresql']
            async def progress(detail): pass
            await prepare_cluster(result, manifest, target, progress)
            await r._run_command_capture(r.PG_CTL, '-D', str(target), '-l', str(root/'target.log'),
                '-o', r._postgres_start_options(target_socket), '-w', 'start')
            await restore_archive(result['backup_id'], target_socket, target, progress)
            restored = await asyncpg.connect(host=str(target_socket), port=55432, user='fixture_owner', database='activation_recovery_fixture')
            connections.append(restored)
            validation = await contract.validate_restored(restored, manifest['canonical_schema'])
            assert validation['schema_matches']
            assert await restored.fetchval('SELECT count(*) FROM game') == 5
            assert await restored.fetchval('SELECT count(*) FROM fen') == 5
            assert await restored.fetchval('SELECT count(*) FROM account') == 2
            assert await restored.fetchval("SELECT has_table_privilege('chessism_worker','public.fen','UPDATE')")
            assert not await restored.fetchval("SELECT has_column_privilege('chessism_api','public.account','is_active','UPDATE')")
            assert await restored.fetchval("""SELECT count(*)=3 AND bool_and(NOT rolcanlogin AND rolpassword IS NULL)
                FROM pg_authid WHERE rolname IN ('chessism_api','chessism_worker','chessism_candidate')""")
            print(json.dumps({'canonical_postgresql_roundtrip':'passed', 'schema_version':17,
                'roles_restored_without_login_or_credentials':3, 'runtime_acl_restored':True,
                'sequences_checked':validation['sequences_checked']}))
        finally:
            if engine: await engine.dispose()
            for conn in connections: await conn.close()
            for data in (target, source):
                if (data/'postmaster.pid').exists():
                    await r._run_command_capture(r.PG_CTL, '-D', str(data), '-m', 'fast', '-w', 'stop')


if __name__ == '__main__':
    asyncio.run(main())
