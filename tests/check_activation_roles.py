"""Canonical permission/provisioning checks on the dedicated synthetic test server."""
import os
from pathlib import Path
import unittest
import uuid

import asyncpg
from argon2 import PasswordHasher
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from chessism_api.database.postgresql import canonical
from chessism_api.operations.exports.backup_roles import role_manifest, restore_role_sql
from chessism_api.operations.game_analysis_summary import refresh_game_analysis_summary
from scripts.operational_account import provision
from tests.canonical_schema_fixture import seed


class ActivationRoleTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        url = make_url(os.environ['DATABASE_URL'])
        self.assertEqual((url.host, url.database), ('activation-pg', 'chessism_activation_test'))
        self.admin = await asyncpg.connect(url.set(drivername='postgresql').render_as_string(hide_password=False))
        self.name = 'activation_roles_' + uuid.uuid4().hex
        await self.admin.execute('CREATE DATABASE ' + self.name)
        self.db = await asyncpg.connect(url.set(drivername='postgresql', database=self.name).render_as_string(hide_password=False))
        self.engine = create_async_engine(url.set(database=self.name))
        self.addAsyncCleanup(self.cleanup)
        self.assertFalse(await self.db.fetchval("SELECT EXISTS(SELECT 1 FROM pg_roles WHERE rolname IN ('chessism_api','chessism_worker','chessism_candidate','activation_unknown'))"))
        await canonical.initialize(self.db)
        await self.db.execute(Path('docker/operational/runtime-grants.sql').read_text())
        await seed(self.db)

    async def cleanup(self):
        await self.engine.dispose()
        await self.db.close()
        await self.admin.execute('DROP DATABASE ' + self.name)
        for role in ('chessism_api', 'chessism_worker', 'chessism_candidate', 'activation_unknown'):
            await self.admin.execute('DROP ROLE IF EXISTS ' + role)
        await self.admin.close()

    async def denied(self, role, sql):
        tx = self.db.transaction()
        await tx.start()
        try:
            await self.db.execute('SET LOCAL ROLE '+role)
            with self.assertRaises(asyncpg.InsufficientPrivilegeError):
                await self.db.execute(sql)
        finally:
            await tx.rollback()

    async def test_runtime_roles_cannot_create_or_activate_accounts_or_change_schema(self):
        for role in ('chessism_api', 'chessism_worker'):
            for sql in ("UPDATE account SET is_active=true WHERE id='account-b'",
                        "UPDATE account SET role='admin' WHERE id='account-b'",
                        "INSERT INTO account(id,name,email,password_hash,role,is_active) VALUES('rogue','R','r@example.invalid','bad','admin',true)",
                        'CREATE TABLE public.rogue(id int)', 'TRUNCATE public.fen'):
                await self.denied(role, sql)
        await self.denied('chessism_api', 'UPDATE fen SET score=100')
        await self.db.execute("SET ROLE chessism_api; UPDATE account SET last_login_at=now(),updated_at=now() WHERE id='account-a'; RESET ROLE")

    async def test_worker_score_triggers_and_real_summary_refresh_have_required_grants(self):
        await self.db.execute("SET ROLE chessism_worker; UPDATE fen SET score=50,analysis_source='stockfish',analyzed_at=now(); RESET ROLE")
        worker = create_async_engine(self.engine.url,
            connect_args={'server_settings': {'role': 'chessism_worker'}})
        try:
            await refresh_game_analysis_summary([101, 105], factory=async_sessionmaker(worker))
        finally:
            await worker.dispose()
        self.assertEqual(await self.db.fetchval('SELECT count(*) FROM game_player_engine_summary'), 4)
        self.assertFalse(await self.db.fetchval('SELECT enabled FROM graph_sync.control'))
        self.assertEqual(await self.db.fetchval('SELECT count(*) FROM graph_sync.event'), 0)

    async def test_exact_support_roles_restore_without_login_credentials_or_memberships(self):
        await self.db.execute('CREATE ROLE chessism_candidate NOLOGIN NOINHERIT')
        async with async_sessionmaker(self.engine)() as session:
            manifest = await role_manifest(session, 'test')
        self.assertEqual(manifest, {'version': 2,
            'names': ['chessism_api', 'chessism_candidate', 'chessism_worker'],
            'restore_login': False, 'credentials_included': False})
        sql = restore_role_sql({'database_support_roles': manifest})
        tx = self.db.transaction()
        await tx.start()
        try:
            await self.db.execute('DROP OWNED BY chessism_api,chessism_worker,chessism_candidate; DROP ROLE chessism_api,chessism_worker,chessism_candidate')
            await self.db.execute(sql)
            self.assertTrue(await self.db.fetchval("""SELECT bool_and(NOT rolcanlogin AND NOT rolsuper
                AND NOT rolcreaterole AND NOT rolinherit AND rolpassword IS NULL)
                FROM pg_authid WHERE rolname=ANY($1::text[])""", manifest['names']))
        finally:
            await tx.rollback()
        for statement, cleanup in (
            ('CREATE ROLE activation_unknown NOINHERIT', 'DROP ROLE activation_unknown'),
            ('ALTER ROLE chessism_api CREATEROLE', 'ALTER ROLE chessism_api NOCREATEROLE'),
            ('GRANT chessism_api TO chessism_worker', 'REVOKE chessism_api FROM chessism_worker'),
        ):
            await self.db.execute(statement)
            try:
                async with async_sessionmaker(self.engine)() as session:
                    with self.assertRaises(RuntimeError): await role_manifest(session, 'test')
            finally:
                await self.db.execute(cleanup)

    async def test_provisioning_preserves_identity_and_other_accounts_and_revokes_sessions(self):
        ident, other = str(uuid.uuid4()), str(uuid.uuid4())
        for account in (ident, other):
            await self.db.execute("INSERT INTO account(id,name,email,password_hash,role,is_active) VALUES($1,'Disabled',$2,'disabled','user',false)", account, account+'@example.invalid')
        await self.db.execute("INSERT INTO auth_session(id,account_id,token_hash,expires_at) VALUES('old',$1,repeat('a',64),now()+interval '1 day')", ident)
        result = await provision(self.db, ident, 'admin', 'fresh synthetic password')
        self.assertEqual(result['account_id'], ident)
        row = await self.db.fetchrow('SELECT * FROM account WHERE id=$1', ident)
        self.assertTrue(row['is_active']); self.assertEqual(row['role'], 'admin')
        self.assertTrue(PasswordHasher().verify(row['password_hash'], 'fresh synthetic password'))
        self.assertEqual(await self.db.fetchval('SELECT count(*) FROM auth_session WHERE account_id=$1', ident), 0)
        self.assertFalse(await self.db.fetchval('SELECT is_active FROM account WHERE id=$1', other))
        with self.assertRaises(ValueError): await provision(self.db, ident, 'admin', 'another fresh password')
        with self.assertRaises(ValueError): await provision(self.db, str(uuid.uuid4()), 'admin', 'another fresh password')

    async def test_failed_provisioning_rolls_back_password_activation_and_session_revocation(self):
        ident = str(uuid.uuid4())
        await self.db.execute("INSERT INTO account(id,name,email,password_hash,role,is_active) VALUES($1,'Disabled','rollback@example.invalid','disabled','user',false)", ident)
        await self.db.execute("INSERT INTO auth_session(id,account_id,token_hash,expires_at) VALUES('old',$1,repeat('b',64),now()+interval '1 day')", ident)
        await self.db.execute("ALTER TABLE account ADD CONSTRAINT synthetic_block CHECK(email<>'rollback@example.invalid' OR NOT is_active)")
        with self.assertRaises(asyncpg.CheckViolationError):
            await provision(self.db, ident, 'admin', 'fresh synthetic password')
        row = await self.db.fetchrow('SELECT is_active,password_hash,role FROM account WHERE id=$1', ident)
        self.assertEqual(tuple(row), (False, 'disabled', 'user'))
        self.assertEqual(await self.db.fetchval('SELECT count(*) FROM auth_session WHERE account_id=$1', ident), 1)


if __name__ == '__main__':
    unittest.main()
