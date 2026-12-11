"""Real Redis grants and PostgreSQL accounts in disposable activation fixtures only.

Run through the focused activation launcher; never against the candidate database.
"""
import asyncio
import os
import secrets
import unittest
import uuid
from unittest.mock import AsyncMock, patch

import httpx
from fastapi import FastAPI
from redis.asyncio import Redis
from redis.exceptions import ConnectionError as RedisConnectionError
from sqlalchemy import delete, func, select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from chessism_api import auth
from chessism_api.database.postgresql.models import Account, AccountRole, AuthSession, Base
from chessism_api.routers import auth as routes


class GateAuthorizationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        url = os.environ['DATABASE_URL']
        self.assertTrue(url.endswith('/chessism_activation_test'))
        self.assertEqual(os.environ['REDIS_HOST'], 'activation-redis')
        self.engine = create_async_engine(url)
        self.sessions = async_sessionmaker(self.engine, expire_on_commit=False)
        async with self.engine.begin() as connection:
            await connection.run_sync(lambda c: Base.metadata.create_all(
                c, tables=[Account.__table__, AuthSession.__table__]))
            await connection.execute(delete(AuthSession))
            await connection.execute(delete(Account))
        self.redis = Redis(host='activation-redis')
        await self.redis.flushdb()  # Dedicated synthetic Redis, checked above.
        self.pool = patch.object(auth, 'get_redis_pool', AsyncMock(return_value=self.redis))
        self.pool.start()
        self.flags = patch.dict(os.environ, {'AUTH_ADMIN_SIGNUP_ENABLED': 'true'})
        self.flags.start()
        app = FastAPI()
        app.include_router(routes.router, prefix='/auth')

        async def session():
            async with self.sessions() as value:
                yield value

        app.dependency_overrides[auth.get_db_session] = session
        self.app = app
        self.client = httpx.AsyncClient(transport=httpx.ASGITransport(app), base_url='http://test')

    async def asyncTearDown(self):
        await self.client.aclose()
        self.flags.stop()
        self.pool.stop()
        await self.redis.aclose()
        await self.engine.dispose()

    async def gate(self):
        response = await self.client.post('/auth/gate', json={'code': auth.SUPERADMIN_GATE_CODE})
        self.assertEqual(response.status_code, 200)
        return self.client.cookies.get(auth.AUTH_GATE_COOKIE_NAME)

    async def signup(self, email='new@example.invalid', token=None):
        headers = {'cookie': f'{auth.AUTH_GATE_COOKIE_NAME}={token}'} if token is not None else {}
        return await self.client.post('/auth/admins/signup', headers=headers, json={
            'email': email, 'name': 'Synthetic admin', 'password': 'fresh synthetic password',
            'repeat_password': 'fresh synthetic password'})

    async def count(self, model):
        async with self.sessions() as session:
            return await session.scalar(select(func.count()).select_from(model))

    async def existing_account(self, *, active=True, role=AccountRole.admin):
        ident = str(uuid.uuid4())
        async with self.sessions() as session:
            session.add(Account(id=ident, name='Existing', email='existing@example.invalid',
                password_hash=auth.hash_secret('fresh synthetic password'), role=role, is_active=active))
            await session.commit()
        return ident

    async def login(self, password='fresh synthetic password'):
        return await self.client.post('/auth/admins/login', json={
            'email': 'existing@example.invalid', 'password': password})

    async def test_missing_arbitrary_malformed_and_forged_cookies_cannot_create_admin(self):
        for token in ('', 'anything', 'x' * 42, '!' * 43, secrets.token_urlsafe(32)):
            with self.subTest(token_shape=len(token)):
                response = await self.signup(token=token)
                self.assertEqual(response.status_code, 401)
        self.assertEqual(await self.count(Account), 0)
        self.assertEqual(await self.count(AuthSession), 0)

    async def test_wrong_gate_code_issues_no_cookie_or_grant(self):
        for code in ('wrong', '☃'):
            response = await self.client.post('/auth/gate', json={'code': code})
            self.assertEqual(response.status_code, 401)
            self.assertNotIn('set-cookie', response.headers)
        self.assertEqual(await self.redis.dbsize(), 0)

    async def test_real_grant_has_server_ttl_and_never_stores_raw_token(self):
        token = await self.gate()
        key = 'chessism:auth:gate:' + auth.hash_session_token(token)
        self.assertEqual(await self.redis.get(key), b'admin')
        self.assertGreater(await self.redis.ttl(key), 0)
        self.assertLessEqual(await self.redis.ttl(key), auth.GATE_TTL_MINUTES * 60)
        self.assertNotIn(token.encode(), key.encode())
        self.assertEqual((await self.client.get('/auth/admins')).status_code, 200)

    async def test_expired_grant_rejected_by_server_even_with_cookie(self):
        token = await self.gate()
        await self.redis.pexpire('chessism:auth:gate:' + auth.hash_session_token(token), 20)
        await asyncio.sleep(0.05)
        self.assertEqual((await self.signup()).status_code, 401)
        self.assertEqual(await self.count(Account), 0)

    async def test_tampered_or_wrong_purpose_grant_cannot_create_admin(self):
        token = await self.gate()
        tampered = ('A' if token[0] != 'A' else 'B') + token[1:]
        self.assertEqual((await self.signup(token=tampered)).status_code, 401)
        await self.redis.set('chessism:auth:gate:' + auth.hash_session_token(token), 'user', ex=60)
        self.assertEqual((await self.signup()).status_code, 401)
        self.assertEqual(await self.count(Account), 0)

    async def test_authorized_signup_creates_admin_and_session_then_rejects_replay(self):
        token = await self.gate()
        response = await self.signup()
        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(response.json()['account']['role'], 'admin')
        self.assertIsNone(self.client.cookies.get(auth.AUTH_GATE_COOKIE_NAME))
        self.assertEqual((await self.client.get('/auth/me')).status_code, 200)
        self.assertEqual((await self.signup('replay@example.invalid', token)).status_code, 401)
        self.assertEqual(await self.count(Account), 1)
        self.assertEqual(await self.count(AuthSession), 1)

    async def test_concurrent_signup_consumes_grant_once(self):
        token = await self.gate()
        responses = await asyncio.gather(
            self.signup('first@example.invalid', token), self.signup('second@example.invalid', token))
        self.assertEqual(sorted(r.status_code for r in responses), [200, 401])
        self.assertEqual(await self.count(Account), 1)
        self.assertEqual(await self.count(AuthSession), 1)

    async def test_signup_disabled_in_candidate_even_with_valid_grant(self):
        await self.gate()
        with patch.dict(os.environ, {'AUTH_ADMIN_SIGNUP_ENABLED': 'false'}):
            self.assertEqual((await self.signup()).status_code, 403)
        self.assertEqual(await self.count(Account), 0)

    async def test_bad_password_keeps_grant_then_legitimate_login_preserves_identity(self):
        ident = await self.existing_account()
        token = await self.gate()
        self.assertEqual((await self.login('wrong')).status_code, 401)
        response = await self.login()
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()['account']['id'], ident)
        self.assertIsNone(await self.redis.get('chessism:auth:gate:' + auth.hash_session_token(token)))
        self.assertEqual((await self.client.get('/auth/me')).status_code, 200)

    async def test_disabled_imported_account_remains_rejected(self):
        await self.existing_account(active=False)
        await self.gate()
        self.assertEqual((await self.login()).status_code, 401)
        self.assertEqual(await self.count(AuthSession), 0)

    async def test_user_role_cannot_login_as_administrator(self):
        await self.existing_account(role=AccountRole.user)
        await self.gate()
        self.assertEqual((await self.login()).status_code, 401)
        self.assertEqual(await self.count(AuthSession), 0)

    async def test_logout_revokes_session_and_any_outstanding_gate(self):
        await self.existing_account()
        await self.gate()
        self.assertEqual((await self.login()).status_code, 200)
        session_token = self.client.cookies.get(auth.AUTH_COOKIE_NAME)
        gate = await self.gate()
        self.assertEqual((await self.client.post('/auth/logout')).status_code, 200)
        self.assertEqual((await self.client.get('/auth/me', headers={
            'cookie': f'{auth.AUTH_COOKIE_NAME}={session_token}'})).status_code, 401)
        self.assertEqual((await self.signup(token=gate)).status_code, 401)

    async def test_grant_validation_uses_shared_store_across_http_clients(self):
        token = await self.gate()
        async with httpx.AsyncClient(transport=httpx.ASGITransport(self.app), base_url='http://test') as other:
            response = await other.get('/auth/admins', headers={
                'cookie': f'{auth.AUTH_GATE_COOKIE_NAME}={token}'})
        self.assertEqual(response.status_code, 200)

    async def test_redis_failure_cannot_issue_or_validate_grants(self):
        token = await self.gate()
        with patch.object(auth, 'get_redis_pool', AsyncMock(side_effect=RedisConnectionError('synthetic'))):
            issuance = await self.client.post('/auth/gate', json={'code': auth.SUPERADMIN_GATE_CODE})
            self.assertEqual(issuance.status_code, 503)
            self.assertNotIn('set-cookie', issuance.headers)
            self.assertEqual((await self.signup(token=token)).status_code, 503)
        self.assertEqual(await self.count(Account), 0)


if __name__ == '__main__':
    unittest.main()
