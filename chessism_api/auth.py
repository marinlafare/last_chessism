import os
import re
import secrets
import uuid
from datetime import datetime, timedelta, timezone

from argon2 import PasswordHasher
from argon2.exceptions import VerifyMismatchError, VerificationError
from dotenv import load_dotenv
from fastapi import Depends, HTTPException, Request, Response, status
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from redis.exceptions import RedisError

from chessism_api.database.postgresql.engine import AsyncDBSession
from chessism_api.database.postgresql.models import Account, AccountRole, AuthSession
from chessism_api.redis_client import get_redis_pool

load_dotenv()


def required_env(name: str) -> str:
    value = os.environ.get(name)
    if value is None or value == "":
        raise RuntimeError(f"Missing required environment variable: {name}")
    return value


def required_bool_env(name: str) -> bool:
    value = required_env(name).lower()
    if value in ("true", "1", "yes"):
        return True
    if value in ("false", "0", "no"):
        return False
    raise RuntimeError(f"Environment variable {name} must be true or false.")


AUTH_COOKIE_NAME = required_env("AUTH_COOKIE_NAME")
AUTH_GATE_COOKIE_NAME = required_env("AUTH_GATE_COOKIE_NAME")
SESSION_TTL_DAYS = int(required_env("AUTH_SESSION_TTL_DAYS"))
GATE_TTL_MINUTES = int(required_env("AUTH_GATE_TTL_MINUTES"))
if GATE_TTL_MINUTES <= 0:
    raise RuntimeError("AUTH_GATE_TTL_MINUTES must be positive.")
AUTH_COOKIE_SECURE = required_bool_env("AUTH_COOKIE_SECURE")
SUPERADMIN_GATE_CODE = required_env("SUPERADMIN_GATE_CODE")
ADMIN_ROLE = AccountRole.admin
USER_ROLE = AccountRole.user
_password_hasher = PasswordHasher()


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def hash_secret(secret: str) -> str:
    return _password_hasher.hash(secret)


def verify_secret(secret: str, stored_hash: str) -> bool:
    try:
        return _password_hasher.verify(stored_hash, secret)
    except (VerifyMismatchError, VerificationError, ValueError):
        return False


def hash_session_token(token: str) -> str:
    import hashlib
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


async def get_db_session():
    async with AsyncDBSession() as session:
        yield session


async def create_auth_session(
    session: AsyncSession,
    account: Account,
    *,
    request: Request | None = None
) -> str:
    token = secrets.token_urlsafe(32)
    auth_session = AuthSession(
        id=str(uuid.uuid4()),
        account_id=account.id,
        token_hash=hash_session_token(token),
        expires_at=_utc_now() + timedelta(days=SESSION_TTL_DAYS),
        ip_address=request.client.host if request and request.client else None,
        user_agent=request.headers.get("user-agent") if request else None,
    )
    session.add(auth_session)
    account.last_login_at = _utc_now()
    await session.commit()
    await session.refresh(account)
    return token


async def set_gate_cookie(response: Response) -> None:
    token = secrets.token_urlsafe(32)
    # A cookie is only a bearer credential. Authorization lives in Redis, with
    # server-enforced expiry shared by API processes and surviving API restarts.
    try:
        redis = await get_redis_pool()
        saved = await redis.set(
            "chessism:auth:gate:" + hash_session_token(token),
            "admin", ex=GATE_TTL_MINUTES * 60, nx=True,
        )
    except RedisError as error:
        raise HTTPException(status_code=503, detail="Gate service unavailable.") from error
    if not saved:
        raise HTTPException(status_code=503, detail="Gate service unavailable.")
    response.set_cookie(
        AUTH_GATE_COOKIE_NAME,
        token,
        max_age=GATE_TTL_MINUTES * 60,
        httponly=True,
        samesite="lax",
        secure=AUTH_COOKIE_SECURE,
        path="/",
    )


def clear_gate_cookie(response: Response) -> None:
    response.delete_cookie(AUTH_GATE_COOKIE_NAME, path="/")


def _gate_key(request: Request) -> str | None:
    token = request.cookies.get(AUTH_GATE_COOKIE_NAME)
    if not token or not re.fullmatch(r"[A-Za-z0-9_-]{43}", token):
        return None
    return "chessism:auth:gate:" + hash_session_token(token)


async def require_gate(request: Request, *, consume: bool = False) -> None:
    key = _gate_key(request)
    if key is None:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Gate access required.")
    try:
        redis = await get_redis_pool()
        # GETDEL makes concurrent/replayed signup or login attempts single-use.
        grant = await redis.getdel(key) if consume else await redis.get(key)
    except RedisError as error:
        raise HTTPException(status_code=503, detail="Gate service unavailable.") from error
    if grant not in (b"admin", "admin"):
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Gate access required.")


async def revoke_gate(request: Request) -> None:
    key = _gate_key(request)
    if key is not None:
        try:
            redis = await get_redis_pool()
            await redis.delete(key)
        except RedisError as error:
            raise HTTPException(status_code=503, detail="Gate service unavailable.") from error


def set_auth_cookie(response: Response, token: str) -> None:
    response.set_cookie(
        AUTH_COOKIE_NAME,
        token,
        max_age=SESSION_TTL_DAYS * 24 * 60 * 60,
        httponly=True,
        samesite="lax",
        secure=AUTH_COOKIE_SECURE,
        path="/",
    )


def clear_auth_cookie(response: Response) -> None:
    response.delete_cookie(AUTH_COOKIE_NAME, path="/")


async def get_current_account(
    request: Request,
    session: AsyncSession = Depends(get_db_session)
) -> Account:
    token = request.cookies.get(AUTH_COOKIE_NAME)
    if not token:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Authentication required.")

    token_hash = hash_session_token(token)
    result = await session.execute(
        select(Account)
        .join(AuthSession, AuthSession.account_id == Account.id)
        .where(
            AuthSession.token_hash == token_hash,
            AuthSession.revoked_at.is_(None),
            AuthSession.expires_at > _utc_now(),
            Account.is_active.is_(True),
        )
    )
    account = result.scalar_one_or_none()
    if not account:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Authentication required.")
    return account


async def require_admin(account: Account = Depends(get_current_account)) -> Account:
    if account.role != ADMIN_ROLE:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Admin access required.")
    return account


require_superuser = require_admin
