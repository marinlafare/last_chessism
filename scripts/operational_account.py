"""Explicitly provision one existing candidate account; never create an account."""
import argparse
import asyncio
import getpass
import json
from pathlib import Path
import uuid

import asyncpg
from argon2 import PasswordHasher

DATABASE = 'chessism_canonical_stage_d_20261120_retry'


async def provision(connection, account_id, role, password):
    uuid.UUID(account_id)
    if role not in ('admin', 'user') or len(password) < 12:
        raise ValueError('An explicit supported role and fresh password of at least 12 characters are required')
    password_hash = PasswordHasher().hash(password)
    async with connection.transaction():
        account = await connection.fetchrow(
            'SELECT id,role,is_active FROM public.account WHERE id=$1 FOR UPDATE', account_id)
        if account is None or account['is_active']:
            raise ValueError('Expected exactly one existing disabled account; no creation or repeat activation')
        await connection.execute('DELETE FROM public.auth_session WHERE account_id=$1', account_id)
        await connection.execute('''UPDATE public.account SET password_hash=$2,role=$3::account_role,
            is_active=true,last_login_at=NULL,updated_at=now() WHERE id=$1''', account_id, password_hash, role)
    return {'account_id': account_id, 'role': role, 'activated': True, 'previous_sessions_revoked': True}


async def main(args):
    if not args.activate:
        raise ValueError('Activation requires the explicit --activate switch and prior operator approval')
    password = Path(args.password_file).read_text().strip() if args.password_file else getpass.getpass('Fresh account password: ')
    if not args.password_file and password != getpass.getpass('Repeat password: '):
        raise ValueError('Passwords do not match')
    connection = await asyncpg.connect(host='/var/run/postgresql', user='stage_d_target_admin', database=DATABASE)
    try:
        if await connection.fetchval('SELECT system_identifier FROM pg_control_system()') != 7710337909391618064:
            raise ValueError('Unexpected candidate cluster')
        print(json.dumps(await provision(connection, args.account_id, args.role, password)))
    finally:
        await connection.close()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--account-id', required=True)
    parser.add_argument('--role', choices=['admin', 'user'], required=True)
    parser.add_argument('--activate', action='store_true')
    parser.add_argument('--password-file')
    asyncio.run(main(parser.parse_args()))
