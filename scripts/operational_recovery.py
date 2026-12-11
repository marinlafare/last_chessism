"""One approved candidate backup followed by the existing isolated restore test.

Use only through compose.activation.yml's explicitly selected recovery profile.
Nothing runs when imported; this file is prepared, not launched, during preflight.
"""
import asyncio
import json
import os
from pathlib import Path
import uuid

from sqlalchemy import text


async def main():
    if os.environ.get('DATABASE_BACKUP_APP_ID') != 'chessism-v1-local':
        raise RuntimeError('Recovery requires the isolated candidate backup namespace')
    from chessism_api.database.postgresql.runtime import init_runtime_db
    from chessism_api.database.postgresql.engine import AsyncDBSession
    from chessism_api.operations.database_backups import run_database_backup_job
    from chessism_api.operations.database_restore_tests import run_database_restore_test_job
    from chessism_api.redis_client import get_redis_pool, close_redis_pool

    await init_runtime_db(os.environ['DATABASE_URL'])
    async with AsyncDBSession() as session:
        identity = (await session.execute(text('''SELECT current_database() AS database,
            current_user AS role, (SELECT system_identifier FROM pg_control_system()) AS system_id'''))).mappings().one()
        if dict(identity) != {'database': 'chessism_canonical_stage_d_20261120_retry',
                'role': 'stage_d_target_admin', 'system_id': 7710337909391618064}:
            raise RuntimeError('Unexpected recovery source identity')
    redis = await get_redis_pool()
    try:
        backup = await run_database_backup_job({'redis': redis, 'job_id': 'activation-backup-'+uuid.uuid4().hex},
                                               scope='postgresql')
        print(json.dumps({'phase': 'backup_complete', 'backup_id': backup['backup_id']}), flush=True)
        result = await run_database_restore_test_job(
            {'redis': redis, 'job_id': 'activation-restore-'+uuid.uuid4().hex},
            backup_id=backup['backup_id'], retire_previous=False)
        if result.get('restore_tested') is not True:
            raise RuntimeError('Recovery verification did not confirm a tested restore')
        Path('/backup-volume/chessism-v1-local/activation-recovery-result.json').write_text(
            json.dumps({'backup_id': backup['backup_id'], 'restore': result}, indent=2, default=str)+'\n')
        print(json.dumps({'phase': 'restore_verification_complete', 'backup_id': backup['backup_id']}), flush=True)
    finally:
        await close_redis_pool()


if __name__ == '__main__':
    asyncio.run(main())
