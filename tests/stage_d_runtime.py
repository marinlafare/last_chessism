"""Synthetic-only composition root; real API/ARQ/persistence/engine are unchanged.

Only external Chess.com URLs are replaced by the private HTTP fixture. This file
is never imported by the application or a normal deployment.
"""
import asyncio
from datetime import datetime, timezone
import os
import sys

DATABASE = 'postgresql+asyncpg://stage_d:synthetic-only@pg/chessism_canonical_stage_d_test'


def require_isolation():
    if os.environ.get('CHESSISM_STAGE_D') != 'synthetic' or os.environ.get('DATABASE_URL') != DATABASE:
        raise RuntimeError('This harness requires the explicit isolated Stage D database')


def configure_archives():
    import constants
    root = 'http://archives:8080/pub'
    constants.PLAYER = root + '/player/{player}'
    constants.STATS = root + '/player/{username}/stats'
    constants.DOWNLOAD_MONTH = root + '/player/{player}/games/{year}/{month}'
    constants.LEADERBOARD = root + '/leaderboards'


async def initialize():
    import asyncpg
    from chessism_api.auth import hash_secret
    from chessism_api.database.postgresql import canonical
    connection = await asyncpg.connect(DATABASE.replace('+asyncpg', ''))
    try:
        if not await canonical.initialize(connection):
            raise RuntimeError('Integration initialization requires a fresh disposable database')
        await connection.execute("COMMENT ON DATABASE chessism_canonical_stage_d_test IS 'stage-d-integration-20261121'")
        async with connection.transaction():
            for name in ('alice', 'bob'):
                await connection.execute('''INSERT INTO account
                    (id,name,email,password_hash,role,is_active) VALUES($1,$2,$3,$4,'admin',true)''',
                    'stage-d-'+name, name.title(), name+'@example.invalid', hash_secret('synthetic-password'))
        print('Initialized canonical schema and two synthetic accounts', flush=True)
    finally:
        await connection.close()


def archives():
    from fastapi import FastAPI
    from fastapi.responses import JSONResponse
    import uvicorn
    from tests.test_archive_download_outcomes import game
    app = FastAPI()
    modes = {}

    @app.post('/control/{player}')
    async def control(player: str, body: dict):
        modes[player] = body
        return {'ok': True}

    @app.get('/pub/player/{player}')
    async def profile(player: str):
        now = datetime.now(timezone.utc)
        month = now.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
        if modes.get(player, {}).get('joined_previous_month'):
            from datetime import timedelta
            month = (month-timedelta(days=1)).replace(day=1)
        return {'username': player, 'name': player.title(), 'joined': int(month.timestamp()),
                'status': 'basic', 'url': 'https://www.chess.com/member/'+player}

    @app.get('/pub/player/{player}/stats')
    async def stats(player: str):
        return {'chess_rapid': {'last': {'rating': 1500}, 'record': {'win': 1, 'loss': 0, 'draw': 0}}}

    @app.get('/pub/player/{player}/games/{year}/{month}')
    async def games(player: str, year: int, month: int):
        mode = modes.get(player, {})
        await asyncio.sleep(min(3, max(0, float(mode.get('delay_seconds', 0)))))
        status = mode.get('status_by_month', {}).get(str(month), mode.get('status', 200))
        if status != 200:
            return JSONResponse({'error': 'synthetic archive failure'}, status_code=status)
        if mode.get('malformed'):
            return {'unexpected': []}
        rows = [game(91001)] if player == 'alice' else []
        return {'games': mode.get('games', rows)}

    @app.get('/pub/leaderboards')
    async def leaders():
        return {'live_rapid': []}

    uvicorn.run(app, host='0.0.0.0', port=8080)


def main():
    require_isolation()
    mode = sys.argv[1]
    if mode == 'initialize':
        asyncio.run(initialize())
    elif mode == 'archives':
        archives()
    else:
        configure_archives()
        if mode == 'api':
            import uvicorn
            uvicorn.run('main:app', host='0.0.0.0', port=8000)
        elif mode == 'worker':
            from arq.worker import run_worker
            from worker import WorkerSettings
            run_worker(WorkerSettings)
        else:
            raise ValueError('Unknown integration mode: '+mode)


if __name__ == '__main__':
    main()
