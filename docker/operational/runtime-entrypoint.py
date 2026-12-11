"""Load candidate credentials from files without putting them in Compose or argv."""
import os
from pathlib import Path
import sys
from urllib.parse import quote


def runtime_environment(environment):
    result = dict(environment)
    role = result['CHESSISM_DB_ROLE']
    if role not in ('chessism_api', 'chessism_worker'):
        raise ValueError('Unexpected candidate runtime role')
    password = Path('/run/secrets/database_password').read_text().strip()
    gate = Path('/run/secrets/gate_code').read_text().strip()
    if len(password) < 32 or len(gate) < 32:
        raise ValueError('Candidate credentials must be independently generated, at least 32 characters')
    result['DATABASE_URL'] = (
        f'postgresql+asyncpg://{role}:{quote(password, safe="")}@pg/'
        'chessism_canonical_stage_d_20261120_retry')
    result['SUPERADMIN_GATE_CODE'] = gate
    return result


if __name__ == '__main__':
    if len(sys.argv) < 2:
        raise SystemExit('A runtime command is required')
    os.execvpe(sys.argv[1], sys.argv[1:], runtime_environment(os.environ))
