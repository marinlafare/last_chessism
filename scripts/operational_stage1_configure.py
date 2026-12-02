"""Configure only the verified candidate, with a private bootstrap socket.

Creates one restricted preparation login; never activates application accounts.
Passwords are new, stored mode 0600 under .local-secrets, and never logged.
"""
import hashlib
import json
import os
from pathlib import Path
import secrets
import subprocess
import time

REPO = Path('/home/jon/Desktop/workshop/last_chessism')
ROOT = REPO / '.local-migrations/operational-stage1-20261201-configure'
PG_IMAGE = 'postgres:15@sha256:74e110c41804365e3915fcc09d5e7a1eff50161aaa94d5da0e58e0cd75ae509c'
HELPER_IMAGE = 'sha256:de8cb01ecfc6059d896ff1866ebbb2a886d7fa87920607b52158371789d1d5dc'
DOCKER = ['docker', '--host', 'unix:///var/run/docker.sock']
VOLUME = 'chessism_v1_operational_pg'
SOURCE = 'chessism_stage_d_target_20261120_retry'
DATABASE = 'chessism_canonical_stage_d_20261120_retry'
BOOTSTRAP = 'chessism-v1-stage1-bootstrap'
SECRETS = REPO / '.local-secrets/operational-stage1'
WRITABLE = ('game_analysis_coverage', 'game_player_engine_summary', 'database_summary',
    'scored_position_summary', 'fen_pipeline_summary', 'main_character_mode_summary',
    'scored_rating_summary', 'home_titled_summary', 'fen_summary_refresh',
    'canonical_blunder_dirty', 'player_stockfish_state', 'player_stockfish_dirty')


def docker(*args, input=None):
    result = subprocess.run(DOCKER + list(args), input=input, text=True, capture_output=True)
    if result.returncode:
        # SQL input may contain the fresh password: do not echo input or diagnostics.
        raise RuntimeError(f'Docker {args[0]} failed, exit {result.returncode}; inspect owned resource {BOOTSTRAP}')
    return result.stdout.strip()


def sql(statement):
    return docker('exec', '-i', '--user', '999:999', BOOTSTRAP,
                  'psql', '-X', '-qAt', '-v', 'ON_ERROR_STOP=1', '-h', '/tmp',
                  '-U', 'stage_d_target_admin', '-d', DATABASE, input=statement)


def main():
    if Path.cwd().resolve() != REPO:
        raise ValueError('Wrong repository')
    ROOT.mkdir(exist_ok=False)
    if docker('ps', '-aq', '--filter', 'volume=' + VOLUME):
        raise ValueError('Candidate is already attached')
    if docker('ps', '-aq', '--filter', 'volume=' + SOURCE):
        raise ValueError('Preserved source is attached')
    metadata = json.loads(docker('volume', 'inspect', VOLUME))[0]
    if metadata['Labels'] != {'chessism.owner': 'operational-stage1',
                             'chessism.role': 'operational-copy', 'chessism.source': SOURCE}:
        raise ValueError('Candidate ownership mismatch')
    result = json.loads((REPO / '.local-migrations/operational-stage1-20261201-copy/evidence/copy-result.json').read_text())
    verify = '''import hashlib,json,pathlib
p=pathlib.Path('/candidate'); r=json.loads((p/'.operational-copy-verified.json').read_text())
assert not (p/'.operational-configured').exists()
assert not (p/'pgdata/postmaster.pid').exists()
assert r['target_volume']=='chessism_v1_operational_pg'
assert r['system_identifier']=='7710337909391618064'
assert r['verified_bytes']==r['total_bytes']
assert hashlib.sha256((p/'pgdata/global/pg_control').read_bytes()).hexdigest()==r['source_control_sha256']
print(r['manifest_sha256'])'''
    manifest = docker('run', '--rm', '--network', 'none', '--read-only',
        '--mount', 'type=volume,src=' + VOLUME + ',dst=/candidate,readonly',
        '--entrypoint', 'python', HELPER_IMAGE, '-B', '-c', verify)
    if manifest != result['manifest_sha256']:
        raise ValueError('Copy proof mismatch')
    SECRETS.parent.mkdir(mode=0o700, exist_ok=True)
    SECRETS.mkdir(mode=0o700, exist_ok=False)
    password = secrets.token_hex(32)
    descriptor = os.open(SECRETS / 'password', os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(descriptor, 'w') as output:
        output.write(password + '\n')
    started = False
    configured = False
    try:
        docker('run', '-d', '--pull', 'never', '--name', BOOTSTRAP,
               '--label', 'chessism.owner=operational-stage1', '--network', 'none',
               '--read-only', '--user', '999:999', '--memory', '4g', '--cpus', '2',
               '--shm-size', '1g', '--tmpfs', '/tmp:rw,nosuid,size=64m,mode=1777',
               '--mount', 'type=volume,src=' + VOLUME + ',dst=/var/lib/postgresql/data',
               '--entrypoint', 'postgres', PG_IMAGE, '-D', '/var/lib/postgresql/data/pgdata',
               '-c', 'listen_addresses=', '-c', 'port=5432', '-c', 'unix_socket_directories=/tmp',
               '-c', 'autovacuum=off', '-c', 'archive_mode=off', '-c', 'max_wal_size=4GB')
        started = True
        for _ in range(30):
            try:
                identity = json.loads(sql("SELECT json_build_object('database',current_database(),'system_identifier',(pg_control_system()).system_identifier,'active_accounts',(SELECT count(*) FROM account WHERE is_active));"))
                break
            except RuntimeError:
                time.sleep(1)
        else:
            raise RuntimeError('Private candidate bootstrap did not become ready')
        if identity != {'database': DATABASE, 'system_identifier': 7710337909391618064, 'active_accounts': 0}:
            raise ValueError('Unexpected database identity or active imported accounts')
        grants = ','.join('public.' + table for table in WRITABLE)
        sql(f'''BEGIN;
SET password_encryption='scram-sha-256';
CREATE ROLE chessism_candidate LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOINHERIT PASSWORD '{password}';
REVOKE CONNECT,TEMPORARY ON DATABASE {DATABASE} FROM PUBLIC;
GRANT CONNECT,TEMPORARY ON DATABASE {DATABASE} TO chessism_candidate;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
GRANT USAGE ON SCHEMA public,graph_sync,graph_map TO chessism_candidate;
GRANT SELECT ON ALL TABLES IN SCHEMA public,graph_sync,graph_map TO chessism_candidate;
GRANT INSERT,UPDATE,DELETE ON {grants} TO chessism_candidate;
GRANT UPDATE(link) ON public.game TO chessism_candidate;
GRANT UPDATE(id) ON public.cuda_summary_control TO chessism_candidate;
GRANT USAGE,SELECT ON SEQUENCE public.fen_summary_refresh_revision_seq,public.canonical_blunder_dirty_revision_seq TO chessism_candidate;
ALTER ROLE chessism_candidate SET search_path=public;
ALTER ROLE chessism_candidate SET timezone='UTC';
ALTER ROLE chessism_candidate SET lock_timeout='10s';
ALTER ROLE chessism_candidate SET statement_timeout='30min';
ALTER ROLE chessism_candidate SET jit=off;
COMMIT;''')
        verification = json.loads(sql("""SELECT json_build_object(
            'superuser',(SELECT rolsuper FROM pg_roles WHERE rolname='chessism_candidate'),
            'can_update_fen',has_any_column_privilege('chessism_candidate','public.fen','UPDATE'),
            'can_insert_fen',has_table_privilege('chessism_candidate','public.fen','INSERT'),
            'can_delete_fen',has_table_privilege('chessism_candidate','public.fen','DELETE'),
            'can_truncate_fen',has_table_privilege('chessism_candidate','public.fen','TRUNCATE'),
            'can_update_accounts',has_any_column_privilege('chessism_candidate','public.account','UPDATE'),
            'can_refresh_coverage',has_table_privilege('chessism_candidate','public.game_analysis_coverage','INSERT,UPDATE,DELETE'))"""))
        if any(value for key,value in verification.items() if key != 'can_refresh_coverage') or not verification['can_refresh_coverage']:
            raise ValueError('Preparation privileges did not match restrictions')
        for name in ('pg_hba.conf','pg_ident.conf'):
            content = (REPO / 'docker/operational' / name).read_text()
            docker('exec', '-i', '--user', '999:999', BOOTSTRAP, 'sh', '-ec',
                   f'cat > /var/lib/postgresql/data/pgdata/{name}; chmod 600 /var/lib/postgresql/data/pgdata/{name}', input=content)
        record = {**identity, 'copy_manifest_sha256': manifest, 'privileges': verification,
                  'role': 'chessism_candidate', 'writable_tables': WRITABLE,
                  'configured_at': time.time(), 'public_endpoints': [],
                  'hba_sha256': hashlib.sha256((REPO/'docker/operational/pg_hba.conf').read_bytes()).hexdigest()}
        (ROOT/'configuration.json').write_text(json.dumps(record,indent=2)+'\n')
        configured = True
    finally:
        if started:
            # PostgreSQL fast shutdown rolls back clients and checkpoints; no force kill.
            docker('stop', '--signal', 'SIGINT', '--timeout', '-1', BOOTSTRAP)
            stopped = json.loads(docker('inspect', BOOTSTRAP))[0]['State']
            (ROOT/'bootstrap-exit.json').write_text(json.dumps(stopped,indent=2)+'\n')
            if stopped['Running'] or stopped['ExitCode'] != 0:
                raise RuntimeError('Bootstrap shutdown was not clean; retaining container')
            docker('rm', BOOTSTRAP)
    if configured:
        docker('run','--rm','--network','none','--read-only','--user','999:999',
               '--mount','type=volume,src='+VOLUME+',dst=/candidate',
               '--entrypoint','sh',PG_IMAGE,'-ec',
               'test ! -e /candidate/pgdata/postmaster.pid; printf "%s\\n" configured > /candidate/.operational-configured')
        print('Candidate database role/HBA configured; disabled application accounts unchanged. Private bootstrap stopped.')


if __name__ == '__main__':
    main()
