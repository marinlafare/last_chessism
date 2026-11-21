"""Prepare/start/inspect/stop only the explicitly owned synthetic Stage D stack."""
import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess

ROOT = Path(__file__).resolve().parents[1]
OWNER = 'stage-d-integration-20261121'
PROJECT = 'chessism-'+OWNER
WORKSPACE = ROOT/'.local-migrations'/OWNER
SOURCE = WORKSPACE/'runtime-source'
DOCKER = ['docker', '--host', 'unix:///var/run/docker.sock']


def compose(*arguments, **kwargs):
    env = {**os.environ, 'CHESSISM_STAGE_D_SOURCE': str(SOURCE)}
    return subprocess.run(DOCKER+['compose', '--env-file', '/dev/null', '--project-name', PROJECT,
        '--file', str(ROOT/'dev_tools/compose.stage-d.yml'), *arguments], env=env, check=True, **kwargs)


def prepare():
    marker = WORKSPACE/'.stage-d-owner'
    WORKSPACE.mkdir(parents=True, exist_ok=True)
    if marker.exists() and marker.read_text() != OWNER:
        raise RuntimeError('Foreign integration workspace; refusing to change it')
    marker.write_text(OWNER)
    tracked = subprocess.check_output(['git', 'ls-files', '-z'], cwd=ROOT).decode().split('\0')
    # Include new harness files before their local commit; never arbitrary user files.
    additions = ['dev_tools/compose.stage-d.yml', 'scripts/stage_d_integration.py',
                 'tests/stage_d_runtime.py', 'tests/check_stage_d_application.py',
                 'tests/check_stage_d_reads.py', 'chessism_web/scripts/test-stage-d-browser.mjs']
    for name in sorted(set(tracked+additions)):
        if not name or name.startswith(('.env', '.local-', '.git/', 'research_data/', 'api_logs/')):
            continue
        path = ROOT/name
        if not path.is_file():
            continue
        if path.is_symlink():
            raise RuntimeError('Source snapshot refuses symlinks: '+name)
        target = SOURCE/name
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(path, target)
    print('Prepared source snapshot without inherited .env or live data:', SOURCE)


def owned_containers():
    ids = subprocess.check_output(DOCKER+['ps', '-aq', '--filter', 'label=com.docker.compose.project='+PROJECT], text=True).split()
    if ids:
        for row in json.loads(subprocess.check_output(DOCKER+['inspect', *ids])):
            if row['Config']['Labels'].get('chessism.owner') != OWNER:
                raise RuntimeError('Foreign container in reserved Stage D project')
    return ids


def validate_config():
    if (WORKSPACE/'.stage-d-owner').read_text() != OWNER:
        raise RuntimeError('Integration workspace ownership mismatch')
    config = json.loads(compose('config', '--format', 'json', capture_output=True, text=True).stdout)
    if config.get('volumes') or not config['networks']['isolated'].get('internal'):
        raise RuntimeError('Integration requires private backend networking and no persistent volumes')
    for name, service in config['services'].items():
        if name != 'web' and set(service['networks']) != {'isolated'}:
            raise RuntimeError('Only the frontend may join the loopback browser bridge')
        if service.get('labels', {}).get('chessism.owner') != OWNER:
            raise RuntimeError('Missing explicit service ownership')
        for mount in service.get('volumes', []):
            if (mount['type'] != 'bind' or not mount.get('read_only')
                    or not Path(mount['source']).resolve().is_relative_to(SOURCE.resolve())):
                raise RuntimeError('Integration mount is outside the read-only source snapshot')
        for port in service.get('ports', []):
            if port.get('host_ip') != '127.0.0.1':
                raise RuntimeError('Integration publishes only loopback endpoints')
    return config


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=['prepare', 'start', 'status', 'stop'])
    args = parser.parse_args()
    if ROOT != Path('/home/jon/Desktop/workshop/last_chessism'):
        raise RuntimeError('This Stage D task is restricted to the authorized repository')
    if args.action == 'prepare':
        if owned_containers():
            raise RuntimeError('Stop the owned stack before replacing its source snapshot')
        prepare()
    elif args.action == 'start':
        validate_config()
        if owned_containers():
            raise RuntimeError('Existing Stage D containers: inspect status instead of recreating them')
        compose('up', '--detach', '--no-build', '--pull', 'never')
    elif args.action == 'status':
        owned_containers()
        compose('ps', '--all')
    else:
        owned_containers()
        compose('down', '--timeout', '60')


if __name__ == '__main__':
    main()
