"""Sequential Stage 1 image build, import smoke and verified cold copy.

No cluster/services are started. Every command has a real exit record. Existing
evidence or target volumes refuse an automatic relaunch; failures retain work.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import time

REPO = Path('/home/jon/Desktop/workshop/last_chessism')
DOCKER = ['docker', '--host', 'unix:///var/run/docker.sock']
SOURCE = 'chessism_stage_d_target_20261120_retry'
TARGET = 'chessism_v1_operational_pg'
IMAGE = 'chessism-v1-local-backup:stage1-71daca4'
HELPER = 'chessism-v1-stage1-cold-copy'


def save(path, value):
    temporary = path.with_suffix('.tmp')
    temporary.write_text(json.dumps(value, indent=2) + '\n')
    temporary.replace(path)


def docker_text(*args):
    return subprocess.check_output(DOCKER + list(args), text=True).strip()


def source_available():
    source = json.loads(docker_text('volume', 'inspect', SOURCE))[0]
    if source['Labels'] != {'chessism.role': 'canonical-target',
                            'chessism.run': '20261120-retry', 'chessism.stage': 'D'}:
        raise ValueError('Frozen source label mismatch')
    if docker_text('ps', '-aq', '--filter', 'volume=' + SOURCE):
        raise ValueError('Frozen source is attached to a container')
    return source


def run(evidence, built_image_id=None):
    if REPO != Path.cwd().resolve():
        raise ValueError('Run from the authorized Chessism repository')
    evidence.mkdir(parents=True, exist_ok=True)
    status_path = evidence / 'status.json'
    if status_path.exists():
        raise ValueError('Existing attempt evidence: automatic overwrite refused')
    state = {'started_at': time.time(), 'pid': os.getpid(), 'status': 'running',
             'stage': 'Preflight', 'exit_code': None}
    save(status_path, state)

    def command(stage, log_name, args):
        state.update(stage=stage, stage_started_at=time.time())
        save(status_path, state)
        started = time.time()
        with (evidence / log_name).open('x') as log:
            result = subprocess.run(args, cwd=REPO, stdout=log, stderr=subprocess.STDOUT)
        with (evidence / 'commands.jsonl').open('a') as records:
            records.write(json.dumps({'command': args, 'log': log_name,
                                     'started_at': started, 'finished_at': time.time(),
                                     'exit_code': result.returncode}) + '\n')
        if result.returncode:
            raise RuntimeError(f'{stage} failed (exit {result.returncode}); see {log_name}')

    try:
        source = source_available()
        volumes = docker_text('volume', 'ls', '-q').splitlines()
        if TARGET in volumes or 'chessism_v1_operational_redis' in volumes:
            raise ValueError('Candidate volume already exists; no automatic reuse')
        if docker_text('ps', '-aq', '--filter', 'label=com.docker.compose.project=chessism-v1-local'):
            raise ValueError('Candidate Compose project is already in use')
        if docker_text('network', 'ls', '-q', '--filter', 'name=^chessism-v1-local_candidate$'):
            raise ValueError('Candidate network already exists; refusing implicit reuse')
        if docker_text('image', 'ls', '-q', IMAGE) and not built_image_id:
            raise ValueError('Candidate image tag already exists; refusing implicit overwrite')
        if built_image_id and docker_text('image', 'inspect', IMAGE, '--format', '{{.Id}}') != built_image_id:
            raise ValueError('Explicitly reused image identity mismatch')
        if docker_text('ps', '-aq', '--filter', 'name=^/' + HELPER + '$'):
            raise ValueError('Cold-copy helper name is already in use')
        free = os.statvfs('/var/lib/docker')
        free_bytes = free.f_bavail * free.f_frsize
        if free_bytes < 94_861_012_070 + 120 * 1024**3:
            raise ValueError('Need full source size + 32 GiB growth + 8 GiB build + 80 GiB free floor')
        hashes = {name: hashlib.sha256((REPO / name).read_bytes()).hexdigest() for name in (
            'postgres-backup/Dockerfile', 'requirements.txt', 'worker.py',
            'compose.operational.yml', 'scripts/operational_stage1_copy.py')}
        save(evidence / 'preflight.json', {'head': subprocess.check_output(
            ['git', 'rev-parse', 'HEAD'], text=True).strip(), 'source': source,
            'free_bytes': free_bytes, 'input_hashes': hashes})
        if not built_image_id:
            command('1/3 — Build corrected backup worker', 'image-build.log', DOCKER + [
                'build', '--progress=plain', '-f', 'postgres-backup/Dockerfile',
                '--target', 'backup-worker', '-t', IMAGE, '.'])
        image_id = docker_text('image', 'inspect', IMAGE, '--format', '{{.Id}}')
        save(evidence / 'image.json', {'tag': IMAGE, 'id': image_id, 'reused': bool(built_image_id)})
        command('2/3 — Offline backup-worker import smoke', 'image-import.log', DOCKER + [
            'compose', '--env-file', '/dev/null', '-f', 'compose.operational.yml',
            'run', '--rm', '--no-deps', 'backup-import-smoke'])
        for name, expected in hashes.items():
            if hashlib.sha256((REPO / name).read_bytes()).hexdigest() != expected:
                raise ValueError('Preparation input changed while building: ' + name)
        source_available()
        if TARGET in docker_text('volume', 'ls', '-q').splitlines():
            raise ValueError('Target was created concurrently; refusing reuse')
        command('3/3 — Create one new operational volume', 'volume-create.log', DOCKER + [
            'volume', 'create', '--label', 'chessism.owner=operational-stage1',
            '--label', 'chessism.role=operational-copy', '--label', 'chessism.source=' + SOURCE, TARGET])
        save(evidence / 'target-volume.json', json.loads(docker_text('volume', 'inspect', TARGET))[0])
        command('3/3 — Cold copy and byte verification', 'copy.log', DOCKER + [
            'run', '--rm', '--pull', 'never', '--name', HELPER,
            '--label', 'chessism.owner=operational-stage1', '--network', 'none',
            '--read-only', '--user', '0:0', '--cpus', '2', '--memory', '512m',
            '--mount', f'type=volume,src={SOURCE},dst=/source,readonly',
            '--mount', f'type=volume,src={TARGET},dst=/target',
            '--mount', f'type=bind,src={evidence},dst=/evidence',
            '--mount', f'type=bind,src={REPO / "scripts/operational_stage1_copy.py"},dst=/copy.py,readonly',
            '--entrypoint', 'python', image_id, '-B', '/copy.py'])
        source_available()
        result = json.loads((evidence / 'copy-result.json').read_text())
        if result['verified_bytes'] != result['total_bytes']:
            raise ValueError('Cold copy verification is incomplete')
        state.update(status='finished', exit_code=0,
                     stage='Image and cold copy verified — database preparation pending')
    except Exception as error:
        state.update(status='failed', exit_code=1, message=str(error))
    finally:
        state['finished_at'] = time.time()
        save(status_path, state)
    return state['exit_code']


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--evidence', type=Path, required=True)
    parser.add_argument('--built-image-id', help='Explicit identity of a previously successful build to reuse')
    args = parser.parse_args()
    raise SystemExit(run(args.evidence.resolve(), args.built_image_id))
