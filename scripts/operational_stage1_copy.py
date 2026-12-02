"""One cold reflink copy and byte verification. Never starts PostgreSQL.

Run only in the Stage 1 helper: /source read-only, /target new and empty,
/evidence writable. An interrupted target is retained and automatic reuse refused.
"""
import hashlib
import json
import os
from pathlib import Path
import shutil
import stat
import subprocess
import time

GIB = 1024**3
SYSTEM_ID = '7710337909391618064'
OWNER = 'chessism-stage-d-target-20261120-retry'
CONTROL_SHA = '7565c98630ae485c8555e2a325af3a05d1093b709ee9e989b296e1a670ca16b3'
FREE_FLOOR = 80 * GIB


def write_json(path, value):
    temporary = path.with_suffix(path.suffix + '.tmp')
    temporary.write_text(json.dumps(value, indent=2) + '\n')
    temporary.replace(path)


def fingerprint(path, *, sync=False):
    digest = hashlib.sha256()
    with path.open('rb') as stream:
        for block in iter(lambda: stream.read(4 * 1024**2), b''):
            digest.update(block)
        if sync:
            os.fsync(stream.fileno())
    return digest.hexdigest()


def inventory(root):
    rows = {}
    for path in [root, *sorted(root.rglob('*'))]:
        item = path.lstat()
        if not (stat.S_ISDIR(item.st_mode) or stat.S_ISREG(item.st_mode)):
            raise ValueError(f'Unexpected link or special file: {path.relative_to(root)}')
        rows[str(path.relative_to(root))] = (
            item.st_mode, item.st_uid, item.st_gid,
            item.st_size if stat.S_ISREG(item.st_mode) else 0,
            item.st_mtime_ns,
        )
    return rows


def inspect_source(source):
    if not os.statvfs(source).f_flag & os.ST_RDONLY:
        raise ValueError('Source mount must be read-only')
    if (source / '.stage-d-owner').read_text().strip() != OWNER:
        raise ValueError('Source ownership marker mismatch')
    pgdata = source / 'pgdata'
    if (pgdata / 'PG_VERSION').read_text().strip() != '15':
        raise ValueError('PostgreSQL 15 required')
    if (pgdata / 'postmaster.pid').exists() or list((pgdata / 'pg_tblspc').iterdir()):
        raise ValueError('Active cluster or external tablespaces refused')
    control = subprocess.check_output(['pg_controldata', str(pgdata)], text=True,
                                     env={**os.environ, 'LC_ALL': 'C'})
    fields = dict(line.split(':', 1) for line in control.splitlines() if ':' in line)
    if fields['Database cluster state'].strip() != 'shut down':
        raise ValueError('Source must be cleanly shut down')
    if fields['Database system identifier'].strip() != SYSTEM_ID:
        raise ValueError('Source system identity mismatch')
    if fingerprint(pgdata / 'global/pg_control') != CONTROL_SHA:
        raise ValueError('Source control file changed since approved inspection')
    return inventory(source)


def copy_and_verify(source, target, evidence):
    if list(target.iterdir()):
        raise ValueError('Target must be new and empty; automatic reuse refused')
    before = inspect_source(source)
    files = [(name, meta) for name, meta in before.items() if stat.S_ISREG(meta[0])]
    total = sum(meta[3] for _, meta in files)
    free = shutil.disk_usage(target).free
    # Budget as if reflinks took full space: copy + 32 GiB growth + 80 GiB floor.
    if free < total + 32 * GIB + FREE_FLOOR:
        raise ValueError('Insufficient space for copy, growth and 80 GiB free floor')
    started = time.time()
    progress = {'phase': 'Cold copy using Btrfs reflinks', 'started_at': started,
                'total_bytes': total, 'verified_bytes': 0, 'free_bytes': free}
    write_json(evidence / 'copy-progress.json', progress)
    # Reflink failure stops here; never silently fall back to a costly second path.
    subprocess.run(['cp', '--archive', '--reflink=always', str(source) + '/.', str(target)], check=True)
    if inventory(target) != before:
        raise ValueError('Copy metadata/inventory differs from the source')
    progress.update(phase='Verify cold copy bytes', verification_started_at=time.time())
    manifest = hashlib.sha256()
    with (evidence / 'copy-files.jsonl').open('x') as report:
        for name, meta in files:
            if shutil.disk_usage(target).free < FREE_FLOOR:
                raise ValueError('Free-space floor reached; retaining unfinished copy')
            expected = fingerprint(source / name)
            actual = fingerprint(target / name, sync=True)
            if actual != expected:
                raise ValueError('Cold copy checksum mismatch: ' + name)
            row = json.dumps({'path': name, 'bytes': meta[3], 'sha256': actual}, sort_keys=True)
            report.write(row + '\n')
            manifest.update((row + '\n').encode())
            progress.update(verified_bytes=progress['verified_bytes'] + meta[3],
                            checked_at=time.time(), free_bytes=shutil.disk_usage(target).free)
            write_json(evidence / 'copy-progress.json', progress)
        report.flush()
        os.fsync(report.fileno())
    if inspect_source(source) != before or inventory(target) != before:
        raise ValueError('Source or target changed during verification')
    for directory in [*reversed(sorted(p for p in target.rglob('*') if p.is_dir())), target]:
        descriptor = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(descriptor)
        finally:
            os.close(descriptor)
    result = {**progress, 'phase': 'Cold copy verified; database not started',
              'source_volume': 'chessism_stage_d_target_20261120_retry',
              'target_volume': 'chessism_v1_operational_pg', 'system_identifier': SYSTEM_ID,
              'files_verified': len(files), 'manifest_sha256': manifest.hexdigest(),
              'source_control_sha256': CONTROL_SHA, 'finished_at': time.time()}
    write_json(evidence / 'copy-result.json', result)
    write_json(target / '.operational-copy-verified.json', result)
    write_json(evidence / 'copy-progress.json', result)


if __name__ == '__main__':
    copy_and_verify(Path('/source'), Path('/target'), Path('/evidence'))
