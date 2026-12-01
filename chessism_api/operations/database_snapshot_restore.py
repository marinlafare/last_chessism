"""Restore custom-format snapshots only into a disposable, private cluster."""
import asyncio
from pathlib import Path
import os
import asyncpg

from .database_snapshot import run_progress_command, snapshot_path


async def prepare_cluster(backup, manifest, pgdata, progress):
    from . import database_restore_tests as r
    from . import database_backups as b
    from .backup_scope import manifest_components
    manifest_components(manifest)
    if (pgdata.is_symlink() or r.RESTORE_TEST_ROOT.is_symlink()
            or not pgdata.resolve().is_relative_to(r.RESTORE_TEST_ROOT.resolve())
            or (pgdata.exists() and any(pgdata.iterdir()))):
        raise RuntimeError('Snapshot initialization requires an empty disposable target')
    archive = snapshot_path(backup["backup_id"])
    if manifest.get("format") != "chessism-pg-dump-custom" or manifest.get("archive_file") != archive.name:
        raise RuntimeError("Missing or inconsistent compressed snapshot manifest")
    if not archive.is_file() or archive.stat().st_size != int(backup["repository_bytes"]):
        raise RuntimeError("Compressed snapshot is missing or has the wrong size")
    await progress("Verifying the compressed archive checksum before restoring")
    checksum = await asyncio.to_thread(b._sha256, archive)
    if checksum != manifest.get("archive_sha256") or checksum != backup.get("archive_sha256"):
        raise RuntimeError("Compressed snapshot checksum mismatch")
    database = manifest["database"]
    if database["name"] != r.RESTORE_DATABASE or database["owner"] != r.RESTORE_USER:
        raise RuntimeError("Snapshot database/owner differs from the restore-test configuration")
    await r._run_command_capture(
        str(Path(r.PG_CTL).with_name("initdb")), "-D", str(pgdata),
        f"--username={r.RESTORE_USER}", "--auth-local=trust", "--auth-host=reject",
        f"--encoding={database['encoding']}", f"--lc-collate={database['collate']}",
        f"--lc-ctype={database['ctype']}",
    )


async def restore_archive(backup_id, socket_dir, pgdata, progress):
    from . import database_restore_tests as r
    from . import database_backups as b
    from .exports.backup_roles import restore_role_sql
    # Never use DATABASE_URL/PGHOST for a restore. The private socket is
    # mandatory and pgdata is checked against the owned rehearsal workspace.
    if not pgdata.resolve().is_relative_to(r.RESTORE_TEST_ROOT.resolve()):
        raise RuntimeError("Restore target is outside the disposable workspace")
    if not (socket_dir / ".s.PGSQL.55432").exists():
        raise RuntimeError("The private restore PostgreSQL socket is missing")
    # Check the actual server before creating roles or restoring anything.
    # pg_restore --create alone can otherwise reach an already existing DB.
    connection = await asyncpg.connect(host=str(socket_dir), port=55432,
        user=r.RESTORE_USER, database='postgres',
        server_settings={'default_transaction_read_only': 'on'})
    try:
        directory = await connection.fetchval("SHOW data_directory")
        if Path(directory).resolve() != pgdata.resolve():
            raise RuntimeError('Private restore socket belongs to a different cluster')
        if await connection.fetchval('SELECT EXISTS(SELECT 1 FROM pg_database WHERE datname=$1)', r.RESTORE_DATABASE):
            raise RuntimeError('Refusing to overwrite an existing restore database')
    finally:
        await connection.close()
    env = {k: v for k, v in os.environ.items() if not k.startswith("PG")}
    env["PGOPTIONS"] = "-c maintenance_work_mem=256MB -c statement_timeout=0"
    manifest = b._read_json(b.MANIFEST_DIRECTORY / f'{backup_id}.json', {})
    roles_sql = restore_role_sql(manifest)
    if roles_sql:
        await run_progress_command('psql','--no-psqlrc','--no-password','--set=ON_ERROR_STOP=1',
            f'--host={socket_dir}','--port=55432',f'--username={r.RESTORE_USER}',
            '--dbname=postgres','--command',roles_sql,env=env,progress=progress)
    def capacity():
        import shutil
        if shutil.disk_usage(r.RESTORE_TEST_ROOT).free < 2_000_000_000:
            raise r.RestoreTestCapacityError("Restore stopped to preserve local disk headroom")
    await run_progress_command(
        "pg_restore", "--create", "--exit-on-error", "--verbose", "--jobs=2", "--no-password",
        f"--host={socket_dir}", "--port=55432", f"--username={r.RESTORE_USER}",
        "--dbname=postgres", str(snapshot_path(backup_id)), env=env,
        progress=progress, capacity_check=capacity,
    )
