"""Bounded population of a new, explicitly owned Stage D canonical volume.

Run only in the isolated container with /stage-data (retained source), /target-data
(new target), /verification (read-only source evidence) and /evidence mounted.
No application environment, network listener or live database URL is consulted.
"""
import asyncio
import json
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import sys
import time

from chessism_api.database.postgresql import canonical
from scripts.init_canonical_db import isolated_target
from scripts.stage_d_import import import_history, write_json


SOURCE = Path('/stage-data/pgdata')
TARGET = Path('/target-data/pgdata')
SOURCE_SOCKET = Path('/tmp/chessism-canonical-stage-d-source')
TARGET_SOCKET = Path('/tmp/chessism-canonical-stage-d-target')
EVIDENCE = Path('/evidence')
VERIFICATION = Path('/verification')
DATABASE = 'chessism_canonical_stage_d_20261120'
SOURCE_ID = '7710043640362340367'
TARGET_OWNER = 'chessism-stage-d-target-20261120'
GIB = 1024**3
MAX_SECONDS = 7200
MAX_TARGET_BYTES = 140*GIB
MIN_FREE_BYTES = 80*GIB


def validate_resources():
    if os.geteuid() == 0:
        raise ValueError('Population must run as the isolated PostgreSQL user')
    if (SOURCE.parent/'.stage-d-owner').read_text().strip() != 'chessism-stage-d-20261119':
        raise ValueError('Historical source ownership mismatch')
    if (TARGET.parent/'.stage-d-owner').read_text().strip() != TARGET_OWNER:
        raise ValueError('Canonical target ownership mismatch')
    if TARGET.exists() or (SOURCE/'postmaster.pid').exists():
        raise ValueError('Existing target or active source; automatic overwrite/takeover refused')
    ready=json.loads((VERIFICATION/'source-ready.json').read_text())
    status=json.loads((VERIFICATION/'restore-status.json').read_text())
    counts=json.loads((VERIFICATION/'restored-counts.json').read_text())
    if (status['status']!='finished' or status['exit_code']!=0 or not ready['read_only']
            or ready['archive_sha256']!='d4a050c44cb0bae20a5906c4b776fd706878cc57614bf60f752d657e6b18420b'
            or ready['tables_verified']!=197 or len(counts)!=197
            or any(r['rows']!=r['restored_rows'] for r in counts)):
        raise ValueError('Historical source verification is incomplete')
    control=subprocess.check_output(['pg_controldata',str(SOURCE)],text=True,
        env={**os.environ,'LC_ALL':'C'},timeout=20)
    if (not re.search(r'^Database cluster state:\s+shut down\s*$',control,re.MULTILINE)
            or not re.search(r'^Database system identifier:\s+'+SOURCE_ID+r'\s*$',control,re.MULTILINE)):
        raise ValueError('Historical source identity or clean shutdown does not match')
    isolated_target(TARGET_SOCKET,DATABASE)


class Population:
    def __init__(self):
        self.started=time.time()
        self.clock=time.monotonic()
        self.cancelled=False
        self.owned=[]
        self.target_bytes=0
        self.status={'status':'starting','stage':'Validate isolated source and fresh target',
            'started_at':self.started,'budget':{'seconds':MAX_SECONDS,'cpus':4,'memory_gib':8,
                                             'target_gib':140,'minimum_free_gib':80}}

    def update(self,**values):
        self.status.update(values)
        self.status.update(checked_at=time.time(),elapsed_seconds=time.monotonic()-self.clock)
        write_json(EVIDENCE/'population-status.json',self.status)

    def check_budget(self):
        if self.cancelled or (EVIDENCE/'STOP_POPULATION').exists():
            raise RuntimeError('Population stop requested; retaining partial target and evidence')
        if time.monotonic()-self.clock>MAX_SECONDS:
            raise RuntimeError('Population reached the two-hour budget')
        if shutil.disk_usage(TARGET.parent).free<MIN_FREE_BYTES:
            raise RuntimeError('Population reached the 80 GiB free-space floor')
        if self.target_bytes>MAX_TARGET_BYTES:
            raise RuntimeError('Canonical target exceeded the 140 GiB size budget')

    def command(self,args):
        with (EVIDENCE/'population-commands.log').open('a') as output:
            subprocess.run(args,check=True,stdout=output,stderr=output,timeout=90)

    def prepare(self):
        validate_resources()
        self.check_budget()
        self.command(['initdb','-D',str(TARGET),'-U','stage_d_target_admin',
                      '--encoding=UTF8','--locale=en_US.utf8','--auth-local=trust','--auth-host=reject'])
        for socket in (SOURCE_SOCKET,TARGET_SOCKET): socket.mkdir(mode=0o700)
        with (TARGET/'postgresql.conf').open('a') as output:
            output.write(f"\nlisten_addresses=''\nport=55432\nunix_socket_directories='{TARGET_SOCKET}'\n"
                "shared_buffers='1GB'\nwork_mem='64MB'\nmaintenance_work_mem='512MB'\n"
                "max_connections=20\nmax_wal_size='2GB'\ntemp_file_limit='8GB'\narchive_mode=off\n")
        for data,name,options in [(SOURCE,'source','-c default_transaction_read_only=on -c autovacuum=off -c temp_file_limit=8GB'),
                                  (TARGET,'target','')]:
            self.owned.append(data)
            self.command(['pg_ctl','-D',str(data),'-l',str(EVIDENCE/(name+'-postgres.log')),
                          '-o',options,'-w','-t','60','start'])
        self.command(['createdb','-h',str(TARGET_SOCKET),'-p','55432','-U','stage_d_target_admin',DATABASE])

    def progress(self,stage,count):
        self.check_budget()
        if stage!=self.status.get('stage'):
            self.status['stage_started_at']=time.time()
        self.update(status='running',stage=stage,copied=count)

    async def execute(self):
        import asyncpg
        connections=[]
        job=None
        try:
            source=await asyncpg.connect(host=str(SOURCE_SOCKET),port=55432,user='chessism_stage_d_reader',
                database='chessism_history_stage_d',password='',timeout=10,
                server_settings={'default_transaction_read_only':'on'})
            connections.append(source)
            if await source.fetchval('SHOW transaction_read_only')!='on':
                raise ValueError('Source connection is not read-only')
            target=await asyncpg.connect(host=str(TARGET_SOCKET),port=55432,user='stage_d_target_admin',
                database=DATABASE,password='',timeout=10)
            connections.append(target)
            self.update(status='running',stage='Initialize empty canonical target')
            if not await canonical.initialize(target):
                raise ValueError('Population requires a newly initialized canonical target')
            observer=await asyncpg.connect(host=str(TARGET_SOCKET),port=55432,user='stage_d_target_admin',
                database=DATABASE,password='',timeout=10)
            connections.append(observer)
            self.update(stage='Audit historical records and preserve import exceptions')
            job=asyncio.create_task(import_history(source,target,EVIDENCE/'import',progress=self.progress))
            checked=0
            while not job.done():
                self.check_budget()
                now=time.monotonic()
                if now-checked>15:
                    self.target_bytes=await observer.fetchval('SELECT pg_database_size(current_database())',timeout=10)
                    checked=now
                    self.status.update(target_bytes=self.target_bytes,free_bytes=shutil.disk_usage(TARGET.parent).free)
                self.update()
                await asyncio.wait({job},timeout=2)
            result=await job
            self.target_bytes=await observer.fetchval('SELECT pg_database_size(current_database())',timeout=10)
            self.check_budget()
            write_json(EVIDENCE/'population-ready.json',{'database':DATABASE,'schema_version':canonical.VERSION,
                'target_bytes':self.target_bytes,'source_read_only':True,'derived_refresh_pending':True,
                'integration_verified':False,'datasets':result['datasets'],'evaluations':result['evaluations']})
        finally:
            primary_failure=sys.exc_info()[0] is not None
            if job is not None and not job.done():
                job.cancel()
                try:
                    await job
                except (asyncio.CancelledError,Exception):
                    pass  # Retain the primary stop/budget error after transaction cleanup.
            closed=await asyncio.gather(*(connection.close(timeout=30)
                                          for connection in reversed(connections)),return_exceptions=True)
            failures=[str(result) for result in closed if isinstance(result,BaseException)]
            if failures:
                write_json(EVIDENCE/'connection-cleanup-errors.json',failures)
                # Server shutdown below still waits for every owned cluster.
                if not primary_failure:
                    raise RuntimeError('Connection cleanup failed; see saved cleanup evidence')

    def stop(self):
        self.update(status='stopping',stage='Close isolated databases and complete rollback/checkpoint cleanup')
        for data in reversed(self.owned):
            if (data/'postmaster.pid').exists():
                with (EVIDENCE/'population-commands.log').open('a') as output:
                    subprocess.run(['pg_ctl','-D',str(data),'-m','fast','-w','-t','120','stop'],
                                   stdout=output,stderr=output,check=False)
                while (data/'postmaster.pid').exists():
                    self.update(status='cleanup_blocked',stage='Waiting for isolated PostgreSQL cleanup; no force termination')
                    time.sleep(2)


def main():
    job=Population()
    def request_stop(signum,frame): job.cancelled=True
    signal.signal(signal.SIGTERM,request_stop)
    signal.signal(signal.SIGINT,request_stop)
    error=None
    try:
        job.update()
        job.prepare()
        asyncio.run(job.execute())
    except BaseException as failure:
        error=type(failure).__name__+': '+str(failure)
        (EVIDENCE/'population-error.txt').write_text(error+'\n')
    finally:
        job.stop()
    job.update(status='failed' if error else 'finished',exit_code=1 if error else 0,message=error,
               finished_at=time.time(),stage='Population stopped — review evidence' if error else
               'Canonical data populated and stopped — derived refresh and integration pending')
    return 1 if error else 0


if __name__=='__main__': raise SystemExit(main())
