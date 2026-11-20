# Stage D progress — canonical population running

## Current operation — user-authorized run without a time cutoff

The first population reached its two-hour limit and shut down both databases
cleanly. Its partial target `chessism_stage_d_target_20261120` remains preserved.
It recorded 72,060,000 of 77,981,967 FENs after completing games, moves and openings;
continuations and game/FEN references had not started. It is not an accepted target.

The user explicitly removed the process time limit. A fresh replacement is running
in `chessism-stage-d-populate-20261120-retry`, initial host PID `574582`, with target
volume `chessism_stage_d_target_20261120_retry`. There is **no overall elapsed-time
cutoff**. RAM/CPU, target-size and free-space protections remain. Bulk target WAL
allowance is 16 GiB and checkpoint timeout 15 minutes; the first run reported WAL
checkpoints about 29 seconds apart. Import mappings/constraints are unchanged.
Eighteen safety checks pass, including explicit verification that elapsed time
does not stop this population. The 27 passing mapping/ingestion checks are reused.

```sh
python3 /home/jon/Desktop/workshop/last_chessism/.local-migrations/stage-d-population-20261120-retry/monitor.py
```

The viewer uses one alternate terminal screen and refreshes every 120 seconds.
Inspect evidence under this **retry** workspace after completion, then confirm
both databases stopped cleanly. Do not use the earlier failed target for D2.
No push, merge, deployment or existing-service switch is authorized.

## Latest status — representative importer verified

Source revalidation passed: 197/197 matching counts, archive checksum matches,
read-only role confirmed and PostgreSQL cleanly stopped. The importer and bounded
population supervisor are implemented. Real PostgreSQL: 27/27 focused checks;
safety guards: 17/17. See `stage-d-import.md` for mappings, historical exceptions,
the exact resource budget and remaining integration work.

The full selected-data population is running in a new canonical target.
The source-revalidation monitor below is historical; the population monitor is
`.local-migrations/stage-d-population-20261120/monitor.py`. Full population and
D2/D3 verification remain pending; no existing service is being switched.

Population started successfully on 2026-11-20 at 11:15 CST. Container
`chessism-stage-d-populate-20261120`, initial host PID `146387`; new target volume
`chessism_stage_d_target_20261120`. Confirmed canonical initialization, completed
historical audit and committed player/mode datasets; standard games are loading.

```sh
python3 /home/jon/Desktop/workshop/last_chessism/.local-migrations/stage-d-population-20261120/monitor.py
```

After the user reports completion, read `evidence/population-status.json`,
`population-ready.json` and `import/import-result.json` under that workspace.
Verify per-dataset counts, exception records, raw-evaluation/reference checks and
both clean shutdowns before continuing D2. A successful population still requires
derived refresh, application integration and D3 backup/restore verification.

## Current handoff — 2026-11-20

The original supervisor has exited. The retained source volume has the expected
ownership marker and PostgreSQL 15 control data reports **shut down**, without a
postmaster PID. Its last control update was 2026-11-19 18:50 CST. The temporary
evidence directory from that run is no longer available; do not treat missing
evidence as either a passed or failed restore.

A separate bounded revalidation started at 2026-11-20 10:46 CST. It rechecks the
archive checksum and all 197 exact table counts without reinitializing or
restoring the source. It requires the existing restricted reader, checks its
permissions, disables autovacuum and forces read-only transactions. Eleven
supervisor safety tests pass; application A/B/C code remains unchanged.

- Container: `chessism-stage-d-source-verify-20261120`, initial host PID `50956`.
- Same source volume: `chessism_stage_d_source_20261119`.
- Durable ignored workspace: `.local-migrations/stage-d-20261120/`.
- Evidence: workspace `evidence/restore-status.json`, `restored-counts.json`,
  `source-ready.json` on success, and `restore-error.txt` on failure.
- Monitor: `python3 /home/jon/Desktop/workshop/last_chessism/.local-migrations/stage-d-20261120/monitor.py`.
- Limits: 30 minutes, 4 CPUs, 8 GiB RAM, 150 GiB source size and 80 GiB free floor.
- No network or published ports. Exact checkpoint is mounted read-only.

After the user reports completion, inspect this **new** evidence and confirm clean
shutdown. Then continue D1 mapping and representative import. No canonical target
or importer exists yet. Do not repeat the historical restore. Local preparation
commit `b42a3de` and its ancestors were pushed at the user's separate request;
further work remains local unless newly authorized.

## Previous handoff — retained for context

Stage D is in progress; it is not complete or accepted. Starting point:
`refactor/p1-analysis-failure-propagation`, accepted HEAD `5e12a21`.

## Current operation

On 2026-11-19 the isolated historical source restore started successfully at
18:26 CST. Archive identity, size and SHA256 match the verified checkpoint.
Seven restore-supervisor safety tests pass with no failures, errors or skips.
The operation is currently loading historical tables; final restore success and
all 197 exact table counts have **not** yet been verified.

- Workspace: `/tmp/chessism-canonical-stage-d-20261119`
- Container: `chessism-stage-d-source-restore-20261119`
- Source volume: `chessism_stage_d_source_20261119`
- Initial supervisor host PID: `996540`
- Evidence: workspace `evidence/restore-status.json`, `restore-commands.log`,
  `checkpoint-validation.json`, and eventually `source-ready.json`.
- Monitor: `python3 /tmp/chessism-canonical-stage-d-20261119/monitor.py`

The monitor replaces its display every 120 seconds; Ctrl+C stops only the viewer.
The detached supervisor remains running. Limits: 4 CPUs, 8 GiB RAM, two restore
workers, 150 GiB database size, 80 GiB minimum free space, two-hour operation
budget. The checkpoint is mounted read-only; the container has no network or
published ports. It writes only its new source volume and isolated evidence.
It stops PostgreSQL cleanly after validation or failure and retains the volume.
Do not remove or reuse an incomplete source volume without inspecting its state.

## Resume after the user reports completion

Read the live status and evidence first. Confirm a successful terminal status,
`source-ready.json`, matching counts across all 197 tables, and clean PostgreSQL
shutdown before treating the source as ready. On failure, inspect the saved error
and partial counts; preserve the original checkpoint and existing resources.

Next inspect the restored schema and actual historical relationships. Implement
explicit, bounded mappings into a distinct canonical target, starting with the
required representative sample and focused tests. No canonical target or importer
has been created yet. Full selected-data import, D2 real local application/browser
integration, and D3 PostgreSQL-only backup/restore and final comparison remain.

Accepted A/B/C source is unchanged. Original databases, existing Redis/Neo4j,
recovery checkpoint and GCP services remain untouched. No cutover, push, merge or
deployment is authorized. Stage D independent acceptance is still required.
