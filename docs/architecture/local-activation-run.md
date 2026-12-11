# Controlled local activation — December 11, 2026

The user authorized the [prepared activation plan](controlled-local-activation.md).
Repository: `/home/jon/Desktop/workshop/last_chessism`; branch
`refactor/p1-analysis-failure-propagation`; preparation checkpoint `16dc3ee`.
Accepted checkpoint `3486d94` is an ancestor. The initial worktree was clean.

## Preflight completed; recovery must pass before activation

Only candidate PostgreSQL and Redis have been started. No account, API, frontend,
Stockfish or general ARQ worker has been activated. PostgreSQL schema validation
and the operational source witness passed without modifying application records:

| Check | Actual value |
| --- | --- |
| Database | `chessism_canonical_stage_d_20261120_retry` |
| System ID | `7710337909391618064` |
| Canonical version | 17 |
| Database size | 78,406,557,031 bytes |
| Games | 1,224,601 |
| Coverage rows | 1,211,014 |
| Player-side engine summaries | 2,339,286 |
| Active accounts / sessions | 0 / 0 |
| Candidate Redis keys | 0 before recovery |
| Graph synchronization | Disabled |
| Saved raw FEN witness | Eight complete records match Stage 1, including provenance |
| Sample game summary | Both player sides present |

The six prepared image/base IDs match the preparation record. Installed packages
were recorded per image; API uses pinned `pglast==5.9`, while the backup-only image
does not require or contain it. No dependency was changed. Initial space checks
found 331,066,654,720 SSD bytes and 600,421,404,672 external bytes available.

New resources, created only after collision checks:

- `chessism_v1_operational_socket` — candidate peer maintenance socket.
- `chessism_v1_activation_restore` — dedicated disposable restore workspace.
- `/main-monitor-db-backups/chessism-v1-local` — retained operational backup namespace.
- Its `activation-config` directory — source/configuration and exact image archives.

Existing PG/Redis volumes are reused. All three historical import volumes remain
detached. The old checkpoint was positively located without modifying it. Other
repositories and already running auxiliary containers were left untouched.

The short launch check caught a narrow configuration issue: Python scripts mounted
at `/recovery.py` or `/activation-check.py` need `PYTHONPATH=/app` to import the
packaged application. This is now explicit for the recovery service. The corrected
real-container launch check passed. An earlier ancillary dependency-reporting
command also failed because it incorrectly expected `pglast` in the backup image;
actual per-image metadata supersedes that assumption. Both attempts are recorded;
neither started a backup, weakened a check or changed dependencies.

## Recovery execution and resumption

Local operation directory:
`.local-migrations/activation-20261211/`.

`supervisor.py` saves compatible source/configuration and one combined image archive
(shared layers are not saved in separate duplicate archives), then launches the
accepted PostgreSQL-only backup and exactly one disposable restore. Its additional
read-only witness compares required counts, eight complete raw FEN records, both
sample game summaries, saved global projections and rankings before the accepted
restore cleanup. Existing schema/catalog, sequence and backup validation remain
enabled. It does not rebuild data or perform a second import/restore.

The authoritative phase, actual exits and evidence are under `evidence/` in that
directory. `monitor.py` refreshes a single screen every 120 seconds and sounds on
completion/failure. No account activation or service startup is chained after the
recovery operation. The user will report completion before evidence is reviewed.

After a successful restore, resume with the approved exact existing account:
Jonathan, `676679bb-e1af-4a1a-8814-61d2b8491f95`, administrator. The user must supply
the new password through local hidden input; do not invent a password or request
it in chat. Create independent machine credentials without logging their values,
apply the restricted grants, provision that account, then follow the prepared
dependency startup order and the user's synthetic-only writing smoke tests.

If recovery fails, preserve the checkpoint and diagnostic state, keep all account
and application activation blocked, and report the concrete failure. Do not restore
over the candidate. The existing rollback procedure and historical protections
continue to apply. Host `vm.overcommit_memory` remains 0; no shared-host setting
has been changed. Public deployment, GitHub integration and tablebase/cloud/Neo4j
activation remain outside this operation.
