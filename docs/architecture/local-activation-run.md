# Controlled local activation — December 11, 2026

The user authorized the [prepared activation plan](controlled-local-activation.md).
Repository: `/home/jon/Desktop/workshop/last_chessism`; branch
`refactor/p1-analysis-failure-propagation`; preparation checkpoint `16dc3ee`.
Accepted checkpoint `3486d94` is an ancestor. The initial worktree was clean.

## Current state — local activation completed

The user supplied credentials and the authorized local activation has completed.
Jonathan is active as admin; API/frontend, the local engine and four workers are
running with the isolated candidate. The temporary supplied-password file was
removed. See [the completion record](local-activation-completed.md) for actual smoke
results, narrow startup corrections, limitations, resource identities and safe
stop/restart commands. No push or public deployment occurred.

The following sections preserve the earlier recovery and credential-gate history.

## Historical gate — recovery verified; awaiting the user password

Recovery completed successfully on December 11 at 11:03:24 CST; the supervisor
finished with exit 0 after 3,074.78 seconds (51 minutes 15 seconds). The actual
recovery command also exited 0. The evidence was inspected after the user's
completion notification; this is not a conclusion based only on monitor status.

- Checkpoint: `snapshot-20261211T161252-166766dd3adf`.
- Retained archive:
  `/main-monitor-db-backups/chessism-v1-local/database/snapshots/snapshot-20261211T161252-166766dd3adf.dump`.
- Size: 6,464,494,910 bytes. SHA256:
  `864131dfc859b9df80af3b0b6390f2485b1cedbd220e92a97d4a7b2c31fae703`.
- Compatible source/configuration and the 1,839,816,192-byte combined image archive:
  `/main-monitor-db-backups/chessism-v1-local/activation-config/`; source `d2add82`.
- Restore verification: PostgreSQL 15.18, canonical schema 17 and its catalog,
  all 13 identifier sequences, valid FEN primary key, required relations,
  algorithms/matrix metadata, matching saved projections/rankings and identical
  eight-record raw evaluation/provenance witness. The live restored counts matched
  1,224,601 games, 1,211,014 coverage rows and 2,339,286 player-side summaries;
  both sampled player perspectives matched. The disposable restored cluster was
  stopped and removed. No prior recovery point was retired.

The restored database's smaller physical size (66,291,735,911 versus source
78,406,557,031 bytes) is not a row-count comparison; the explicit count/sample and
schema checks above passed. The source and restored witness JSON files are identical.
Backup/catalog/manifest checksum and size records agree. Their verification already
read the full archive; no redundant full backup/hash/restore was run during review.

After recovery passed, the approved `chessism_api` and `chessism_worker` roles and
grants were applied to the candidate. Each has a fresh independent machine password,
without superuser, role/database creation, replication, bypass-RLS or membership
privileges. Forbidden API account activation/creation and raw-FEN writes, and worker
credential reads, are denied. Both actual password-authenticated runtime connections
passed canonical validation using their real isolated configuration. These checks
ran one-shot Python processes, not API servers or ARQ workers.

Machine credentials are in the ignored, owner-only `.local-secrets/activation/`
directory (0700; individual files 0600), not in source, commands or evidence logs.
Jonathan remains disabled, with zero sessions. Only candidate PostgreSQL and Redis
are running; application/engine/worker startup awaits user-supplied credentials.
No other account was changed, and all three historical volumes remain detached.

The authorization explicitly requires a fresh password supplied by the user.
The next action is to run this locally, not paste a password into chat:

```sh
python3 /home/jon/Desktop/workshop/last_chessism/.local-migrations/activation-20261211/enter_credentials.py
```

It requires an interactive terminal, asks twice with hidden input and writes only
an owner-readable temporary `account-password` file outside Git. It refuses existing
files and unsafe directory permissions, does not activate an account and prints no
credential. The file is to be deleted after provisioning and authentication smoke
checks. Its noninteractive-input rejection was checked without creating a password.
Resume after the user reports **credentials ready**; activation is not yet complete.

Focused recovery/runtime records and operational helper sources are preserved in
`evidence/activation-recovery-2026-12-11.tar.gz` with an internal SHA256 manifest
and adjacent archive checksum. Original attempt logs remain under the operation
directory below, including the two corrected launcher/metadata issues.

## Historical preflight — recovery required before activation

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
