# Stage D PostgreSQL-only backup and restore

Accepted with documented limitations at `3486d94`, December 1, 2026.
See [the closure record](refactor-closure.md). All recorded verification used
disposable synthetic databases and archives.
No existing recovery backup, historical import volume, Neo4j data or live database
was opened or modified.

## Contract

`POST /backups/database?scope=postgresql` is the default; `scope=combined` explicitly
includes Neo4j. The backup page exposes both choices and defaults to PostgreSQL.
An invalid scope is rejected before job admission. The ARQ job carries that exact
choice; it retains the existing backup reservation and repeatable-read matrix
catalog transaction. Only combined mode acquires the graph publication barrier,
requests its offline dump, releases that barrier and includes graph archives.

Standalone format 5 records `backup_scope` and the exact `databases` list.
Canonical schema identity remains format 9/schema 17; no SQL schema changed.
Existing format 4 combined and older recovery-point validation retain their saved
contracts. Missing or inconsistent scope, unknown standalone formats and missing
required graph companions fail closed. No new storage interface or scoring layer
was introduced.

Restore continues to verify archive size/SHA-256, strict `pg_restore` success,
canonical catalog/identity/sequences, restored constraints, research fingerprints
and companion files. Valid zero counts no longer fail merely for being zero.
Missing/negative summary counts and impossible ingestion coverage still fail.
Saved projections need not be rebuilt before backing up a partially processed
corpus. A restore never refreshes summaries or rewrites evaluations.

Initialization requires an empty directory within the disposable restore root.
Before creating roles or restoring records, the restore adapter verifies that the
private socket belongs to the intended cluster and the destination database does
not exist. No live URL is used as a fallback. The existing backup-lane/workspace
locks and shutdown behavior remain in place.

PostgreSQL-only retention preserves earlier combined recovery points in full.
Combined retention still requires successful graph restoration/checksums before
retiring graph copies. The existing retention test now asserts preservation of
archive bytes, graph checksums and the catalog instead of expecting cleanup to
raise when an older graph recovery point exists.

## Focused evidence

Raw logs: `.local-migrations/stage-d-integration-20261121/evidence/`.

| Gate | Result |
| --- | --- |
| Unchanged baseline, new scope/empty probes | Eight tests: one failure, four errors, three passes; defects reproduced (`backup-mode-red.log`) |
| Scope plus existing backup/graph policy regressions | 54 passed, no failures/errors/skips (`backup-mode-green.log`) |
| Final scope/HTTP/manifest/missing-summary/combined dispatch regressions | 11 passed, no failures/errors/skips (`backup-scope-http.log`); eight overlap the preceding gate |
| Actual PG15 corrupt/truncated/missing archive or manifest rejection | Passed (`backup-postgres-second.log`) |
| Actual PG15 incompatible source/manifest identity rejection | Passed (same log) |
| Actual PG15 occupied target, wrong cluster socket and nonempty directory refusal | Passed (same log) |
| Actual complete backup/restore jobs on empty, partial and populated canonical databases | Passed (`backup-postgres-roundtrips-final.log`), including a zero-move self-play game without FENs, all canonical table counts, extreme/raw score identities, FK enforcement, source preservation and automatic disposable restore cleanup |
| Mounted browser scope selection | Six checkpoints, zero runtime errors (`browser-backup-scope.log`); backup requests intercepted, never sent to an archive volume |

There are 57 distinct focused unit checks and four PostgreSQL test methods across
these passing gates; counts must not be added without removing overlaps. Tests
use actual backup/restore jobs, snapshot export, pg_dump, pg_restore and validators.
Only removable-volume admission and Redis transport are doubles in the standalone
PostgreSQL harness. The earlier D2 stack exercised actual Redis and ARQ.

Failed harness attempts remain recorded. A 1 GiB tmpfs correctly hit the existing
2 GB restore free-space floor; increasing the disposable capacity to 4 GiB kept
that guard intact. The first FK assertion hit the separate association eligibility
trigger first; it was replaced with a direct `fen_continuation` FK violation.
The final partial fixture was strengthened to contain a real game, not just a
player. No application assertion or safety constraint was weakened.

On resumption, every changed backup application file matched its tested sanitized
snapshot byte-for-byte (`source-recovery-20261201.json`). Browser source files also
matched; the browser runner itself had executed directly from the repository.

## Limits and handoff

Physical backup-volume/mount admission and actual Neo4j offline dump/load were
not rerun. Combined dispatch, controller safety, companion checksum and retention
contracts pass their focused regressions. No large historical snapshot/restore,
summary rebuild, cloud access or deployment is claimed.

The broader comparison and frontend production build are complete. See
[the completion handoff](stage-d-completion.md) for the exact baseline debt and
`evidence/stage-d-completion-2026-12-01.tar.gz` for the retained logs and reports.
Architectural acceptance is complete. Future operational work is described in the
[separate handoff](chessism-v1-operational-handoff.md) and requires authorization.
Do not repeat the historical import.
