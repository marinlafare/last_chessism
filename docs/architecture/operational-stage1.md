# Operational Stage 1 — isolated preparation complete

Authorized December 1, 2026 (America/Mexico_City), from clean closure commit
`71daca4` on `refactor/p1-analysis-failure-propagation`. Architectural acceptance
remains closed. This operational work does not authorize application activation,
account activation, public exposure, GitHub integration, cloud/graph operations,
historical reimport, or changes to existing services/data.

The required preparation finished December 1 at 20:56:40 CST with exit 0.
Final evidence review completed December 11, 2026. Stage 1 preparation is complete;
the full application is not activated. No Stage 2 or Stage 3 work is authorized
by this record. Implementation checkpoint: `e135ded`.

## Configuration and packaging

`compose.operational.yml` is an independent configuration, not an override of the
old stack. Project `chessism-v1-local`; internal project-scoped network; no fixed
container names, published ports, cloud credentials, Docker socket, graph services,
API, frontend or normal workers. PG15 and Redis7 use inspected image digests.
Volumes are external and must be explicitly created after collision checks:
`chessism_v1_operational_pg`, `chessism_v1_operational_redis`.

Redis uses AOF with `appendfsync everysec`, without legacy data. Automatic service
restart is disabled during preparation. PostgreSQL refuses startup until both the
verified-copy and explicit role/HBA-provisioning markers exist. The copied cluster
is now explicitly configured; POSTGRES_* initialization was not relied upon.

The backup-worker Dockerfile adds the missing `stockfish_core` package. Its offline
smoke service imports the actual worker with no network or database mounts and
checks the PostgreSQL-only component contract. It has no Neo4j dependency. No
historical backup/restore is authorized in this stage.

## Verified cold-copy prerequisites

Read-only helper inspection found no source attachments before inspection:

- Source: `chessism_stage_d_target_20261120_retry`, owner marker
  `chessism-stage-d-target-20261120-retry`, PostgreSQL 15.
- System identifier: `7710337909391618064`; state `shut down`; no postmaster PID,
  external tablespaces or filesystem links.
- Control SHA256: `7565c98630ae485c8555e2a325af3a05d1093b709ee9e989b296e1a670ca16b3`.
- Full cluster filesystem size: 94,861,012,070 bytes (88.3 GiB), including
  16,928,210,944 bytes of WAL. The earlier 77.9 GB figure is database size.
- Docker filesystem: Btrfs, approximately 232.5 GB available at inspection.
  Budget conservatively for the full copy, 32 GiB growth, 8 GiB builds and an
  80 GiB free-space floor; recheck at launch and throughout preparation.

`scripts/operational_stage1_prepare.py` runs the image build and offline import
smoke before creating one new candidate volume. `scripts/operational_stage1_copy.py`
uses an explicit reflink copy and verifies every regular file against its source
SHA256, plus file inventory/metadata and source control identity. Source mounting
is read-only and network is disabled. Verification does not start PostgreSQL.
An existing or interrupted target is retained and never implicitly overwritten.
No clone is launched if the source is attached or the capacity floor cannot hold.

First attempt evidence and monitor:
`.local-migrations/operational-stage1-20261201/`. Each command records its real
exit status. The monitor clears the same terminal screen every 120 seconds and
sounds on completion/failure. This attempt stops after the image and cold copy;
its completion is **not** Stage 1 completion.

The first attempt built the corrected image successfully in 23.6 seconds. Its
smoke launcher then failed before Python startup because an unquoted YAML tmpfs
entry was parsed into three mounts. Quoting the entry corrected the launcher;
the actual offline worker import subsequently passed. No candidate volume had
been created. Original failed-attempt evidence is retained unchanged.

The copy attempt at `.local-migrations/operational-stage1-20261201-copy/` reuses
the exact successfully built image
`sha256:de8cb01ecfc6059d896ff1866ebbb2a886d7fa87920607b52158371789d1d5dc`;
it does not rebuild dependencies. Its offline smoke and copy have independent
command exits and logs. Six synthetic filesystem guard checks pass, including
existing-target refusal, source read-only enforcement, external-link refusal,
capacity refusal and rejection of equal-size data corruption before publication
of the verified marker. Compose isolation, syntax and whitespace checks pass.

Existing telemetry, cloud-billing, Neo4j-backup helper and restarting legacy
Stockfish-summary worker remain untouched. Ports 7474/7687 are occupied and are
not needed by this candidate. All three frozen import volumes, original db_data,
Redis/Neo4j state and verified historical recovery checkpoint remain protected.

## Copy and database configuration completed

The copy attempt exited 0 after approximately 11 minutes. All 3,054 files and
94,861,012,070 bytes matched; the source remained read-only and was detached.
Copy-manifest SHA256:
`3a7b83e1d126bcbca25f277b7b2eced3674dae54c00e7365c8d0a5a24428cebb`.
The Btrfs clone retains independent file writes without duplicating all source
blocks immediately. Capacity checks continue to allow for subsequent COW growth.

`scripts/operational_stage1_configure.py` used a network-disabled PostgreSQL
bootstrap, with a container-private Unix socket. It created the non-superuser
`chessism_candidate` preparation role and a fresh password in ignored
`.local-secrets/operational-stage1/password` (0600, parent 0700). No credential is
committed or printed. Raw FEN INSERT/UPDATE/DELETE/TRUNCATE and account UPDATE are
not granted. Only required projections/queues are writable; narrow UPDATE-column
grants permit existing game-row/control-row locks. The `manual` control column is
not writable by this role. Local maintenance requires postgres OS peer identity;
candidate network connections require SCRAM. Other host logins are rejected.

The private bootstrap exited 0 and was removed. At configuration completion, only
`chessism-v1-local-pg-1` and `chessism-v1-local-redis-1` were running on
`chessism-v1-local_candidate`, which is internal. Neither publishes a port. Redis uses the newly created, labeled
`chessism_v1_operational_redis` volume; AOF/everysec verified and DBSIZE is zero.
Database: PostgreSQL 15.18, schema 17, expected database/system identity, recorded
and actual collation both 2.41. Imported active-account count remains zero.
Evidence: `.local-migrations/operational-stage1-20261201-configure/`.

The restricted-role probe passed in under one second: historical game 6870776
has 57 scored positions, coverage and both player-side engine summaries published.
The raw FEN sample was unchanged; PostgreSQL rejected a no-row score UPDATE with
insufficient privilege. Evidence: `.local-migrations/operational-stage1-20261201-probe/`.
This exercises the actual existing refresh code; no Stockfish/ARQ/API job started.

## Required summary preparation — completed

`scripts/operational_stage1_summaries.py` analyzes source relations, walks source
game IDs in batches of 500, refreshes coverage before engine summaries in each
batch, and acknowledges only the captured recovery-queue revisions. The keyset
cursor avoids repeatedly sorting the entire backlog. Each committed batch has a
checkpoint; interrupted batches can safely repeat through the existing absolute
refresh operations. Parameter-specific plans avoid reusing a full-corpus plan for
a small batch. Application SQL and scoring formulas are unchanged.

After game preparation, analyze the projections; refresh database/FEN/scored totals
once, pipeline totals, mode/ranking projections and the scored-rating chart.
Reconcile source/projection identities and counts, historical FEN aggregates,
unchanged raw sample/provenance and representative historical reader functions.
No HTTP application or general worker fleet is started. Optional CUDA, graph,
complete histograms and metadata/homepage warming are deferred.

Evidence and monitor: `.local-migrations/operational-stage1-20261201-rebuild/`.
The monitor updates the same screen every 120 seconds with measured game throughput
and phase ETA, and sounds on completion/failure. No whole-job time limit is imposed;
database statement/lock safeguards remain in force. The 80 GiB free-space floor is
checked between units. Last pre-rebuild free space was approximately 229.5 GB.

All four operation exits are 0. The complete rebuild took 8,009.68 seconds
(2 hours, 13 minutes, 30 seconds); the final global-summary and reconciliation
phase took 146.27 seconds. No copy, import, image build or architectural suite was
repeated during the final evidence review. The saved summary-script and Compose
hashes still match the working files.

| Completion check | Observed result |
| --- | --- |
| Source games traversed | 1,224,601 / 1,224,601 |
| Games with position relationships / coverage rows | 1,211,014 / 1,211,014 |
| Missing or unexpected coverage identities | 0 / 0 |
| Associated positions in coverage | 95,484,935 |
| Expected / actual player-side engine summaries | 2,339,286 / 2,339,286 |
| Missing engine-summary identities / pending refreshes | 0 / 0 |
| Unique FENs / analyzed FENs | 77,981,967 / 75,408,203 |
| Imported FEN score sum | 2,531,014,333, unchanged |
| Raw sample and provenance | Unchanged; preparation role cannot write raw FENs |
| Active imported accounts | 0 |
| Historical reader checks | Coverage, rankings and player game/statistics reads passed |

The smaller coverage count reflects games with position relationships, as checked
against the source identities; it is not an unprocessed remainder. Mode/ranking
refresh produced 167 player/mode rows. The scored-rating calculation covered
1,169,592 eligible games. Representative `magnuscarlsen` statistics returned 9,612
games and nonempty game pages. HTTP/frontend, login and actual engine execution
remain for separately authorized activation checks.

The six earlier synthetic copy-safety checks, offline worker import smoke,
configuration/syntax/whitespace checks and restricted-role PostgreSQL probe remain
the focused verification evidence. They were not rerun for this documentation
closeout. These are operational checks, not a new architectural acceptance suite.

## Final resource and preservation review

On December 11 both candidate containers were already stopped, each with exit 0;
their logs show clean shutdown on December 1 at approximately 21:59:25 CST.
The review did not start, restart or stop any service. The isolated network has
no attached running containers and no candidate port was published. There is no
remaining Stage 1 preparation helper or active full-application deployment.

All three historical import volumes remain present, detached and cleanly shut
down. The completed source retains its original system ID and control-file SHA256
listed above. The operational copy retains its verified-copy marker, provisioning
marker and expected HBA hash. Its current filesystem contains 93,144,074,902 logical
bytes (about 86.75 GiB); Btrfs shared extents make this different from unique SSD
allocation. The Redis volume contains three files totaling 177 bytes. Approximately
308.17 GiB is available on the SSD at the final check, above the 80 GiB floor.

The protected recovery checkpoint at
`/main-monitor-db-backups/chessism/refactor-checkpoints/p1-20261110T213730Z-b72de27c9a69/`
remains present with its dump, schema, manifest and verification files. A read-only
helper confirmed this because the host user's directory access is restricted.
This presence check did not repeat backup verification or restore it. Original
database, Redis/Neo4j data and existing auxiliary services were not changed by
Stage 1 or its closeout. The separately authorized retired-rehearsal cleanup is
recorded in `.local-migrations/disk-cleanup-20261201-jnzlnc45/`.

Original evidence remains under the attempt directories above. A compact copy of
42 evidence files, including the failed first launcher attempt and final review,
is retained in
[`evidence/operational-stage1-2026-12-11.tar.gz`](evidence/operational-stage1-2026-12-11.tar.gz).
Its embedded manifest records individual hashes; archive SHA256:
`4284ae552aa065547d6aff763d3596c8b039b929fcb813ad15fddfa8f8a30eb9`.
Final inspection records: `.local-migrations/operational-stage1-20261211-review/`.

## Narrow authentication prerequisite for later activation

The gate cookie must carry verifiable authorization, not merely be nonempty.
Use a server-validated random gate token with expiry, or a signed token with an
explicit expiry and purpose; successful signup must consume/revoke the grant.
Keep the change confined to gate issuance/validation and its signup/login callers.
Regression cases: missing/arbitrary/tampered/expired/replayed grant rejected;
correct gate code produces a usable grant; wrong code cannot issue one; normal
login/logout and disabled-account rejection unchanged. Do not enable signup or
public access until this is separately approved, implemented and verified.

## Next operational authorization

Reuse this prepared copy and its summaries. Do not repeat the historical import,
cold copy or completed rebuild. Before a controlled local application activation:

1. Approve the narrow gate-authentication correction and its focused regressions.
   Keep untrusted access, signup and administrator functions disabled until fixed.
2. Select exact accounts and roles, issue fresh credentials, and approve runtime
   database grants. The current restricted preparation role is not a general
   application-writer role. Imported accounts remain disabled.
3. Approve the services, loopback endpoints, Syzygy mount/tablebase policy and queue
   behavior. API startup can enqueue work; keep the pipeline, cloud and graph
   services disabled until explicitly selected.
4. Prepare candidate backup/restore protection and rollback rules before new
   application writes. Preserve the existing checkpoint and historical volumes.
5. Perform focused login, historical-page, ingestion, analysis/cancellation and
   backup-path checks in the approved environment. Push/merge, public deployment
   and cutover each remain outside Stage 1 authority.

Two small environment follow-ups belong before the next startup. PostgreSQL's
`pg_isready` probe uses the candidate role over a local socket that HBA deliberately
rejects: it reports server readiness but emits authentication-rejection logs. Align
the probe with the configured local peer identity without weakening HBA. Redis
reported disabled host memory overcommit; the current setting is still 0. Review
that shared host setting before queue workloads; no system setting was changed.
Neither issue prevented the verified preparation from completing.

Stop here for Stage 1 review and separate activation authorization. Optional CUDA,
Neo4j, complete histogram reconstruction and metadata warming remain deferred.

## Subsequent controlled activation preparation — December 11

The separately authorized [controlled local activation preparation](controlled-local-activation.md)
has implemented and tested the gate correction, default-off tablebase policy,
isolated application configuration, explicit runtime grants, account provisioning
and recovery helpers. Its final evidence is 54 focused checks plus one synthetic
PostgreSQL backup/restore roundtrip, all passing. No completed Stage 1 import or
summary work was repeated. A brief read-only account inventory left the selected
account disabled; both candidate services are stopped. The linked plan supersedes
the prospective preparation items above and records exact settings for the next
activation authorization. Stage 1's historical evidence remains unchanged.
