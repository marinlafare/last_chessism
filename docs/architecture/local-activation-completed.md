# Chessism V1 — local activation completed

December 11, 2026, America/Mexico_City. The authorized local activation is complete
with the operational limitations below. Architectural acceptance remains closed at
`3486d94`; this was not another architectural review or a public deployment.

Repository: `/home/jon/Desktop/workshop/last_chessism`, branch
`refactor/p1-analysis-failure-propagation`. Work resumed from `79b254a` after the
user supplied credentials. No push, merge, historical import, database replacement
or rebuilding of the 2,339,286 historical player-side summaries occurred.

Startup follow-up: normal `docker compose up` now selects this activated application.
The root Compose file includes the existing operational/activation definitions;
application services no longer require `--profile local-app`. The previous root
file is preserved byte-for-byte as `compose.legacy.yml`. Recovery, provisioning
and tools retain their separate profiles. No image, runtime setting, volume or
database content changed for this startup correction.
The actual default startup completed with exit 0, reused all ten container IDs and
start times, and served HTTP 200 on both local ports. The old `.env` profile did
not activate additional services. Legacy backup/restore and helper commands now
explicitly select their preserved stack, retaining their original targets. No
backup or restore was run; the restore confirmation safeguard still passes.
See [the focused startup evidence](evidence/default-compose-2026-12-11.json).

## Recovery and account

The PostgreSQL-only checkpoint
`snapshot-20261211T161252-166766dd3adf` was successfully restored once into a separate
disposable target before account activation. Its actual command and supervisor
both exited 0. See [the recovery record](local-activation-run.md) for the schema,
sequence, count, raw-evaluation and projection comparisons.

- Archive: `/main-monitor-db-backups/chessism-v1-local/database/snapshots/snapshot-20261211T161252-166766dd3adf.dump`.
- Size: 6,464,494,910 bytes; SHA256 `864131dfc859b9df80af3b0b6390f2485b1cedbd220e92a97d4a7b2c31fae703`.
- Original recovery point and all three frozen historical volumes are preserved.
- Jonathan, stable ID `676679bb-e1af-4a1a-8814-61d2b8491f95`, email
  `marinlafare@gmail.com`, is the only active account and has role **admin**.
  Existing ownership relationships were preserved. No duplicate account was created.
- The supplied password was used through private local input, never printed or
  committed. Its temporary plaintext file was removed after verification. Machine
  secrets remain in ignored `.local-secrets/activation/` (0700 directory, 0600 files).
- Public signup is disabled. Runtime roles `chessism_api` and `chessism_worker`
  retain the verified restricted grants; application services have no owner password.

Open **http://127.0.0.1:6790/**. The API is **http://127.0.0.1:8004/**.
Copy the private gate code locally without printing it, then paste it into the gate:

```sh
wl-copy < /home/jon/Desktop/workshop/last_chessism/.local-secrets/activation/gate-code
```

Select Jonathan and use the password supplied during activation. Clear the clipboard
afterward with `wl-copy --clear`. This command requires the user's desktop session.

## Running resources and narrow startup corrections

| Resource | Identity / state |
| --- | --- |
| PostgreSQL | `chessism-v1-local-pg-1`, healthy; volume `chessism_v1_operational_pg` |
| Database | `chessism_canonical_stage_d_20261120_retry`, system ID `7710337909391618064`, canonical version 17 |
| Redis | `chessism-v1-local-redis-1`, healthy; volume `chessism_v1_operational_redis` |
| API | `chessism-v1-local-api-1`, healthy |
| Frontend / loopback relay | `chessism-v1-local-web-1`, `chessism-v1-local-local-access-1`, actual HTTP 200 on both approved addresses |
| Stockfish | `chessism-v1-local-stockfish-service-1`, two reusable engine slots |
| ARQ | `worker-analysis`, `worker-games`, `worker-fen`, `worker-pipeline`; running, queues empty after smoke cleanup |

Only `worker-games` has the downloader's outbound network. Docker did not publish
ports for API/frontend attached solely to the internal candidate network. The
startup check caught this before browser verification. A small fixed-target TCP
relay now owns the two **127.0.0.1-only** bindings. It has no credentials, request
logging, arbitrary destination selection or database volumes. API, frontend,
PostgreSQL, Redis, Stockfish and the other workers remain on the internal network.
The relay's additional network does not give those services outbound connectivity.
This follows Docker's [internal-network isolation](https://docs.docker.com/reference/cli/docker/network/create/).

Read-triggered cache jobs could otherwise start full historical aggregations on
first page load. `CHESSISM_AUTO_CACHE_REFRESH=false` now suppresses automatic home,
FEN-appearance/commonness and global post-analysis projection refreshes in this
installation. Existing snapshots remain readable; unavailable/stale caches report
that refresh is disabled. Per-FEN counters and selected-game summaries still update.
The switch defaults to the existing enabled behavior outside this configuration.

The frozen-game path also now observes the already-approved disabled tablebase flag
before probing files. No schema, scoring formula, raw evaluation representation or
dependency version changed. Tablebase, signup and optional player-summary workers
remain disabled; graph synchronization is disabled in PostgreSQL. No candidate GCP
or Neo4j service/credential was activated. Preexisting auxiliary containers,
including the separate cloud-billing and Neo4j-backup containers, were left alone.

Final API and four worker image:
`chessism-v1-local-api:activation-20261211-controls`,
`sha256:f83b638e37aefd1a330261390b7eda0e9afdb87e1ab538306b60894d4895c7e4`.
All **449** copied runtime source files match the reviewed working sources. The
remaining prepared image identities and exact installed dependencies are retained
in the original recovery bundle. The final supplemental image/source/configuration
bundle is recorded under
`/main-monitor-db-backups/chessism-v1-local/activation-config-controls/manifest.json`;
the original bundle and backup are not overwritten.

## Verification and cleanup

- **68 focused checks passed**, including six new cache/tablebase control cases
  and existing cache, tablebase-lifecycle and P1 failure/cancellation regressions.
  No broad suite was rerun. Syntax, Compose validation and whitespace checks passed.
- Actual HTTP authentication accepted Jonathan, rejected wrong passwords,
  unauthenticated/forged/expired gate requests and a disabled synthetic administrator,
  rejected signup, and verified logout. Actual Firefox login/logout also passed.
- Eight preserved historical FEN records remain identical including provenance.
  **51** displayed centipawn values match PostgreSQL; all **57** sample-game moves
  preserve White/Black mover perspectives. Two historical pages are ordered and
  disjoint; player identities, summaries and ranking order were checked.
- Two actual frozen-plan jobs each scored **two synthetic positions**, persisted
  their results/provenance, produced both per-game summary sides, and completed
  successfully in ARQ and Redis progress. A game inserted after the first preview
  remained outside that frozen plan. No historical rating rebuild ran.
- Live repeated coordinator cancellation propagated, preserved uncommitted scores
  and released database locks. Cancelled engine processes were discarded; two
  subsequent real requests proved lazy replacement and reuse of both slots. This
  is a coordinator/disconnect check, not a claim of an active-job cancellation API.
- **16 real-browser checks passed**: login/logout, historical navigation, Main
  Characters queued-job persistence/recovery, unsuccessful download shown as retry,
  Positions preview/cancel/invalidation, and actual analysis completion after full
  reload. No API responses or job outcomes were mocked. The nonexistent synthetic
  account's one-month download returned the expected 404; successful external
  historical ingestion was deliberately not exercised.
- Removed only the two synthetic games/players/month rows, four FENs and their
  derived rows, disabled fixture account, two fixture ingestion runs, four timing
  samples and exact owned Redis job/plan records. Global counters returned to their
  prior values through bounded deltas. No Redis flush or sequence reset occurred.
- Final read-only counts are again **1,224,601 games**, **1,211,014 coverage rows**
  and **2,339,286 engine-summary sides**. No pending summary refresh, active database
  work or attached running container for the three protected historical volumes.

Attempt history is retained, including an incorrect browser-helper import path,
the missing synthetic month watermark, and its stale progress cleanup. The latter
initially selected 684 archive months; it was gracefully cancelled after 32.30s,
before importing games, and the owned retry/progress were removed. The corrected
run requested exactly one month. This was a fixture error, not a successful check.
An initial cancellation harness also incorrectly labelled `busy=0` as readiness;
the separate engine-reuse check established actual readiness. Neither record was
silently rewritten or counted as passing evidence.

Detailed immutable outputs and helper sources:
`evidence/activation-completed-2026-12-11.tar.gz` with internal file hashes and an
adjacent SHA256. Originals remain in
`.local-migrations/activation-20261211/evidence/`.

## Remaining operational limitations

Optional global caches and historical rating projections may be stale or unavailable
until a separately authorized bounded refresh. Existing per-player historical
summary-worker deferrals remain as documented in Stage 1. Research/export/backup UI
features beyond the initial grants and started workers are not certified by this
smoke. No GCP, public deployment, real-account bulk ingestion or tablebase run was
tested. `pglast==5.9` remains unavailable to a fresh dependency install; the exact
verified dependency image was reused. Host `vm.overcommit_memory=0` is unchanged.
Cancelled Stockfish slots report unavailable until the next request replaces them.

The preactivation checkpoint predates Jonathan's activation and later ordinary
application writes. A restore into a new target needs account/runtime credential
provisioning and an explicit decision about subsequent writes; Git rollback alone
does not roll back or reconcile the database.

## Safe stop and restart

These commands are for the operator; they were **not** executed as a shutdown after
successful activation. Define the isolated Compose command in this repository:

```sh
cd /home/jon/Desktop/workshop/last_chessism
dc() { docker compose "$@"; }
```

Fence admissions and request graceful application/worker cleanup:

```sh
dc kill --signal SIGTERM local-access web api worker-analysis worker-games worker-fen worker-pipeline
dc ps -a
```

Wait until those services have exited; keep PostgreSQL, Redis and Stockfish alive
while workers clean up. If an operation remains active, inspect it before proceeding;
do not force-kill it. Then signal the engine, confirm its exit, and stop data services:

```sh
dc kill --signal SIGTERM stockfish-service
dc ps -a
# Only after the engine has exited:
dc kill --signal SIGTERM pg redis
dc ps -a
```

Restart the same images, volumes and private credentials:

```sh
dc up -d --no-build --pull never pg redis
# Confirm both are healthy before continuing:
dc ps
dc up -d --no-build --pull never stockfish-service
dc exec -T stockfish-service python -c 'import json,urllib.request; s=json.load(urllib.request.urlopen("http://127.0.0.1:9999/status")); assert s["ok"]; print(s)'
dc up -d --no-build --pull never worker-analysis worker-games worker-fen worker-pipeline api web local-access
dc ps
```

Never use `down -v`, volume pruning, Redis flushing or the unrestricted legacy
Compose stack for this installation. A database rollback requires the preserved
candidate, a separate restore target and the explicit procedure in
[the approved activation plan](controlled-local-activation.md#stop-and-rollback).
GitHub integration, deployment and any additional operational feature activation
remain separate actions. Stop here after local activation.
