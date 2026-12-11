# Controlled local activation — approved preparation and procedure

Subsequent authorization and actual execution are recorded in
[local-activation-run.md](local-activation-run.md). This document preserves the
preparation checkpoint and the approved procedure.
**Current result:** [local activation completed](local-activation-completed.md),
including the final image, cache controls, loopback relay and operational limits.

Prepared December 11, 2026, in `/home/jon/Desktop/workshop/last_chessism`, on
`refactor/p1-analysis-failure-propagation`, starting at `0eae340` (after `e135ded`).
This is operational preparation following the accepted architectural refactor and
[completed Stage 1](operational-stage1.md), not a new architectural review.

**At this preparation checkpoint, no application services or accounts had been activated.** PostgreSQL was briefly
started solely for a transaction marked `READ ONLY` to inventory account identities,
then cleanly stopped. Redis remained stopped. No historical import or summary
rebuild was repeated. The original installation, three frozen historical volumes
and original recovery checkpoint were not modified. Synthetic checks used separate,
disposable databases and Redis instances; their resources were removed.

## Implemented prerequisites

- Gate cookies now identify a server-held authorization grant: 256-bit random
  tokens, SHA256 keys, explicit administrator purpose, Redis-enforced expiry, strict
  token shape and atomic consumption at successful signup/login. Forged, expired,
  replayed and wrong-purpose credentials fail; Redis failure fails closed. Logout
  revokes a pending grant. Gate-code comparison is constant-time. Existing account
  passwords and database-backed sessions retain their existing implementation.
- `AUTH_ADMIN_SIGNUP_ENABLED=false` disables signup in the candidate. Its API role
  independently lacks account-creation, activation and privilege-change rights.
- `CHESSISM_TABLEBASE_ENABLED` defaults to false. API lifespan creates no sweep,
  admission does not scan/enqueue, a manually requested tablebase job reports 503,
  and a stale queued tablebase worker refuses processing. Ingestion can complete
  with tablebase timing explicitly skipped while still refreshing scored ratings.
  Existing enabled-path tests now explicitly opt in; their assertions are retained.
- `compose.activation.yml` extends the isolated configuration with profile-gated
  services, independent file-backed secrets, explicit runtime roles and loopback
  endpoints. The unrestricted `docker-compose.yml` is unchanged. The PostgreSQL
  health probe uses its permitted peer identity rather than a rejected socket login.
- `scripts/operational_account.py` provisions exactly one existing disabled account,
  preserving its ID. Password replacement, explicit role selection, activation and
  session revocation are one transaction; no account creation or repeat activation
  is permitted. Its CLI checks the candidate cluster identity and requires
  `--activate`. It was exercised only against synthetic fixtures.
- `scripts/operational_recovery.py` prepares one PostgreSQL-only backup followed by
  the accepted isolated restore check for that exact backup ID. It requires the
  expected database/owner/system ID, uses a new backup namespace and explicitly sets
  `retire_previous=False`. It has **not** been run against the candidate.

The accepted backup role contract previously allowed only the export-role pair;
even Stage 1's `chessism_candidate` would prevent a successful operational backup.
The narrowly extended allowlist also accepts `chessism_candidate`, `chessism_api`
and `chessism_worker`, with no privileged attributes or memberships. Manifests use
role metadata version 2 only when these local roles occur; version 1 remains valid.
Restoration recreates identities and grants with **NOLOGIN and no passwords**.
It does not revive credentials. Archive format, scope selection and preserved
backup validation/retention are otherwise unchanged.

## Proposed activation settings — require approval

| Setting | Prepared choice |
| --- | --- |
| Existing account | Jonathan; `marinlafare@gmail.com`; Chess.com `lafareto` |
| Preserved account ID | `676679bb-e1af-4a1a-8814-61d2b8491f95` |
| Role | **admin**, explicitly approved; preserve the existing role |
| Current account state | Disabled; zero authentication sessions |
| Credential policy | Fresh account password, fresh gate code, new database passwords; signup disabled |
| API | `http://127.0.0.1:8004` |
| Frontend | `http://127.0.0.1:6790`; `/api` proxy to the isolated API |
| PostgreSQL | Container `chessism-v1-local-pg-1`; volume `chessism_v1_operational_pg` |
| Database / owner | `chessism_canonical_stage_d_20261120_retry` / `stage_d_target_admin` |
| Cluster / schema | System ID `7710337909391618064`; canonical version 17 |
| Redis | Container `chessism-v1-local-redis-1`; volume `chessism_v1_operational_redis` |
| Workers | `worker-analysis`, `worker-games`, `worker-fen`, `worker-pipeline`; one concurrent ARQ job each |
| Local engine | `stockfish-service`; two engines, two CPUs, 2 GiB memory limit |
| Tablebase | Disabled for initial activation; no Syzygy mount or sweep |
| Deferred services | Cloud/GCP, Neo4j sync, research/export, salience/histogram workers and a permanent backup worker |

The existing supported account roles are `admin` and `user`. The current login and
UI require an administrator: merely assigning `user` would not provide usable
access. Preserve Jonathan's existing administrator identity, keep signup disabled
and leave any other account disabled. This recommendation does not activate it.

API/worker roles are non-superuser, NOINHERIT, without database/role creation,
replication, bypass-RLS, memberships, schema ownership or TRUNCATE rights. The API
can read historical data and manage sessions, appearance and required timing rows;
it cannot change raw evaluations or account authorization. The worker can write
the explicit ingestion/analysis tables and mandatory projection/trigger tables,
but cannot read account credentials, authentication sessions or export clients.
Optional research/export paths are not claimed to work with these initial grants.

In this original preparation, only the Chess.com downloader had an outbound network,
`chessism-v1-local_downloads`. The completion record adds a credential-free loopback
relay on its own access network while preserving application-service isolation.
Other services use internal `chessism-v1-local_candidate`; PG, Redis and Stockfish
have no published ports. No cloud credentials, Docker socket, old data directories,
Neo4j connections or Syzygy files are mounted. Cookies have distinct candidate
names, one-day sessions and five-minute gate grants. Secure-cookie mode is off
only for loopback HTTP; this configuration is not a public deployment.

`STOCKFISH_SYZYGY_PATH=/syzygy` remains the explicit future mount point. Later
tablebase use requires a reviewed read-only data mount plus explicit
`CHESSISM_TABLEBASE_ENABLED=true` on the participating API/workers. No tablebase
data was moved or deleted; ordinary Stockfish analysis remains independently usable.

## Prepared images and verification

All final tags end in `:activation-20261211`:

| Image prefix | Image ID (SHA256) |
| --- | --- |
| `chessism-v1-local-api` | `04a24b272d4d00d03f0f30368f3002b6611eccb54086b9f029048f41754f338a` |
| `chessism-v1-local-backup` | `3213000cc47c075c6ed586182b70c630b3cc8a26c793ed502abab2d49d1e0b25` |
| `chessism-v1-local-engine` | `11a79ae60a79032329a6af310a790b3755fb90dc671d68ef6a192a266646ea84` |
| `chessism-v1-local-web` | `58de1e4095a9d8a9753680eb4accc2e32ada3667e75fe13859a90ec691857487` |

The fresh API dependency build could not obtain pinned `pglast==5.9` from the
configured package source. No dependency was upgraded. The operational Dockerfile
instead layers current source over the verified local dependency image, aliased
`chessism-v1-local-api-base:accepted-20261211`, ID
`ba1c705b2daf726ab8c6b4036f945413585fb657590933e2673e0424970721be`.
The backup base is the verified Stage 1 image, ID
`de8cb01ecfc6059d896ff1866ebbb2a886d7fa87920607b52158371789d1d5dc`.
Save these images with the recovery configuration before activation. Cold-machine
rebuilding from the public dependency index remains a documented portability
limitation, not a reason to silently change the accepted dependency versions.

Focused evidence:

- Unchanged-path baseline: **28 tablebase/ingestion tests passed**.
- Final run: **54 checks passed; zero failures, errors or skips**: 14 gate/auth HTTP
  regressions against real isolated Redis/PostgreSQL, five canonical permission and
  provisioning checks, six startup-policy checks, the 28 existing checks and one
  existing export-role backup regression.
- Separate real PostgreSQL 15 canonical backup/restore check passed, verifying
  schema 17, all 13 sequences, fixture counts, runtime ACLs and all three local
  roles restored without login/passwords. Both clusters used disposable tmpfs,
  network none and no candidate or external-backup mounts.
- All four image builds passed. API/worker, backup and engine offline imports
  passed; the frontend production build and its architecture/source-size checks
  passed. Application lifespan and real engine execution were not started.
- Image/source integrity matched all 412 packaged API Python files, 412 backup
  Python files and nine engine Python files. Resolved Compose checks confirmed
  isolation, port bindings, secrets by filename and disabled signup/tablebase.

Earlier attempts are retained separately: the first combined check used a
backup-only image lacking `pglast` (42 tests passed, one module import error); the
fresh dependency build failed as described above; the first tiny restore fixture
had a 1 GiB scratch allocation below the existing 2 GB restore safeguard. The
correct API image and a 4 GiB synthetic scratch allocation fixed the test setup.
No test assertion, dependency pin or restore safeguard was weakened or skipped.

Original logs, commands and JSON exits:
`.local-migrations/activation-preparation-20261211/`. A compact immutable archive
is retained alongside this document in `evidence/activation-preparation-2026-12-11.tar.gz`,
with an internal per-file SHA256 manifest and an adjacent archive checksum.
These checks establish the preparation; actual deployment permissions, HTTP/UI,
Chess.com download, real Stockfish/ARQ and full-size recovery still require the
approved environment smoke checks below. No broad architectural suite was rerun.

## One coordinated operation after authorization

Use only this repository and this Compose pair; do not invoke unrestricted Compose:

```sh
cd /home/jon/Desktop/workshop/last_chessism
docker --host unix:///var/run/docker.sock compose --env-file /dev/null \
  -f compose.operational.yml -f compose.activation.yml config --quiet
```

1. Recheck the approved local commit, exact image IDs, stopped candidate identities,
   verified-copy markers, protected detached volumes, free ports and capacity.
   Refuse resource-name collisions or changed identities rather than adopting an
   unknown resource. Preserve Stage 1's 1,224,601 games and 2,339,286 summaries.
2. Create only `chessism_v1_operational_socket`, `chessism_v1_activation_restore`
   and `/main-monitor-db-backups/chessism-v1-local`, after confirming they do not
   exist. Give the new recovery directory/scratch volume to UID 999; do not change
   ownership of the external root or any existing backup. Create private
   `.local-secrets/activation/` (0700) containing `api-db-password`,
   `worker-db-password` and `gate-code` (0600), each independently generated with
   at least 32 random bytes. Never expose credentials in command arguments/logs.
3. Save the source commit, configuration/role/provisioning scripts, rendered config
   without secret values, image IDs and `docker save` archives of the four runtime
   images plus their local bases in that new backup namespace. Save credential
   recovery instructions separately; restored DB roles stay NOLOGIN and passwords
   must be freshly set. Do not put plaintext secrets in the ordinary source/config
   archive. Protect this exact code/schema pair before enabling writes.
4. Start **only `pg redis`**, with the Compose pair and `up -d --no-build pg redis`.
   This applies the peer health-check correction and activation HBA/socket mount.
   Validate schema/system ID and dedicated Redis; if unexpected queued application
   work exists, stop and report it without flushing or replaying it. Existing
   Stage 1 preparation keys are not permission to delete Redis data.
5. Launch one `--profile recovery run --rm --no-deps recovery`. The helper creates
   the PostgreSQL-only snapshot and then tests that exact snapshot in private
   scratch PostgreSQL. The backup root is mounted read-only except the new
   `chessism-v1-local` namespace. Require process exit 0 and
   `activation-recovery-result.json` confirming `restore_tested=true`; retain the
   backup manifest, checksums, restore verification and configuration/image bundle.
   No previous backup is retired. This is expected to exceed five minutes: provide
   a detached supervisor and `monitor.py` with the established 120-second replacing
   display and completion sound, then return control. Do not begin writers until
   the successful evidence is reviewed after the user reports completion.
6. Apply `docker/operational/runtime-grants.sql` as the candidate owner with psql
   `ON_ERROR_STOP=1`. Existing runtime-role names cause a stop, not an overwrite.
   Set the two separate role passwords and LOGIN only through a private stdin
   channel, with properly quoted SQL values, no command-line secrets and no echoed
   SQL. Verify each role's login and exact target. The recovery point precedes
   these role/account changes. No general owner credential is given to the API.
7. Run `--profile operator run --rm --no-deps account-provision --activate
   --account-id 676679bb-e1af-4a1a-8814-61d2b8491f95 --role admin`, supplying the
   newly selected account password interactively. Verify only that identity became
   active and old sessions are absent. Do not print hashes, gate codes or passwords.
8. Start `stockfish-service`, then `worker-analysis worker-games worker-fen
   worker-pipeline`, then `api`, then `web`, using `--profile local-app up -d
   --no-build` with each explicit service list. Recheck dependencies and health at
   each transition. Do not start omitted profiles or services. The frontend is an
   isolated local Vite development server; the packaged production build was checked.
9. Perform only the smoke tests below. Record exact outcomes and any limitation;
   stop candidate writers on an unexpected correctness/security failure. Do not
   rebuild historical summaries or widen permissions speculatively to make a test pass.

### Capacity and new resources

Final preparation check: SSD **331,183,583,232 bytes (308.44 GiB)** free; external
backup disk **600,421,404,672 bytes (559.19 GiB)** free. The existing candidate was
about 86.75 GiB of logical filesystem data at Stage 1 closeout. Proposed budget:
up to **120 GiB SSD scratch**, leaving at least **80 GiB free**, and initially
**100 GiB external space** for the compressed dump plus image/configuration bundle.
The external safeguard remains 150,000,000,000 free bytes; namespace quota is
200,000,000,000 bytes. Recompute actual database/archive requirements before running;
compressed size and duration are not promised. Stop rather than consuming a floor.
The accepted restore headroom guard remains enabled.

The real recovery namespace, socket/scratch volumes and activation secret directory
have not been created. Both ports were available at the final check. Candidate PG
and Redis remain exited with code 0; test containers/network were removed. No
unwanted background verification process remains. Redis previously warned about
host `vm.overcommit_memory=0`; changing this shared host setting is not part of
prepared Compose. Include an explicit decision about setting it to 1 in the next
authorization, before relying on Redis persistence during queue workloads.

### Minimal startup checks

- Gate rejects a forged cookie; signup is disabled; approved account completes
  gate/login, `/auth/me`, logout and new login without changing its identity.
- Historical statistics/ranking/game pagination render and representative raw
  evaluations match existing Stage 1 evidence. No global refresh is triggered.
- One bounded, explicitly selected Chess.com ingestion and one small local
  Stockfish analysis persist expected results; ARQ/frontend outcomes agree. One
  bounded cancellation finishes resource cleanup and cannot report false success.
  Record which newly created rows/jobs these checks own.
- No automatic tablebase queue appears; manual tablebase remains disabled; graph
  synchronization/cloud billing stay disabled. Unrelated account activation and
  API raw-FEN/account privilege writes remain denied.
- Check health/resource use and recovery evidence. Do not treat a green UI or
  supervisor status as a substitute for the actual job/process results.

## Stop and rollback

All commands are restricted to `chessism-v1-local` and the Compose pair above.
Never use `down -v`, prune, flush, or operate the unrestricted stack.

1. Fence new submissions: stop `web`, send API SIGTERM and wait for a graceful
   exit. Stop admission/continuations by sending SIGTERM to the four ARQ workers.
   Keep PostgreSQL, Redis and Stockfish alive while tasks roll back, commit or
   perform accepted cancellation cleanup. Observe task/container exit and database
   activity, not just a fixed sleep.
2. Prefer `compose kill --signal SIGTERM <explicit services>` followed by state
   inspection over an expiring stop timeout that escalates to SIGKILL. If cleanup
   has not completed, retain dependencies and report the exact active operation;
   do not force-kill it or start rollback while writes remain active.
3. After worker/API exits and no active write transaction remains, send SIGTERM
   to `stockfish-service`, wait for its engine cleanup, then gracefully stop
   `pg redis` with SIGTERM and confirm clean exits. Inspect recovery/operator
   one-shot containers too if either was running. Leave volumes and queues intact.
4. First try a configuration-only restart of this same accepted code/schema pair
   if no data correction is necessary. If data rollback is needed, retain the
   failed candidate PG/Redis volumes for reconciliation. Restoring the preactivation
   checkpoint loses subsequent writes in the restored copy; it does not reconcile
   them. Require a decision on those writes before switching or discarding anything.
5. Restore the verified checkpoint once into a **new**, collision-checked volume
   named `chessism_v1_rollback_<UTC timestamp>`, using the accepted PostgreSQL-only
   `prepare_cluster`/`restore_archive` procedure and the saved compatible backup
   image, with a private socket and no application network. Validate checksums,
   canonical schema 17, sequences, recorded table counts and representative raw
   scores against the checkpoint. Keep the original activation volume untouched.
6. A restored cluster has a new system ID and no usable runtime passwords. Record
   the new identity; prepare a reviewed rollback-specific Compose override and
   provisioning guard for it. Do not counterfeit Stage 1 copy markers or silently
   bypass the existing identity checks. Reapply only approved role/account setup
   with fresh credentials and verify it. Do not replay the failed candidate Redis
   queue against an earlier database: retain it and approve reconciliation or a
   fresh isolated Redis target before resuming workers. An actual rollback/cutover
   requires explicit authorization of this target and post-checkpoint write policy.

## Approval boundary

The next single authorization should approve the settings table, new resources,
backup/restore and image/configuration protection, independent secrets and runtime
grants, Jonathan's existing ID as **admin**, four initial workers/engine, loopback
ports, tablebase OFF and the bounded smoke checks. Specify the shared-host Redis
overcommit decision. The operation may span the long recovery job and its user
completion notification without further routine approval cycles.

No push, merge, public deployment, GCP use, historical-data deletion, tablebase
enablement or actual rollback is authorized by this preparation. The original
checkpoint and all preserved volumes stay intact. Stop here pending activation
approval.
