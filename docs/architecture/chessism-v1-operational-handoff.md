# Chessism V1 — operational integration and activation handoff

Original plan: December 1, 2026. **Later operational actions require their own
authorization; this document alone authorizes none.**
The architectural refactor is [closed and accepted](refactor-closure.md) at `3486d94`.
The subsequent closure commit contains documentation only. The next project is
environment integration and activation, not another architectural refactor.

Update December 11: the separately authorized
[Operational Stage 1](operational-stage1.md) has completed the packaging correction,
one verified operational copy, isolated PostgreSQL/Redis configuration and required
derived summaries. The subsequently authorized
[controlled local activation is complete](local-activation-completed.md): Jonathan
is active, the isolated services are running, recovery and focused real-application
checks passed, and limitations are recorded. The accepted
architectural branch and closure were already pushed through `71daca4`; Stage 1's
local commits have not been pushed. The plan below remains the activation checklist,
with completed Stage 1 preparation reused rather than repeated.

## Preserved starting point

The canonical historical import contains 453,671,870 selected rows across 22
datasets, schema 17, approximately 77.9 GB, with derived refresh pending. Imported
accounts are disabled and have unusable credential markers; historical sessions
and export credentials were not reactivated. Preserve the 215 excluded games with
dependents and 1,605 incomplete ledger records.

Retain all three frozen volumes:

- `chessism_stage_d_source_20261119`
- `chessism_stage_d_target_20261120` (partial first attempt)
- `chessism_stage_d_target_20261120_retry` (completed canonical target)

Preserve the original database and verified PostgreSQL checkpoint at
`/main-monitor-db-backups/chessism/refactor-checkpoints/p1-20261110T213730Z-b72de27c9a69/`.
That checkpoint does not cover Redis, Neo4j, credentials or later changes. Existing
recovery data must not be subjected to automatic rotation or reused as scratch space.
Resource identities must be checked again when operations are authorized; this plan
does not assert the future host state.

## Proposed order and authorization gates

Every executing step below requires explicit authorization naming the environment
and resources. Approval of this document alone does not authorize execution.

| Step | Scope and required authorization | Completion evidence |
| --- | --- | --- |
| 1. GitHub integration | Confirm the intended remote, destination branch and commit ancestry. Request explicit approval for push/PR and separately for merge as appropriate. Include accepted code and the documentation closure; do not rewrite history. | Exact source/destination commit IDs and integration record. Acceptance itself does not imply commits have been pushed. |
| 2. Recovery and target preparation | Approve capacity budget and one separate writable activation copy of the completed canonical target, using a reviewed copy/restore procedure. Preserve the three frozen volumes and original checkpoint. Do not repeat historical import or create new copies for every check. | Exact volume/database identities, consistent-copy verification, free-space budget and a retained recovery path. |
| 3. Deployment configuration | Approve environment-specific configuration, images/builds, secrets, ports, mounts, resource limits and selected services. Prepare a concrete configuration diff before asking to apply it. | Fresh application/worker image imports, exact image IDs, schema-17 startup configuration and reviewed service/resource inventory. |
| 4. Derived summaries | Authorize writes only to the activation copy. Inventory required coverage, engine/player/global projections and refresh queues; schedule their existing canonical refresh operations with bounded batches and measured resource budgets. Do not assume an empty queue means imported summaries are populated. | Coverage/accounting checks, refresh completion, representative summaries/rankings and unchanged raw FEN evaluations. No historical reimport or global score clamping. |
| 5. Imported-account provisioning | Approve the exact accounts/roles to enable and the credential-reset/provisioning mechanism. Preserve owner IDs and audit attribution; do not copy historical passwords, sessions or export tokens back into service. | Authorized accounts can log in with newly provisioned credentials; disabled accounts remain rejected; sessions and export access behave as intended. |
| 6. Backup and rollback rehearsal | Approve creation of an activation-candidate PostgreSQL backup and an isolated restore test, with named paths and no retirement of existing checkpoints. Approve separate protection for enabled Neo4j state and a Redis queue cutover policy. | Verified backup/restore identity, checksums, schema/data checks and a written rollback procedure with owners and triggers. |
| 7. Environment-specific verification | Approve the selected staged service startup and focused checks against the activation copy. Reuse accepted architectural evidence; do not repeat broad suites without a changed dependency or concrete concern. | Login, ingestion, real local engine/persistence/ARQ/UI outcomes, cancellation, previews, pagination, research/export and the configured backup path. Record actual process exits and baseline debt separately. |
| 8. Activation/cutover | Obtain a distinct explicit go-ahead for the exact database/volume, application images, endpoint switch, worker/queue transition, maintenance window and rollback limits. Drain or fence old workers before enabling new writers. | Post-switch health and focused checks, one active writer deployment, controlled job queues and an agreed rollback decision point. |

## Concrete dependency decisions

**PostgreSQL:** runtime requires canonical schema 17 and validates before binding;
it does not migrate the legacy database. Current `docker-compose.yml` mounts
`./db_data` for `db`; it does not select the preserved canonical target automatically.
Approve an explicit activation-copy mount and matching API/worker/backup URLs and
database names. Do not run the empty-database initializer over imported data.

**Redis:** API and workers require deliberately selected queues/progress storage.
Use a new environment-specific instance or explicitly approved isolated namespace;
do not flush existing queues or replay historical work automatically. Define how
in-flight jobs are drained, reconciled or retained before switching workers.

**Neo4j:** PostgreSQL-only backup code does not require a Neo4j dump. The current
Compose `worker-backup` still has a health dependency on `neo4j-backup`; graph sync,
graph research and combined backups have their own service/secret requirements.
Choose which capabilities are enabled and prepare an approved configuration for
that choice. Do not infer that changing backup scope disables all graph services.
Do not point graph synchronization at preserved Neo4j data without explicit approval.
Check loopback ports 7474/7687 before startup; a collision is not permission to stop
an unrelated service or delete its data.

**Stockfish/frontend/other services:** provision the accepted shared engine package,
finite execution limits, appropriate CPU/RAM, artifact directories and frontend/API
routing. The frozen-plan path now respects disabled tablebase processing without
requiring a Syzygy directory; enabling actual tablebase data remains a separately
authorized environment-specific decision. Review authentication
cookie settings, TLS/origins, secrets and backup-volume identity/permissions. Full
fresh image builds were not established by the earlier offline packaging smoke.
Existing Compose cloud services are not implicit authority to contact GCP; any cloud
activation or validation requires a separate explicit scope and resource budget.

## Rollback and efficient verification

Keep a compatible application/database pair and the old service configuration.
Do not point old code at the new canonical layout, or new code at the legacy layout.
Before admitting new writes, specify whether rollback discards, preserves for later
reconciliation or migrates those writes; switching URLs alone cannot guarantee
lossless rollback after divergence. Preserve the activation copy if rollback occurs.

Use one prepared activation copy through summary rebuilding, provisioning and staged
checks. Take the required recovery point and rehearse a restore separately; do not
repeat the historical population. Monitor long authorized jobs with the existing
120-second single-screen display and sound, and hand back control for jobs expected
to exceed five minutes. Standard runners and short launcher smoke checks should
precede long work; retain immutable outputs and actual exit codes per attempt.

Readiness requires the named target/configuration, prepared summaries/accounts,
verified recovery route and focused environment checks—not removal of unrelated
baseline debt or production/GCP testing outside the approved operational scope.

**Next action (updated December 11):** use the verified local application and the
[completion handoff](local-activation-completed.md). No additional operation starts
from this document. GitHub integration, deployment, optional cache refreshes and
features outside the verified local scope require separate authorization. Reuse
the existing candidate, summaries and recovery point; do not repeat the import.
