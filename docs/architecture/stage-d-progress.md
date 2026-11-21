# Stage D — historical import complete; application integration in progress

Authorization: `c8c7ebce-9b76-47f8-9a04-5ce7af8cb8cd/Pasted text.txt`.
Entry: branch `refactor/p1-analysis-failure-propagation`, clean `aa290e5`.

D1 completed 2026-11-21 01:48:13 America/Mexico_City, exit 0, after 12h19m.
22 datasets / 453,671,870 rows; no selected records remain. All count/schema,
evaluation aggregate/sample and FEN-frequency checks passed. Recorded target:
`chessism_canonical_stage_d_20261120_retry`, schema17, 77,909,032,295 bytes.
215 invalid games/dependencies and 1,605 incomplete ledger rows are preserved
separately; do not repair/reimport them in this stage.

Aggregate evidence: `evidence/stage-d-population-2026-11-21.json`.
Original evidence: `.local-migrations/stage-d-population-20261120-retry/evidence/`.
Representative mapping tests: 27 PostgreSQL + 18 supervisor checks passed.

Preserve **all three** volumes exactly as they are:
- `chessism_stage_d_source_20261119`
- `chessism_stage_d_target_20261120` (first partial attempt)
- `chessism_stage_d_target_20261120_retry` (completed target)

Read-only Docker/control inspection on November21 confirmed expected owners,
clean shutdown, no postmaster PID and no running attached containers for all three.
Do not restart the importer, attach these volumes to application services, or
rebuild their summaries. Historical readiness/activation are separate activities.

## Remaining authorized work
D2: one new small isolated canonical PostgreSQL/Redis/ARQ/Stockfish/API/frontend
stack, synthetic accounts and representative records, real application/browser
checks and focused fixes only for demonstrated integration defects.
D3: explicit PostgreSQL-only backup/restore, empty/partial/corrupt/schema cases,
then one necessary broader comparison and independent acceptance handoff.

Current next action: establish isolated environment and focused baseline.
No existing data/services/backups/GCP changes; no push, merge, deployment or cutover.
Stage D is **not complete or accepted**. Earlier process history is in refactor-log.md.
