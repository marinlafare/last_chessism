# Stage D — accepted with documented limitations; architectural project closed

Final independent acceptance: December 1, 2026, checkpoint `3486d94`. All nine
original findings are resolved. [Closure record](refactor-closure.md).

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

## Completion checkpoint — December 1, 2026
D2 passes real synthetic PostgreSQL/Redis/ARQ/Stockfish/API integration: ten backend
methods, two read/export methods and 23 browser checkpoints. The demonstrated API
image packaging omission is corrected in `35eb296`.
D3 explicit PostgreSQL-only backup/restore is implemented in `424d47e`: 57 distinct
focused unit checks, four real PostgreSQL methods and six browser checkpoints pass.
The final broader comparison introduces no additional application failures. Existing
debt, opt-in skips, missing-dependency followups and invalid launcher attempts are
reported separately in [the completion handoff](stage-d-completion.md).

All owned disposable containers and networks are removed. The three frozen volumes
still exist with their expected labels and no running mounts. No historical database
was restarted for these checks; no recovery backup or live resource was changed.

Stage D and the Chessism V1 architectural refactor are **formally accepted with
documented limitations**. No architectural task or further acceptance cycle remains.
The [operational handoff](chessism-v1-operational-handoff.md) describes future work
requiring separate authorization; no summary rebuilding, activation, push, merge or
deployment is authorized by this closure. Earlier history is in refactor-log.md.
