> Completion update (2026-11-21): the replacement import finished successfully.
> See stage-d-progress.md and evidence/stage-d-population-2026-11-21.json.
> All three volumes are preserved and cleanly stopped. The operational descriptions
> below are historical; do not restart either import or rebuild historical summaries.

# Stage D1 — explicit historical population

Stage D remains in progress. This document describes the verified mappings and
the bounded population operation; it does not constitute application acceptance.

**Current run:** the first two-hour operation stopped at its time budget with
72.06 million FENs committed. Both databases shut down cleanly and the partial
target is retained. The user explicitly authorized removing the elapsed-time limit.
The replacement uses database `chessism_canonical_stage_d_20261120_retry`, volume
`chessism_stage_d_target_20261120_retry` and workspace
`.local-migrations/stage-d-population-20261120-retry`. It has no overall time cutoff.
CPU/RAM, 140 GiB target and 80 GiB free-space limits remain. Target WAL is 16 GiB,
checkpoint timeout 15 minutes, and admission requires 260 GiB free. This supersedes
the original two-hour budget below. Eighteen safety tests now pass; import logic and
the prior 27 PostgreSQL checks remain unchanged. No incomplete-target resume was added.

## Verified source

The isolated historical source matches all 197 checkpoint table counts and SHA256
`d4a050c44cb0bae20a5906c4b776fd706878cc57614bf60f752d657e6b18420b`.
Revalidation finished successfully in 82.02 seconds and PostgreSQL shut down
cleanly. The restored database occupies 79,950,650,727 bytes; rebuilt physical
storage differs from the original checkpoint's recorded size, without count loss.

Source: 277,777 players, 1,211,156 standard games, 13,660 archived games,
48,060,717 public moves, 77,981,967 FENs, 95,493,743 game/FEN references and
214,818,507 continuations. Standard-game classification is established by the
verified `relational_v3` contract and its historical ingestion implementation.

Actual read-only inspection found:

- 142 public and 10 archived games have negative elapsed durations.
- 63 archived games have move sequences inconsistent with their recorded counts;
  these may overlap the negative-duration set. Public move sequences are complete.
- 1,605 `no_moves_games` records contain only identity/time and have no full game
  in either schema. They cannot supply players, results or other required metadata.
- Full archived records include 16 zero-move games, variants, custom starts and
  9,358 records explicitly labeled `unsupported_variant` by the historical schema.
- 474,609 scores are labeled `stockfish_legacy_assumed` and have no timestamp.
  Another 1,810 scores have neither source nor timestamp. Verified Stockfish and
  tablebase metadata is present for the remaining scored groups.

## Mapping and exception policy

`scripts/stage_d_import.py` is a one-time outer tool, never a runtime compatibility
layer. It preserves player/mode/game/FEN/opening identities, merges valid public
and archived game records into canonical `game`, expands public ECO slugs to the
existing full URL contract, and retains archive rules and initial setups exactly.
Extraction eligibility remains canonical. Transient processing flags are reset.

Reject invalid durations, missing required timestamps and incomplete move bundles;
preserve their original metadata, moves, openings and references in exception JSONL
files with explicit reasons. Preserve the incomplete zero-move ledger separately;
do not manufacture full games. Keep the historical source and checkpoint intact.
These exceptions do not require weakening canonical constraints or redesigning it.

Retain raw FEN scores, WDL, continuations, mate encodings and tablebase metadata.
Map **assumed** Stockfish labels to unattributed evaluations, preserving available
timestamps without inventing any. No score clamping. Remove only excluded games'
occurrences from FEN frequency counters; verify every resulting frequency against
the imported associations. Recount fetched-month membership under canonical rules.

Retain account IDs and ownership relationships, disable every imported account and
replace its credential hash with an unusable marker. Copy no auth sessions or export
credentials. Explicit provisioning is required before a future authorized cutover.
Preserve appearance settings, saved research definitions and terminal research
results, and opening-book contents. Do not reactivate old cloud claims, queues,
active research jobs or other transient execution state. Derived summaries/caches
are rebuilt in D2; existing checkpoints retain all omitted historical tables.

## Transactions and verification

The importer owns one read-only source snapshot and target COPY transactions of at
most 20,000 records. Failure/cancellation rolls back the active batch and preserves
earlier committed batches in a clearly incomplete disposable target. Reuse of a
nonempty target or previous evidence is refused. A target advisory lock excludes
concurrent importers. The caller closes both connections; the supervisor closes
both isolated PostgreSQL servers and waits for cleanup without force termination.

Checks include source/target counts for each selected dataset, existing constraints
and foreign keys, sequence positions, raw-score totals and extremal identities from
each provenance group, FEN frequencies, and exact canonical schema validation.
The final import state is `imported_pending_derived_refresh`, not application-ready.

Representative real PostgreSQL verification: **27 passed**, including 11 new
historical-import checks and all 16 existing canonical-ingestion checks, in 12.534s.
Tests cover variants/custom starts/self-play/zero moves, repeated FENs, signed
32-bit extremes, provenance, accounts, exception preservation, rollback, cancellation,
repeat refusal, identity collisions, sequence positions, empty sources and stale
frequency rejection. **17 supervisor/admission safety checks also pass.** No skips.

The first new rollback test incorrectly assumed a physical scan order after UPDATE:
four rows from prior batches correctly remained committed. The fixture now places
all five FENs in one failing batch and retains its zero-row rollback assertion.
No production change or weakened assertion was used to satisfy it. Its original
log was overwritten after a permission-denied rename; the captured failure and
correction are recorded in `import-tests-first-summary.json`. Subsequent logs remain.

## Population resources and handoff

Supervisor: `scripts/stage_d_populate.py`. Planned target database:
`chessism_canonical_stage_d_20261120`, on new volume
`chessism_stage_d_target_20261120`, separate from
`chessism_stage_d_source_20261119`. Container:
`chessism-stage-d-populate-20261120`.

Limits: four CPUs, 8 GiB RAM without extra swap, two-hour wall-clock budget,
140 GiB target database ceiling, 80 GiB free-space floor, 8 GiB per-server temporary
file limit, no network, no published ports. Require 230 GiB free before launch.
Retain partial target and evidence on failure; never treat them as ready.

Durable ignored workspace: `.local-migrations/stage-d-population-20261120/`.
Run its `monitor.py` for the 120-second single-screen display. Inspect
`evidence/population-status.json`, `population-ready.json` and
`evidence/import/import-result.json` after completion, then confirm clean shutdown
before D2. Full population is not yet verified. Do not switch existing services,
push, merge, deploy or claim Stage D acceptance.

Population launched on 2026-11-20 at 11:15 CST; initial host PID `146387`.
Startup, canonical initialization, source audit and initial dataset commits are
confirmed. Final population results remain pending. Representative evidence:
`evidence/stage-d-representative-2026-11-20.tar.gz`, SHA256
`be465fabaa5f5e9d44bc1671ee2a2826f7ef939fc4b354f8cd463faa92b715c8`.
