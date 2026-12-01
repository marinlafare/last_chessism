# Stage D — accepted with documented limitations

December 1, 2026, America/Mexico_City. Repository:
`/home/jon/Desktop/workshop/last_chessism`; branch
`refactor/p1-analysis-failure-propagation`. Tested application commit: `424d47e`.
Accepted A/B/C ancestor `5e12a21` and completion-entry `aa290e5` are both ancestors.

**Formally accepted with documented limitations at `3486d94` on December 1, 2026.**
The final independent review accepted Stage D and the architectural refactor as a
whole, with no blocking defects. See [the closure record](refactor-closure.md).
The implementation evidence below is retained; reporting corrections from that
review are incorporated in this document without changing underlying records.

## Historical population and preservation

D1 completed November 21 at 01:48:13 CST, exit 0: 22 datasets, 453,671,870 rows,
schema 17, 77,909,032,295-byte canonical target. The preserved exceptions are 215
invalid games with dependents and 1,605 incomplete ledger rows. Mapping/safety
evidence is 27 real PostgreSQL checks plus 18 supervisor checks. Evaluation totals
include 75,408,203 scored positions, score range −19,999…19,999 and 1,726,202
tablebase positions. See [population evidence](evidence/stage-d-population-2026-11-21.json).

Remaining integration did not reimport, restart, mount or modify any frozen volume:

- `chessism_stage_d_source_20261119`
- `chessism_stage_d_target_20261120` (retained partial first attempt)
- `chessism_stage_d_target_20261120_retry` (completed canonical target)

December 1 Docker metadata confirms all three still exist, with expected labels and
no running attached containers. This is an ownership/mount audit, not another data
scan. Earlier read-only shutdown/system-identifier verification remains evidence.
Existing application databases, recovery backups, Redis queues, Neo4j data and GCP
resources were not accessed by D2/D3. There was no deployment or live cutover.
Historical summary rebuilding and eventual activation remain separate activities.

## Implementation and essential workflows

[The isolated environment](stage-d-integration.md) is reproducible on the verification
host using `dev_tools/compose.stage-d.yml` and `scripts/stage_d_integration.py`.
It uses new PG15 tmpfs storage, Redis, actual ARQ/API workers, Stockfish 16.1 and the
full frontend; only remote archive responses are controlled fixtures. Cached image
digests and the frontend lockfile define dependencies. No inherited `.env`, cloud
credentials or persistent data volumes are attached. Backend networking is internal;
the browser port is loopback-only. All owned containers and networks are now removed.

Ten backend methods and two additional read/export methods verify ingestion,
deduplication, FEN extraction, actual engine evaluation/publication, database failures
through ARQ, preservation of commits, attempt isolation, cancellation cleanup,
authentication/account boundaries, preview/frozen confirmation, pagination/analytics,
saved research attribution and actual ARQ Parquet download/checksums. Fixtures include
nonstandard/custom/zero-move/self-play games, repeated FENs, extreme signed scores,
mate and tablebase metadata. The browser verifies 23 principal-workflow checkpoints,
including actual successful/failed jobs, a transient polling outage, navigation
restoration, preview invalidation and the exact rendered terminal outcome.

One runtime packaging defect was reproduced and corrected: the root API Dockerfile
omitted shared `stockfish_core`. A single COPY restores that package; an offline
application-packaging build imports the actual API and worker. This does not claim
a fresh dependency download/build of the entire production image.

[PostgreSQL-only backup/restore](stage-d-backup.md) is explicit and defaults to
`scope=postgresql`; `scope=combined` retains graph inclusion. The new standalone
format 5 describes exact components; canonical schema/manifest identity remains
schema 17/format 9. Empty and partially processed datasets are valid. Missing,
negative or inconsistent counts, incompatible identities and damaged archives fail.
Restore refuses nonempty directories, wrong cluster sockets and existing destination
databases. The exported snapshot/matrix lock and existing reservation remain intact.
PostgreSQL-only retention preserves older combined recovery points. Neither mode
changes evaluations or rebuilds projections during restore.

The backup defects were reproduced against unchanged code before correction. There
are 57 distinct passing focused unit checks, four actual PG15 test methods (including
empty/partial/populated dump/restore, constraints, corruption/version/overwrite
refusals and cleanup), and six browser scope-selection checkpoints. Browser backup
requests are intercepted; only the synthetic PostgreSQL harness writes archives.

## Final broader comparison and exact debt

The immutable baseline is `aa290e5`; the candidate snapshot is `424d47e`. Both use
identical dependency images for each comparison. All 1,627 non-documentation source
hashes still match the candidate snapshot. Worker sources are byte-identical to
baseline. Full identities, traces, skips and comparison logic are archived.

| Component | Saved result | Disposition |
| --- | --- | --- |
| API baseline | 1,337 tests; 1 failure, 4 errors, 238 existing opt-in skips | Same identities/diagnostics as candidate |
| API candidate | 1,348 tests; 1 failure, 4 errors, same 238 skips | All 11 added tests pass; no missing tests or additional failures/errors/skips |
| API import followups | 12 cancellation checks and 4 read-recovery checks pass | Resolves two environment/import errors; no cloud operations |
| Frontend baseline and candidate | Each 357 tests: 353 pass, 4 fail, no skips | Exact failure details match; one failure was missing harness file |
| Frontend navigation followup | Exact affected test passes on both snapshots with repository layout | Three genuine appearance failures remain; 354 distinct passes overall |
| Worker main run | 272 collected; 268 pass, 2 failed imports, 2 opt-in skips | Missing cached-image dependencies, not worker changes |
| Worker import followup | 17 collected; 16 pass, 1 existing opt-in skip | Both modules import and execute with declared dependencies |
| Worker combined evidence | 287 executions: 284 pass, 3 existing opt-in skips; 272 unique identities: 269 pass, 3 skip | Fifteen duplicate discoveries; no unresolved failure/error; split execution, not a single all-green run |
| Frontend production build | Passed | Architecture/source-size gates pass; existing large-bundle warning remains |

Unresolved application-test debt, reproduced on unchanged baseline:

- `test_cloud_auto_sequences.AutoSequenceTests.test_split_total_instead_of_multiplying_or_balancing`:
  expected `ValueError` for `total_fens=200001` was not raised.
- `test_cloud_analysis.ControllerGateTests.test_real_cleanup_writes_tmp_plan_and_can_recreate_it_after_restart`:
  fixture `SimpleNamespace` lacks `job_id`.
- `test_pipeline_helpers.AnalysisJobsApiTests.test_analysis_jobs_lists_running_and_queued_from_server_queue`:
  expected progress is `None`, raising `TypeError` during indexing.
- `appearancePages.test.mjs`: `registered target annotations stay in their owning page scopes`
  (`positions/FenIngestionPanel.jsx: positions/ingestion.player`);
  `individual home controls seed saved shared styles once, without relinking drafts`
  (`29 !== 22`); `game review owns its targets and preserves old styles without remaining linked`
  (`home/gameReview.chart.title/borderColor`).

The fourth frontend failure, navigation/Hegel removal, was `ENOENT` for
`/tmp/docker-compose.yml` in the temporary copy. It passes on both full snapshots;
it must not be described as confirmed application debt. No assertion was changed.
API import followups supply the existing worker-tests import path and use a cached
controller image containing Google libraries; the worker followup uses the cached
API image containing dotenv/SQLAlchemy. External operations remain mocked/network
disabled. API's 238 skips are unchanged opt-in DB/GPU/graph cases; actual PG/Redis
integration is separately demonstrated above. Worker opt-ins not run here are
local/cloud parity, sixteen-engine integration and forced engine-restart recovery.

No unrelated test was weakened, deleted, skipped or repaired. No production cloud,
live remote Chess.com, GPU, real Syzygy files, removable backup-volume admission or
actual Neo4j offline dump/load is claimed. Combined backup dispatch, barrier,
checksum and retention contracts have focused regression coverage. The existing
frontend bundle-size warning is unrelated debt. There is no newly added general
typechecker/linter; the existing build/boundary/size checks, Python syntax and Git
whitespace checks were used.

## Verification incident and evidence

The initial three-hour API wait was an agent-created launcher defect: its missing
`__main__` guard recursively reran discovery in multiprocessing children. That run
is invalid evidence. Graceful signals did not release it; only the inspected,
owned test container was terminated after confirming it had no database mounts or
connections. Redis/network cleanup succeeded. Later reporting-hook (`self.id`
collision), report-directory permissions and frontend-copy mistakes are retained
separately. The corrected guard was checked with the multiprocessing tests; valid
API reports were regenerated. Only affected components/modules were retried.
No historical import, restore or large summary job was repeated.

The final comparator reads saved reports only. It checks new/missing test identities,
diagnostics, skips, supplemental module coverage, source hashes and cleanup evidence.
Its final result is `comparison_passed: true`, meaning no new unexplained application
regression—not that every broad-suite test passes. The original stalled supervisor
ended unsuccessfully. The last supervisor retry also exited 1 (`Missing TAP summary:
web-current-tests`); aggregation was completed only after the component reports were
available. The monitor's later `exit_code: 0` is an aggregate review disposition,
not a successful exit of that supervisor. The underlying status files and logs are
unchanged. Verification completion and process exit status are distinct facts.

Durable raw evidence: [completion archive](evidence/stage-d-completion-2026-12-01.tar.gz).
Its checksum, complete changed-file/commit inventory and summary are in
[completion metadata](evidence/stage-d-completion-2026-12-01.json).
That metadata is an immutable pre-review record: its `distinct_tests: 287` wording
and pending-acceptance fields are superseded by this narrative and the closure
record, not rewritten. The append-only log likewise retains earlier wording with
a dated correction appended.
The archive includes passing/red/failed-setup logs, full test reports, comparison,
source hashes, resource audit and temporary verifier scripts. Invalid attempts are
explicitly named. The supervisor is retained as execution history, not a recommended
new test framework; use documented standard unittest/Node commands for future work.

## Architecture and review scope

Clean Architecture: the small backup-scope value/validator crosses HTTP admission,
orchestration and persistence adapters explicitly. Graph resource management stays
in the combined orchestration path. No canonical schema/domain or engine/state
responsibility moved. Existing backup modules still have substantial coupling; this
correction does not undertake an unrelated redesign.

Kent Beck: one packaging COPY and the smallest coherent backup component contract
solve demonstrated problems. Tests exercise real boundaries and preserve precise
failure assertions. No new scoring, repository or compatibility framework was added.
The temporary verifier was more complicated than useful and caused avoidable delay;
future checks should prefer standard runners and existing evidence.

Architectural-refactor: localized commits, red/green evidence, explicit tracking and
one valid baseline comparison constrain scope. The user's fast-track instructions
take precedence over redundant whole-suite gates. Accepted A/B/C remain ancestors;
the canonical schema, analysis orchestration/engine worker and frontend job-state
implementation are unchanged by D2/D3. Existing P1 cancellation/attempt/failure
regressions and actual D2 failures/outcomes supplement that source evidence.

Local completion commits: `ddb8cd8` (tracking), `35eb296` (D2 integration and
packaging), `424d47e` (D3 backup/restore), and `3486d94` (accepted evidence checkpoint).
Earlier Stage D commits are retained and enumerated in metadata. Nothing has been
pushed or merged in this completion or closure work.

**Architectural work is closed.** The separate
[operational handoff](chessism-v1-operational-handoff.md) is a proposal requiring
explicit authorization before execution. Acceptance does not authorize a historical
reimport, database activation, service deployment, push, merge or cutover.
