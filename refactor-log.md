# P1 #1 refactor log

## 2026-11-09 — Planning and preflight

- Read the attached implementation instructions and architectural-refactor skill.
- Confirmed clean baseline `4f77d15` and no existing refactor tracking documents.
- Audited all three selectors and every repository caller. No caller requires
  suppressed errors; the parameter will be removed, as requested in the attachment.
- Confirmed that enabling propagation alone would feed the worker's broad retry
  handler. Acquisition must escape that handler and fail at the coordinator.
- Confirmed the separate Stockfish Lua producer can overwrite terminal phases.
- Prepared two ordered, independently verifiable chunks and a manifest.
- Local Python lacks PyArrow, Neo4j and pglast. The existing API runtime Docker
  image has these dependencies; the main baseline will use a temporary isolated
  container. No production services, data or images have been modified.
- No production source or test files have been modified. Baseline checks pending.
- User requires handoff for long processes: provide a monitoring command, then
  wait for a new user message rather than polling.

## 2026-11-09 — Baseline handoff

- Created branch `refactor/p1-analysis-failure-propagation`.
- Started main offline tests in detached container
  `chessism-p1-baseline-20261109` using the existing API runtime image. The checkout
  is read-only, `.env` is hidden, database settings are dummy, network is disabled,
  and no production volumes are mounted. Exact launch command is in the manifest.
- Monitor: `docker logs --follow chessism-p1-baseline-20261109`.
- Result: `docker inspect --format 'status={{.State.Status}} exit={{.State.ExitCode}}' chessism-p1-baseline-20261109`.
- No polling or waiting performed. Results remain unverified until the user
  reports completion. No application source or tests have been changed.
- Session ended. Current state: 0 of 2 chunks complete, baseline verification
  pending. Next: inspect this baseline result, finish remaining preflight checks,
  then begin chunk 1 if the verification gate passes.

## 2026-11-09 — Completed baseline diagnosis and gate decision

- User reported the process finished and requested continuation. Read its
  completed status and output; did not wait or poll a running process.
- Container exited 1. UTC start `2026-11-10T00:14:35.585254193Z`; finish
  `2026-11-10T00:15:32.18567682Z`. Tests took 52.923 seconds; container elapsed
  56.600 seconds. Result: 1,364 tests, 3 failures, 18 errors, 276 skips.
- Full output retained in the container and copied to
  `/tmp/chessism-p1-baseline-20261109.log` for diagnosis.
- Eight error reports come from the chosen environment: missing dummy auth
  variables (two import failures), missing worker-test path (one), absent Google
  dependencies (one), and Python 3.10 lacking unittest `enterContext` (four).
  These are setup defects, not evidence of application regressions.
- Inspected existing alternative images: controller has Python 3.11.17, Google
  dependencies, PyArrow, ARQ and NumPy, but lacks Neo4j and pglast. Batch test
  image has Python 3.11.17 and Google dependencies but lacks API dependencies.
  No dependency installation or additional long process has been started.
- Existing assertion mismatches:
  - `test_cloud_auto_sequences.AutoSequenceTests.test_split_total_instead_of_multiplying_or_balancing`:
    test rejects 200,001 Cloud Run positions; current schema permits 6,000,000.
  - `test_database_runtime.ProfileTests.test_all_compose_database_consumers_share_one_default_legacy_switch`:
    test expects 16 consumers, current Compose has 17.
  - `test_matrix_cleanup.MatrixBoundariesTests.test_empty_column_projection_is_valid_for_every_row_type`:
    test forbids `row_key,` anywhere in SQL; current score-distribution CTE contains
    that text while the final projection selects only `input.row_key`.
- Existing fixture mismatches:
  - Cloud cleanup fixture omits `run.job_id`, now used for timing publication.
  - Jobs API fixture supplies two Redis responses; progress now also reads
    `chessism:job_started`, exhausting that mock sequence and returning no progress.
  - Time/result explorer fixture supplies four execute responses; production now
    makes five calls, including three transaction/session settings. This yields
    eight error reports across tests/subtests.
- Existing balanced scheduling tests and inspected engine retry, loop, frozen-game
  and selection-query tests passed. Batch-limit module did not load because of
  missing dummy auth settings; its coverage remains pending.
- Recorded a concrete proposed verification-gate exception in the plan. It is
  not approved: first correct setup and establish exact baseline failures, then
  require passing P1 #1 regressions and no new full-suite failures without editing
  unrelated tests/source. The requested skill explicitly requires escalation
  when the entry test gate fails.
- Session ended. Current state: 0 of 2 chunks complete, application/test source
  unchanged, no running verification process. Next: obtain the gate decision,
  correct the isolated environment, and complete baseline checks.

## 2026-11-09 — Approved gate and temporary monitor handoff

- User explicitly approved proceeding under the proposed baseline-comparison
  gate. Updated the plan/manifest; no further approval of that exception is needed.
- User requested a removable console program showing elapsed time, current stage,
  estimated finish when supportable, and status. Created
  `/tmp/chessism-p1-verification/monitor.py`, outside the repository. Checked its
  syntax and a completed-result display without starting a monitoring wait.
- The default monitor checks every 120 seconds, displays start/elapsed/stage/test
  and result counts, and exits when finished. Ctrl+C closes only the monitor.
  It does not print application or system logs. Overall ETA is unavailable;
  the main-stage estimate uses the previous 53-second test duration and explains
  that the runtime has changed.
- Corrected verification setup uses Python 3.11.17 from the existing controller
  image, missing Neo4j/pglast dependencies in a disposable overlay, dummy auth
  values, and the worker-test fixture path. Both suites run without network or
  integration opt-ins. Dependency downloads alone have network access, with no
  checkout/credentials mounted. Containers run under the host UID/GID for cleanup.
- Started detached runner PID `1657631`. It installs dependencies, runs main
  unittest discovery, then worker unittest discovery, recording separate logs,
  structured reports, exact Docker commands and atomic progress in the temporary
  directory. Existing failures do not prevent the worker baseline from running.
- Monitoring command: `python3 /tmp/chessism-p1-verification/monitor.py`.
- Session ended. Current state: 0 of 2 chunks complete; corrected baseline process
  launched, results pending. No application or test source changed. No polling or
  waiting performed. Next: after the user reports completion, inspect both results
  and apply the approved comparison gate before starting chunk 1.

## 2026-11-09 — Live monitor correction

- User requested that the monitor remain open and report continuously instead of
  appearing as a snapshot. Changed the temporary program's default refresh from
  120 seconds to one second, with terminal output redrawn in place.
- The monitor now remains open even after verification finishes, displays its
  final status, and closes on Ctrl+C. It still follows the same status file and
  does not restart or interrupt verification. `--once` remains an explicit option.
- Checked changing stage/test output and continued rendering after completion
  with simulated state updates and no real-time wait.
- Session ended. Original verification handoff remains in effect; no new long
  process was launched, no running result was polled, and no application/test
  source changed. Await the user's completion report before continuing P1 #1.

## 2026-11-09 — Exact-version dependency build and monitor interval

- User reported failed setup. Read completed output: pip could not obtain
  `pglast==5.9`; setup exited after 2.62 seconds, before either suite started.
- Confirmed that the existing API image actually has pglast 5.9 with PostgreSQL
  parser 15.1 and Neo4j 6.3.0. The package index's version endpoint returned 404;
  the exact upstream release remains at https://github.com/lelit/pglast/releases/tag/v5.9.
- Inspected upstream setup and submodule configuration. Preserve the dependency
  version by building commit `b3fc527daeb113fb1ee6490ce1000d8e49c29cc4` and its
  pinned libpg_query submodule for Python 3.11. The temporary builder installs
  compiler/Git and Cython<3, verifies source/version, builds a reusable wheel,
  installs the overlay, and verifies imports plus parsing `SELECT 1`.
- The dependency container has a disposable writable filesystem and network;
  only temporary verification files are mounted. Test containers retain no
  network, read-only source/root filesystem, and host-user ownership. The builder
  returns dependency/wheel artifact ownership to the host user, even on failure.
- User changed the monitor preference back to 120-second refresh, clearing the
  previous display so only one record remains. Updated the program and plan;
  it stays open until Ctrl+C and now reports the dependency build's current step.
- Archived failed setup output under
  `/tmp/chessism-p1-verification/failed-setup-1/`. Restarted the detached pipeline
  as PID `1712083` using new `chessism-p1-corrected-baseline-v2-*` container names.
- Monitoring command remains `python3 /tmp/chessism-p1-verification/monitor.py`.
  Restart an already-open monitor to load the updated 120-second display behavior.
- Session ended. Current state: 0 of 2 chunks complete, corrected baseline run
  restarted and results pending. No application/test source changes, no dependency
  version changes in the project, and no polling/waiting on the new long process.
  Next: inspect results after the user's completion report, then proceed under
  the approved baseline-comparison gate.

## 2026-11-09 — Corrected baseline accepted; starting chunk 1

- User reported completion. Dependency build succeeded with exact pglast 5.9
  (PostgreSQL 15.1 parser) and Neo4j 6.3.0. Retained its reusable wheel/dependencies.
- API baseline: 1,395 tests in 52.58 seconds, 3 failures, 10 errors, 276 skips.
  Every failure/error matches the previously diagnosed unrelated baseline issues;
  all eight test-environment error reports are resolved. Worker baseline: 287
  tests in 26.41 seconds, zero failures/errors, seven opt-in skips.
- Accepted preflight under the user's approved comparison gate. Archived exact
  results, logs and commands in `/tmp/chessism-p1-verification/baseline/` and stored
  failure/error/skip identities and dependency versions in the manifest.
- Confirmed local isolated Redis 7 and PostgreSQL 15 images are available.
- Starting chunk 1: added eight regressions exercising the actual Stockfish Lua
  and coordinator reset against explicitly isolated Redis. They cover terminal
  payloads, sets and absolute expiration times, normal counters/deduplication,
  intermediate loop completion and reset after both final phases. Production
  source is still unchanged; red verification is next.

## 2026-11-09 — Chunk 1 red/green evidence

- Red run on unchanged production code: eight isolated Redis tests, three failures.
  Late updates changed both final phases to `analyzing` and recreated progress
  sets after a terminal state. Normal progress and reset scenarios already passed.
- Corrected the new test cleanup to explicitly await Redis key deletion; repeated
  red verification confirmed the same three failures without cleanup warnings.
  Authoritative red output: `/tmp/chessism-p1-verification/terminal-red2.log`.
- Added the atomic early guard in Stockfish's existing Lua script, before any
  set mutation or expiry update. Reuses decoded progress for normal monotonic
  counters; no changes to engine execution, retry or timeout policy.
- Green run: all eight tests passed in 0.43 seconds using actual Redis/Lua.
  Output: `/tmp/chessism-p1-verification/terminal-green.log`. Changed Python
  sources compile in memory and `git diff --check` passes.
- Prepared a detached full-suite gate that reuses dependencies (no installation),
  runs the new Redis tests with the full API suite, then the worker suite, compares
  exact failures/errors/skips and expected test counts against the saved baseline,
  and stops the isolated Redis afterward. Expected combined duration is roughly
  82 seconds based on previous suite timing and container startup.

## 2026-11-09 — Chunk 1 verification handoff

- Started detached full-suite gate PID `1778308`. Monitor with
  `python3 /tmp/chessism-p1-verification/monitor.py`; it clears the previous display
  every 120 seconds, remains open until Ctrl+C, and shows the estimated finish.
- Session ended. Current state: chunk 1 implemented with focused red/green
  evidence, full gate pending; chunk 2 not started. Production/test changes remain
  uncommitted until this gate is reviewed; only tracking documents are committed
  at this handoff. No polling or waiting performed on the long verification.
- Next: when the user reports completion, inspect `chunk1-gate-result.json`, review
  the diff, commit chunk 1 if its comparison gate passes, then begin chunk 2.

## 2026-11-09 — Chunk 1 verified

- User reported completion. Full comparison gate passed in 87.30 seconds.
- API suite: 1,403 tests, the same 3 baseline failures and 10 errors, 276 skips.
  All eight added Redis regressions ran; no additional failures/errors/skips.
- Worker suite: 287 tests, zero failures/errors, seven unchanged opt-in skips.
  Failure/error identities and messages, skips and dependency versions match
  baseline. The runner stopped the isolated Redis successfully.
- Reviewed the production diff: only the existing Stockfish progress Lua changes.
  Committing chunk 1 as planned; its terminal/reset behavior is verified.

## 2026-11-09 — Chunk 2 implementation and focused verification

- Chunk 1 committed as `f165434`. Started chunk 2 only after its full gate passed.
- Added 20 selector/coordinator regression tests with deterministic event-based
  concurrency and bounded hang guards. Red run produced 52 failed assertions
  (including subtests) and 11 errors: suppressed selection failures, cleanup
  masking original errors, cancellation leaks and successful finalization.
  Output: `/tmp/chessism-p1-verification/failure-red.log`.
- Added two real ARQ/Redis tests. Before the fix, the failure case demonstrated
  `result.success == True` after a database exception; genuine empty success
  already passed. Output: `/tmp/chessism-p1-verification/arq-red.log`.
- Removed `raise_errors` from all three selectors and all audited callers.
  Selectors now propagate failures/cancellation and release sessions they have
  not handed off. A small private cleanup helper always attempts close if
  rollback fails; active selection errors remain the propagated exception.
- Moved acquisition outside processing retries. Worker cancellation/permanent
  engine errors preserve their original exceptions through rollback/close errors.
  Coordinator awaits sibling cancellation/cleanup, publishes failure best-effort,
  and rethrows. External cancellation is not published as a database failure.
- Accounted for acknowledged commits before awaiting summary refresh: a cancelled
  sibling cannot lose its committed batch from the final progress counters.
- Focused green run: all 22 tests passed in 1.52 seconds, including actual global,
  player, all/player loop and frozen-game callbacks, empty success, ARQ failed
  results, offsets, sibling cleanup ordering, reporting failures, cancellation,
  and existing no-result/invalid-result/write-error retry behavior.
  Output: `/tmp/chessism-p1-verification/failure-green.log`.
- AST checks confirm all selection query constructions and the player SQL builder
  are unchanged. Every cloud/benchmark/integration-test caller change only removes
  the obsolete keyword. Engine HTTP retry/timeout handling and all four public
  entry-point function bodies are unchanged. Compilation/diff whitespace checks
  passed; no configured Python lint/type-check commands exist.
- Prepared full API/worker baseline comparison plus six existing PostgreSQL tests
  for locks, disjoint/cloud reservations, fresh eligibility and stale statistics.
  All services use isolated Unix sockets, temporary data and no network during
  tests. API suite should run 1,425 tests (30 new across both chunks); worker 287.
  PostgreSQL duration has no established estimate, so overall ETA is unavailable.

## 2026-11-09 — Chunk 2 long verification handoff

- Started detached runner PID `1858391`. The existing monitor command remains
  `python3 /tmp/chessism-p1-verification/monitor.py`, refreshing one display every
  120 seconds. It shows the current suite/test, elapsed time and stage estimate
  where available. No polling or waiting performed on this long process.
- Session ended. Current state: chunk 1 verified/committed; chunk 2 implemented
  with passing focused regressions, full suites/PostgreSQL gate pending. Chunk 2
  source/test changes remain uncommitted until gate review; tracking files are
  committed for handoff. Next: inspect all saved results after the user's report,
  resolve any actual regressions, then commit chunk 2 and complete postflight.

## 2026-11-09 — Full suites pass comparison; PostgreSQL setup correction

- User reported the failed gate. Both complete suites passed the approved
  comparison: API 1,425 tests in 52.24 seconds with the exact 3 known failures,
  10 known errors and 276 skips; worker 287 tests in 26.52 seconds with zero
  failures/errors and seven unchanged skips. All 30 added regressions ran.
- Failure occurred before PostgreSQL tests started. The temporary server used
  `/pgsocket`, while the official image's initialization function explicitly clears
  PGHOST and makes psql use `/var/run/postgresql`. Confirmed this by inspecting
  the installed entrypoint. Its bootstrap also defaults to port 5432 unless
  PGPORT is set, even when the final server command sets port 55432.
- Corrected only the temporary harness: mount the private socket directory at
  the image's default socket path and set PGPORT=55432 for initialization. Kept
  no network, read-only filesystem, host UID/GID and temporary PostgreSQL data.
  Removed the conflicting tmpfs for the socket directory; the host-owned bind
  directory also resolves its nonfatal chmod warning.
- Preserved failed setup evidence under
  `/tmp/chessism-p1-verification/postgres-startup-attempt1/`. Application/test
  source is unchanged. The next run retries only the six PostgreSQL tests and
  retains the verified full-suite results, avoiding an unnecessary rerun.

## 2026-11-09 — PostgreSQL-only retry handoff

- Started detached PostgreSQL retry PID `1913071`; monitor command remains
  `python3 /tmp/chessism-p1-verification/monitor.py`. It clears the prior display
  every 120 seconds and shows current stage/test. Overall ETA remains unavailable.
- Session ended. Chunk 1 committed; chunk 2 focused and full-suite comparisons
  passed, isolated PostgreSQL check pending. No new application changes or
  polling/waiting. Next: inspect the PostgreSQL result after the user's completion
  report, then finish verification/commit/postflight if all required checks pass.

## 2026-11-09 — Chunk 2 verified and final scope review

- User reported exit 0. All six existing isolated PostgreSQL tests passed in
  8.91 seconds, with no skips: local locks versus cloud claims, disjoint cloud
  reservations, fresh recheck of scored positions, frozen-sequence claims,
  work-unit claims, and bounded rechecking with stale statistics/generic plans.
  PostgreSQL-only retry including setup/cleanup took 11.38 seconds.
- Combined final gate passed. Retained unchanged API/worker results: API 1,425
  tests, exactly the known 3 failures/10 errors and 276 skips; worker 287 tests,
  zero failures/errors and 7 skips. All 30 new tests ran and passed. Isolated
  Redis and PostgreSQL test services were stopped successfully.
- Final scope/source compilation/whitespace checks passed. No new TODO/FIXME.
  No application/test edits occurred after the verified full-suite run; only
  temporary PostgreSQL setup and tracking documents changed afterward.
- Root cause resolved: selectors used the empty result for operational failures,
  while the worker's processing retry handler also intercepted propagated
  acquisition failures. Strict selection and coordinator failure handling now
  preserve failure through to an unsuccessful ARQ result.
- Clean Architecture responsibilities are explicit: selection owns cleanup until
  session handoff; workers own returned transactions; coordinator owns failure
  finalization; Stockfish telemetry respects final job state. Kent Beck-style
  simplification removes the suppression switch everywhere and retains existing
  callbacks/return tuples, adding only one small shared selection cleanup helper.
- Production implementation: `chessism_api/database/postgresql/ask_db.py`,
  `chessism_api/operations/analysis.py`, `stockfish-service/routers/analysis.py`.
  Keyword-only caller edits: cloud `controller.py`, `input_preparation.py`,
  `work_units_controller.py`; `stockfish-batch-worker/benchmark_vm16/large_database.py`;
  `tests/test_cloud_analysis_database.py`, `test_cloud_sequences_database.py`,
  `test_cloud_work_units_database.py`, `check_cloud_game_queue_postgres.py`.
- New regression files: `tests/test_analysis_terminal_progress.py` (8),
  `test_analysis_failure_selection.py` (8), `test_analysis_failure_jobs.py` (12),
  `test_analysis_failure_arq.py` (2), with `analysis_failure_test_support.py`
  providing explicit isolated Redis access and collision-free service import.
- Known limits: unrelated baseline failures and other opt-in integration skips
  remain; no production/GCP or real Stockfish run; no configured Python lint/type
  checker. Redis reporting remains best-effort, with ARQ failure authoritative.
- No design deviation in application behavior. Verification adjustments were
  the explicitly approved baseline-comparison gate and isolated environment fixes.
  P1 #2, schema migrations, production data, deployment and unrelated refactors
  were excluded. Preparing the planned chunk 2 implementation commit.

## 2026-11-09 — Completed

- Chunk 2 committed as `244a6a4cba30bc4b14944f2fc264343db842e06a`:
  `fix: fail local analysis when database batch selection fails`.
- Chunk 1 commit: `f165434e3eb617f28e96081c60d62c0316225224`:
  `fix: preserve terminal analysis progress against late engine updates`.
- Both chunks and postflight completed under the approved baseline gate. The
  implementation worktree was clean after its commit. No required work remains
  for P1 #1; the unrelated baseline issues and P1 #2 remain outside scope.
- Commits are local on `refactor/p1-analysis-failure-propagation`. The earlier
  pre-refactor checkpoint had already been pushed; no new deployment was made.
- Temporary monitor/results remain at `/tmp/chessism-p1-verification/` for review
  and later deletion. All isolated test services have stopped. Updated the
  monitor's final display to indicate completed implementation and commit IDs.

## 2026-11-09 — Independent review corrections authorized

- Independent review reproduced two blocking defects: redundant cancellation can
  interrupt sibling close, and reset accepts stale Stockfish updates because
  progress has no attempt identity. The original selection-error fix remains valid.
- User explicitly requested these two corrections, separately verified/committed
  on the existing branch. No push, merge, deployment, P1 #2 or unrelated changes.
  P1 #1 acceptance remains pending a subsequent independent review.
- Extended the existing plan/manifest with chunks 3 and 4, preserving the original
  history and approved comparison gate. Working tree was clean at `b81b6ea`.
- Application Dockerfile uses Python 3.10. Cancellation will be owned by the
  coordinator through a shielded initial gather and protected drain; no new task
  APIs, cancellation framework or runtime upgrade are needed.
- Entry checks rerun the 20 existing selector/orchestration tests. The full saved
  gate remains applicable to unchanged source; full suites will run after each
  correction. Retain the user's 120-second in-place monitor and handoff policy.

## 2026-11-09 — Chunk 3 focused correction and regression evidence

- Entry: all 20 existing selector/orchestration tests passed. Started chunk 3.
- Added two event-synchronized tests, each with successful and failed rollback:
  two workers close at different times, and a repeated external cancellation
  arrives while the coordinator is draining. Tests verify completed close before
  coordinator exit, preserved cancellation, no commit and no failed/complete
  publication. A scheduled callback provides an event-loop checkpoint, not a
  timing sleep; a wrapper observes entry into the actual gather drain.
- Red: both final tests against the original coordinator from `b81b6ea` fail
  in all four subcases because sibling close receives another cancellation.
  Evidence: `/tmp/chessism-p1-verification/correction1-red-final.log`.
- The coordinator now shields its initial gather, owns worker cancellation once,
  and shields/awaits the same cleanup gather through later cancellation requests.
  It observes the original gather and then re-raises the original exception.
  Failure publication, transaction handling and processing policy are unchanged.
- Green: all 22 selector/orchestration tests pass locally, and all 22 also pass
  in the existing isolated Python 3.10 API runtime (1.097 test seconds). The first
  Python 3.10 run exposed only a test assumption about cancellation message
  propagation; replaced the message assertion with the actual cancelled task
  state. All cleanup assertions remain. No application workaround was added.
- Python 3.10 syntax/source compilation and `git diff --check` pass. Prepared
  the full API/Redis/ARQ and worker gate (expected 1,427 and 287 tests) using the
  same environment and exact baseline failure/error/skip comparison. Existing
  terminal regressions remain part of that gate. No chunk 4 code changes yet.
- An extra in-memory red replay initially copied the module globals, bypassing
  test patches and hanging the temporary harness; interrupted it with Ctrl+C.
  Corrected the harness to bind the unchanged baseline function to the actual
  module globals, with a hard process guard. Final replay confirms four expected
  red subcases followed by all 22 current tests passing. No source rollback or
  application change was involved in this harness correction.

## 2026-11-09 — Correction 1 full-gate handoff

- Started detached verification runner PID `2448487`. Monitor:
  `python3 /tmp/chessism-p1-verification/monitor.py`. It refreshes one
  in-place display every 120 seconds and stays open until Ctrl+C.
- Session ended. Chunks 1/2 complete; chunk 3 implemented with red/green
  and Python 3.10 focused evidence, full comparison gate pending.
  Chunk 4 pending. Source/tests remain uncommitted until gate review;
  tracking documents committed for handoff. No polling or waiting.
- Next: after user reports completion, inspect `correction1-gate-result.json`,
  resolve any genuine regressions, commit chunk 3, then begin chunk 4.

## 2026-11-09 — Chunk 3 full verification passed

- User reported completion. Reviewed saved gate: passed in 78.06 seconds. API
  1,427 tests with exactly the established three failures, ten errors and 276
  skips; worker 287 tests with zero failures/errors and seven unchanged skips.
  Full failure/error traces (ignoring line numbers), skips, dependency versions
  and Python version match baseline. All 32 P1 regression tests ran.
- Isolated Redis stopped successfully. Final whitespace check passed. Preparing
  the separate local cancellation correction commit; no push or merge.

## 2026-11-09 — Chunk 4 attempt isolation and focused verification

- Chunk 3 committed locally as `5542c9ad00d5df547ccf16d14f657399dd96feef`.
  Started chunk 4 using that verified state. No unrelated working-tree changes.
- Red: added real isolated Redis tests for old Stockfish updates after reset,
  after new progress and after completion. On the original progress code, 11
  tests ran with two failures: old updates recreated cleared state and polluted
  the new attempt. The existing terminal guard already protected completion.
  Evidence: `/tmp/chessism-p1-verification/correction2-red.log`.
- Reset now generates a UUID and atomically sets the job's active attempt key
  while deleting the prior payload/FEN sets. The same ID is explicitly passed
  through global/player, loop and frozen-game batches, all coordinator reports,
  and the Stockfish HTTP payload. Both progress Lua scripts reject absent/stale
  attempt IDs before mutation. Successful updates renew the attempt's existing
  24-hour retention; rejected/terminal engine updates change no TTL or state.
- Progress-enabled Stockfish requests require both job and attempt IDs. Live
  requests without progress remain valid. There is no legacy permissive path,
  new layer, repository, result class or custom exception. Sub-passes require
  their parent's explicit identity rather than inventing one or reading Redis.
- Added coverage for stale coordinator writes; missing/mismatched/expired IDs;
  atomic reset; identity retention; all entry-point/pass propagation; current
  terminal protection; reset/report outages preserving the original database
  exception; wire validation and ARQ stored outcomes. There are now 47 P1
  regressions total, including 17 added across these two corrections.
- Focused green: 60 tests passed in 3.271 seconds, including all 47 P1 regressions
  plus existing scheduling/batch-limit checks, with real isolated Redis and ARQ.
  First focused run had one test-spy failure: AsyncMock wrapping Redis's ordinary
  method returned its coroutine without awaiting it. Corrected the spy to record
  the ordinary call while allowing the real await; no application change needed.
- Application Python 3.10: all 25 selector/orchestration tests also pass. Syntax,
  in-memory compilation and whitespace checks pass. AST comparison confirms the
  Stockfish endpoint's engine execution and API HTTP/error/timeout policy are
  unchanged; selection, lock/recheck, result staging and tablebase files untouched.
- Existing Redis failure behavior stays best-effort: an unavailable reset cannot
  authorize new writers under the old ID. The new attempt then has no reportable
  progress until a successful reset; retained old progress may remain visible.
  ARQ/database outcomes are unaffected. Expired identities cannot be resurrected
  by either writer. No deployment, production data, push, merge or P1 #2 changes.
- Prepared full API/worker comparison and six isolated PostgreSQL checks. Expected
  counts: 1,442 API, 287 worker and six PostgreSQL tests. Formal acceptance remains
  pending the user's focused independent review after implementation verification.

## 2026-11-09 — Correction 2 full-gate handoff

- Started detached verification runner PID `2495389`. Monitor:
  `python3 /tmp/chessism-p1-verification/monitor.py`. One in-place display
  every 120 seconds; remains open until Ctrl+C. Estimated total ~92s.
- Session ended. Chunk 3 verified and committed as `5542c9a`; chunk 4
  implemented with passing focused Redis/ARQ and Python 3.10 checks.
  Full API/worker/PostgreSQL comparison pending. No polling or waiting.
  Implementation/tests remain uncommitted until result review; tracking
  files are committed for handoff. No formal acceptance is claimed.
- Next: inspect `correction2-gate-result.json` after the user reports
  completion, verify recorded source hashes, resolve any regressions,
  commit chunk 4 and complete the correction record. Stop for independent
  review; do not push, merge, deploy or begin P1 #2.

## 2026-11-09 — Chunk 4 verified and correction postflight complete

- User reported completion. Final gate passed in 91.60 seconds: API 1,442 tests
  with the exact three baseline failures, ten errors and 276 skips; worker 287
  tests with no failures/errors and seven unchanged skips. Independently compared
  saved full failure/error traces (normalizing line numbers), skip identities,
  Python and dependency versions: all match the approved baseline.
- All 47 P1 regressions ran in the full API suite, including the 17 added across
  these corrections. All six isolated PostgreSQL lock/claim/recheck tests passed,
  without skips. Isolated Redis and PostgreSQL services stopped successfully.
- Verified all five recorded source hashes match the files tested by the final
  gate. Final compilation, Python 3.10 syntax, whitespace and scope checks passed;
  no new TODO/FIXME. Reuse this unchanged final gate for postflight; only tracking
  documents are modified afterward.
- Correction 1 gives the coordinator sole cancellation ownership and awaits
  protected cleanup. Correction 2 establishes an attempt atomically and requires
  it in both progress writers. No extra architectural layer or compatibility
  fallback. SQL/locking, transaction ownership, commits, ARQ failure propagation,
  empty selection, engine policy and tablebase behavior remain unchanged.
- Implementation files for the corrections: `chessism_api/operations/analysis.py`
  and `stockfish-service/routers/analysis.py`. Regression changes:
  `tests/test_analysis_failure_jobs.py`, `tests/test_analysis_failure_arq.py`, and
  `tests/test_analysis_terminal_progress.py`. Other changes are tracking records.
- Remaining limits: existing baseline failures/skips; no production/GCP or real
  Stockfish execution; database cancellation fault paths use fake sessions.
  Redis progress remains best-effort: if a reset cannot be applied, the new
  attempt cannot report progress and old progress may remain visible. A lost
  response after Redis applies reset does not invalidate the generated token.
- Both requested corrections are implemented and verified. Formal acceptance
  remains pending independent review. Preparing the separate chunk 4 local
  implementation commit. No push, merge, deployment or work on another finding.

## 2026-11-09 — Corrections committed; independent review pending

- Correction 1: `5542c9ad00d5df547ccf16d14f657399dd96feef`,
  `fix: drain analysis workers without repeated cancellation`.
- Correction 2: `7f304be35da9fc5b10ac6a36055ad86c83710249`,
  `fix: isolate analysis progress by execution attempt`.
- Both commits are local on `refactor/p1-analysis-failure-propagation`. Working
  tree was clean after the implementation commit. Recording final commit IDs in
  tracking documents; application/test code remains identical to verified code.
- No pending verification process. Temporary monitor/evidence are retained at
  `/tmp/chessism-p1-verification/`; all isolated test services are stopped.
  Monitor now reports implemented corrections with independent review pending.
- Stop here. P1 #1 has not been formally accepted; the next step belongs to the
  focused independent review requested by the user. Do not proceed to P1 #2.

## 2026-11-10 — Final acceptance returned REQUEST CORRECTIONS; A/B authorized

Verified repository /home/jon/Desktop/workshop/last_chessism, branch refactor/p1-analysis-failure-propagation, HEAD 24e830e, clean worktree before any change. User source: /home/jon/.codex/attachments/b905d848-5fe4-4e7e-85a9-d7f10c531a13/Pasted text.txt. Work stays exclusively in Chessism.

Independent review reproduced four cancellation orderings on Python 3.10.22 where an already-running close is interrupted; existing cancellation tests start cleanup after cancellation. It also executed the actual Positions status helpers and demonstrated stale or absent progress can be mistaken for successful completion despite active/unsuccessful ARQ state. The existing backend selection propagation and successful-reset attempt isolation remain correct.

Added two explicit chunks (5 protected cleanup; 6 authoritative Positions outcome handling), preserving prior history and baseline exceptions. Preparing a fresh isolated baseline before tests-first implementation. No application/test source changed yet. Existing evidence at /tmp/chessism-p1-verification is preserved; new runtime is /tmp/chessism-p1-final-corrections. No other repository, production, schema, engine policy, P1 #2/#3, deployment or push/merge work.

Prepared /tmp/chessism-p1-final-corrections/monitor.py and baseline.py. The runner uses fresh labelled Redis/PostgreSQL services, private Unix sockets, no test-container network, read-only repository mounts, and the exact previous Python/dependency images. It compares full failure/error/skip signatures to correction2, runs the 60/25/6 checks, all 64 frontend Node test files and existing architecture/size checks, then installs locked frontend dependencies in temporary storage and builds an ephemeral source copy. No repository node_modules or build artifacts are created. Hashed 1,386 source/config files; runner scripts parse successfully. Baseline not yet launched at this entry.

Final-corrections entry baseline launched after planning commit b8fbe43; supervisor PID 1584755. Returning control immediately under the established monitor handoff. No application or test changes and no polling.

## 2026-11-10 — Entry baseline runner collision diagnosed

User reported the stopped process. Independently compared API 1,442 entries (3 existing failures, 10 existing errors, 276 skips) and worker 287 entries (0 failures/errors, 7 skips) with correction2, including normalized full traces, skip identities, dependencies and Python: exact matches. All 1,386 protected source/config hashes remain unchanged. The runner failed before PostgreSQL tests because it reused the database-service container name for its test container. No PostgreSQL test failed or was skipped. All four owned containers were removed.

Archived the entire first-attempt root evidence in /tmp/chessism-p1-final-corrections/entry-attempt-1. Corrected only the temporary runner: distinct test role, fresh private sockets, explicit PostgreSQL readiness, and improved subprocess stderr capture. Resume only pending baseline stages, reusing the passing unchanged API/worker evidence with recorded digests. No test assertions, application code or dependencies changed to obtain passing results. No implementation has begun.

Baseline continuation launched after tracking commit 3eb7dde; supervisor PID 1598974. Reusing verified API/worker results; remaining stages pending. Immediate user handoff, no polling and no implementation yet.

User requested removal of raw CalledProcessError/Docker command text from the monitor display. Changed only temporary monitor rendering to show a short saved-evidence notice on failure; retained raw diagnostic evidence. Synthetic running/failed display checks pass, and the suite execution function is byte-for-byte equivalent at AST level. No live verification status inspected, no process restarted, and no application/test files changed. The open viewer must be restarted to load this display change; Ctrl+C affects only the viewer.

## 2026-11-10 — Backend entry verified; complete frontend environment next

User reported the continuation stopped. Six PostgreSQL checks, 60 focused checks (47 P1 regressions), and 25 Python 3.10 checks passed. API/worker matching evidence was reused as planned. All protected inputs remain unchanged and every owned container was removed. The frontend run reported 318 entries: 313 passed, four assertion failures in unchanged appearance/navigation tests, and one module-load failure because graphology was absent. My runner scheduled dependency installation too late; this is a setup defect, not application regression evidence.

The four assertions concern target-scope registration, independent-control seeding (29 versus 22), game-review border properties, and presence of the existing ignored hegel_.md file. Their source inputs are unchanged; preserve that local file. No exception has been approved for these frontend failures and none is assumed. First finish verification with locked dependencies installed, all source inputs preserved, and independent architecture/size/build checks recorded. The temporary frontend runner copies exact hashed inputs into disposable container tmpfs and mounts dependencies read-only. No source checkout, repo node_modules, or production files are created or changed. Reuse passing backend evidence; do not rerun it. No application/test implementation yet.

Frontend baseline completion launched after tracking commit fc83b7c; supervisor PID 1613731. Only pending frontend environment/tests/checks/build are running. Existing backend passes retained, frontend assertion failures not waived. Immediate handoff without polling.

## 2026-11-10 — Frontend runner layout corrected before baseline acceptance

User reported the 20-second frontend job stopped. Locked dependency installation succeeded, as did architecture and source-size checks. The temporary runner mounted node_modules as /deps, breaking Node transitive dependency resolution: opening-map tests could not resolve graphology-utils/defaults and Vite could not resolve esbuild. These were runner setup errors. The source copy also omitted the existing ignored hegel_.md path because it is a directory, not a file; this incorrectly hid an existing navigation assertion failure. The earlier log description of it as a file was inaccurate. The original directory has not been changed or removed.

Archived the complete prior reports and runner under /tmp/chessism-p1-final-corrections/frontend-attempt-1. Corrected only the temporary runner: keep the dependency layout at /deps/node_modules, preserve the existing directory's existence in the isolated source, check both CommonJS and ESM dependency-load errors, and reuse the successful locked dependency installation. A short network-disabled container probe imported both actual Vite and opening-map modules successfully; all source hashes and directory conditions matched, and the probe container was removed. The frontend suite/build must finish with this valid environment before the frontend baseline is accepted. Existing assertions have not been waived, weakened, or repaired. Backend evidence will be reused. No application/test implementation has begun.

Corrected frontend baseline launched after tracking commit e562343; supervisor PID 1628900. Locked dependencies and passing backend evidence reused. Monitor remains an in-place 120-second viewer without raw exception output. Immediate handoff without polling; implementation remains pending.

## 2026-11-10 — Complete unchanged baseline reviewed; frontend exception pending

The corrected frontend run completed in 14.12 seconds with no runner or dependency-load errors. All 64 test files ran: 320 checks, 316 passed, four assertion failures, zero cancelled/skipped/todo. Architecture (18 routes, 14 API modules), source-size (354 files) and Vite production build passed. Every owned container was removed. Independently rehashed all 1,386 protected source/config files and 1,696 frontend input files: unchanged. The existing ignored hegel_.md directory remains intact. Diff from starting HEAD 24e830e contains only the three tracking documents.

Exact preexisting frontend debt:
- appearancePages.test.mjs:66, target annotations: positions/FenIngestionPanel.jsx uses positions/ingestion.player without the expected registration.
- appearancePages.test.mjs:192 (assertion line 199), independent home control seeding: 29 rows versus expected 22.
- appearancePages.test.mjs:257 (assertion line 271), game-review target properties: home/gameReview.chart.title/borderColor absent.
- navigationAppearance.test.mjs:28 (assertion line 30), removed Hegel path check: existing ignored hegel_.md directory makes existsSync true. It was preserved, not removed to obtain a pass.

Complete evidence and exact failure details are frozen in /tmp/chessism-p1-final-corrections/frontend-baseline-complete. Backend baseline remains verified: API 1,442 with precisely the prior 3 failures/10 errors/276 skips; worker 287 with 0 failures/errors/7 skips; 60 focused, 25 Python 3.10 and six PostgreSQL checks passed. No new source failures have been introduced, no assertions weakened, and no test was skipped to mask a result.

The explicit retained exception enumerated backend debt; these four frontend failures were not included. architectural-refactor's entry rule says “If not: STOP. Fix or escalate to user.” Request a bounded exception for these exact preexisting frontend failures, with all new P1 regressions required to pass and no additional failures/errors/skips. Do not repair unrelated appearance/navigation behavior. Chunks 5 and 6 remain pending; no application/test implementation and no active process. Session ended at the baseline decision, with prior chunks 1–4 preserved.

## 2026-11-10 — Frontend baseline exception explicitly authorized; chunk 5 starts

The user authorized the four exact preexisting frontend failures as unresolved
testing debt, with no additional failures/errors/skips and every new regression
required to pass. Rechecked all 1,386 protected source/config and 1,696 frontend
input hashes against unchanged baseline; all match. Confirmed the saved four
failure identities and full assertion/stack details match the completed report.
The ignored hegel_.md directory is preserved. Only tracking differs from 24e830e.
No existing failure prevents event-controlled cancellation or Positions outcome
verification. No appearance/navigation repairs are authorized or planned.

Starting chunk 5: add regression tests before application edits for cleanup
already underway, external/sibling-triggered cancellation, repeated cancellation,
rollback failure and preservation of committed work/primary exceptions.

Chunk 5 red evidence: both Python 3.10.22 and 3.11.17 ran 33 checks. All 25 prior checks passed; exactly the eight new methods failed (36 assertion failures across event-controlled subcases), with zero errors/skips. Every assertion failure reported interrupted cleanup. Tests cover all four reported close orderings, worker rollback already underway, each selector's rollback/close with empty/error selections, repeated cancellations, secondary cleanup failures, preserved original exceptions and previously committed work. Saved exact reports/source hashes under chunk5-red-* before application edits.

Implemented the bounded cleanup helper in database/postgresql/analysis_cleanup.py: retain the operation task, shield every await through repeated cancellation, observe its result, and propagate the first cancellation without replacing it with a secondary cleanup failure. Existing selector/worker owners invoke it around their rollback/close operations. SQL, transaction ownership, commit points, retries, timeouts and coordinator policy remain unchanged. Focused green verification pending.

Chunk 5 first green run exposed a test observation issue on Python 3.10: cleanup completed, but wait_for retrieving a cancelled Task discarded its cancellation-message arguments. A standard-library-only probe in both cached images demonstrated original/repeated/original messages inside the coroutine, but empty arguments at the Python 3.10 Task boundary (3.11 retained them). Archived the complete first green evidence in chunk5-green-attempt-1. Kept the message assertion and observed it as it leaves the coroutine; task-cancelled, cleanup-finished, no-interruption, original-error and commit assertions remain. No application correction was needed.

Reran the final test version against exact 24e830e application files mounted read-only over the disposable container source: both runtimes again report precisely eight new failing methods/36 subtest failures, zero errors/skips, and all 25 prior methods passing. Original implementation hashes are in chunk5-original-implementation/sha256.json; final red evidence is chunk5-red-v2-results.json. With the correction, all 33 checks pass on both Python 3.10.22 (2.46s) and 3.11.17 (4.10s). Green report and immutable source snapshot are retained. AST comparison confirms every original test method is unchanged. Removing only the new cleanup wrappers/imports makes ask_db.py and analysis.py structurally identical to 24e830e: SQL, coordinator, progress, commit, retry and timeout behavior are otherwise unchanged.

Prepared chunk5_gate.py for the longer isolated gate: API expected 1,450 checks with the exact 3 failures/10 errors/276 skips; worker 287 with zero failures/errors and seven unchanged skips; six PostgreSQL invariants; 68 focused checks including 55 P1 regressions and real isolated Redis/ARQ. Full failure/error/skip details must match baseline, not just counts. Reuse the passed 33 Python 3.10 checks and frontend baseline only while their source inputs remain unchanged. All fixtures are newly labelled, private, disposable and network-disabled. No production access or application commit yet. Tracking-only checkpoint before launch; chunk 6 remains pending.

Chunk 5 full verification launched after tracking commit 5afdff7; supervisor PID 1672978. Immediate user handoff without polling. Application/test changes remain uncommitted pending evidence review; frontend correction has not begun.

## 2026-11-10 — Chunk 5 complete verification reviewed

User reported the 94.75-second gate finished. Independently rechecked saved results against the unchanged entry baseline: API 1,450 checks (eight new) with exactly the existing three failures, ten errors and 276 skips; worker 287 with zero failures/errors and seven skips. Full normalized failure/error traces, skip identities, dependency versions and Python versions match, not only totals. Six isolated PostgreSQL checks and all 68 focused checks (55 P1 regressions) passed without skips. The prior 33 Python 3.10 checks remain valid for the identical hashed source. All six owned containers were removed. Source hashes still match; no code edits after the gate.

The four authorized frontend failures remain unresolved debt; frontend inputs are unchanged in this backend-only chunk. No production/GCP/real-Stockfish behavior is claimed by these tests. Correction A is ready for its separate local commit. Correction B remains pending; P1 #1 is not accepted.

Correction A committed locally as 49edfc5 (fix: protect analysis session cleanup already in progress). Working tree was clean immediately afterward. Starting chunk 6 with frontend regressions before implementation.

Verified actual jobs API: /jobs/{job_id} returns independent status, result and progress reads; result.success is a serialized boolean and failures carry result.result.{type,message}. ARQ status complete means result availability, not success. /jobs/analysis/history already derives its terminal status from result.success. Relevant ingestion/tablebase workers re-raise failures after recording progress. The Positions freshness guard currently compares Redis timestamps even when an incoming response contains the definitive execution result. Tests will cover authoritative outcomes, cached completion after failed reset, unchanged active phases, explicit cancellation errors and polling with the existing shared watchStatus primitive. No shared polling transport changes or API contract changes are planned.

## 2026-11-10 — Chunk 6 red/green evidence; final gate prepared

Added 26 frontend regression checks in positionJobOutcomes.test.mjs and positionJobPolling.test.mjs. The final version, run against exact 49edfc5 Positions files in read-only disposable overlays, reports 34 checks: 21 new failures reproducing defects, five new preservation checks passing, and all eight prior focused checks passing. No cancellations/skips. Exact red details and original source hashes are retained under chunk6-red-v2-* and chunk6-original-implementation.

Implemented only three existing Positions files. Boolean result.success determines successful/unsuccessful terminal states; ARQ complete without a boolean outcome keeps polling. Terminal progress/cached UI phases cannot finalize unresolved work. The freshness guard accepts confirmed outcomes independently of progress timestamps and compares telemetry only within the same queue state/attempt; it still protects confirmed success from delayed active discovery. Failure/cancellation details come from the verified serialized result contract. Completion sounds require success=true. Active/failed status updates and restored non-successful records clear stale completion/fading flags. Successful completion remains intact. No API, shared polling transport, polling hook, request interval, timeout or unrelated page changes.

A related cached-state regression reproduced that a falsely completed job could retain fading/completedAt flags after restoration. The test proves failed/unresolved jobs become visible and preserve their status payload, while confirmed success retains its valid completion state. Two existing successful-completion fixtures now supply result.success=true, as the real API does; no intended assertions were weakened.

Focused green: all 34 checks pass in Node 22 (26 new, eight existing), zero failures/errors/cancellations/skips. Polling tests exercise the existing watchStatus transport plus actual Positions decision/freshness helpers with deterministic timers, covering continued requests, terminal success/failure/cancellation, missing progress, HTTP failure and explicit missing-job responses. They are synthetic workflow tests; no mounted React/browser, real Stockfish or production/GCP verification is claimed.

Prepared the final gate: all 66 frontend test files must produce exactly 346 checks, 342 passes and the four approved existing failures, with identical failure details (only TAP numbering/duration normalized) and zero new skips/errors. Architecture, source-size and production build run independently. Source files are copied byte-for-byte into disposable tmpfs with the original hegel_.md directory condition preserved; locked dependencies and output stay in /tmp. The complete backend gate just passed after the last backend edit; final preservation verification reuses it only after checking every backend source hash, exception/skip comparison and cached image identity. A short read-only preflight confirmed all of those match. Avoid rerunning unchanged passing backend suites. Final result/commit remains pending; no acceptance declared.

Final frontend verification launched after tracking commit 174ea70; supervisor PID 1715176. Immediate user handoff without polling. Backend correction is committed at 49edfc5; frontend changes remain uncommitted pending final evidence review.

## 2026-11-10 — Final frontend gate reviewed

User reported the 13.49-second gate finished. Independently compared the final frontend failure blocks with the unchanged baseline: all four exact test identities, assertion details and stacks match (only TAP numbering/duration normalized). All 66 files ran: 346 checks, 342 passed, four authorized existing failures, zero cancellations/skips/todo and no module-load errors. All 26 new regressions pass. Architecture, source-size and production Vite build passed. Exact original failure blocks are now also embedded in refactor-manifest.json so this testing-debt record survives removal of temporary runner files.

All 1,699 final source-input hashes still match the tested snapshot. The original ignored hegel_.md directory remains intact. All four owned frontend containers were removed. Backend source and cached runtime image identities match the complete passed chunk 5 gate: API 1,450 with the same 3 failures/10 errors/276 skips; worker 287 with 0 failures/errors/7 skips; 68 focused checks, 55 P1 regressions, 33 Python 3.10 cleanup checks and six PostgreSQL invariants passed. Backend results were verified and reused after the frontend-only edits, not rerun or represented as rerun. No additional failures, errors or skips compared with the verified baselines.

Correction B is ready for its separate local commit. P1 #1 remains pending independent acceptance review.

## 2026-11-10 — Implementation handoff for independent acceptance review

Correction B committed locally as 499a781 (fix: make Positions use confirmed ARQ execution outcomes). Correction A is 49edfc5 (fix: protect analysis session cleanup already in progress). Both are on refactor/p1-analysis-failure-propagation in /home/jon/Desktop/workshop/last_chessism. Application/test bytes are unchanged from the passed verification snapshots. This final tracking checkpoint records completion of implementation, not acceptance of P1 #1.

Root causes and design:
- Cancellation could enter while a session was already awaiting rollback/close, before the coordinator's shielded drain. A small persistence cleanup helper now retains and drains each operation through repeated cancellation, then propagates the original cancellation. Existing selectors and workers retain ownership and primary-error handling. No new service layer, interface or general-purpose framework was introduced.
- Positions gave progress.phase priority and treated ARQ result availability as success; its freshness filter could also reject an authoritative result using unrelated Redis timestamps. Presentation helpers now use the actual result.success boolean, keep unresolved jobs active, preserve explicit unsuccessful/cancelled results, and prevent stale completion/fading state from finalizing a retry. Progress timing remains a presentation concern; the backend remains the execution authority. Shared polling code was not refactored.

Production files modified:
- chessism_api/database/postgresql/analysis_cleanup.py (new bounded cleanup helper)
- chessism_api/database/postgresql/ask_db.py (selector cleanup calls)
- chessism_api/operations/analysis.py (worker cleanup calls)
- chessism_web/src/pages/positions/positionPageSupport.js (outcomes, details and restored state)
- chessism_web/src/pages/positions/positionStatusFreshness.js (outcome-aware freshness)
- chessism_web/src/pages/positions/usePositionsPage.js (failure display and completion lifecycle)

Test files modified/added:
- tests/test_analysis_failure_jobs.py
- tests/test_analysis_failure_selection.py
- chessism_web/tests/positionJobOutcomes.test.mjs (new)
- chessism_web/tests/positionJobPolling.test.mjs (new)
- chessism_web/tests/positionsProgress.test.mjs (realistic success fixture)
- chessism_web/tests/positionStatusFreshness.test.mjs (realistic success fixture)
The remaining changes are refactor-plan.md, refactor-manifest.json and this log.

Preserved contracts/invariants: database selection errors propagate; (None, None) remains successful exhaustion; acquisition remains outside processing retries; committed results and transaction ownership remain intact; SQL selection/locking/recheck rules are unchanged; ARQ records unsuccessful analysis; attempt identities and terminal Redis guards remain unchanged and verified. The jobs API schema, processing/engine retry and timeout policy, shared polling transport and page polling intervals are unchanged.

Final comparison: API 1,442 → 1,450 tests with the same 3 failures/10 errors/276 skips; worker 287 → 287 with 0 failures/errors/7 skips; frontend 320 → 346 with the same four failures and zero skips. All new regressions pass. Full failure/error/skip identity and detail comparisons are recorded, and the four frontend baseline failure blocks are preserved in the tracked manifest as unresolved testing debt. Nothing was weakened, deleted or skipped to obtain the result; the two fixture updates express the verified successful-result contract.

Verification limits: frontend workflow tests use real status-polling/decision modules with fake timers, not a mounted React/browser end-to-end session. Real Stockfish and production/GCP execution were not exercised. Failed Redis resets can still leave old progress counters visible; they no longer determine completion or stop polling. Cooperative repeated cancellation was tested; hard process termination cannot be covered by an in-process cleanup guarantee.

No production data/schema/deployment changes, push, merge or other-repository work. P1 #2 and P1 #3 were not started. All disposable test containers were removed, and the original ignored hegel_.md directory is unchanged. No verification process remains active. Temporary monitor and evidence remain in /tmp/chessism-p1-final-corrections for review. Stop here; the next step is the user's independent acceptance review.

## 2026-11-10 — Stage A Batch 1 authorized

Repository/branch/HEAD verified, clean at 0fde829. All 1,699 saved input hashes match. P1 #1 acceptance reconciled from the user’s explicit acceptance statement; old entries remain historical. Applying clean-architecture, kent-beck-style, and architectural-refactor. Only the new canonical foundation, contracts, initializer, fixtures/tests and tracking may change. Existing full-suite evidence and exact approved debt are reused; focused foundation and preservation checks will run in isolated resources. No other stage, production action, push, merge, or backup change is authorized.

## 2026-11-10 — A1 foundation prepared for isolated verification

Added independent core/support SQL (10 core + 78 preserved account/ingestion/appearance/cloud tables), one semantic participation view, atomic initializer/version/catalog validation, explicit private-target CLI, contracts, synthetic fixtures, five offline checks and 26 PostgreSQL checks. Support declarations were rendered once from checkpoint metadata in a short network-disabled disposable container, which was removed; initialization has no legacy-model dependency. No runtime caller/profile or existing test changed. All 1,699 protected original hashes still match.

Five new offline tests pass with zero failures/errors/skips; syntax and diff checks pass. Prepared the detached gate in /tmp/chessism-canonical-a1-20261110-01: 31 foundation checks (5 offline + 26 real PostgreSQL), then 68 existing focused P1 checks with real private Redis/ARQ. Source is read-only, network disabled, data lives in disposable tmpfs, no application volumes/credentials. Commands/results and owned cleanup are recorded. Full suites reused under the approved input-hash rule.

Concrete design dependencies for review: participant projection replaces writable game_player rows; zero-move game metadata moves into the common game identity; redundant calendar/average fields and occurrence IDs are omitted. A2 must convert those writers and side-specific summary keys. Derived analytics/research/export/graph tables remain for A2/A3 alongside their caller conversions; this foundation is not a runnable application replacement. Existing cloud typed shapes/receipt/cancellation contracts retained.

Verification and local commit are pending. No independent acceptance is claimed. The user's commit-after-passing instruction takes precedence over the skill's unconditional handoff commit; these additive changes and tracking remain uncommitted until evidence review. Stop after A1 review; no later batch is authorized.

A1 gate launched; supervisor PID 2175427, startup confirmed. Monitor: `python3 /tmp/chessism-canonical-a1-20261110-01/monitor.py`. Returning control without waiting or polling. Next: after the user reports completion, inspect structured evidence/cleanup, correct any demonstrated batch defects, then create the authorized local commit only if verification passes.

## 2026-11-10 — A1 evidence reviewed after user completion report

Gate passed: 31 foundation tests (5 offline safety + 26 PostgreSQL) and 68 existing focused P1 tests; all 99 passed with zero failures/errors/skips. Supervisor 16.47s, foundation 7.16s, P1 4.53s. Reviewed actual logs and structured reports, not only monitor status. All 1,707 frozen inputs still matched, including all 1,699 protected baseline files. Verified four owned containers removed via a separate Docker query filtered by run label; no persistent test database remains. Existing ignored hegel_.md directory is intact.

Preserved full-suite evidence is reused, not rerun or called globally green. Exact API 3 failures/10 errors/276 skips, worker 7 skips and frontend 4 failures remain unresolved debt. No source/test assertions weakened, removed or skipped. Saved results/checksums, image identities, SQL digest and new executable-source hashes recorded in manifest. Only documentation/tracking updated after passing tests. No production database, backup, runtime profile, API contract or deployed service changed.

Clean Architecture: schema construction and validation have explicit connection/transaction ownership; no runtime or legacy-model dependency. Contracts preserve selector handoff, locking and evaluation/receipt atomicity. Kent Beck: one game identity, derived participants, native composite keys and integer evaluation storage remove duplicate representations; unchanged typed cloud shapes retained for actual recovery requirements. No generic repository framework added. One verification cycle passed without correction.

Limitations: runtime consumers are not switched; auxiliary projections/research/export/graph structures remain for A2/A3; small synthetic fixtures do not prove historical-scale performance. Authentication fields and hash verification tested, not a browser login workflow; cloud codec round-trips are not live GCP verification. Independent Batch 1 acceptance is pending. Next action is the authorized local commit followed by review handoff; do not start A2.

The final staged whitespace check (including newly added files) found one extra blank EOF line in support.sql. Removed that byte only; exact SQL equality after trimming final newlines verified. No SQL statement changed. Final DDL/source digests recorded separately from immutable test digests; reran the five offline safety checks. This does not justify repeating the PostgreSQL/P1 gate.

A1 implementation committed locally as 22a406c60c84b3cc57e46e10c742094b5b4ff4d1 (`feat: establish canonical PostgreSQL foundation`). This handoff records the commit and completion; no further application changes. All 99 gate checks passed, final five offline checks and staged whitespace check passed. Stage A1 is ready for independent review, not formally accepted. A2–A4 remain unauthorized pending that review. No push, merge or deployment.

## Stage A completion — authorization and entry checks

A1 acceptance confirmed from the independent review and explicit user authorization.
Repository, branch, HEAD 35be4fc and ancestry verified; working tree clean. All 1,699
protected baseline inputs match. Applying architectural-refactor, clean-architecture
and kent-beck-style. A2–A4 are authorized as one stage with focused gates/local
commits, then complete backend/worker baseline comparison and independent review.
User direction supersedes repeated approval/full-suite-per-change skill steps.

Recorded concrete conversion chunks in the plan. Starting A2.1: canonical bulk
imports/month accounting and the evaluation CHECK correction. Runtime wiring waits
for the complete write unit and required projection definitions in A2.2/A2.3; no new
storage profile. Deferred FK enforcement validation will be corrected before the
A4 startup gate. No production access, backup modification or other-repository work.

## A2.1 prepared for isolated verification

Implemented `game_imports.py`: bounded COPY staging, explicit caller transaction,
existing ingestion lock, complete move/parent validation, exact duplicate handling,
metadata/child conflict rejection, one game identity and standard/nonempty UTC month
counts. No hidden commit or new storage profile. Runtime wiring is pending A2.2/A2.3.
Updated canonical schema to version 2 to reject unexplained unscored timestamps;
version 1 is rejected rather than silently reinterpreted. Corrected the synthetic
month ledger from five total classifications to two eligible games.

Added 16 real PostgreSQL import regressions and two schema regressions; factored
only the repeated isolated-database test setup/cleanup. Five offline tests and syntax
checks pass. All 1,699 baseline inputs remain unchanged. Prepared 117-check gate
(5 offline + 28 schema + 16 imports + 68 P1) in
/tmp/chessism-canonical-a2-imports-20261110-01. Same pinned image IDs as accepted A1;
no network/ports, read-only source, masked .env, tmpfs PG data, bounded resources,
label-checked cleanup. No implementation acceptance or passing integration claim yet.

A2.1 gate launched; supervisor PID 2254139. Startup confirmed.
Monitor: `python3 /tmp/chessism-canonical-a2-imports-20261110-01/monitor.py`. Returning control immediately.
Next: after user completion, review results/hashes/cleanup, correct demonstrated
defects if necessary, then commit verified A2.1 work locally and continue A2.2.

## A2.1 evidence reviewed

117 checks passed (49 foundation/import + 68 P1), zero failures/errors/skips.
Supervisor time 26.60s; PostgreSQL/offline 14.22s; P1 5.64s. Reviewed structured
results and logs after user handoff. All 1,710 frozen inputs match, including 1,699
protected baseline files. Separate run-label Docker inspection confirms no owned
containers remain. No integration correction was needed; source remains exactly
as tested. Recording result digests and preparing the authorized local commit.

Clean Architecture: application-owned transaction required explicitly, with no
hidden commit/connection lifecycle in persistence helpers. Kent Beck: concrete
bulk functions replace profile-dependent representations; exact retries and active
month counts are directly tested. This verified infrastructure will be connected
in A2.2, not claimed as complete Stage A or independent acceptance.

A2.1 committed locally as 6039b34; nothing pushed. Starting A2.2. The game import
unit and FEN extraction unit will have separate focused gates inside this chunk.
The first gate wires game import/month accounting/projection invalidation into the
application operation, preserves zero-move metadata, and introduces required
canonical summary definitions. Remaining FEN work follows its verification.

## A2.2 game-import transaction prepared for verification

Game importer now owns one transaction for canonical rows, all fetched month
ledgers, game/mode totals and side-key salience invalidation. Pure formatting no
longer commits player shells or skips conflict validation for existing identities.
No post-commit summary refresh. Public result strings remain strings with the
established success/already-present wording; actual inserted identities drive counts.
Repeated cancellation completes rollback/close using the unchanged P1 helper.

Added six canonical projection tables in schema version 3; pending work uses
(game_link,is_white), ownership remains derived. Mode statistics preserve side
perspectives; global/month totals preserve standard/nonempty game counts. Month
reader queries use numeric owner keys. Historical game_repository/relational paths
are no longer called by the game import entry point; removal remains A4 work.

Ten new real PostgreSQL application checks and six cleanup checks prepared. Existing
12 formatting and four relational tests are included with documented replacement
of the archive/tombstone assertion, not dropped coverage. Five offline checks and
syntax pass. Only six protected baseline inputs changed, all within the bounded
conversion; the other 1,693 are unchanged. The gate freezes 1,715 inputs and runs
149 checks (59 schema/import/application + 22 workflow + 68 P1). FEN writes/coverage
remain the next A2.2 gate. No passing integration claim before evidence review.
Evidence: /tmp/chessism-canonical-a2-gameflow-20261110-01. No production access,
external network, database deletion, push, merge, deployment or Stage B work.

A2.2 game-import gate launched; supervisor PID 2297601. Startup confirmed.
Monitor: `python3 /tmp/chessism-canonical-a2-gameflow-20261110-01/monitor.py`. Returning control immediately.
After user completion: inspect results, source hashes and cleanup; commit this
verified application transaction if passing, then continue A2.2 FEN persistence.

## A2.2 game-import evidence reviewed

149 checks passed (59 foundation/import/application, 22 workflow, 68 P1), zero
failures/errors/skips. Supervisor 24.38s. All 1,715 frozen inputs still match.
All five owned containers removed; independently confirmed by Docker run label.
Reviewed raw logs and structured results. No source correction was needed.
Recording and committing the game application transaction before continuing FEN
persistence/coverage. Full A2.2 and Stage A remain in progress, not accepted.

A2.2 game-import work committed locally as 4eee021. Working tree was clean.
Starting the planned canonical FEN subgate: bounded persistence/claims, coverage,
required scored-position projection, and application orchestration. The existing
coverage algorithm is retained with direct canonical tables; its old profile-based
module remains temporarily for unconverted evaluation callers until A2.3/A4.
No new approval is needed within the authorized Stage A conversion.

## A2.2 canonical FEN workflow prepared for verification

Converted bounded FEN selection/replay/persistence and finalization to canonical
SQL. The legacy orchestration branch is removed; old registered worker exports
remain for A4 retirement. Profile-based coverage remains temporarily for callers
awaiting A2.3 conversion. Schema version 4 adds the actual scored-position singleton;
versions 1–3 fail validation. Game imports reuse canonical pipeline-total SQL.

Batch ownership includes claims, COPY, numeric references and exact occurrence
increments. Coverage, completion flags and pipeline totals share a final application
transaction. Failed finalization preserves committed positions and permits exact
retry. Known child writers are joined through repeated cancellation before claim
release. Accepted P1 cleanup/progress mechanisms are unchanged.

Added 18 mandatory PostgreSQL cases and eight coordinator regressions. Existing
parser/aggregation, automatic scheduling, progress, transaction and P1 checks are
included. Five offline schema checks pass; syntax and whitespace checks pass.
Prepared 198-check gate (77 foundation/PostgreSQL, 53 workflow, 68 P1), with 1,718
frozen inputs. Ten original baseline inputs are intentionally converted; the other
1,689 remain unchanged. Prior baseline debt is unchanged and not claimed resolved.
No full-suite rerun, production access or deployment. Evidence directory:
/tmp/chessism-canonical-a2-fens-20261110-01. No passing integration claim yet.

A2.2 FEN gate launched; supervisor PID 2332736. Startup confirmed.
Monitor: `python3 /tmp/chessism-canonical-a2-fens-20261110-01/monitor.py`.
Returning control without waiting or polling. After the user's completion report,
review structured results, source hashes and owned cleanup; correct any demonstrated
conversion defects before committing. Stage A remains in progress, not accepted.

## A2.2 FEN evidence reviewed

All 198 checks passed: 77 foundation/PostgreSQL, 53 workflow, 68 accepted P1 checks;
zero failures/errors/skips. Supervisor 27.81s. Read raw test logs and structured
reports; all 1,718 frozen inputs still match. All five containers were removed,
independently confirmed using the unique Docker run label. No implementation
correction was required. Committing the verified FEN conversion locally.

A2.2 ingestion units are complete; remaining evaluation writers belong to A2.3,
and derived feature readers/writers and obsolete adapters remain for A3/A4.
Stage A is still incomplete and has not received independent acceptance. No push,
merge, deployment, production access or changes to the recovery checkpoint.

A2.2 committed locally as d51cd42. Starting A2.3 selection/reservation conversion.
The canonical selectors will replace ask_db definitions; direct callers and tests
move together. Accepted P1 cleanup semantics and existing outcome/progress code
remain unchanged. Cloud queue construction uses the same canonical game ordering.
Evaluation writes/receipt and projection recovery are the next focused subgate.

## A2.3 selection and queue gate prepared

Extracted global/player/frozen-game selectors and scope counters/completion from
ask_db into analysis_selection. Three acquisition implementations share one lease
lifecycle; the accepted cleanup body is unchanged except its function name. Direct
analysis/cloud/benchmark consumers use the new module. No compatibility re-export.
Player queries use numeric owners; frozen selection and durable queue share native
is_white ordering SQL. Claim rechecks explicitly address the canonical public tables.

Queue build checkpoints retain their two transactions. Candidate consumption is
still handed off with FEN locks for atomic claim publication; rollback restores it.
Acquisition now uses the accepted cleanup helper, and construction uses the existing
explicit transaction helper. No cloud side effects or evaluation publication changed.

Eighteen mandatory PostgreSQL regressions exercise actual selectors/queue state,
concurrency, fresh claim snapshots, rollback/restart and cancellation. Two additional
queue cleanup unit regressions cover rollback failure and repeated cancellation.
All P1 selection/job assertions are byte-identical after reversing the module rename.
The query-shape and queue-profile assertion mapping is recorded in the manifest.

Five offline safety checks, syntax and whitespace checks pass. Prepared 118 checks:
23 PostgreSQL/offline, 27 focused workflow, 68 P1. Freeze covers 1,720 inputs; 1,673
original files remain unchanged, with 26 explicitly converted original inputs across
Stage A. Reuse the completed 198-check ingestion evidence for unchanged persistence
inputs. The full baseline comparison remains the A4 gate; no new skips or weakened
assertions. Legacy opt-in fixture conversion/mapping remains required before A4.
Evidence: /tmp/chessism-canonical-a2-selection-20261110-01. Integration results pending.

A2.3 selection gate launched; supervisor PID 2372150. Startup confirmed.
Monitor: `python3 /tmp/chessism-canonical-a2-selection-20261110-01/monitor.py`.
Returning control without waiting or polling. After the user reports completion,
review saved results, source integrity and owned cleanup before committing. Then
continue only the authorized A2.3 evaluation/publication and recovery work.

## A2.3 first gate stopped — concurrency observer correction

The 23-check first suite ran 22 passes and one error; no assertion failures/skips.
The workflow and P1 suites did not run after that gate failed. Exact error:
`CanonicalSelectionTests.test_recheck_sees_reservation_committed_while_initial_lock_waited`
timed out after two seconds waiting for pg_stat_activity to report a lock.
Supervisor 8.24s. All 1,720 frozen inputs matched; all three owned containers
were removed, independently confirmed by run label. The failed evidence remains
unchanged at /tmp/chessism-canonical-a2-selection-20261110-01.

The test's lock observer used the same open transaction that held the FEN lock;
its activity snapshot could remain stale. Other lock tests observed outside that
transaction and passed. Corrected only the new test fixture: use a separate
connection in autocommit, surface early waiter errors, require the specific blocker,
and verify the initial selection actually returned the FEN before the fresh claim
recheck excludes it. The two-second timeout is unchanged; no checks were dropped,
skipped or weakened. Application code remains byte-identical to the failed run.

Prepared a complete 118-check retry in
/tmp/chessism-canonical-a2-selection-20261110-02 with fresh resources and frozen
hashes. This correction still requires verification; no passing claim or commit.

A2.3 selection retry launched; supervisor PID 2397865. Startup confirmed.
Monitor: `python3 /tmp/chessism-canonical-a2-selection-20261110-02/monitor.py`.
Returning control without waiting or polling. Review the retry evidence only after
the user reports completion. No additional implementation or commit before that gate.

## A2.3 retry reviewed — stale ARQ fixture target

118 checks ran: 116 passed, two failed, zero errors/skips. All 23 PostgreSQL/offline
and all 27 workflow checks passed; P1 passed 66/68. The concurrency observer
correction now passes, including the intended blocker and fresh-claim assertions.
The two failures are AnalysisFailureArqTests.test_database_failure_is_stored_as_unsuccessful_with_failed_progress
and AnalysisFailureArqTests.test_genuinely_empty_selection_remains_successful.
Both reported their fake session rollback was never called. The actual ARQ logs
show UnboundExecutionError: that fixture still patched ask_db.AsyncDBSession after
the selector moved to analysis_selection. This was a missed test-adapter reference,
not evidence that the new selector suppresses a real database failure.

All 1,720 frozen inputs matched before correction, and all five containers were
removed; independently confirmed by run label. Failed evidence is retained in
/tmp/chessism-canonical-a2-selection-20261110-02 (15.45s supervisor).

Corrected only the ARQ fixture import/patch target and the equivalent stale target
in the standalone cloud queue checker. ARQ test contents match HEAD byte-for-byte
after reversing the module rename; no assertions, timeouts or application code
changed. A search of related selector fixtures found no other stale targets.

These are the already-planned test-target updates inside the approved selection
conversion. Applying the user's consolidated Stage A instruction to correct
demonstrated defects before proceeding; no scope/public-contract change or new
approval boundary is required for these mechanical corrections. The failed gate
still blocks any implementation commit or advance to the next subgate.

Prepared the full 118-check retry in /tmp/chessism-canonical-a2-selection-20261110-03.
Frozen inputs remain 1,720; 1,672 original files remain unchanged, and 27 changed
original inputs are explicitly recorded. Runtime sources are identical to attempt 2.

A2.3 third selection gate launched; supervisor PID 2403804. Startup confirmed.
Monitor: `python3 /tmp/chessism-canonical-a2-selection-20261110-03/monitor.py`.
Returning control without waiting or polling. Review completed evidence only after
the user reports its status. No commit or further subgate work before verification.

## A2.3 selection gate passed and reviewed

All 118 checks pass: 23 PostgreSQL/offline, 27 workflow and 68 accepted P1 checks;
zero failures/errors/skips. Supervisor 14.47s. Reviewed raw logs and structured
results. All 1,720 frozen inputs match. All five disposable containers were
removed, independently confirmed using the run label. Both earlier failed runs
and their corrections remain recorded. No source changes after the passing gate.

Canonical selection and queue work is ready for its local commit. A2.3 evaluation
publication, receipts and durable projection recovery remain; Stage A is still
in progress, with no acceptance, push, merge, deployment or production changes.

## A2.3 evaluation publication gate started

Selection/reservation is committed locally as `a0a2af9`. Repository/branch and
clean working tree were rechecked after the editor closed; no pending process.
The saved 118-check evidence remains the verified entry gate.

Inspection found live publication still delegates to DBInterface/profile choices.
The next bounded gate replaces that writer with canonical PostgreSQL functions,
retaining application-owned transactions and atomic cloud receipts. Backup helper
semantics remain unchanged; tablebase and durable summary recovery are the next
explicit gate. This subdivides the approved A2.3 work without changing its scope.
No runtime acceptance claim until the remaining consumers/startup are converted.

Canonical Stockfish publication is implemented; verification is pending. Removed
the unused DBInterface writer and instance. Local commit/cleanup/progress code is
unchanged apart from the persistence call. Cloud result/claim/count/receipt units
now use the accepted guarded transaction helper. Backup helper function body and
all backup/restore modules are unchanged. Tablebase, outbox and repair setup
conversion remain explicit subsequent work, not claimed complete.

Prepared 136 checks: 25 offline/PostgreSQL (20 new), 43 related unit contracts,
and all 68 P1 regressions. Five offline checks pass in 0.008s; syntax and diff
whitespace checks pass. Frozen inputs: 1,722; 1,659 original baseline files are
unchanged and 40 modified original inputs are listed explicitly. No new skips.
Scheduling/formatting tests remove only unused inner DBInterface mocks; existing
assertions remain. The invalid-input test now also asserts no connection borrow.
Evidence directory: /tmp/chessism-canonical-a2-evaluations-20261110-01.

A2.3 evaluation/receipt gate launched; supervisor PID 2448661. Startup confirmed.
Monitor: `python3 /tmp/chessism-canonical-a2-evaluations-20261110-01/monitor.py`.
Returning control immediately without polling. Review completed evidence and
owned-resource cleanup after the user reports completion; no commit before review.

## A2.3 publication gate stopped — synthetic MultiPV fixture corrected

First suite: 25 checks, 15 passes, 10 setup errors, zero failures/skips. All ten
canonical writer tests and five offline checks passed. Every cloud receipt case
failed before exercising import_batch: the synthetic fixture used terminal
`{score:0,pv:[]}` output for nonterminal positions; the unchanged worker validator
correctly raised `ValueError: Incomplete MultiPV analysis`. Workflow/P1 suites
were not run after this stop. Exact identities/traces remain in foundation-results
and foundation.log at /tmp/chessism-canonical-a2-evaluations-20261110-01.

Supervisor 7.07s. All 1,722 frozen inputs matched; all three owned containers were
removed, independently confirmed by the exact run label. No runtime correction
is indicated by this failure. Failed evidence is preserved.

Changed only the new fixture: deterministic legal first moves, complete MultiPV
ranks, nodes and WDL in shared setup and the task fixture. No validator, runtime,
assertion or timeout was weakened. A pure checkpoint preflight is added ahead of
the PostgreSQL tests in the pinned container. An attempted host preflight lacked
the chess dependency and stopped before validation; no packages were installed.

Full 136-check retry prepared at /tmp/chessism-canonical-a2-evaluations-20261110-02.
All application bytes match attempt 1, with the new test fixture the only changed
frozen input. No implementation commit or advance before the gate passes.

A2.3 publication retry launched; supervisor PID 2456371. Startup confirmed.
Monitor: `python3 /tmp/chessism-canonical-a2-evaluations-20261110-02/monitor.py`.
Returning control without polling. Review saved results and owned cleanup after
the user reports completion; no commit or next subgate before verification.

## A2.3 evaluation publication gate passed and reviewed

All 136 checks passed: 25 offline/PostgreSQL (20 new), 43 related unit contracts,
and all 68 P1 regressions; zero failures/errors/skips. The fixture preflight also
validated all four synthetic records. Supervisor 17.58s. Raw logs and structured
results were reviewed; injected rollback-error logging is expected test evidence.
All 1,722 frozen inputs match. All five disposable containers were removed,
independently confirmed using the run label. The failed fixture run is retained.

Publication and atomic receipts are ready for their local commit. Tablebase
persistence, durable recovery and later Stage A consumers remain outstanding.
No acceptance, push, merge, deployment or production-data operation.

## A2.3 tablebase persistence gate started

Verified publication/receipts committed locally as `853c720`; working tree was
clean. Inspection found profile-selected tablebase writes, mixed query/orchestration
responsibilities and unguarded lease cleanup, including the reporting boundary
after acquisition. Convert those persistence responsibilities in a bounded gate
using accepted P1 cleanup, preserving probe algorithms and application contracts.
Durable projection recovery remains a separate mandatory A2.3 gate before A3.

Canonical tablebase persistence is implemented; verification remains pending.
The feature adapter owns candidate SQL, read-only discovery/spooling, lease
acquisition and bounded COPY publication. The application owns the score/count
commit and guarded cleanup, now covering reporting failures immediately after
lease acquisition. Retired tablebase_batches only after its callers moved.
No probe-algorithm/process-budget, backup, schema-version or public-result change.

Prepared 131 checks: 21 offline/PostgreSQL (16 new), 42 related contracts (three
new cleanup regressions), and 68 accepted P1 checks. Syntax and diff checks pass.
The runner explicitly checks the retired module stays absent; its original hash
is retained separately. Frozen existing inputs: 1,723; original unchanged: 1,655;
changed/retired originals: 44, including one removed module. Failed attempts and
prior evidence remain intact. Resource limits and cleanup are unchanged.
Evidence: /tmp/chessism-canonical-a2-tablebase-20261110-01.

A2.3 tablebase verification launched; supervisor PID 2482924. Startup confirmed.
Monitor: `python3 /tmp/chessism-canonical-a2-tablebase-20261110-01/monitor.py`.
Returning control without polling. Review results/source integrity/owned cleanup
after the user reports completion; no commit before the gate passes.

## A2.3 tablebase persistence gate passed and reviewed

All 131 checks passed: 21 offline/PostgreSQL (16 new), 42 related contracts
(three new cleanup regressions), and all 68 accepted P1 checks; no failures,
errors or skips. Supervisor 15.65s. Reviewed structured results and raw logs.
All 1,723 frozen inputs match, and the retired tablebase_batches module remains
absent. All five owned containers were removed, independently confirmed by the
exact run label. Probe algorithms/process budgets remain unchanged.

Ready for the local tablebase persistence commit. Durable projection recovery
remains the next mandatory A2.3 gate; Stage A is not complete or accepted.

## A2.3 durable summary recovery gate started

Tablebase persistence is committed as `809e112`; entry working tree was clean.
The remaining queue still depends on runtime layout installation and writable
game_player rows. Canonical game_player is derived, so ownership triggers must
observe game instead. New canonical schema version 5 will establish the queue
and triggers atomically. Exact-revision acknowledgment/backoff and cloud claim
exclusion remain. Canonical CHECK constraints prohibit historical scored unknown
provenance, so the historical source-only relabel branch cannot occur; unscored
unavailable metadata does not change evaluation semantics. The queue therefore
needs no refresh_engine flag or direct CUDA dirty-table dependency. Recovery's
existing report fields remain, with source_only=0. Default summary readers and
legacy installer retirement remain explicitly A3/A4 work; not declared verified.

Canonical recovery schema/adapter/orchestration implemented; verification pending.
Version 5 installs the revisioned queue and statement triggers in the initializer.
Recovered work uses exact captured revisions, guarded application transactions and
strict callback completion before acknowledgment. Cloud exclusion and metadata
fast paths are retained. Game owners are observed on game; deletion work has no
game FK. Canonical provenance semantics remove the historical source-only branch
without changing report fields. Legacy installer/upgrade callers remain for A3/A4.

Prepared 237 checks: 151 offline/canonical PostgreSQL checks (20 new recovery
cases and all affected writer/schema suites), 18 related transaction/evaluation/
queue contracts, and 68 accepted P1 checks. Five offline checks pass in 0.011s;
Python syntax and diff checks pass. The synthetic cost case records an actual
trigger plan at 2,005 FENs/4,006 associations; it is not historical-scale evidence.
Full API/worker comparison remains the A4 gate. Default player/analytics callback
and GPU integration are explicitly unverified pending A3 conversion.
Evidence: /tmp/chessism-canonical-a2-recovery-20261110-01.

A2.3 durable recovery verification launched; supervisor PID 2513938. Startup
confirmed. Monitor: `python3 /tmp/chessism-canonical-a2-recovery-20261110-01/monitor.py`.
Returning control without polling. Review saved results, source integrity and
owned-resource cleanup after the user reports completion; no commit before that.

## A2.3 durable recovery gate passed and reviewed

All 237 checks passed: 151 offline/canonical PostgreSQL checks (20 new recovery
cases), 18 related contracts and all 68 accepted P1 regressions; no failures,
errors or skips. Supervisor 46.88s. Reviewed raw logs and structured results.
All 1,726 frozen inputs match; the retired module remains absent. All five owned
containers were removed, confirmed independently using the exact runner label.
The 2,005-FEN/4,006-association metadata plan measured 31.949ms execution and
0.989ms in the statement trigger. This is synthetic, not historical-scale evidence.

A2 persistence gates are complete and ready for the local recovery commit. A3
must still convert the default player/analytics callback before claiming complete
end-to-end recovery. Legacy installer retirement and startup validation remain A4.
Stage A is not yet complete or accepted. No push, merge, deployment or data access.

## A3.1 canonical summary callback gate started

A2.3 recovery is committed as `9432d16`; entry tree was clean. Inspection confirms
that the default recovery callback and CPU accuracy SQL still require old read
views and game_player surrogate identities. Their conversion is the first A3.1
gate, before page readers. Preserve numerical formulas and separate coverage/player
commits, manual CUDA deferral and all accepted P1 mechanisms. Define the needed
side-key projection/control schema first. Concrete steps and verification are in
the plan. Other feature consumers and retired opt-in fixtures remain later gates.

Canonical coverage/player summary conversion implemented; verification pending.
Version 6 defines side-key accuracy and manual control. Operations own the existing
two commits; SQL adapters require the caller's transaction. Default recovery uses
its supplied factory; errors always propagate and the redundant strict flag is
removed. Manual control is share-locked against concurrent activation. Shared
formula function ASTs and accepted cleanup mechanisms remain unchanged. Backup
refresh imports moved only; no backup body or public ingestion result change.

Prepared 285 checks: 168 offline/canonical PostgreSQL (17 new summary cases),
49 related contracts and 68 accepted P1 regressions. Five offline checks passed;
changed Python compiles and diff checks pass. Existing opt-in fixture conversion
and final full-suite comparison remain A4; no tests are newly skipped or weakened.
Evidence: /tmp/chessism-canonical-a3-summaries-20261110-01.

A3.1 summary verification launched; supervisor PID 2548302. Startup
confirmed. Monitor: `python3 /tmp/chessism-canonical-a3-summaries-20261110-01/monitor.py`.
Returning control without polling. Review saved evidence, source integrity and
owned cleanup after the user reports completion; no commit before that gate.

## A3.1 canonical summary callback gate passed and reviewed

All 285 checks passed: 168 offline/canonical PostgreSQL (17 new cases), 49 related
contracts and all 68 P1 regressions. No failures/errors/skips. Supervisor 54.80s.
The actual default recovery callback succeeds; query failure/backoff, cancellation,
manual deferral/activation and side ownership are exercised. The unchanged scalar
accuracy oracle agrees across 13 games/842 positions, maximum error 1.4211e-14.
The scoped SELECT measured 42.795ms on that fixture, not historical-scale evidence.
All 1,730 frozen inputs match. All five containers were removed, independently
confirmed by the exact run label. Raw and structured evidence reviewed.

Ready for local commit. Remaining game/player readers, CUDA publication and
other feature consumers remain A3; final retirement/full baseline comparison
remain A4. Stage A is not complete or accepted.

## A3.1 analysis pages and previews gate started

Summary callback gate committed as `eac036c`; entry working tree was clean.
Inspection found game coverage pages, player scope and ordered previews still
using historical ORM/views and opening their own unguarded sessions in ask_db.
Move these cohesive reads into a canonical SQL adapter and explicit application
transactions. Preserve normalized ordering, fair sampling and prepared-plan
contracts. Scope details and required checks were added to the authorized A3.1
plan before implementation. No schema change or GPU/engine work in this gate.

Canonical analysis pages/previews implemented; verification pending. Removed the
legacy/ORM page and scope branches from ask_db. A concrete SQL adapter owns shared
eligibility and visible-page aggregation; application operations own read-only or
prepared write transactions. Multi-query reads use repeatable-read snapshots and
UTC; prepared metadata/expiry cleanup/chunks are one atomic unit. Sampler ASTs,
prepared builder, schema version 6 and accepted cleanup mechanisms are unchanged.

Prepared 135 checks: 41 offline/canonical PostgreSQL (18 new cases), 26 related
transaction/route/sampling contracts and 68 P1 regressions. Five offline checks
passed; changed Python compiles and diff checks pass. Frozen inputs: 1,733.
Reuse the prior 285-check gate for untouched schema/summary writers. Full suite
comparison and older opt-in fixture mapping remain A4; no new skips or weakened
assertions. Evidence: /tmp/chessism-canonical-a3-views-20261110-01.

A3.1 analysis views verification launched; supervisor PID 2576811.
Startup confirmed. Monitor: `python3 /tmp/chessism-canonical-a3-views-20261110-01/monitor.py`.
Returning control without polling. Review results, source integrity and owned
cleanup after user completion; no commit or next gate before evidence review.

## A3.1 analysis pages and previews gate passed and reviewed

All 135 checks passed: 41 offline/canonical PostgreSQL (18 new cases), 26 related
contracts and 68 accepted P1 regressions. No failures/errors/skips. Supervisor
21.44s. Reviewed raw and structured evidence. All 1,733 frozen inputs match, and
the retired module remains absent. All five containers were removed, independently
confirmed with the exact run label. The 1,002-game/5,006-association page plan ran
its aggregate twice for two visible rows, 0.458ms execution; synthetic scale only.

Ready for local commit. Remaining player/global readers and feature consumers
remain A3; full-suite comparison and retirement remain A4. No Stage A acceptance,
push, merge, deployment or existing-database operation.

## A3.1 player navigation and basic game statistics gate started

Analysis views committed as `3d2136f`; entry tree clean. The remaining player
coverage/basic-game reads mix physical legacy fields, profile query rewriting and
session ownership. Convert this cohesive feature to canonical side relationships,
explicit standard/nonempty classification, guarded read snapshots and stable ties.
Preserve player-perspective self-play counts and all response/null/type contracts.
The concrete scope and tests are recorded in the plan before implementation;
hours/snapshot and other analytics are explicitly subsequent gates.

Canonical player navigation/basic views implemented; verification pending.
Twelve related operations moved from ask_db to a guarded feature read boundary.
The SQL adapter has one fixed canonical side projection, explicit eligibility and
no runtime profile/field rewrite. Self-play perspectives, public response/null/
numeric contracts and navigation policies are retained. Tie ordering is explicit;
the independent PostgreSQL oracle exercises actual dates, identities and sides.
Previous coverage SQL-shape assertions map to real-data tests and schema nullability;
all payload assertions remain, with added resource closure checks.

Prepared 123 checks: 40 offline/canonical PostgreSQL (17 new cases plus existing
analysis views), 15 transaction/coverage/read-comparison contracts and 68 P1 checks.
Five offline checks passed; changed Python compiles and diff checks pass. Frozen
inputs: 1,736. Reuse untouched schema/writer/recovery and selector evidence from
the 285/135-check gates. Full baseline comparison and old fixture mapping remain A4.
Evidence: /tmp/chessism-canonical-a3-player-views-20261110-01.

A3.1 player views verification launched; supervisor PID 2608471.
Startup confirmed. Monitor: `python3 /tmp/chessism-canonical-a3-player-views-20261110-01/monitor.py`.
Returning control without polling. Review saved results, source integrity and
owned cleanup after user completion; no commit before evidence review.

## A3.1 player navigation and basic statistics passed and reviewed

All 123 checks passed: 40 offline/canonical PostgreSQL (17 new cases), 15 related
contracts and 68 accepted P1 regressions. No failures/errors/skips. Supervisor
20.00s. Reviewed raw and structured evidence. All 1,736 frozen inputs match and
the retired module remains absent. All five containers were removed, independently
confirmed with the exact run label. No production access or service changes.

Ready for local commit. Remaining analytics and feature consumers remain A3;
full-suite baseline comparison and retirement remain A4. Stage A is not accepted.

## A3.1 FEN browsing and aggregate reads gate started

Player navigation/basic views committed as `59a305c`; entry source tree clean.
FEN browsing still uses the catch-all SQL helper/ORM, and explorer games/examples
reference historical participant and side fields. Convert these cohesive reads to
canonical SQL with application-owned snapshots. Scope and verification are now
recorded above A3.2 in the plan. No schema, cache policy, scoring algorithm,
production-resource or Stage B change.

Canonical FEN browsing implemented; verification pending. Six list/page/aggregate
reads moved from ask_db, with canonical explorer queries in the same adapter.
Read snapshots share the existing guarded transaction cleanup; previous cleanup
function ASTs are unchanged. Summary arithmetic ASTs are unchanged after extraction.
Canonical summary absence raises, rather than rebuilding during HTTP reads.
The top text route now renders NULL scores; numeric page arithmetic is widened
for the supported int32 evaluation range and bigint occurrence counts.

Prepared 136 checks: 57 offline/canonical PostgreSQL (17 new cases plus player and
analysis views), 11 transaction/explorer/coverage contracts and 68 P1 checks.
Five offline checks passed; changed Python compiles and diff checks pass. Frozen
inputs: 1,740. Reuse unchanged schema/writer/recovery evidence. Full baseline
comparison and historical opt-in fixture mapping remain A4, without new skips.
Evidence: /tmp/chessism-canonical-a3-fen-views-20261110-01.

A3.1 FEN views verification launched; supervisor PID 2642785.
Startup confirmed. Monitor: `python3 /tmp/chessism-canonical-a3-fen-views-20261110-01/monitor.py`.
Returning control without polling. Review results, source integrity and owned
cleanup after the user reports completion; no commit before evidence review.

## A3.1 FEN browsing gate passed and reviewed

All 136 checks passed: 57 offline/canonical PostgreSQL (17 new FEN cases and
35 existing schema/player/analysis checks), 11 related contracts and 68 accepted
P1 regressions. No failures/errors/skips. Supervisor 24.08s. Raw and structured
evidence agree. All 1,740 frozen inputs match; the retired module remains absent.
All five owned containers were removed, independently confirmed by exact label.

Ready for local commit. Remaining analytics/feature consumers and full-suite
baseline comparison/retirement remain A3/A4. Stage A is not complete or accepted.

## A3.1 dashboard counts and mode rankings gate started

FEN browsing committed as `c74864f`; source tree clean. Dashboard counts and ranked
players still use legacy game/player fields and read-triggered rebuilds. Two old
mode writers duplicate the canonical ingestion calculation. Consolidate those
writers and move the related views to explicit canonical boundaries. The plan
records exact scope, preserved semantics and the required concurrency checks.

Canonical dashboard/ranking changes implemented; verification pending. Six cohesive
read operations now use canonical SQL and explicit read transactions. Mode summary
publication is shared with ingestion, uses numeric identities and the existing A2
calculation, and serializes full/scoped rebuilds with the ingestion commit lock.
Standalone writes explicitly select READ COMMITTED and use accepted guarded cleanup.
Removed two duplicate writers and lazy ensure paths; the obsolete main startup
ensure call is gone, with other startup/storage-profile retirement still A4.

Preflight compilation caught two indentation changes during import cleanup; both
were corrected before test launch. All remaining ask_db function ASTs match HEAD.
Prepared 153 checks: 66 offline/canonical PostgreSQL (17 new cases plus canonical
ingestion and player/FEN views), 19 transaction/explicit-factory/automatic pipeline
contracts and 68 P1 checks. Five offline checks passed; 18 changed/new Python files
compile and diff checks pass. Frozen inputs: 1,745. No schema change. Historical
reference tools have moved imports/factory bindings; their fixture conversion and
complete baseline comparison remain A4. No new skips.
Evidence: /tmp/chessism-canonical-a3-dashboard-20261110-01.

A3.1 dashboard verification launched; supervisor PID 2682953.
Startup confirmed. Monitor: `python3 /tmp/chessism-canonical-a3-dashboard-20261110-01/monitor.py`.
Returning control without polling. Review saved results, frozen input integrity
and owned cleanup after user completion. No commit before the gate passes.

## User-requested safe stop — 2026-11-10 (America/Mexico_City)

The user superseded continuous A2–A4 execution and requested a safe checkpoint and
handoff, with no implementation/verification until explicit renewed authorization.
Read only the already completed dashboard evidence: all 153 checks passed
(66 foundation/PG, 19 contracts, 68 P1), no failures/errors/skips, 26.12s. All
1,745 frozen inputs match, and retired paths remain absent. No new tests were run.

Host process inspection confirms supervisor 2682953 exited. All five owned
containers were removed; exact-label and canonical-container queries return none.
No owned verification writer remains. User monitor 2698835 is a read-only viewer
and may be closed with Ctrl+C; it was not killed. No active transaction needs
cancellation or cleanup. No resource was forcefully terminated or deleted here.

Preserved 350 top-level text evidence files from 16 Stage A run directories,
including failed attempts, in docs/architecture/evidence/stage-a-stop-2026-11-10.tar.gz.
Archive bytes were read back against per-file SHA256 hashes. Original /tmp evidence
remains untouched; no database/socket/volume contents were copied. Existing DB,
verified recovery checkpoint, Neo4j, Redis queues and production/GCP services were
not accessed or modified. No push, merge or deployment.

Tracking is paused, not completed or accepted. The local WIP checkpoint contains
all task-related unfinished dashboard/ranking work and the resume handoff at
`docs/architecture/stage-a-resume.md`. Stop after checkpointing; tomorrow requires
explicit authorization. The most recent source changes have focused evidence;
full integration, remaining A3 consumers and A4 remain unfinished.

Safe-stop WIP checkpoint created locally as `05f0bf3bc059028f22c8bd5a693079cbef76522e`.
The follow-up commit only records its identity and finalizes the handoff. Final
hash inspection found the expected stop documentation update in the frozen
canonical-persistence.md; the other 1,744 inputs match. No application or test
code changed after the passing gate. This documentation exception is explicit in
the manifest and handoff; original test inventories/evidence are not rewritten.
No additional tests, services or implementation were started.

## Fast-track Stage A resumed — 2026-11-18

Explicit attached authorization supersedes the pause. Repository/branch/HEAD match
b00885a and working tree was clean. Archived last-gate inventory confirms 1,744
unchanged application/test inputs and exactly the recorded documentation exception.
No earlier verification container remains. Original /tmp evidence/dependencies were
lost after restart; durable evidence was read from the committed archive, not rerun.

Bounded remaining-consumer inventory is recorded at the top of refactor-plan.md.
Begin a coherent canonical time-control analytics conversion: shared queries,
operation-owned snapshots, no old aliases or new schema compatibility layers.
Preserve required feature calculations and public responses. No feature removal
proposed. Focused checks follow; A3/A4 remain incomplete and unaccepted.

Separate, previously authorized FEN backup completed: 6,974,790 new result versions,
500,023,737 new bytes; all 1,510 chain parts (75,408,203 versions) passed checksum,
decompression and record checks. No restore was run. One-off container removed.
The full PostgreSQL recovery checkpoint was not accessed or changed.

A3.1 time-control conversion prepared: eleven operations moved from ask_db into
one application module and one concrete canonical read adapter. Moves, normalized
opening counts/pages, length distributions and activity share SQL; global/player
counting and public response differences remain explicit. UTC read-only snapshots
use unchanged P1 cleanup. Weighted Jenks moved unchanged for its two consumers;
three independent offline tests pass. Remaining ask_db function ASTs are unchanged
apart from that moved helper reference. Only games/players router imports changed.
Opening counts now exclude empty sequences just as visible rows do; no public
feature removed. Stable self-play rating-chart ties use black-before-white.

Seventeen new PostgreSQL checks cover independent fixture oracles, side/game counts,
variants/custom/zero games, rating bounds and int32 extremes, ties/pagination,
normalized openings/results, percentile/bucket boundaries, UTC dense/sparse activity,
chart formulas/ranges, empty/invalid input, concurrent snapshot changes, failures,
read-only enforcement, repeated cancellation and actual routes. Three pure checks
passed; isolated gate has not yet run. Planned 116 checks: 42 foundation/player/time
control, six existing transaction and 68 P1. Reuse unchanged schema/writer evidence.
Old /tmp dependencies were gone; a brief network-isolated import probe succeeded on
cached API image Python 3.10.22. Tests mount current source read-only, shadow .env,
use private PG/Redis sockets, no network/ports and bounded CPU/memory. No services,
production data or recovery checkpoint are modified.
Evidence: /tmp/chessism-canonical-a3-time-controls-20261118-01.

Time-control gate launched; supervisor PID 314240. Startup confirmed. Returning control
without polling. Review exact results, source integrity and cleanup after completion;
no local commit before passing evidence review.

### Time-control gate attempt 1 — evidence reviewed, test oracles corrected

The first isolated run completed 42 foundation checks: 40 passed, two failures,
zero errors/skips. Transaction and P1 suites were not started. All three owned
containers were removed, independently confirmed by exact run label. All 1,750
frozen inputs still matched before correction. Original failure evidence retained
at /tmp/chessism-canonical-a3-time-controls-20261118-01; no baseline debt relabeling.

Failing identities:
- CanonicalTimeControlTests.test_global_moves_use_selected_side_rating_and_player_moves_use_owned_color:
  expected Nf3 instead of c4 on an equal-frequency tie. Python Unicode ordering
  disagreed with the disposable database's PostgreSQL collation. Original and
  converted SQL both order by count descending then move ascending. Tests now read
  only collation ranks for literal fixture tokens; owner/frequency calculations
  remain independent Python oracles and exact row equality is preserved.
- CanonicalTimeControlTests.test_lengths_match_independent_percentiles_and_distinct_histogram_contracts:
  expected 74.97 instead of 74.98 for mean 74.975. Existing and converted SQL both
  use ROUND(AVG(time_elapsed)::numeric,2). Replace binary Python rounding with
  Decimal ROUND_HALF_UP, and add explicit 1.005/1.015/2.675 regression cases for
  global and player endpoints. Inspection of the later assertions also found a
  fixed three-bucket expectation wrong for Bob's two-game subset. Assertions now
  compare exact independent move/elapsed histogram labels AND counts per subset.

No application code or public behavior changed to satisfy tests. No assertions
were relaxed or tests skipped. Next gate: 43 foundation + 6 transaction + 68 P1 =
117 checks, same isolation and limits, fresh disposable resources. PostgreSQL
collation/rounding evidence will be recorded explicitly. Syntax and diff checks
pass; the independent decimal examples were checked offline.
Evidence: /tmp/chessism-canonical-a3-time-controls-20261118-02.

Time-control gate attempt 2 launched; supervisor PID 416978; startup confirmed.
Monitor: `python3 /tmp/chessism-canonical-a3-time-controls-20261118-02/monitor.py`. Returning control without polling.
Review results and cleanup before any commit or subsequent implementation.

### Time-control launcher attempt 2 — infrastructure failure before tests

Exited after 1.68 seconds; zero tests ran and no test container was created.
The added psql diagnostic exited 2 immediately after pg_isready reported accepting
connections. Its exact stderr was not saved by the old subprocess wrapper, so
this record does not assert an unobserved server error message. Readiness was
insufficient: the pinned image starts a temporary socket server, creates the DB,
stops that server, and only then execs the final postgres process. Startup-script
inspection confirmed that sequence. Both owned containers were removed and an
independent exact-label check returned none. All 1,750 frozen source inputs match.

Repair only the disposable verification harness: require PID 1 to be postgres,
then a successful SELECT current_database() using explicit private socket/55432
before diagnostics/tests. Save subprocess stderr/stdout and owned server logs on
failure. Reuse unchanged application/tests and exact inventory. This was not a
second failed application test run; the first test-oracle correction has not yet
been executed. No tests, assertions, skip policy or expected counts changed.
Fresh launch evidence: /tmp/chessism-canonical-a3-time-controls-20261118-03.
Planned gate remains 117 focused checks. No local commit or next implementation
until this gate passes and evidence is reviewed.

Time-control gate launch 3: supervisor PID 426627; startup confirmed.
Monitor: `python3 /tmp/chessism-canonical-a3-time-controls-20261118-03/monitor.py`. Returning control without polling.

### Canonical time-control analytics — verification passed

Reviewed launch 3 raw and structured results: 43 foundation (including 18 new
PostgreSQL cases and three pure calculation tests), six transaction and 68 P1 =
117 passing checks, zero failures/errors/skips, 16.93 seconds, Python 3.10.22.
All 1,750 frozen source hashes match. All five owned disposable containers removed;
independent exact-label inspection returned none. The recorded en_US.utf8 collation
orders c4 before Nf3 and SQL numeric rounding gives 74.98, confirming oracle repairs.
No application changes followed the passing run. No full-suite rerun was necessary.

Eleven reads moved to cohesive operations/adapters with shared canonical SQL;
about 340 application lines removed net. Public fields and calculations preserved,
including side/game counts, UTC, filters, histograms and failure/cancellation behavior.
Empty opening entries are consistently excluded from both count and page.
Full evidence from all three launches archived (text only, read back/hash checked)
in docs/architecture/evidence/stage-a-time-controls-2026-11-18.tar.gz.
Stage A remains incomplete/unaccepted. Remaining summary publishers, player/auxiliary
consumers and A4 are still due. Original DB/checkpoint and deployed services unchanged.

### Canonical scored-rating projection — started 2026-11-18

Time-control checkpoint committed locally as d67ad3a; repository/branch verified,
clean tree on entry, no push. Next coherent A3.1 conversion follows the inventory:
remove legacy avg_elo/game_analysis_summary SQL, add canonical singleton, separate
calculation/transaction ownership from SQL, and eliminate page-request rebuilds.
Preserve public Jenks/bucket/chart behavior. Required source coverage also has an
ABS(int32 minimum) overflow; cast before ABS and cover both aggregation paths.
Focused verification only; all P1 regressions retained. Stage A remains incomplete.

### Scored-rating implementation ready for focused verification

Removed five old definitions/327 lines from ask_db; retained definitions are AST-
identical. Added the concrete SQL adapter and operation, and updated actual imports.
Canonical version 7 initializes a constrained scored-rating singleton. One source
statement, ordered stream, serialized refresh and guarded commit/rollback replace
four source queries and a disconnected upsert. Read requests do not refresh data.
Chart fields, rounding, self-play counting, weighted Jenks and repeated-range
semantics retained. Coverage uses bigint ABS for the lowest canonical score.

15 new PostgreSQL cases cover literal math oracles/exhaustive partitions, actual
coverage thresholds, eligibility, empty/repeated initialization, constraint failures,
publication/commit errors, source query failures, missing-row behavior, readonly
requests, concurrent deletion, serialized refreshes, cancellation during lock wait,
and repeated cancellation during rollback (including visibility before commit).
Five existing cache/route tests map to the concrete operation. The obsolete missing
cache rebuild assertion is replaced with fail-closed missing-singleton checks and
an actual empty-initializer test; no tests skipped or weakened. Syntax/diff checks
and eight offline checks passed. PostgreSQL verification has not run yet.

Planned gate: 69 foundation/coverage/rating + 11 transaction/cache/routes + 68 P1 =
148 checks, Python 3.10 cached image, private bounded PostgreSQL/Redis, no network,
no ports, no named volumes, repository readonly, production environment shadowed.
Evidence: /tmp/chessism-canonical-a3-scored-ratings-20261118-01.
Remaining projection writers, other A3 consumers and A4 still due; no stage acceptance.

Scored-rating gate launched: supervisor PID 481933; startup confirmed.
Monitor: `python3 /tmp/chessism-canonical-a3-scored-ratings-20261118-01/monitor.py`. Returning control without polling.
Review structured/raw results, source integrity and cleanup before committing.

### Scored-rating verification passed — 2026-11-18

Independent inspection of structured and raw evidence confirms 69 foundation,
11 transaction/cache/route and 68 P1 checks passed: 148 total, zero failures/errors/
skips, 33.80 seconds, Python 3.10.22. This includes 15 new PostgreSQL cases and
28 schema checks on version 7. All 1,753 frozen source hashes still match. The
supervisor has exited; all five owned containers were removed, and an independent
exact-label Docker query returned none. No production resource was accessed.

Durable text-only evidence archived/read back/byte-checked at
docs/architecture/evidence/stage-a-scored-ratings-2026-11-18.tar.gz.
No application changes followed verification. Local commit next; Stage A remains
incomplete/unaccepted. Continue with the remaining FEN/database summary publishers.

### Canonical global summary publication — started 2026-11-18

Scored-rating checkpoint committed locally as 8993f41; clean tree confirmed.
Current conversion follows remaining A3.1 summary-writer inventory. Inspection
found tablebase commits scores/database counts then separately increments scored
counts: a concurrent full refresh between those steps can include and then double
count the same evaluations. New-score deltas will join the existing score/receipt
transaction, using shared canonical aggregates with the full refresh. Both global
FEN projections will publish atomically under database->scored singleton locks.
No changes to public worker results, recovery/claim/cleanup or backup formats.

### Global summary conversion ready for verification

Removed 16 obsolete ask_db definitions (834 lines); retained definitions remain
AST-identical. The replacement adapter/operations are 137 lines, and ingestion
reuses the game count writer. Shared aggregate SQL supports full integer scores,
all bucket/WDL/appearance definitions, and both full/transactional delta paths.
Both global FEN summaries now commit with new scores; tablebase's post-commit
scored delta is removed. No public result/progress/lease/receipt contract changes.
Backup restoration only changes refresh imports and removes a now-redundant scan;
no backup file/storage/format/restore-publication mechanics changed.

New 12-case PostgreSQL suite verifies source oracles, active-game/mode counts,
empty/repeated/missing-row behavior, full/incremental parity, committed visibility,
replay, rollback/source errors, both refresh/score lock orderings, ingestion
occurrence retry/refresh, repeated cancellation and canonical pipeline counts.
The actual tablebase application test now forces a full rebuild immediately after
score commit, in the old race window; it asserts exactly three scored positions.
Evaluation/tablebase snapshots now also check rollback of scored-position rows.

Test mapping (no skip/relaxed assertions): the retired snapshot-subtraction helper's
FenIngestionSummaryTests.test_ingestion_delta_counts_only_new_rows_and_changed_appearances
is replaced by ScoredPositionPayloadTests.test_new_positions_and_changed_appearances_remain_distinct;
actual new-row/appearance deltas are exercised in canonical FEN tests and the new
concurrent ingestion/full-refresh case. The obsolete requirement to inject a
separately read database_summary into a refresh is replaced by explicit factory/
transaction checks in ExplicitSummaryFactoryTests. SQL-backed FEN overview tests
retain their independent arithmetic assertions. The legacy relational profile-wide
fixture remains A4 mapping debt (only imports changed); it is not this gate.

Syntax/diff checks pass. Gate prepared: 98 canonical foundation/workflow/read checks,
28 unit/lifecycle checks, and all 68 P1 = 194 checks, zero skips permitted. Same
private networkless bounded PostgreSQL/Redis harness, readonly repository and no
production environment. Evidence directory:
/tmp/chessism-canonical-a3-global-summaries-20261118-01.
Stage A remains incomplete/unaccepted; this conversion is not verified yet.

Global summary gate launched: supervisor PID 557104; startup confirmed.
Monitor: `python3 /tmp/chessism-canonical-a3-global-summaries-20261118-01/monitor.py`. Returning control without polling.
Review raw/structured evidence, source hashes and cleanup before committing.

### Global-summary launch 1 — test-launcher error, no application tests ran

Supervisor exited after 2.99 seconds. suite.py passed the whole module dictionary
to loadTestsFromNames instead of selecting its current suite. unittest attempted
to import the literal labels foundation/workflow/p1, producing exactly three
_FailedTest loader errors (ModuleNotFoundError). Zero application checks ran;
workflow and P1 containers were never started. This is not an application test
failure. Raw logs/structured errors retained in the original evidence directory.

All three owned containers were removed; independent exact-label inspection
returned none. The supervisor exited. All 1,756 source hashes still match.
Only the ephemeral launcher changes: select the module list with [name] and assert
its type. Offline AST execution confirms all three selections (7/4/6 modules)
contain module paths rather than suite labels. No application code, test assertions,
test counts, skips, resource limits or source inputs changed. Planned checks remain
98+28+68=194. Retry evidence: /tmp/chessism-canonical-a3-global-summaries-20261118-02.

Global-summary launch 2: supervisor PID 623803; startup confirmed.
Monitor: `python3 /tmp/chessism-canonical-a3-global-summaries-20261118-02/monitor.py`. Returning control without polling.

### Global-summary launch 2 — one fixture setup error

All 98 foundation checks ran: 97 passed, zero assertion failures, one error, zero
skips. Error identity:
tests.check_canonical_global_summaries_postgres.CanonicalGlobalSummaryTests.test_empty_and_repeated_refresh_do_not_bootstrap_missing_rows.
Its setup deleted players while two synthetic months rows still referenced player
id=1. PostgreSQL raised ForeignKeyViolationError for months_player_id_fkey. The
empty-state/missing-cache assertions in that method were not reached. Exact traceback
and raw evidence remain in launch 2. Workflow/P1 suites were not started.

All 1,756 tested hashes matched. Supervisor exited; all three owned containers
removed and independent exact-label inspection returned none. Fixed only this
fixture: delete months before players and explicitly assert all four core source
tables are empty. Schema/FK policy, application source and existing assertions are
unchanged. Reverse-patch hash check proves this is the sole source-file difference.

Fresh gate remains 98+28+68=194 checks with no skips permitted. Same harness/limits,
including corrected suite dispatch. Evidence:
/tmp/chessism-canonical-a3-global-summaries-20261118-03.
No commit or next implementation until the complete gate passes and is reviewed.

Global-summary launch 3: supervisor PID 664090; startup confirmed.
Monitor: `python3 /tmp/chessism-canonical-a3-global-summaries-20261118-03/monitor.py`. Returning control without polling.

### Global-summary verification passed — 2026-11-18

Raw and structured evidence agree: 98 foundation, 28 unit/lifecycle and 68 P1
checks passed, 194 total, zero failures/errors/skips, 45.73 seconds, Python 3.10.22.
All 1,756 frozen source hashes match. Supervisor exited; all five owned containers
removed, independently confirmed by exact-label inspection. No application edits
followed the passing run. No redundant full-suite run needed for this focused gate.

Durable evidence for all three launches (including original errors) archived,
read back and byte-checked at:
docs/architecture/evidence/stage-a-global-summaries-2026-11-18.tar.gz.
The final change removes 834 ask_db lines and replaces/reuses their active behavior
with 137 lines of cohesive summary adapter/operations. Tablebase/Stockfish new-score
counts commit with their results, and the forced refresh race regression passed.
The repository's original DB, checkpoint and deployed services remain untouched.
Stage A remains incomplete/unaccepted. Next: canonical home/player cached analytics.

### Canonical homepage snapshot — started 2026-11-18

Global-summary change committed as 71f231b; clean tree confirmed. Next scoped A3
consumer is the homepage cache; player analytics snapshots follow separately.
Canonical DDL currently lacks its cache/source tables. New version 8 will add a
singleton JSON roster plus totals and source-revision invalidation. This reduces
publication to one row and preserves a complete old snapshot across physical
profile deletion. Numeric IDs still resolve live avatars; no account/user result
data is moved. The public response and distinct-game/FEN/half-unit math stay.
Legacy runtime schema installers are deferred to A4, not invoked in this work.

Homepage implementation ready for focused verification. The operation owns shared
read/write transactions; its adapter handles canonical SQL. One statement computes
roster, distinct unions and source revision; one singleton publishes them atomically.
Version 8 adds two initialized tables and eight structural invalidation triggers.
Late failure metadata is conditional on attempt time; accepted P1 cleanup covers
rollback, session closure and repeated cancellation. The public response is retained.

The previous unsafe ad-hoc homepage script is mapped to 19 isolated PostgreSQL tests
(including self-play, deleted/shell profiles, eligibility, rollback, concurrent builds,
source revision races, late errors, repeated cancellation and real route output).
The corpus factory test now checks adapter transaction ownership instead of the
removed migration-only option. No assertions were weakened or skips added.

Gate: 112 schema/home/ingestion/FEN/evaluation/summary checks, 10 transaction/factory
checks and all 68 P1 checks = 190, zero skips permitted. Syntax/diff checks and five
offline schema checks passed. Sources frozen; evidence directory:
/tmp/chessism-canonical-a3-home-20261118-01.
Only private networkless PostgreSQL/Redis containers with readonly repository
mounts and synthetic configuration; no existing database/checkpoint/service access.
Stage A remains incomplete/unaccepted. Review this gate before another conversion.

Homepage gate launched: supervisor PID 753734; startup confirmed.
Monitor: `python3 /tmp/chessism-canonical-a3-home-20261118-01/monitor.py`. Returning control without polling.
Review raw/structured results, frozen source hashes and owned cleanup before commit.

### Homepage verification passed — 2026-11-18

112 foundation, 10 transaction/factory and all 68 P1 checks passed: 190 total,
zero failures/errors/skips in 51.74 seconds on Python 3.10.22. Raw and structured
results agree. All 1,758 frozen source hashes match. Supervisor exited; all five
owned containers removed, independently confirmed by exact-label Docker inspection.
No application changes followed this pass. No broad suite rerun needed.

All text evidence archived, read back and byte-checked at:
docs/architecture/evidence/stage-a-home-2026-11-18.tar.gz.
Version 8 and homepage snapshot are ready for local checkpoint. Original database,
recovery checkpoint and deployed services remain untouched. Stage A is incomplete
and unaccepted; next is player analytics snapshots and hours.

### Canonical player metadata snapshots and hours — started 2026-11-18

Homepage committed locally as 870c035 with clean tree. Next scoped consumer keeps
existing pure aggregation while replacing profile-selected persistence with canonical
ID-owned derived tables, transactional invalidation, bounded publication and guarded
session cleanup. Hours/latest and catalog snapshot reads move with their publisher.
CUDA/frequency publishers and broad catalog SQL remain their recorded A3.2/A3 work,
not hidden behind new compatibility branches. No verification process is running.

Player metadata implementation prepared: version 9 adds ID-owned derived tables,
FK cascades and transactional source invalidation. Seven calculation sections are
unchanged (six pure functions AST-identical). The batch computes first, then takes
state/dirty locks in the producer order; concurrent invalidation fails with 40001
and previous published sections remain intact. Hours/latest and cached catalog reads
use canonical persistence; catalog keys include player ID to isolate name reuse.

Source inspection found Stockfish's pending conversion still consumes the old date
helpers. Those two helpers move AST-identically into that actual consumer; its CUDA
parity test import follows. No compatibility alias or extra storage profile is added.
Historical broad metadata/CUDA parity scripts remain explicit mapping debt; they are
not this gate. The 23 new PostgreSQL cases cover canonical metadata/hours, including
DST, self-play, bounded batches, deletes/renames/eligibility, corruption, manual mode,
concurrent publication/invalidation, failure/cancellation, cache identity and routes.

Five offline schema checks, changed Python AST parsing, aggregation/helper identity
and git diff --check pass. Prepared gate: 105 foundation + 20 calculations/transactions
+ all 68 P1 = 193 checks, zero skips permitted. Frozen source and runner evidence:
/tmp/chessism-canonical-a3-player-metadata-20261118-01.
Private networkless bounded PostgreSQL/Redis only; original DB/checkpoint/services
untouched. Stage A remains incomplete and unaccepted. Review before the next chunk.

Player metadata gate launched: supervisor PID 834357; startup confirmed.
Monitor: `python3 /tmp/chessism-canonical-a3-player-metadata-20261118-01/monitor.py`. Returning control without polling.
Review all results, frozen hashes and owned cleanup before any local commit.

### Player metadata launch 1 — three new-test assumptions corrected

The supervisor exited in 42.42 seconds. Foundation ran all 105 checks: 102 passed,
1 failure, 2 errors, zero skips. Workflow and P1 suites were not started. Exact
identities and tracebacks are preserved in foundation-results.json/foundation.log:
- CanonicalPlayerMetadataTests.test_bounded_batches_keep_previous_complete_snapshot:
  expected two remaining days but three remained. The synthetic games originally
  occupied 2026-01-01; moving them correctly queued that old day along with the three
  new dates. The test now asserts all four exact dirty dates, checks that each
  one-day batch retains unpublished state, and verifies the old-day partition is empty.
- CanonicalPlayerMetadataTests.test_cached_hours_and_latest_routes_match_live_readonly_fallback:
  the route lowercases but does not strip whitespace (unchanged public behavior).
  Its spaced input missed the saved player and hit the deliberately unavailable
  game table. Use uppercase ALICE to test the actual case-normalization contract;
  all cached-route, missing-source, readonly and retained-data assertions remain.
- CanonicalPlayerMetadataTests.test_manual_metadata_ownership_and_missing_snapshot_placeholder:
  DuplicateTableError during setup because canonical DDL already initializes
  cuda_summary_control. Assert that singleton exists and metadata mode starts off,
  then add the metadata column exactly as the existing opt-in installer does and
  enable its flags. The test no longer attempts to recreate the canonical table.

All 1,761 hashes matched before correction. Supervisor exited; all three owned
containers removed, independently confirmed by exact-label inspection. Corrections
change only the new PostgreSQL test file; all other 1,760 frozen inputs match.
No application/schema changes, assertion removal, skip, limit or suite-count change.
Gate remains 105+20+68=193; all 23 new cases retained. No next implementation or
commit until the complete rerun passes and evidence is reviewed.

Prepared corrected gate at /tmp/chessism-canonical-a3-player-metadata-20261118-02.
Harness/dispatch, limits, test counts and all application/schema hashes unchanged.
Only the reviewed PostgreSQL test correction is permitted in the frozen inventory.

Player metadata launch 2: supervisor PID 857672; startup confirmed.
Monitor: `python3 /tmp/chessism-canonical-a3-player-metadata-20261118-02/monitor.py`. Returning control without polling.

### Player metadata verification passed — 2026-11-18

105 foundation, 20 calculation/transaction and all 68 P1 checks passed: 193 total,
zero failures/errors/skips in 49.78 seconds on Python 3.10.22. Raw and structured
results agree; all 1,761 frozen source hashes match. Supervisor exited. All five
owned containers removed, independently confirmed by exact-label inspection.
No application changes after the pass; no redundant full-suite run.

Both launches, including original failure identities/tracebacks, archived, read back
and byte-checked at docs/architecture/evidence/stage-a-player-metadata-2026-11-18.tar.gz.
Version 9, ID-owned derived snapshots and canonical hours/latest reads are ready for
local checkpoint. Source invalidation, both concurrency orders, cancellation and
late failure tests passed. Original DB/checkpoint/services remain untouched.
Stage A remains incomplete/unaccepted. Next: canonical catalogs/rating distribution.

### Canonical game catalogs and rating distribution — started 2026-11-18

Player metadata committed as 2eec444; clean tree confirmed. Next scoped conversion
removes relational query rewriting/profile branches from live catalog, exact rating
distribution and latest-opponent ratings. Keep cached-section behavior and formulas;
use one guarded read snapshot and canonical IDs in live cache keys. No new DDL.

Catalog/rating conversion prepared. Concrete canonical SQL replaces runtime profile
selection and query rewriting; operations own one guarded read snapshot for profile,
counts and visible-opponent enrichment. Live Redis keys include canonical player IDs.
Saved catalog enrichment calls the same adapter without its old lazy operation cycle.
Seven calculation/cache-validation functions and the shared opening SQL are unchanged.
No schema or deployment changes.

Four existing rating service tests retain cache/deletion/mode/error assertions and
now mock the explicit adapter, including cleanup checks. Old SQL-rewriter string
assertions are mapped to real canonical PostgreSQL oracles, not removed behavior.
16 new PostgreSQL cases cover all catalog bins, live/saved parity, standard/self-play
counts, search minimums, paging/ties, exact ratings, cache identity/outages, one-snapshot
enrichment, database timeouts, readonly errors, repeated cancellation and HTTP routes.

Changed/new Python parses, pure-function/expression identity and git diff --check pass.
Prepared focused gate: 44 schema/catalog/metadata + 26 unit/route/transaction + all
68 P1 = 138 checks; no skips permitted. No new schema means no repeated broad DDL gate.
Sources frozen at /tmp/chessism-canonical-a3-catalogs-20261118-01.
Only private bounded networkless PostgreSQL/Redis; original DB/checkpoint/services
remain untouched. Stage A incomplete/unaccepted. Review before the next conversion.

Catalog/rating gate launched: supervisor PID 918128; startup confirmed.
Monitor: `python3 /tmp/chessism-canonical-a3-catalogs-20261118-01/monitor.py`. Returning control without polling.
Review results, frozen hashes and owned cleanup before a local commit.

### Catalog/rating launch 1 — Git startup crash, zero tests started

Supervisor exited after 0.73 seconds. git diff --check died with SIGBUS (exit -7),
without stdout/stderr, before container creation. No application checks or suites
ran. Original command-error JSON and traceback remain in launch-1 evidence.
All 1,763 frozen source hashes match; supervisor exited and exact-label Docker
inspection confirms no owned containers exist. A bounded foreground repeat of
exactly git diff --check passed with exit 0. No repository reset/repair was used.

Timing indicates a launcher race: refactor-manifest.json was rewritten at
1795046246.5317817 while the supervisor's startup check ran between
1795046246.0843794 and 1795046246.8141837. Truncating a file while Git memory-maps
it can cause SIGBUS. This is the suspected cause, not a proven Git diagnostic.
The ephemeral runner now waits for a launch-ready marker after all repository
tracking writes, with a 15-second startup deadline. The launch record is also
replaced atomically. Source/Git checks and every test still run; none is weakened.

Retry: /tmp/chessism-canonical-a3-catalogs-20261118-02. Same 138 checks, source
hashes, suites, resource limits and cleanup. No application/test/schema changes.
Stage A remains incomplete; no local commit until this gate passes and is reviewed.

Catalog/rating launch 2: supervisor PID 931873; startup confirmed.
Tracking writes complete before releasing launch-ready.
Monitor: `python3 /tmp/chessism-canonical-a3-catalogs-20261118-02/monitor.py`. Returning control without polling.

### Catalog/rating verification passed — 2026-11-18

44 PostgreSQL/schema/metadata, 26 unit/route/transaction and all 68 P1 checks passed:
138 total, zero failures/errors/skips, 27.11 seconds on Python 3.10.22. Raw/structured
results agree; all 1,763 frozen source hashes match. Supervisor exited; all five
owned containers removed, independently confirmed by exact-label Docker inspection.
The synchronized launch completed without another Git startup crash. No app/test
changes followed the passing run. No redundant broad suite required.

Both attempts, including the original pre-test Git crash, archived, read back and
byte-checked at docs/architecture/evidence/stage-a-catalogs-2026-11-18.tar.gz.
Original DB/checkpoint/services remain untouched. Stage A is incomplete/unaccepted.
Next: canonical chart drill-down and behavioural activity/rating/day consumers.

### Canonical chart and behavioural reads — started 2026-11-18

Catalog/rating gate committed locally as 479a062; clean tree confirmed. Scope is
chart metadata drill-down and the three behavioural activity/rating/day readers.
Preserve calculations and saved/manual paths; replace obsolete side-view fields
with concrete canonical SQL in one guarded read snapshot. No schema changes.
Focused PostgreSQL/route/error/cancellation gate follows before the next commit.

Chart and behavioural conversion prepared. One fixed canonical game-side projection
replaces field-driven profile rewriting; operations own guarded readonly snapshots.
No schema changes. Day ties are deterministic; other response and presentation
statements are AST-identical. Other hero definitions are unchanged. Existing tests
are untouched; 19 new PostgreSQL cases use independent source-record oracles.

Prepared focused gate: 63 schema/chart/activity/catalog/metadata + 25 calculation/
transaction/time-filter + all 68 P1 = 156 checks. Includes DST/mean zones, live and
saved ratings, cache/manual paths, pagination, snapshot concurrency, real timeouts,
readonly failures and repeated cancellation. No skips allowed. Python syntax and
git diff --check pass. Runtime checks have not run yet. Frozen inputs and a launch
barrier prevent source/Git scans before all tracking writes finish.
Monitor: /tmp/chessism-canonical-a3-activity-20261118-01/monitor.py.
Original DB/checkpoint/services are untouched; Stage A remains incomplete/unaccepted.

Chart/activity gate launched: supervisor PID 986288; startup confirmed.
Tracking writes completed before release of launch-ready.
Monitor: `python3 /tmp/chessism-canonical-a3-activity-20261118-01/monitor.py`. Returning control without polling.
Review results, source hashes and owned cleanup before the local commit.

### Chart/activity gate 1 — passed PostgreSQL; existing test debt detected

All 63 PostgreSQL checks passed, including the 19 new regressions. The 25-check
workflow suite reported zero failures/skips and eight errors across three existing
time-result-filter methods (six error reports are subtests of one method). Its mock
supplies four execute results while the unchanged explorer makes three SET calls
plus summary/page queries. The fourth method and other 21 workflow tests passed.
P1 was not started. Supervisor exited in 31.26 seconds; all four owned containers
removed, independently confirmed by exact-label Docker inspection. All 1,765 frozen
inputs match. No application, test or schema edits are needed for this failure.

The exact eight error identities already appear in the approved API baseline.
Historical /tmp traces are no longer available after restart, so four tests were
reproduced against unchanged HEAD 479a062 using read-only committed-file overlays,
the same cached Python 3.10 image, no network and no services. The 1.24-second probe
reproduced all eight traceback details byte-for-byte, with no other failures/skips.
Its one labelled container was removed. Raw result/command/overlays/comparison are
saved under activity launch 1 / unchanged-baseline. Existing tests remain untouched.

The ephemeral continuation gate requires that exact error list/details and raw
exit code 1 only for the workflow suite; every other check requires zero errors.
This applies the already-approved baseline exception, not a new allowance or skip.
Unresolved debt remains for the later explorer conversion/A4; the 19 real PostgreSQL
checks meaningfully verify this chunk independently of those obsolete mock counts.
Reuse the 63 passed PostgreSQL checks only with all frozen hashes and result digest
unchanged; run the remaining 25 workflow + 68 P1 checks. The 156-check focused gate
will retain eight existing error reports across three methods, not claim all passed.
Continuation: /tmp/chessism-canonical-a3-activity-20261118-02/monitor.py.
No full-suite repetition, application changes, skipped tests or live resource access.

Chart/activity continuation launched: supervisor PID 1015643; startup confirmed.
63 passed PostgreSQL checks reused by exact frozen-source comparison; 93 checks run,
with only the eight exact approved workflow error reports allowed.
Monitor: `python3 /tmp/chessism-canonical-a3-activity-20261118-02/monitor.py`. Returning control without polling.
Tracking writes complete before releasing launch-ready.

### Chart/activity verification complete — 2026-11-18

Continuation finished in 8.94 seconds. All 68 P1 checks pass; the 25-method workflow
suite has exactly the eight approved error details across three existing methods,
22 passes, zero failures and zero skips. Reused all 63 passed PostgreSQL checks after
exact source and result-digest validation. Combined: 156 methods, 153 passing, three
existing erroring methods; eight error reports, no additional errors/failures/skips.
All 19 new regressions pass. Raw/structured results agree on Python 3.10.22. Every
one of the 1,765 frozen hashes still matches. Supervisor exited; all three owned
containers removed and independently confirmed absent by exact-label inspection.

Both launches and the unchanged-HEAD baseline probe were archived, read back and
byte-checked in docs/architecture/evidence/stage-a-activity-2026-11-18.tar.gz.
No application/test edits after the passing comparison. Local checkpoint follows.
Original DB/checkpoint/services remain untouched. No push/merge/deploy. Stage A
incomplete/unaccepted; remaining engine/FEN chart consumers are next.

### Canonical bounded FEN popups — started 2026-11-18

Chart/activity conversion committed as f8ddc09; clean tree confirmed. Next: selected-
FEN game lists and bounded score-matching examples, with native occurrence keys and
guarded caller-owned reads. No schema changes. Record the CUDA dependency accurately:
accuracy/blunder and saved-frequency readers must move with their A3.2 publishers;
using CPU counts as a fallback would violate the existing GPU-only count contract.
No public feature is removed. Existing tests retain coverage with natural-key fixture
updates; real canonical PostgreSQL will replace the old miniature profile schema.

FEN popup conversion prepared. Canonical ownership and native move/ply keys replace
stored-side/profile checks and synthetic occurrence IDs. Version-5 example cursors
preserve move zero and distinguish finished games; version-2 position-game scope
uses numeric profile identity. Public payloads, scan/page limits, score formulas and
rare/common membership strategies remain. The two request boundaries own guarded
read transactions. No DDL change or source-data modification.

All eleven popup cases remain; fixture/query assertions now describe native keys
and the canonical adapter. Two score-distribution cases update cursor/session setup
and add begin/commit/close assertions. Every other distribution definition and the
GPU query test are AST-identical. The old miniature-schema position script is mapped
to 15 real canonical PostgreSQL cases, including schema rejection of null dates and
mutable side rows. No legacy test was silently skipped or assertion relaxed.

Changed Python parses and git diff --check pass. Prepared 56 foundation + 35 workflow
+ 68 P1 = 159 checks, requiring zero failures/errors/skips. The earlier time-filter
baseline debt remains recorded; that unchanged unrelated test module is not part
of this focused FEN gate. Evidence/monitor directory:
/tmp/chessism-canonical-a3-fen-popups-20261118-01.
No broad run, production access, push or deployment. Stage A is incomplete/unaccepted.

FEN popup gate launched: supervisor PID 1063122; startup confirmed.
159 focused checks; frozen source verified. Tracking writes completed before release.
Monitor: `python3 /tmp/chessism-canonical-a3-fen-popups-20261118-01/monitor.py`. Returning control without polling.
Review results and owned cleanup before a local checkpoint.

### Bounded FEN popup verification passed — 2026-11-18

56 foundation + 35 workflow + 68 P1 = 159 checks passed, zero failures/errors/skips,
in 37.15 seconds on Python 3.10.22. All 15 new PostgreSQL regressions pass, including
both same-move plies and move-zero continuation. Raw and structured results agree.
All 1,767 frozen hashes match. Supervisor exited; all five owned containers were
removed, independently confirmed by exact-label Docker inspection.

Evidence archived, read back and byte-checked at
 docs/architecture/evidence/stage-a-fen-popups-2026-11-18.tar.gz.
No application/test changes after passing verification. Local checkpoint follows.
Original database/checkpoint/services remain untouched. Stage A incomplete/unaccepted.

### Canonical research source conversion — started 2026-11-18

Clean HEAD e4a298a confirmed; prior 159-check evidence and local commit recorded.
CUDA engine charts cannot be converted honestly before their GPU publishers.
First remove the shared training/binary source dependency on storage profiles.
Old normalized selectors assumed standard games; canonical selectors must check
is_standard. Model mathematics, immutable inference and saved count meaning stay.
Only training snapshot ownership and canonical source extraction change in this
chunk. Remaining research comparisons against retired CPU references require their
own conversion/feature decision; do not substitute GPU counts under a CPU label.

Research source conversion prepared. Source SQL is in one concrete adapter; v1/v2
snapshot operations now own guarded reads; COPY requires its caller transaction.
Native move/ply and integer evaluation semantics replace schema-profile rewriting.
Model calculations and inference/packing definitions remain AST-identical. Only
freeze/read wiring changes; two existing mocks target the relocated SQL selection.

15 new real PostgreSQL cases cover distinct v1/v2 eligibility, deterministic samples,
self-play deduplication, scalar/binary byte parity, integer limits, exact FEN/prior
identities, coverage/whole-game bounds, cloud guards, empty sources, snapshot races,
read-only/error propagation, repeated cancellation and rollback-failure closure.
Legacy miniature-schema training/v2 scripts are mapped to these canonical cases;
nullable dates/results and unknown provenance are now explicitly constraint-tested.
Their unrelated broader historical replay fixtures remain stage-boundary mapping
debt, not a claim that all research workflows have already been converted.

Prepared 20 foundation + 79 existing workflow + 68 P1 = 167 checks, zero failures,
errors or skips allowed. Python parse and git diff --check pass. Frozen inputs and
protected baseline checked; no GPU or real DB operation. Monitor/evidence:
/tmp/chessism-canonical-a3-research-source-20261118-01. Stage A remains incomplete.

Research source gate launched: supervisor PID 1117137; startup confirmed.
167 focused checks; 1,769 frozen inputs checked before launch. Tracking writes
completed before launch-ready release.
Monitor: `python3 /tmp/chessism-canonical-a3-research-source-20261118-01/monitor.py`. Returning control without polling.
Review results, source integrity and exact-owned cleanup before local commit.

### Canonical research source verification passed — 2026-11-18

20 foundation + 79 workflow + 68 P1 = 167 checks passed, no failures/errors/skips,
in 21.38 seconds on Python 3.10.22. All 15 new PostgreSQL regressions pass. Raw and
structured results agree; all 1,769 frozen hashes match. Supervisor exited and
all five owned containers were removed, independently checked by exact run label.
Evidence archived, read back and byte-checked at
 docs/architecture/evidence/stage-a-research-source-2026-11-18.tar.gz.
Application/test inputs are unchanged after verification; local checkpoint follows.
Original DB/checkpoint/services untouched. No GPU execution. Stage A remains
incomplete/unaccepted; CUDA publication and remaining persistence consumers follow.

### Canonical player profiles and statistics — started 2026-11-18

Research source gate committed locally as a55f25e. Confirmed player profile/stats
operations are an independent required persistence consumer; canonical foundation
lacks the existing v3 player_id-owned stats table. Add it without redesigning the
public columns. Replace duplicate-insert/update catch chains with atomic upserts.
Transactions surround only database work; remote fetches stay outside. This also
preserves timezone values from the actual current row during concurrent refresh.
No real network call or data mutation is authorized by these synthetic tests.

Profile/statistics conversion prepared: canonical version 10 adds the existing
numeric-owned statistics columns, FK cascade and publication timestamp. Operations
own guarded transactions; profile/timezone and stats publication use atomic upserts.
Remote requests run without checked-out DB sessions. Public payload/parser and batch
result logic preserved; persistence failures now reach the route's existing HTTP 500
path instead of masquerading as missing remote stats. No account changes.

18 new real PostgreSQL cases cover shell/full/deleted behavior, current timezone
preservation, concurrency, numeric ownership/rename/delete/FK uniqueness, snapshot
publication, failed fetch/validation/commit preservation, repeated cancellation with
all sessions closed, adapter boundaries, account-row preservation and actual routes.
Existing schema tests now expect version 10, reject version 9, and still test wrong
artifact hashes at the current version. No test weakened, deleted or skipped.

Prepared 61 foundation + 15 ingestion/transaction + 68 P1 = 144 focused checks,
requiring zero failures/errors/skips. Changed Python parses and git diff --check pass;
all unrelated frozen inputs match. No broad suite, remote API, GPU or live DB access.
Evidence/monitor: /tmp/chessism-canonical-a3-profiles-20261118-01.

Profile/statistics gate launched: supervisor PID 1169222; startup confirmed.
144 focused checks; all 1,771 frozen inputs checked before launch. Tracking writes
completed before launch-ready release.
Monitor: `python3 /tmp/chessism-canonical-a3-profiles-20261118-01/monitor.py`. Returning control without polling.
Review results, source integrity and exact-owned cleanup before local commit.

### Profile/statistics verification passed — 2026-11-18

61 foundation + 15 workflow + 68 P1 = 144 passed, zero failures/errors/skips,
in 25.25 seconds on Python 3.10.22. All 18 new PostgreSQL cases pass. Raw and
structured results agree; all 1,771 frozen inputs match. Supervisor exited; all
five owned containers removed and independently confirmed absent by exact label.
Evidence archived, read back and byte-checked:
 docs/architecture/evidence/stage-a-profiles-2026-11-18.tar.gz.
No application/test edits after verification. Local checkpoint follows.

User process policy supersedes earlier handoff rule: run checks expected under five
minutes directly. Only supply monitor.py and return control for longer processes.
This focused gate took 25 seconds; future comparable gates will run directly.
Original DB/checkpoint/services unchanged. Stage A remains incomplete/unaccepted.

### Canonical FEN appearance snapshots — started 2026-11-18

af6b7ca is clean and verified. Next independent required consumers are the all-FEN/
unscored appearance histograms and common-position cache/pages. Native move keys
remove duplicate legacy lookup logic. Initialize required cache tables explicitly,
preserve prior snapshots on failure/cancellation, and guard late failure metadata.
No feature or public payload removed. Verification will run directly under the new
five-minute policy. Original DB/checkpoint and live services remain untouched.

The user explicitly approved the upcoming dataset-export contract changes:
replace player_game_id with the canonical (game_id,is_white) key; advertise
elapsed_seconds as float64 and joined as int64. No repository caller selects the
removed ID. Approval applies to the following export conversion; the current FEN
cache scope is unchanged. No further permission is needed for these three changes.

Prepared 47 schema/PostgreSQL + 32 existing workflow + 68 P1 = 147 checks.
All 14 new cache integration cases included; no failures/errors/skips allowed.
Python syntax and protected baseline match; isolated gate runs directly.
Evidence: /tmp/chessism-canonical-a3-appearances-20261118-01

Initial cache gate: all 147 passed in 21.64 seconds; all five containers removed.
Evidence review found unawaited coroutine warnings in two changed unit fixtures: their
attempt-marker result must be a synchronous SQLAlchemy result, not default AsyncMock.
Corrected those result mocks without changing assertions or application code. Run only
the 32 affected workflow checks; retain unchanged PostgreSQL/P1 evidence.

Canonical FEN cache gate complete: 47 foundation + 32 workflow + 68 P1 passed,
zero failures/errors/skips. The 32-check mock correction rerun passed in 1.93 seconds,
without coroutine warnings; application/PostgreSQL/P1 inputs remain unchanged.
All six disposable containers independently confirmed removed across both runs.
Evidence archived and byte-checked at docs/architecture/evidence/stage-a-appearances-2026-11-18.tar.gz.
No source database, original services, recovery checkpoint or production access.
Local checkpoint follows. Stage A remains incomplete/unaccepted. Next: approved
canonical dataset exports, preserving credential and job ownership boundaries.

### Canonical structured dataset sources — started 2026-11-18

FEN cache checkpoint is 7d6d323, clean on entry. The approved export field/key
changes are now next. Verified a planning discrepancy: the old compact export
source filters standard games but does not exclude zero-move games (reference
builder and ingestion classification). Preserve that behavior instead of copying
nonempty eligibility from engine analytics. Native participant rows remain per side.
Source/compiler/read conversion is separate from the upcoming credentials/jobs and
restricted analytical installation conversion; no claim of complete export runtime.

Prepared 14 new canonical source/preview/Parquet PostgreSQL checks + 30 workflow
(including three new contract tests) + 68 P1 = 112 checks. No errors/failures/skips
allowed. Source hashes and Python syntax verified; no schema version change.
Evidence: /tmp/chessism-canonical-a3-export-sources-20261118-01

Canonical structured export gate passed: 14 new PostgreSQL + 30 workflow + 68 P1
= 112 checks, zero failures/errors/skips, in 14.98 seconds (Python 3.10.22).
All 1775 frozen inputs match. Raw/structured results agree; no coroutine warnings.
All five owned containers independently confirmed absent. Evidence archived and
byte-checked at docs/architecture/evidence/stage-a-export-sources-2026-11-18.tar.gz.
Approved key/types verified in SQL, JSON, Arrow and manifest; native self-play,
zero-move scope, source filtering, errors and repeated cleanup cancellation pass.
No application/test edits after gate. Local checkpoint follows. Stage A remains
incomplete/unaccepted; export metadata/lifecycle and analytical-reader port next.

### Canonical export lifecycle — started 2026-11-18

Structured sources committed as 17d91de. Complete the required export persistence
boundary next: canonical metadata plus guarded job/credential transactions and
restricted analytical reads. Port the existing disposable lifecycle scenarios,
preserving their assertions where canonical nonnull/numeric contracts permit.
No actual role installer, credential CLI or live database operation is authorized.

Prepared 99 schema/source/lifecycle/analytical + 30 workflow + 68 P1 = 197 checks.
Includes 11 new lifecycle/cleanup/CLI checks and a new NULL date/result constraint
case. All 16 old export lifecycle/security scenarios and all matrix fixture checks
ported, not skipped. Canonical complete participant rows replace partial fixture
rows; valid dates/ratings replace impossible NULLs with explicit constraint coverage.
Isolated role changes are restricted to this disposable server; no public data.
Evidence: /tmp/chessism-canonical-a3-export-lifecycle-20261118-01

First lifecycle gate completed 99 checks: 98 passed, one assertion failure, zero
errors/skips. The migrated year fixture added a valid 2019 date to game 106 but its
expected search-year list omitted 2019. Corrected the exact oracle; no application
or other test file changed. All 1777 pre-correction inputs verified. Three owned
containers independently confirmed removed. Rerun all eight affected matrix tests,
then 30 workflow/68 P1 checks; reuse the 91 unaffected passing checks. Original
failure detail and both frozen snapshots retained. No test removed or weakened.

Export lifecycle verification complete: 91 unchanged passing checks from run 1 plus
8 affected matrix + 30 workflow + 68 P1 passing checks in run 2 = 197 verified,
zero remaining failures/errors/skips. Retry took 12.07 seconds. First-run failure
and exact correction retained. All 1777 hashes match; no post-gate source edits.
All eight containers independently confirmed removed across both runs. Evidence
archived and byte-checked at docs/architecture/evidence/stage-a-export-lifecycle-2026-11-18.tar.gz.
Eleven new lifecycle/cleanup/credential checks and canonical date/result rejection
pass, alongside all ported HTTP/security/matrix scenarios. Restricted role creation
was confined to ephemeral PostgreSQL; source DB, checkpoint, real roles and services
unchanged. No deployment or push. Stage A remains incomplete/unaccepted.

### Verified local checkpoints — export approval implemented

7d6d323: canonical FEN appearance snapshots (147 verified checks).
17d91de: approved structured-export keys/types and canonical reads (112 checks).
a5db4bc: canonical export metadata/lifecycle and analytical reader (197 verified
checks, with exact one-fixture failure/correction preserved). Counts overlap.
All associated disposable processes exited and containers were removed. No source
changes after their passing evidence. This follow-up records local commit identity
only. No push, deploy, source database or checkpoint modification.

Stage A remains incomplete/unaccepted. Next implementation scope is canonical CUDA
publication and its dependent chart/research readers, followed by remaining graph/
admin consumers and A4 retirement. Read existing plan and source inventory; do not
repeat the completed export gates. Full Stage A comparison remains at its boundary.

### 2026-11-18 — Continue coordinated CUDA conversion

Verified repository, expected branch, clean HEAD 3f03ac3 and all 1,777 frozen
export inputs. User requests coordinated publication/read conversion and continued
A3/A4 work, with informational 60–90 minute checkpoint. No new export suite.
Tracing reveals native game-side identity changes in accuracy/salience, numeric
player metadata state, and initializer-owned CUDA tables/triggers are required
together. Computation formulas remain protected. Concrete remaining inventory
recorded in plan; no feature removal or external resource changes authorized.

CUDA interim verification (implementation remains in progress): isolated runs
/tmp/chessism-canonical-a3-cuda-20261118-01 through -06 retain full inputs/results.
01 stopped at whitespace preflight, before resources. 02 exposed an incorrect new
view reference to engine_summary; corrected to game_player_engine_summary. 03:
28 foundation checks passed. 04: eight errors exposed file_operation returning
None after using the void cleanup helper; restored the thread's return/error
contract while shielding repeated cancellation. 05: eight PostgreSQL publication
and four cleanup checks passed. 06: the same 12 passed with actual CuPy on the
RTX 4060 (15.484 seconds), including maximum bigint game identity and self-play.
All owned verification containers independently confirmed removed. No changes to
live services, source data or recovery checkpoint. Later dependent-reader/schema
edits require their focused gate; these interim results do not accept the unit.

CUDA gate 07: 62 checks reached (three new CPU reader errors); stopped after an
old cancellation mock omitted session.begin(), leaving its event wait stuck.
Graceful SIGINT did not release that mock wait; supervisor termination ran owned
container cleanup. All containers independently absent. Corrected native CPU
joins and explicit mock begin; bounded its event wait. Gate 08: 94 tests,
93 passed and one outdated frequency reader test signature error. All three new
CPU/reader/cancellation checks pass. Port remaining frequency fixture and original
full/incremental salience reference scenario to isolated canonical fixtures, then
run those with P1 regression evidence; no change to scoring formulas.

User explicitly approved retirement of historical saved-CPU comparison workflows,
retaining saved reports, current model training/evaluation and CUDA publication.
This resolves the material feature decision in the remaining A3/A4 inventory.

CUDA coordinated unit verified: 164 distinct focused checks, including all 68 P1.
Run09 had one assertion exposing the frequency reader integer-negation/ABS overflow
risk; cast to bigint and added real PostgreSQL extreme-score regression. Run10 all
17 affected checks pass. Original CPU full/incremental reference also passes.
All 14 computation modules remain byte-identical to HEAD. Real CUDA run06
passed 12 overlapping checks on RTX 4060; later edits concern readers/CPU persistence.
Evidence: docs/architecture/evidence/stage-a-cuda-native-2026-11-18.tar.gz SHA256 ae546b72500ba315a9d27e3619e271416696c29c8a19abb1ca0f6b166a22e3ea.
All owned containers independently absent. Stage A incomplete, no push or live changes.

Next coordinated A3 unit: graph PostgreSQL source/outbox and player administration.
Initializer version 14 owns graph_sync and graph_map derived namespaces; these are
functional outbox/snapshot namespaces under one canonical contract, never competing
storage profiles. Catalog validation now includes these objects and internal FK
trigger enablement. Native deletion retains FEN/evaluation rows and locks actual
game/opponent rows, not the UNION ALL game_player view. Self-play deletion preview
counts unique games; both analysis-side identities remain intact.

Gate11 stopped on missing SQL terminator plus a harness spawn/import problem and
two opt-in GPU skips (retained evidence, not accepted). Gate12: all 56 pass, zero
failures/errors/skips, including both actual RTX4060 map checks. The harness main
guard fixes subprocess bootstrapping; GPU tests run on the selected CUDA image.
Additional original map publication scenarios and cloud-attributed chunk checks
are now prepared. No actual Neo4j server was contacted.

User approved new canonical backup metadata format version 9 while retaining old
backup validation, archive commands/locations and isolated restore behavior. This
is code/test work only; existing checkpoint and source database remain untouched.

Graph follow-up gates: 13 stopped at trailing blank-line preflight (no resources).
14 ran ten checks, one error revealed a removed installed() guard still referenced
by map status. Removed that obsolete check; map pending/capture now requires explicit
graph activation, so ordinary CUDA requests do not acquire a Neo4j dependency merely
because tables exist. 15: all 22 graph/CUDA/CPU-salience checks pass. 16: all ten
admin/graph checks pass, including original mixed-event offset/retry semantics and
30,000-row no-op trigger/lock regression. Canonical checks replace historical
function-upgrade/fake-profile setups; obsolete upgrade assertions are retired,
not bypassed. The old 1.75M-row profile benchmark is deferred performance evidence,
not claimed executed. The real Neo4j integration fixture is ported but unexecuted;
its opt-in skip remains, and no Neo4j server was started. Current source/PG triggers
and actual map kernels are verified independently.

Graph/admin gate17: all 16 pass, including cancelled synthetic graph transport
against real PostgreSQL and unchanged codec/backup-barrier units. Across gate12,
15,16,17: 78 distinct checks pass; no remaining failures/errors/skips in these gates.
No post-gate application edits. Existing live Neo4j/Redis/PostgreSQL and backup
unchanged; all ephemeral test resources are removed. Stage A remains incomplete.

Graph/admin local checkpoint: c25c1d1. Canonical backup metadata implementation
follows the user's explicit format-9 approval. Gate18: four canonical backup
checks passed. Gate19 actual synthetic dump/restore failed catalog comparison;
gate20 recorded four exact equivalent PostgreSQL cast changes (three constraints,
one index). Reused existing strict backup_contract normalization in canonical
catalog fingerprint, version15. Gate21 actual pg_dump/pg_restore passes schema,
row and sequence checks. Gate22 all42 schema/metadata/normalizer/old-validator
checks pass; 44 distinct including the two dump phases. Old validation definitions
remain AST-identical after class rename and are isolated from runtime profile use.
Failed evidence retained; no tests bypassed or weakened. Archive commands/locations
unchanged. No application DB, recovery checkpoint, Neo4j or real Redis accessed.

Canonical backup checkpoint: 7346484. Next coordinated unit implements the approved
historical comparison retirement: fixed validation, shadow pilot, threshold, cohort
and strength comparisons. Remove launches/dispatch and reject saved-definition
replay; keep all saved-report readers and research identity reservations. Move three
unchanged numerical helpers into current full-development diagnostics. Its verified
historical parent-report requirement remains; no new fitting or relaxation of
scientific gates. Convert retained cohort metadata/full-development reads to native
canonical tables and guarded transactions. Record retired test identities explicitly;
retain pure fixed-rule oracles and current training/evaluation checks.

Historical research retirement verified: 119 distinct focused backend checks pass,
including five real canonical PostgreSQL boundary/history/inventory tests. First
gate had one test-fixture JSON-vs-JSONB cast error; all five affected checks rerun
pass. Current model and mathematical tests pass; three relocated numerical helpers
are AST-identical. 39 obsolete workflow tests and four helper scripts are explicitly
mapped in docs/architecture/research-retirement-tests.json, not silently skipped.
Saved-report browser fixture passes, including current training and all historical
report renderers. Initial fixture startup lacked write permissions; corrected only
the disposable container user/cache. Test container removed. No live resources
contacted. Evidence: docs/architecture/evidence/stage-a-research-retirement-2026-11-18.tar.gz SHA256 12833075bf53a37b7f814de4c7ea509d2d4c54cf1324fc6a629769f4847a9434.

Research retirement checkpoint: c794350. A4 runtime startup now validates only the
canonical schema in a guarded read-only transaction, then binds the shared session
factory. Remove legacy default/profile environment switch and automatic schema DDL.
Preserve caller SSL/timeouts, force public search_path, dispose failed engines before
propagating. Canonical initializer remains explicit. Current metadata workers lose
historical install flags; diagnostic/benchmark launchers use native tables/keys.
FEN-only backup provenance decision is pending explicit user approval; no dependent
schema/restore changes have been made and no application service was started.

Canonical startup gate: 18 distinct focused checks passed with zero final failures,
errors or skips. Runtime validation rejects empty/old/FK-disabled schemas without
DDL or factory binding. Repeated cancellation drains rollback/close/disposal. SSL
and timeout options preserved. Native full-cohort launcher preserves FEN bytes,
all four engine-summary sides including self-play, and saved score snapshots;
rejects duplicate jobs. Cloud claim COPY requires a transaction and rolls back.
Earlier test fixture errors (slotted disposal patch and super()-bound fixture alias)
are retained in evidence and corrected, without changing assertions. Source
calculation kernels unchanged; no real GPU work required for these boundaries.
Evidence: docs/architecture/evidence/stage-a-canonical-runtime-2026-11-18.tar.gz SHA256 429741497c651534ec53a76f7916b0a47fd800bfb5bf9e851abfa8837aa9bfff.

User explicitly approved restoring unattributed FEN-only results without inventing
source/timestamp, retaining other constraints. Schema16 adds only the NULL-source
scored state (no tablebase-specific fields); source-known results still require
timestamp and matching metadata. Incremental exports include NULL timestamps every
time, so restored/unattributed results cannot be silently skipped. Convert backup
reads/writes to native canonical keys and typed batch SQL, with operation-owned
transactions, ordered FEN locking, exact integer values and atomic continuation
replacement. Existing archive formats/locations/whole-DB recovery remain unchanged.

FEN-only backup gate passed: 65 distinct checks, no final failures/errors/skips.
Schema foundation29, backup21, whole-DB metadata4, evaluation contracts6 and public
backup API5. First gate failed only the fixture attempting UPDATE of a GENERATED
ALWAYS identity; regeneration now deletes/recreates only synthetic private FENs,
confirming portable restore under new IDs. Old archive bytes remain unchanged;
NULL provenance/time preserved, verified evaluation kind stays unknown; all known
metadata constraints remain. Missing timestamps reexport conservatively each delta.
Real PostgreSQL cancellation at continuation COPY rolls back values/alternatives
and preserves earlier commits. Invalid later records fail preflight before writes.
Evidence: docs/architecture/evidence/stage-a-fen-backup-2026-11-18.tar.gz SHA256 d00b8753121fdd62bd13839bb1b2f431bdeeacc33bc3163bf0667e263e3ab9fd.

A4 retirement started from clean a2ef5a6. Actual import inventory confirms old
three-child ingestion jobs have no enqueue producers and adapters have no active
application callers. Preserve compact archive validation by moving its unchanged
function into recovery-only validation. Remove historical installers/migrations
and retain admin model adoption/rollback. Retired test identities are recorded;
active fixture conversion and verification are in progress.

A4 first focused gate: 142 checks, 129 passed; one stale schema-version oracle
and 12 fixture errors (missing game calendar fields, removed profile fixture,
async transaction mocks, frequency snapshot branch, Python 3.11-only enterContext
on Python 3.10). Preserve failed evidence; correct fixture wiring only. Current
CUDA/import/FEN database checks otherwise pass. Final removal inventory also found
generic matrix catalog queries still using retired view columns and one CUDA
comparison admin query using player_game IDs. These are essential A3 omissions,
not optional cleanup; convert them before final Stage A comparison.

Native matrix conversion passed 92 focused checks on Python3.10, including six
private PostgreSQL scenarios exercising every row type/column, composite keys,
standard/empty/self-play scope, date filters, signed integer extremes and unknown
provenance, complete move selection, dynamic previews and cancellation closure.
Gate31 had stale SQL assertions/transaction mocks and new fixture mistakes; all
92 pass in gate32. Source hashes unchanged during verification; all disposable
containers removed. Matrix numeric storage formats, formulas and saved version
semantics unchanged. Runtime reads now use guarded snapshots and native joins.
The SQL inventory revealed additional essential A3 consumers still unconverted:
remaining hero/engine analytics, coefficient research and salience report build.
A4 removals remain unfinished in the working tree; do not claim Stage A complete.
Evidence: docs/architecture/evidence/stage-a-native-matrices-2026-11-18.tar.gz SHA256 2783cfe9fdc73e97b98cb1ae9fd18d5c4415c5c2a3399652f5a4f48368c5792e.

Native quality readers passed 44 focused Python3.10 checks: four new real-PG
scenarios, 19 canonical activity, and 21 existing hero/analytics unit checks.
Native game/side engine and coverage joins, guarded snapshots, daily/range/calendar/
hour/position outputs and missing-summary refresh after session closure verified.
Insight windows partition both self-play sides independently (31 eligible own
transitions in the fixture), preserving the existing formulas and payloads.
Gate33 failures were fixture setup: manual CUDA prevented intended CPU refresh,
new initializer already supplies metadata columns, and score cast SQL assertion.
Gate34 passes without assertion removal. Inputs unchanged and owned resources removed.
Evidence: docs/architecture/evidence/stage-a-native-quality-2026-11-18.tar.gz SHA256 5cb7c5a9d9d435e999fa8c5380a79fdcff3b18a162e7edf92e2e195ba5ce9080.

Native coefficient/salience research and supported administration verified: 50
distinct checks (29 schema, 11 existing formula/report tests, six research lifecycle,
four admin-tool checks). Schema17 adds the omitted existing coefficient experiment
table with unchanged states/decisions/account reference. Coefficient formulas,
weights, stable splits, artifact/payload contracts unchanged; native joins and
guarded read/write transactions replace implicit ownership. Salience SQLite
format/calculation unchanged; its preexisting one-side-per-game limitation now
rejects self-play explicitly before report publication. A separate API/format
design would be needed to support both sides; not expanded here.
Gate35: 48 pass, two synthetic tests hit the production 5GB storage guard because
the isolated container has a smaller tmpfs. Gate36 reruns all six new research
cases with explicit synthetic free-space readings, also asserting low-space
rejection; all pass. Reuse other 44 unchanged checks. Native rerun comparison
counts all four sides, detects one real statistic change, and model rollback
requires its existing explicit acknowledgement. No live data/Redis/GCP accessed.
Evidence: docs/architecture/evidence/stage-a-native-research-tools-2026-11-18.tar.gz SHA256 4dc207b4e3f014dfff5c90fea79a4c3f473caf3ff638478da4042e530431ab60.

A4 removes unused profile adapters/DBInterface/ask_db, historical migrations and
three obsolete ingestion child jobs, preserving the active bounded worker. Old
archive validator AST is unchanged. Remove 27 standalone dual-layout test harnesses
with explicit dispositions; preserve numerical unit tests and port important
worker orchestration cases to canonical PG. Three native worker lifecycle checks
pass (gate38): checkpoint rollback/retry without re-extraction/double-counting,
cancellation retaining earlier publications and input files, binary failures/
backoff/retry without CPU fallback. Gate37 had incomplete array-device fixtures.

Final ORM audit found the game-information read still selecting historical
columns. Convert it to a native projection preserving its payload, serializing
its timestamp at the HTTP boundary. Remove unused historical ORM projections;
remaining FEN/game/player/coverage mappings use canonical integer/composite keys.
Port existing cloud DB fixtures to one initialized private database per test.
Migration-only methods retire; empty-selection/sealing assertions stay. Move
two old ORM structure assertions to actual canonical table introspection.

Gate39 stopped at a whitespace check before starting resources. Gate40: 63 checks,
62 passed; one old large-reservation fixture violated four-field FEN identity.
Replace that fixture with 1,300 unique legal positions. Existing backup21 and
evaluation20, new game payload and projection-structure checks pass. Gate41 was
invalid: temporary suite lacked a multiprocessing main guard, allowing spawned
validation children to execute tests. Gracefully stopped the supervisor; all its
owned containers removed. No results reused from that run. Gate42 uses guarded
execution and explicit method selection: 112 distinct cloud checks pass, 0 errors/
failures/skips, 185.14 seconds. Benchmark fixtures retain occurrence cardinality
with unique native keys; illegal-position test uses a syntactically valid key.
No live database, Redis, GCP, Neo4j or checkpoint accessed.

Final comparison will use the cached production Python3.10 runtime. The earlier
Python3.11 overlay was temporary and is no longer present; package index still
lacks pinned pglast5.9. The failed temporary dependency probe changed no project
dependencies. Port the four reporting tests' Python3.11-only enterContext helper
to patch.start/addCleanup, preserving assertions, as already done for FEN tests.
Broader API/worker/frontend/P1 verification remains pending. Stage A is not accepted.
Evidence: docs/architecture/evidence/stage-a-storage-retirement-2026-11-18.tar.gz SHA256 2073b45b4e0c59fd24b1b3e04d3cfdebdf333ade6b7f010633d5eac516afbaf1.

Stage A final comparison completed (independent acceptance pending). API broad
run: 1276 checks, 3 failures, 11 errors, 257 offline opt-in skips. Two SQL oracles
still named retired columns/casts; transaction mocks returned context wrappers;
a backup mock asserted obsolete format6; one removed FEN helper import and a
missing cloud SDK caused loader errors. Port current behavior without weakening
assertions: 37 affected checks pass, four cloud-read checks pass in the controller
runtime, final backup-identity fixture check passes. Two retired helper tests map
to real canonical evaluation tests. Effective API discovery is 1279: 1 failure,
2 errors, 257 skips. All three remaining defects independently reproduced from
unchanged 0fde829 source with matching assertions/exceptions. Old profile and
matrix tests were retired/ported; eight old time-filter mock errors no longer occur.

Initial worker comparison used the API Python3.10 image, which lacks required
Python3.11 APIs/cloud SDK; it is invalid worker evidence. Same unchanged worker
suite in supported cached Python3.11: 287 tests, 0 failures/errors, same seven
skips. P1: 68/68 pass with isolated Redis. Frontend: pinned lockfile dependencies
in a disposable copy, 346 tests/342 pass/four existing failures, zero skips.
Three full failure blocks match the baseline; navigation rerun with the actual
read-only parent layout (including preserved hegel_.md) proves the fourth matches
exactly. Architecture/source-size/build pass. Initial missing dependencies/parent
fixtures are retained as failed environment attempts, never counted as passes.

Baseline discovery inventory:1450; final:1279 (61 added/renamed identities,232
removed/renamed identities). Full identity lists and retirement dispositions saved.
No tests hidden or skipped to obtain the comparison. New opt-in FEN/matrix cases
passed earlier PG gates; P1 Redis cases passed separately. Unrelated offline skips
remain. Only explicitly ported tests and A4 maintenance/tracking files changed
after broad verification; application sources unchanged. Remove the remaining
maintenance-only compose launcher whose installer was retired; no compose invoked.
All owned verification containers independently confirmed removed. No live DB,
backup checkpoint, Redis, Neo4j, GCP or production resources accessed.
Evidence: docs/architecture/evidence/stage-a-final-comparison-2026-11-18.tar.gz SHA256 70dd8c92e1dab50abc0a8d7aff77a781da9204f5f42661a61163c4929f501738.

Local Stage A implementation/evidence checkpoint: 782d1f2ea7e0fdd8d77fa54e6e6c346d89aba326.
Working tree was clean immediately after checkpoint; this tracking-only update
records its identity. No push/merge/deployment. Independent acceptance pending.


2026-11-19 — Starting authorized numeric correction at clean e02d47a.
Confirmed canonical INTEGER accepts both extrema; analysis page ABS and summary
ABS/negation overflow before result casts. Matrix readers already widen first.
Stored scores are White-relative; Stockfish mate_score=10000; tablebase mapping
is +/-1000 or zero with separate source/WDL/DTZ. Existing accuracy saturates all
numeric encodings for probability but excludes mate/tablebase from CP deltas.
Preserve that documented legacy formula, including its >=9000 magnitude heuristic
for unattributed scores; verified evaluation typing remains stricter. No global
clamp, new abstraction or stage. Focused PostgreSQL red/green gates only.

Numeric correction verified: reproduced both original integer-overflow errors
on unchanged e02d47a application SQL. Five new real-PostgreSQL regressions then
passed after widening operands to bigint in four application lines. Final focused
gate: 64 tests, 49 real PG checks, zero failures/errors/skips, 23.26 seconds with
startup/cleanup. Existing recovery checks cover rollback, failure propagation and
repeated cancellation; six matrix checks include the prior extrema regression.
First green attempt stopped at test imports due to missing synthetic AUTH settings;
kept evidence and supplied dummy settings only. Restricted helper selection to
scoring/serialization; no application or assertion weakening. No broad-suite rerun.
Syntax/diff checks and unchanged Python structure outside SQL literals pass; source
and test hash drift zero. All owned containers removed; original database, backup,
Redis, Neo4j and GCP untouched. Raw score/type/formula semantics retained; legacy
accuracy's magnitude heuristic for untyped values remains explicitly documented.
Evidence: docs/architecture/evidence/stage-a-numeric-correction-2026-11-19.tar.gz SHA256 0fd9ade0d90744ebc712f659e646ddf499d4bcad8fb72ef645cf4085b3739bc7.
Independent numeric re-review pending; Stage A not accepted. No Stage B begun.

Local numeric correction/evidence commit: c13f07d3edaa228dd864f721d6622f88b71280aa.
Independent Docker inventory confirms no numeric verification containers remain.
Stopping after the focused correction; next action is independent numeric re-review.


2026-11-19 — Stage A formally accepted by focused independent review; user now
authorizes B1–B3. Verified clean accepted 7d9fe8e on the expected repository/branch.
P1 selection/cleanup/attempt-identity code intact and saved evidence reviewed.
Root causes: timeout=None in queued and immediate HTTP; generic batch failure
releases/reselects unboundedly; service retries each failed position independently.
Cloud reverse imports use coordinator save_run/save_job from backend, sequence and
cancellation helpers. Start one bounded transport policy and direct shared durable
transitions, preserving schema/scoring/transactions. No Stage A reopening.

2026-11-19 — Completed authorized Stage B B1–B3; independent acceptance pending.
B1 `b8c59733c0c0c48ddb64ac9ff808a85df492251e`: one bounded HTTP policy for queued
and immediate requests; identified transient failures only, max three attempts;
no generic re-selection or nested service retries. Locks stay held through HTTP
retries; fatal stop is published before rollback, preventing sibling re-selection.
Earlier commits survive. Service queue/search/start/quit bounds and guarded process
cleanup/disconnect handling are verified. Four analysis registrations now specify
24h/one ARQ attempt; old `_job_timeout` enqueue kwargs were not recognized by ARQ.
Raw full-range INTEGER scores and existing serialization remain unchanged.

B2 `f07391418ba6b671573a55fa0a417f08ddb0f5d5`: extracted save_run/save_job to
cloud_analysis/transitions.py; both AST bodies exactly match the accepted baseline.
Backends/helpers no longer import the coordinator. Cloud tests patch the new owner;
transaction/cancellation/receipt/recovery assertions are retained.

B3 evidence: unchanged baseline 174 checks with 1 failure/1 error/0 skips; all 769
baseline source/test hashes match accepted 7d9fe8e. Final relevant broader comparison
209 checks with identical failure/error identities and exception messages, 0 skips,
no lost existing tests after two explicitly changed execution-contract test names.
Remaining debt: cloud_auto_sequences split-total test expects ValueError not raised;
cloud_analysis cleanup fixture lacks run.job_id. Full traces preserved separately.
No unrelated test repair, weakening or silent skip.

Integrated gate passed 255 distinct tests (145 PostgreSQL, including 112 cloud
checks and five new real Redis/ARQ/HTTP persistence tests), no failures/errors/skips.
Final focused gate passed 29 checks after the last transport validation guard and
two additional tests; real Stockfish 16.1 smoke passed search/mate/invalid/cancellation
and process replacement. There are 30 new test methods across overlapping gates.
All 40 changed Python files compile; whitespace clean; final 777 Python/SQL hashes
have zero drift. Canonical persistence source is unchanged. Reuse valid unchanged
frontend/cloud-worker Stage A evidence; no redundant full-suite run.

Preserved earlier red attempts: initial missing test-support path, obsolete generic
retry assertion, one missed cloud mock target, and integration launcher preparation
error before tests. Corrected runner/test ownership/contracts, then verified affected
paths. Every disposable container removed; Docker label inventory is empty. No
background verification remains; original data, queues, backups and GCP untouched.
No push, merge or deployment. All operations were shorter than five minutes.

Handoff: docs/architecture/stage-b-completion.md.
Archive: docs/architecture/evidence/stage-b-execution-2026-11-19.tar.gz,
SHA256 a1362793c103c1fdb70daf549b127c10d1faba05f447187e25c8d2fc7a5e0c9e.
Stop after local evidence checkpoint. Next: one independent Stage B acceptance
review. Stage A remains accepted; Stage B is not yet independently accepted.

2026-11-19 — Authorized focused Stage B cancellation correction. Verified clean
62563a6 in the expected repository/branch. Independent review reproduced wait_for
losing simultaneous external cancellation on Python 3.10 HTTP completion and
Python 3.11 engine-slot handoff. Start event-controlled red regressions before
production changes, then one small shared deadline operation and explicit slot
reclamation. Inspect startup/search/quit and repeated cleanup cancellation as
part of the same defect. No cloud, persistence, retry-policy or Stage C/D changes.

2026-11-19 — Cancellation correction implemented in local commit
7783e54d573fd34135c39fc6f2aea90b51ebf63f; focused independent re-review pending.
Added one 29-line wait_with_timeout function using asyncio.wait plus cancellation-
safe child drainage. Replaced the five Stage B wait_for sites. Pool reclamation
returns an acquired-but-unhanded slot exactly once. Engine cleanup receives the
original cancellation, and no longer swallows a new cancellation as a retryable
timeout. HTTP callers cannot consume a cancelled result; interrupted processes
are discarded before reuse. Retry constants, schema, locking, scoring and cloud
transitions are unchanged.

Red gates ran before production changes on both Python versions. Eight initial
race cases all failed; supplementary cases covered initializer cleanup and external
cancellation during timeout cleanup. Actual PostgreSQL reproduced one FEN commit
after the response-ready cancellation. First PG setup was correctly blocked by
the isolated-socket naming guard; renamed only the disposable verification
workspace and preserved the failed attempt. No isolation guard was weakened.

First corrected run: Python 3.11 passed 35; Python 3.10's only eight failures were
cancel(msg) assertions after awaiting a cancelled Task. A separate probe reproduced
that message loss for plain Event.wait on Python 3.10. Tests retain all assertions:
observe the original reason at the consumer boundary and require CancelledError
at the outer await. Rechecked the final exact tests against immutable read-only
baseline source overlays (Git hashes verified): 13 cases, 10 failures/2 errors/1
pass on EACH runtime. Thus the observation change does not conceal the defect.

Final corrected gates: 36/36 on Python 3.10.22 and 36/36 on Python 3.11.17;
61/61 relevant P1/PostgreSQL/Redis/ARQ checks; 1/1 real Stockfish 16.1 smoke
(search, mate/invalid values, cancellation, process exit and replacement).
Zero green failures/errors/skips. Thirteen new regression methods; gate counts
overlap. The new real PostgreSQL cancellation test now leaves zero saved scores,
zero analyzed-count increments and no checked-out sessions/held row locks.
No existing test deleted, weakened or skipped. Unrelated Stage B baseline debt
remains separately documented; no full application suite rerun.

Six changed/new Python files compile; whitespace clean. Both runtimes used
identical final sources; all 779 Python/SQL hashes match. Canonical persistence,
analysis orchestration, worker registration, retry policy, cloud transitions and
frontend source are unchanged; service scoring/progress ASTs unchanged. All
owned containers removed, no verifier active. Existing databases, queues, backups,
Neo4j and GCP untouched. No push, merge or deployment. No operation exceeded 5 min.

Handoff: docs/architecture/stage-b-cancellation-correction.md.
Evidence: docs/architecture/evidence/stage-b-cancellation-correction-2026-11-19.tar.gz
SHA256 32f4d72f5e00815edb24cb0f02d4f74bc8edf8fcb4d59002332334d4a1c42599.
Stop after the evidence checkpoint for the short independent cancellation
re-review. Stage B has not been declared accepted; no Stage C/D work begins.

2026-11-19 — Stage B formally accepted with documented limitations by focused
independent review; user authorizes coordinated C1–C3. Clean expected 5c037d8,
A/B ancestry verified. Current statusPolling already has abort, stale-response
suppression and bounded backoff. Player Workspace bypasses it; gameJobService
uses telemetry as terminal authority; Main Characters treats 202 as completion.
Ingestion returns prose only; extend result without altering canonical writes.
Native dependency setup failed on existing lock/cache state; cached Chessism web
dependencies used in an isolated /tmp source copy, preserving repository lockfile.

2026-11-19 — Coordinated Stage C completed in local d4e80765e1a1072491813916ac81408a43d80e4f.
Reused statusPolling; consolidated authoritative ARQ outcomes; replaced two Player
Workspace loops and download recovery loop; preserved job tracking on transport
failures. Automatic pipeline now requires matching missing-job payloads. Positions
preview and player-count requests own revisions/abort controllers; presentation
owns completion timers/audio. Discovery snapshots reject replacement and terminal
races, while fresh explicit requeue after failure retains accepted recovery.
Main Characters tracks create/update IDs across navigation, consumes structured
counts/FEN follow-up, and refreshes only after execution success. Ingestion returns
counts after commit without changing any writes, locks, transactions or 202 APIs.

Unchanged baseline: 346 Node22 tests, four existing appearance/navigation failures,
zero skips; 52 focused backend tests pass. Final: 351 Node22 tests with precisely
the same four failure details and no missing identities/new failures/skips; 22
mounted React lifecycle checks pass without browser errors; 60 backend tests pass.
35 new regression checks total. Three new cases fail against verified baseline
source overlays and pass after correction. Initial broader verification exposed
an omitted canceled telemetry spelling and failed-job requeue regression; corrected
both without changing their existing tests. Added mounted read-order regression.
Initial browser fixture used native Response stream scheduling; replaced only the
synthetic response body with a controlled async json() adapter for deterministic
promise ordering. All assertions retained. Initial npm/cache/assets setup attempts
are retained separately; no repository lockfile/package changes.

Production build, page boundaries, source size, four Python syntax checks and
whitespace pass. 555 baseline hashes match accepted HEAD, 564 final frontend hashes
match current files. Import transaction AST unchanged; accepted canonical database,
analysis orchestration, engine lifecycle/deadlines, cloud transitions and routers
unchanged. No PG/Stockfish/full API suites repeated without a dependency. All gates
under five minutes, all private browser/Vite processes and ephemeral containers
finished/removed. No database, backup, queues, Neo4j, production or GCP access; no
push/merge/deploy or Stage D. Independent Stage C acceptance is pending.

Handoff: docs/architecture/stage-c-completion.md.
Evidence: docs/architecture/evidence/stage-c-frontend-2026-11-19.tar.gz
SHA256 47f9d46f9fb525143ed26105135347aef03a62b2fd534604b7795ed6f5737d15.
Next action: independent Stage C acceptance review. Stop implementation.


### 2026-11-19 — Stage C correction authorization and baseline
Independent review requests corrections for swallowed archive failures and late
acknowledgments missed by mounted consumers. Verified expected repository/branch,
clean 0f3e105 and accepted A/B ancestry. All 564 frontend and four backend evidence
hashes match. Reuse that exact 351-test baseline (same four unresolved appearance/
navigation failures), 60 passing backend checks and 22 mounted checks. User has
authorized both focused chunks, local commits and synthetic verification; no
additional approval cycle or unrelated full suites. Begin A with actual downloader
and coordinator regressions; no production code modified before red reproduction.

### Stage C correction A — verified
Ten new checks exercise actual monthly HTTP download, parsing, importer and job
orchestration against HTTP MockTransport and an isolated transactional persistence
double. On reviewed code six methods reproduce defects (nine failed assertions
and one malformed-payload error, including subtests); four preservation methods
pass. Green: all 70 checks pass in 2.97s, zero failures/errors/skips. HTTP 404/503,
transport errors, malformed payloads and missing games lists now retain failed
month details and cause failed ARQ execution. Valid empty lists remain successes.

Decision: require complete requested download coverage before this attempt's import
transaction. Mixed downloads commit nothing from this attempt; earlier commits
remain unchanged. Keep normal success counts/FEN status and the existing failed
exception envelope (type/message), with no new partial-success status or consumer
interpretation. Error text includes failed months and downloaded/requested count.
Cancellation propagates. No HTTP retry policy, persistence or serializer change.
Source hashes and red/green logs retained in the corrections evidence workspace.
Next: correction B mounted reproductions and shared storage ownership.

### Stage C correction B — verified
Before production changes, 30 mounted checks reproduced six failures: late
acknowledgments missed by each of Main Characters/Player Workspace/Download New
Games; older acknowledgments replacing newer active/completed work; and a write
between initial render and subscription. The other 24 checks passed.

Added same-document notifications after persistence at gameJobService, per-key
enqueue request ownership and identity-checked completion clearing. A small
useSyncExternalStore hook reads stable serialized snapshots and closes the
render/subscription race. All three consumers subscribe to the same storage.
All enqueue producers obtain ownership before awaiting HTTP; old responses
cannot publish after a newer request/write/completion. Unmounted producers may
persist their still-owned acknowledgment without mutating their old UI. Normal
polling, authoritative outcomes, deletion navigation and matching-player refresh
remain distinct. Removed redundant Download presentation status as a busy flag.

Final mounted checks: 33/33, no runtime errors. Frontend: 357 checks, 353 pass,
the exact same four baseline appearance/navigation failures, zero skips or
cancellations. All existing test identities retained; failure blocks identical
except duration. Six new storage unit checks pass. Build, page boundaries,
source size, whitespace, Python syntax and source integrity pass.

The first broader comparison had two isolated-fixture setup problems: missing
public engine assets and an inaccessible node_modules symlink in the container.
Preserved that run, copied the unchanged public assets and mounted cached deps
read-only, then repeated the identical suite. No tests/assertions were weakened
or skipped; no application changes made to address those setup errors.

Stage A/B database, engine, cancellation, scoring and cloud implementations are
unchanged. No live services/data/backups touched. Local correction A: a6fa760.
Correction B is ready for its local commit; then archive the correction evidence
and hand off for the limited independent re-review. Stage C is not accepted.

### Stage C corrections — final handoff
Local correction commits: a6fa760 and 2675b0013f98dc62e2ea7fc8bcf05e2c1ec9cb63. Evidence archive
stage-c-corrections-2026-11-19.tar.gz, SHA256 ed8ee6ff68d97039216e11b46cd9c49d5f50e25e54e827953ca39ba40eb5e1da.
Final hashes match; no live data access or active owned verification processes.
Detailed contract choices, exact baseline debt and test limitations recorded in
docs/architecture/stage-c-corrections.md. Stop after documentation checkpoint.
Next action is the focused independent re-review; Stage C is not accepted.

### 2026-11-19 — Stage D authorization and source preparation
A/B/C are accepted; latest focused C verdict ACCEPT WITH DOCUMENTED LIMITATIONS.
Verified clean 5e12a21, expected repository/branch and accepted ancestry; all 716
recorded C source hashes match. Stage D authorizes isolated historical restore,
canonical population, actual integration and PostgreSQL-only backups. Existing
services, databases and checkpoint remain protected; no cutover/push/deployment.

Checkpoint read through an exact read-only Docker bind (not mounted in agent FS).
Archive 8.06 GB; recorded source 100.21 GB; verification.json confirms PostgreSQL
restore and counts across 197 tables. Original manifest.restore_tested=false is
a capture-time field; separate completed verification.json has restore_tested=true
and matching SHA256. Selected scale includes 1,211,156 public games, 48,060,717
moves, 77,981,967 FENs. Use resource-limited detached restore plus monitor before
inspecting actual historical mappings. No application code changed yet.

Source restore launched at 18:26 CST into new volume
chessism_stage_d_source_20261119; container
chessism-stage-d-source-restore-20261119, initial host PID 996540.
Fresh streamed archive checksum matches. Seven supervisor safety checks pass.
Confirmed active table loading, isolated network and read-only checkpoint mount.
Return control for the requested 120-second live monitor; final counts and restore
success remain unverified. Resume instructions: docs/architecture/stage-d-progress.md.

### 2026-11-20 — Recover source verification evidence
User reports completion. After Docker access was restored, confirmed the exact
source volume labels, ownership marker, PostgreSQL 15 clean shutdown and absence
of postmaster.pid. The former /tmp evidence directory is gone. The source volume
and authorized checkpoint remain intact; no original database was accessed.

Added an explicit verify-existing mode to the one-time source supervisor. It
refuses foreign, active or unclean clusters, requires the existing restricted
reader, uses read-only queries and repeats checksum/count validation without
initdb, pg_restore or SQL mutations. Shared the existing exact-count routine.
Eleven safety tests pass; syntax/whitespace pass. No broad suites or A/B/C changes.

Revalidation launched at 10:46 CST in chessism-stage-d-source-verify-20261120,
initial host PID 50956, with a 30-minute budget. Durable ignored workspace:
.local-migrations/stage-d-20261120. Its monitor replaces the display every 120s.
Confirmed supervisor running and checksum progressing; final result is pending.
Return control to user. Next: inspect all 197 counts and clean shutdown, then
representative historical mappings. Do not repeat the restore or claim D1 done.

### 2026-11-20 — Source verified; representative historical importer passes
Revalidation finished in 82.02s: all 197 counts and checkpoint checksum match;
restricted source role verified and both status/control data confirm clean shutdown.
Read-only inventories identified 152 negative-duration games, 63 incomplete archived
move sequences (possibly overlapping), 1,605 zero-move ledger-only records and
474,609 assumed-source scores. Explicit exception preservation and unattributed
score policy are documented in docs/architecture/stage-d-import.md.

Implemented fixed one-time mappings and a bounded two-cluster supervisor. No
runtime schema/adapter or A/B/C implementation changes. Canonical constraints stay
enabled, accounts are disabled, source credentials/sessions are not copied, and
raw scores remain untouched. Failed target batches roll back; earlier batches and
exception evidence remain. Partial targets cannot be resumed or silently reused.

27 real PostgreSQL checks pass (11 new + 16 accepted ingestion checks), 12.534s,
zero failures/errors/skips. Seventeen safety checks pass. The initial rollback
fixture assumed physical row order; it now places all FEN rows in one batch while
retaining the original zero-row assertion. No implementation change was needed.
The first log was overwritten after a permission-denied rename; its exact failure
and correction are separately recorded from captured tool output. Later logs remain.

Next: launch full selected-data population with a durable monitor and explicit
two-hour/140 GiB/80 GiB-free budget. Return control after confirming startup.
Full import and D2/D3 are not yet verified. No cutover/push/merge/deployment.

Population launched at 11:15 CST: chessism-stage-d-populate-20261120, host PID
146387, new target volume chessism_stage_d_target_20261120. Confirmed canonical
initialization and initial committed datasets; standard games are loading. Original
source is read-only, both databases have private sockets, and no existing service
was switched. Representative evidence archived with SHA256
be465fabaa5f5e9d44bc1671ee2a2826f7ef939fc4b354f8cd463faa92b715c8.
Return control with the durable population monitor; inspect final results when
the user reports completion. D1 population success is still pending.

### Population time budget and explicit unlimited-time authorization
First population stopped after 7,222.45 seconds including cleanup, at the configured
two-hour limit. No SQL/integrity failure was reported. Copied 1,224,601 selected games,
48,531,088 moves, openings/month ledgers and 72,060,000 of 77,981,967 FENs. Target size
was about 41.97 GB with ample disk free. Continuations and game/FEN associations were
not yet loaded. Both volume identities and clean PostgreSQL shutdown were verified;
no population containers remained. The partial target and original evidence survive.

User then instructed: "put no limit to the process i will wait for it". Removed only
the population elapsed-time cutoff; retained RAM/disk/ownership/cancellation guards.
Target logs reported checkpoints roughly 29 seconds apart. Increased only the
isolated target's WAL allowance to 16 GiB and checkpoint timeout to 15 minutes.
No duration estimate is claimed. Import data mappings and constraints are unchanged.

Eighteen safety checks pass, including no elapsed-time expiry. No redundant mapping
suite rerun; the unchanged importer retains its 27 passing PostgreSQL checks.
Fresh replacement started in chessism-stage-d-populate-20261120-retry, host PID
574582, new volume chessism_stage_d_target_20261120_retry. The earlier partial target
remains preserved. Monitor/evidence: .local-migrations/stage-d-population-20261120-retry.
Return control after startup confirmation; full population and D2/D3 remain pending.


### 2026-11-21 — D1 complete; remaining Stage D authorized
Verified branch/clean aa290e5 and accepted ancestry. Full retry ended 01:48:13 CST,
exit 0, 22 datasets / 453,671,870 committed rows; zero selected records remaining.
Counts, schema, raw-score aggregates/samples and all FEN frequencies passed.
Read-only Docker inspection confirmed expected owners, system identifiers, clean
shutdown and absent PID files for all three retained volumes; no attached running
containers. No servers restarted or volumes changed. Preserve 215 invalid-game
exceptions and 1,605 incomplete ledger records. Importer/supervisor hashes match.
Tracking now records D1 completion. User authorizes D2/D3 using a new small synthetic
stack, explicit PostgreSQL-only backup/restore and one final broader comparison.
Accepted historical evidence reused; no import, repair or full-scale refresh added.
Next: focused baseline and isolated runtime startup. No application changes yet.

D2 focused baseline: 52 checks pass, no failures/errors/skips. First setup stopped
before execution because synthetic auth settings were absent; both logs retained.
Startup initially exposed YAML flow-array quoting in tmpfs options (fixed before
any database startup). The isolated PostgreSQL/Redis/ARQ/Stockfish then started;
API needs pglast absent from the backup-only image, so use the cached Python3.10 API
image which already declares it. Cached frontend lacks graphology/sigma; install
current package-lock dependencies in a separate Stage D image. Original images and
services are unchanged. Docker internal-only networks do not publish host ports on
this host: only frontend gets a separate browser bridge; backend remains internal.

### 2026-11-21 — D2 actual integration completed; D3 backup correction started
Real private API/ARQ/Redis/PostgreSQL/Stockfish workflow: ten backend methods pass
(nine in application-third.log plus the exact frozen-preview rerun after supplying
the private empty Syzygy directory). Full-app Firefox: 23 checkpoints, no runtime
errors. Analytics/research and actual ARQ Parquet export: two further checks pass.
Only demonstrated runtime defect: Dockerfile omitted stockfish_core; reproduced
ModuleNotFoundError, added COPY, current application packaging smoke passes offline.
See stage-d-integration.md for exact setup failures and evidence limits.
D3 red gate: eight new tests produce one failure/four errors, reproducing graph
coupling and empty/partial restore rejection. Baseline application source unchanged
for this red run. Implement explicit scope and preserve older graph recovery points.
No historical volume, backup, existing service or production data accessed.

### 2026-12-01 — Resume verified; D3 backup correction passes focused gates
Repository/branch/HEAD match 35eb296; only authorized backup changes remain. Docker
was unavailable; user started it. All prior disposable containers are stopped.
All backup application files and frontend page/API adapter match tested snapshots.
57 distinct focused unit checks and four real PG15 methods pass; six browser
checkpoints pass without sending real backup requests. See stage-d-backup.md for
red evidence, full/empty/partial restore checks and retained fixture failures.
Explicit scope removes graph dependency only for PostgreSQL mode. New format 5
records components; legacy recovery contracts remain valid. Empty projections are
valid, missing/negative/inconsistent coverage is not. Restore guards reject existing
databases and wrong sockets. Retention preserves older graph recovery points.
No canonical schema, scores, ingestion/analysis or accepted A/B/C behavior changed.
Next: one broader baseline comparison/build and final handoff; no formal acceptance.

Final comparison launched 2026-12-01, supervisor PID 43942.
Workspace: .local-migrations/stage-d-final-20261201. Confirmed baseline API
container running on its private internal Redis network. Baseline aa290e5 matches
all saved source bytes; candidate 424d47e is an immutable sanitized snapshot.
Worker sources match baseline exactly. Six phases: baseline/current API suites,
worker suite including small real-Stockfish checks, baseline/current frontend
tests, frontend production build. Built-in opt-in skips are recorded unchanged,
not suppressed. Full failures/errors and identities are saved for comparison.
Monitor refreshes one screen every 120 seconds and sounds at termination.
Return control; do not claim Stage D complete before inspecting comparison and
cleanup records. Old D2 stack removed; only owned final verification resources run.

### 2026-12-01 — Final verifier hang diagnosed and stopped
User reported over three hours in phase 1. Temporary suite_runner.py lacked a
__main__ guard; spawn children reran all discovery, overwrote partial reports and
left the parent waiting. This is an agent-created verification harness defect,
not application progress or a valid baseline. All invalid logs/results are retained
in stage-d-final-20261201/evidence/invalid-launcher-attempt.
SIGINT and SIGTERM did not release the hung process. Inspected ownership, all
mounts and processes: only readonly source, writable temporary evidence and
ephemeral Redis; no PG connections or database volumes. Terminated only that test
container; cleanup.json confirms Redis/network cleanup with no errors.
Corrected entry guard, added Docker init and heartbeat/current-test reporting.
No application tests were altered. Verify multiprocessing regression first, then
retry the still-required one valid broader comparison. Historical data untouched.

### 2026-12-01 — D3 final comparison reviewed; Stage D implementation complete
Valid immutable baseline aa290e5 versus candidate 424d47e: API 1,337 versus 1,348
tests, same one failure/four errors/238 opt-in skips; all 11 added tests pass.
Two import errors were environmental: 12 cancellation checks pass with the existing
worker-test import path, and four cloud-read recovery checks pass in the cached
controller dependency image, offline. The remaining baseline debt is one assertion
failure and two fixture errors, documented with exact identities/traces.

Frontend 357 tests in each snapshot, same four failure records, no skips. Three are
existing appearance failures. The fourth was the verifier's missing root Compose
file; that exact navigation test passes on both complete snapshots. This corrects
the earlier classification of all four as application debt. Production build,
frontend boundaries and source-size checks pass; large-bundle warning retained.
Worker main run: 272 collected, 268 pass, two dependency import errors, two existing
opt-in skips. Only the two failed modules were rerun in the cached API dependency
image: 17 collected, 16 pass, one existing forced-restart opt-in skip. Combined:
287 distinct tests, 284 pass, three existing opt-in skips, no unresolved failure or
error. Worker source is byte-identical to baseline. No cloud resources contacted.

Additional temporary harness mistakes are retained, not presented as passes:
unittest test.id attribute collision, report-directory permissions, incomplete
frontend file layout and a coordinator reaching comparison before the separately
running frontend report finished. All final reports were subsequently complete.
Saved-result comparison now passes; no application tests/assertions were changed.
All 1,627 non-documentation hashes match the tested candidate. Python syntax and
Git whitespace checks pass. No valid broad suite was repeated merely for ceremony.

D2/D3 evidence, red failures, invalid attempts, exact baseline traces, source hashes,
scripts and cleanup records are archived at
docs/architecture/evidence/stage-d-completion-2026-12-01.tar.gz, SHA256
137499b3c23fa79b8bd5f933b958b9d5315184978dd2c36336d6f7659873f4d5.
Metadata includes the complete Stage D changed-file and local-commit inventory.
All owned Stage D test containers/networks are removed. No task supervisor remains;
the monitor reports finished. All three historical volumes retain expected names
and labels, with no running mounts. No database/backup restart, reimport, historical
summary rebuild, production change, push, merge or deployment occurred in D2/D3.

Completion handoff: docs/architecture/stage-d-completion.md. D1/D2/D3 implementation
and verification are complete. Stage D is NOT formally accepted; the next action
is the user's independent acceptance review. Stop implementation at this checkpoint.

### 2026-12-01 — Independent acceptance recorded; architectural project CLOSED
The final independent reviewer formally ACCEPTED WITH DOCUMENTED LIMITATIONS
Stage D and the Chessism V1 architectural refactor at 3486d94. The user confirmed
acceptance and authorized documentation-only closure. Verified repository, branch,
HEAD and clean working tree at that checkpoint before editing. Stage A: Accepted;
Stage B: Accepted; Stage C: Accepted; Stage D: Accepted with documented limitations.
All nine original architectural findings are resolved. No blocking defect remains.

Reporting correction to the previous entry: worker evidence contains 287 executions
(284 passing executions, three existing opt-in skips), not 287 distinct tests.
There are 272 unique identities: 269 passed and three skipped; fifteen discoveries
repeat tests. The original stalled launcher ended unsuccessfully, and the last
supervisor retry exited 1 before aggregation. Later comparison success and the
monitor's exit_code 0 describe the aggregate review disposition, not a successful
supervisor process exit or an entirely passing broad suite. Earlier log entries,
raw results, status files, metadata and archives remain unchanged.

Updated the plan's current-state banner, manifest and stage handoffs. Historical
plans and pending-review statements are retained as history, superseded by closure.
Closure record and skills evaluation: docs/architecture/refactor-closure.md.
Separate proposed operational work: docs/architecture/chessism-v1-operational-handoff.md.
The handoff covers GitHub integration, a separately authorized activation copy,
summary rebuilding, account provisioning, deployment dependencies, backup/rollback
and focused environment checks. None of those actions has been performed or
authorized by this closure. Current Compose mounts/dependencies require explicit
operational review; acceptance is not permission to start the whole Compose stack.

Only documentation/tracking changed. No application changes, tests, service startup,
database/volume/backup modifications, push, merge, deployment or cutover. The user's
explicit closure restriction supersedes the architectural-refactor skill's routine
test-running steps. One local documentation commit records closure. Stop here;
there is no next architectural implementation or acceptance cycle.
