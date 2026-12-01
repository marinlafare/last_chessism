# Chessism V1 architectural refactor — closed

Recorded December 1, 2026, America/Mexico_City. Repository:
`/home/jon/Desktop/workshop/last_chessism`; branch
`refactor/p1-analysis-failure-propagation`. Accepted checkpoint:
`3486d94095947822329ccec60bb8782519a24f9a`.

The final independent review formally **ACCEPTED WITH DOCUMENTED LIMITATIONS**
Stage D and the complete Chessism V1 architectural refactor. The user confirmed
acceptance and authorized this documentation-only closure. No blocking defects
remain. The architectural project is **complete and closed**.

| Stage | Final status |
| --- | --- |
| A — Canonical persistence | Accepted |
| B — Analysis execution and cloud dependencies | Accepted |
| C — Frontend state | Accepted |
| D — Integration and selected historical population | Accepted with documented limitations |

Earlier stage limitations and baseline testing debt remain documented; acceptance
does not assert that every broad-suite test passes or every environment was tested.
This record supersedes historical pending-review instructions in earlier handoffs.

## Original findings

| Finding | Final status | Resolution |
| --- | --- | --- |
| P1 #1 — Database failures reported as analysis success | Resolved | Exceptions reach ARQ; guarded cleanup, attempt isolation and authoritative frontend outcomes preserved. |
| P1 #2 — Unbounded engine retries and disabled timeouts | Resolved | Shared finite retries/deadlines and explicit engine/resource ownership. |
| P1 #3 — Duplicated polling and jobs lost after transient errors | Resolved | Shared polling, retry recovery and observable persistent tracking. |
| P2 #4 — Oversized mixed-responsibility `ask_db.py` | Resolved | Removed; cohesive canonical persistence modules own the required reads/writes. |
| P2 #5 — Generic `DBInterface` with special cases | Resolved | Removed without another generic repository framework; transaction ownership is explicit. |
| P2 #6 — Oversized Positions controller and stale previews | Resolved | Separate responsibilities, selection revisions and single-use frozen plans. |
| P2 #7 — Cloud-controller circular imports | Resolved | Shared durable transitions remove reverse coordinator dependencies. |
| P2 #8 — Main Characters message-based outcomes | Resolved | Structured committed counts and authoritative job success/failure. |
| P3 #9 — Duplicated analytics queries | Resolved | Shared canonical sources, coverage calculations and focused readers. |

## Reporting corrections and preserved evidence

Worker verification comprises **287 executions**, including duplicate discoveries,
and **272 unique test identities**. There were 284 passing executions and three
existing opt-in skips; by unique identity, 269 passed and three were skipped.
Fifteen discoveries repeated tests. No unresolved worker failure/error remains
after the documented dependency followups. This corrects the previous wording
“287 distinct tests”; it does not alter the results.

The original stalled verification launcher ended unsuccessfully. Its last retry
also exited 1 before complete aggregation (`Missing TAP summary: web-current-tests`).
The later saved-result comparison passed after the component reports were available.
The monitor's later `exit_code: 0` is an aggregate review disposition, **not the
supervisor's successful process exit** and not a claim that all application tests
passed. Process outcomes, comparison success and architectural acceptance are
separate records.

All archives, raw logs, result JSON, status files and source hashes remain unchanged.
The append-only refactor log retains its old statements and adds these corrections.
The pre-review metadata's count and pending-acceptance fields remain historical;
this closure record and the corrected narrative supply their current interpretation.

- [Stage D completion and exact baseline debt](stage-d-completion.md)
- [Immutable completion metadata](evidence/stage-d-completion-2026-12-01.json)
- [Immutable completion archive](evidence/stage-d-completion-2026-12-01.tar.gz), SHA256
  `137499b3c23fa79b8bd5f933b958b9d5315184978dd2c36336d6f7659873f4d5`
- [Historical population evidence](evidence/stage-d-population-2026-11-21.json)

## Architectural-skills evaluation

**Clean Architecture:** responsibilities became clearer: one canonical PostgreSQL
contract, operation-owned transactions, bounded engine orchestration, durable cloud
transitions outside the coordinator and frontend interpretation based on server
outcomes. Concrete persistence dependencies remain where useful; a new layer for
every function was unnecessary. Evidence includes removal of runtime storage
profiles and `DBInterface`, the A/B/C acceptance corrections and D2 integration.

**Kent Beck:** removal of `ask_db.py`, obsolete storage alternatives, generic
interfaces and duplicate polling/query mechanisms reduced unnecessary complexity.
The backup correction uses a small explicit component contract; the packaging fix
adds one missing COPY. Focused tests make ownership, failure and cancellation rules
visible. No speculative scoring or repository framework was introduced.

**Architectural-refactor:** local checkpoints, explicit plans, source hashes and
preserved red/green evidence enabled recovery across interrupted sessions and
supported independent acceptance. Independent A–C reviews required three correction
rounds addressing four findings: integer overflow, a cancellation race, incomplete
archive success and lost late job acknowledgments. Earlier P1 reviews also exposed
cleanup and attempt-isolation defects. D2 caught the missing `stockfish_core`
packaging; D3 corrected the two planned backup limitations.

The process also imposed avoidable overhead: Stage A's incomplete caller inventory
caused extra conversion gates, and a custom verifier's missing multiprocessing guard
caused a three-hour stall followed by reporting/layout repairs. Stage-based scope
and reuse of source-identical evidence were helpful; a new verification framework
and redundant gates were not.

For future projects:

1. Use standard test runners with a small explicit invocation; smoke-test imports,
   multiprocessing and result output before a long launch.
2. Run focused regressions for concrete changes, real boundary tests where needed,
   and one broader baseline comparison at the stage boundary. Reuse valid evidence.
3. Preserve immutable per-attempt commands, environment identities, source hashes,
   stdout/stderr and actual exit codes. Write aggregate comparison/acceptance records
   separately; never overwrite a failed process result with an aggregate success.
4. Report executions and unique identities separately. Keep skips and baseline debt
   explicit. Request correction rounds only for demonstrated material problems.
5. Maintain a concise current-state record with links to historical evidence. Do not
   let old pending-review instructions or mechanical skill gates restart closed work.

## Closure boundary

Known baseline API/appearance failures, existing opt-in skips, the frontend bundle
warning and unverified production/cloud/physical-backup environments are documented
limitations or unrelated debt, not unfinished architectural findings.

The historical import is complete; derived summaries and disabled imported accounts
still require operational preparation before activation. GitHub integration,
deployment, database activation and cutover are **not authorized by acceptance**.
See [the separate operational handoff](chessism-v1-operational-handoff.md).

This closure changes documentation/tracking only. No application code, test results,
database, preserved volume, backup or service is changed. No tests, push, merge,
deployment or cutover are performed. One local documentation commit records closure;
its identity is the commit that introduces this file. Stop architectural work here.
