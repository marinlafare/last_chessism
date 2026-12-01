# Stage D isolated application verification

The historical import is complete and frozen. This harness uses a new PostgreSQL
15 tmpfs cluster, Redis, real ARQ workers, Stockfish 16.1, API and the full frontend.
Only Chess.com responses are supplied by a private HTTP fixture. GCP is unavailable.
It neither attaches historical volumes nor reads the application `.env`.

## Reproduce on the verification host

Use the named cached image digests in `dev_tools/compose.stage-d.yml`. The frontend
dependency image is built from the current lockfile with
`dev_tools/Dockerfile.stage-d-web`; the build context contains only that Dockerfile
and `chessism_web/package{,-lock}.json`, tagged `chessism-stage-d-web:20261121`.
Then, from the authorized repository:

```sh
python3 scripts/stage_d_integration.py prepare
python3 scripts/stage_d_integration.py start
python3 scripts/stage_d_integration.py status
docker --host unix:///var/run/docker.sock exec chessism-stage-d-integration-20261121-api-1 python3 -B -m unittest tests.check_stage_d_application -v
node chessism_web/scripts/test-stage-d-browser.mjs
docker --host unix:///var/run/docker.sock exec chessism-stage-d-integration-20261121-api-1 python3 -B -m unittest tests.check_stage_d_reads -v
python3 scripts/stage_d_integration.py stop
```

Wait for initialization/API startup before the first test. The first backend test
asserts an empty corpus: this sequence runs once per new disposable environment.
`stop` removes only this labeled Compose project and its tmpfs data. `prepare`
and `start` refuse existing containers instead of silently resetting them. The
frontend is loopback-only at `127.0.0.1:16789`; all backend networking is internal.
Firefox uses a fresh temporary profile. The empty private `/syzygy` directory
permits the no-endgame fixture; real tablebase files are not verified.

## D2 evidence — 2026-11-21

Ignored raw evidence: `.local-migrations/stage-d-integration-20261121/evidence/`.

- Unchanged `aa290e5` baseline: 52 focused import/backup checks passed.
- `application-third.log`: 9/10 backend integration methods passed. The remaining
  frozen-preview test failed because the harness omitted `/syzygy`. Adding an
  empty private mount, matching the runtime directory contract, made that exact
  test pass (`application-frozen-preview.log`, 1/1). No scoring assertion changed.
- `browser-first.log`: 23 browser checkpoints passed, zero runtime errors. Actual
  login, real ingestion/ARQ success and failure, one controlled transient polling
  outage, navigation restoration, selection invalidation and frozen-plan analysis.
  Completion asserts the exact rendered job phase, not surrounding text.
- `application-reads-first.log`: 2/2 passed. Actual paginated analytics, research
  preview and saved account attribution; actual export ARQ worker, Parquet bytes
  and checksum, extreme raw scores, idempotent admission, client isolation/revocation.
- A cached API image lacks `stockfish_core` (`api-image-core-baseline.log`). The
  root Dockerfile likewise omitted that package. Added its COPY instruction.
  Offline build using the current Dockerfile's application-copy section and cached
  dependencies imports both API and worker successfully (`api-packaging-fixed-3.log`).
  This verifies application packaging, not a fresh download of all dependencies.

Earlier setup attempts are retained, not counted as passes: missing synthetic auth
settings; unquoted YAML tmpfs commas; backup-image parser dependency; stale frontend
dependencies; internal-only network port publishing; required `rapid` API parameter;
Docker FROM image-ID syntax and missing smoke-build auth settings. The corrected
environment uses declared dependencies, not weakened application checks.

No production GCP, actual remote Chess.com, CUDA/GPU, live Syzygy, large historical
summary rebuild, or historical-target activation is claimed. Accepted A/B/C
regressions cover deterministic retry/deadline/cancellation races. The final comparison
supplements that evidence; see [the completion handoff](stage-d-completion.md).

D3 and the broader comparison are complete. The raw evidence is retained in
`evidence/stage-d-completion-2026-12-01.tar.gz`; the disposable stack has been removed.
Stage D was formally accepted with documented limitations at `3486d94` on December 1,
2026. See [the closure record](refactor-closure.md); no further architectural
verification cycle is pending.
