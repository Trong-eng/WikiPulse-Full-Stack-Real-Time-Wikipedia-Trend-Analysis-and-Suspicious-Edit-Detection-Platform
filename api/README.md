# Serving API — Nhân

The API serves the rows Spark writes into Cassandra. It never seeds serving data.

Run `python -m api.app.init_db` to create the configured `CASSANDRA_KEYSPACE` and tables.
Initialization retries Cassandra readiness at most 30 times, then exits with an error.
The Compose init service runs this command before the API and Spark services start.

Run `uvicorn api.app.main:app --host 0.0.0.0 --port 8000`. Settings come from the shared
environment configuration. Cassandra connections open during the application lifespan
and close on shutdown; importing the API opens no connection. An unavailable dependency
returns HTTP 503 and can recover when Cassandra returns.

| Endpoint | Query parameters |
|---|---|
| `GET /health` | — (503 while Cassandra is not ready) |
| `GET /api/v1/activity` | `wiki`, `window` (window_start), `limit` 1–100 |
| `GET /api/v1/activity/range` | `wiki`, `start`, `end`: timezone-aware, minute-aligned, `[start,end)`, at most 120 minutes |
| `GET /api/v1/trends` | `wiki`, `window` (5-minute window_start; latest when omitted), `limit` 1–100 |
| `GET /api/v1/suspicious-edits` | `wiki`, `window`, `minutes` 1–15 (default 5), `min_score` 0–100, `limit` 1–100, `include_bots` (default true), `risk_reason` optional (`LARGE_DELETION`, `REVERT_PATTERN`, `ANONYMOUS_EDIT`) |
| `GET /api/v1/events/{event_id}` | — (404 `EVENT_NOT_FOUND` when absent) |
| `GET /api/v2/trends` | `wiki`, `duration_minutes` 5/15/30/60, `window_start` optional, `namespace` optional, `limit` 1–100 |
| `GET /api/v2/trends/page-activity` | `wiki`, 1–5 repeated `page_key`, UTC minute-aligned `start`/`end` ([start,end), at most 60 minutes) |
| `GET /api/v2/history/continuous-pages-scope` | `wiki`; policy-2 scope, T_x and generation |
| `GET /api/v2/history/continuous-pages` | `wiki`, UTC `start`/`end` ([start,end), at most 24 calendar months), `limit` 1–100; observed page ranking |
| `GET /api/v2/history/continuous-revisions` | `wiki`, UTC `start`/`end` ([start,end)), `period=minute/5min/15min/hour/day/week/month` (default day), at most 733 buckets |

Hourly charts use `GET /api/v2/hourly/overview` and `/api/v2/hourly/trending` with `wiki` and `hours=2|4|8|16|24`. Trending also accepts `namespace` and `limit` and returns per-page hourly points. The two endpoints use the same published Silver snapshot in Cassandra. Overview returns current hourly rows in `data` and the immediately preceding equal window in `previous_data`; unobserved hours are omitted in both.

The v2 ranking filters namespace before Top-N and remains provisional. Page-activity returns only observed minute rows; missing rows are unknown, not zero. The backing minute table expires 24 hours after each write/upsert, not event time.

The continuity page ranking reads canonical revisions, page IDs, T_x and generation
from one committed SQLite or PostgreSQL snapshot. It returns observed,
indexed and missing-page-ID counts; only identified revisions enter the ranking.
It does not claim that observations after T_x are complete. Conflicts, blocks, or
fences protecting data before T_x return 503. A fence beginning at T_x does not
block observed counts, because the unfinished interval is not represented as Full.
Long ranges on large wikis can be slow: a direct 12-month enwiki benchmark exceeded
one minute.

On EKS, provide `HISTORY_CONTINUITY_POLICY2_POSTGRES` through a Secret. Its value is
a JSON object mapping each selected wiki to `{"dsn":"<reader DSN>","schema":"<wiki schema>"}`.
Ohio selects both enwiki and viwiki. The map selects PostgreSQL per wiki on
`continuous-pages-scope`, `continuous-pages` and `continuous-revisions` under
`/api/v2/history`. The database role needs SELECT on the dashboard views in its
own schema. Each request uses a repeatable, read-only transaction. An inaccessible
database or an unsafe snapshot returns 503. A revisions query extending past T_x
also returns 503 when the collector observations have not been synced within 120 seconds.
Local wikis can still use `HISTORY_CONTINUITY_DATABASES`.

Minute and hour buckets start on UTC boundaries. The first and last intervals
may cover only part of a bucket. A Gap keeps its observed count and returns
`revision_count: null`. Publication, frozen continuity and the v1 reader keep
their existing periods.

Suspicious edit score, bot and reason filters are applied before ranking and `limit`. The 5,000-row
read capacity applies before these filters. Omitting either new filter preserves legacy behavior.

`wiki` defaults to `enwiki` and must be in `WIKI_ALLOWLIST`; `window` must carry a timezone.
Responses use UTC timestamps. Empty results return HTTP 200 with `data: []`. Every error is
`{"detail": {"code", "message", ...}}`: 422 `INVALID_QUERY` (with `fields`), 404
`EVENT_NOT_FOUND`, 503 `DEPENDENCY_UNAVAILABLE` (with `source`) or 503 `CAPACITY_EXCEEDED`.
The range endpoint returns existing one-minute activity rows newest-first using the activity
envelope; absent minutes are not synthesized and existing rows remain provisional. A row that
does not represent a unique aligned one-minute window or exceeds the bound fails the request.
Payloads are specified in `docs/contracts.md`; OpenAPI is at `/docs`. The published schema
is committed as `api/openapi.json`; a regression test fails when the app drifts from it.
After an intended change, regenerate it in the same PR as the contract update:
`UPDATE_OPENAPI=1 .venv/bin/python -m pytest api/tests/test_regression.py`.

Trends, suspicious edits and event detail have rows only when Spark runs with
`SPARK_ANALYTICS_SINK=cassandra`; with the default `parquet` they return empty data and 404.

Run `.venv/bin/python -m pytest api/tests -q` for the API/store/schema contract tests.
The Cassandra driver connection is the external boundary replaced in unit tests. Tests
marked `integration` run against a real node:

```bash
docker run -d --name wikipulse-it -p 127.0.0.1:19042:9042 cassandra:4.1.8
CASSANDRA_IT_HOST=127.0.0.1 CASSANDRA_IT_PORT=19042 .venv/bin/python -m pytest -m integration api/tests
```

## Revision history (opt-in local demo)

The approved [history contract](../docs/contracts.md#phục-vụ-revision-lịch-sử-plan-con-5)
adds three read-only endpoints, independently of Cassandra readiness:

| Endpoint | Query parameters |
|---|---|
| `GET /api/v1/history/revisions` | required `wiki`; paired optional `start`, `end`; `period=day/week/month` (default day) |
| `GET /api/v1/history/pages` | required `wiki`, `start`, `end`; `limit=1..100` (default 20); observed eligible revisions ranked by page ID |
| `GET /api/v1/history/coverage` | required `wiki`; paired optional `start`, `end` |
| `GET /api/v1/history/recovery-jobs` | required `wiki`, `start`, `end`; `limit=1..100` (default 20), `has_more` |

Install optional batch dependencies with
`.venv\Scripts\python -m pip install -r ingestion/collector/requirements-history.txt`.
Set `HISTORY_PUBLICATIONS` to a JSON object mapping wiki to
`{"directory":"<immutable-publication-directory>","version_id":"<expected-sha256>","dataset_kind":"observed"}`.
Use `replay_fixture` for synthetic REPLAY data, never `observed`.
Optional `HISTORY_RECOVERY_DB` points to an existing SQLite recovery registry (v1 or v2); API
opens it read-only and never creates or migrates it. Job completion does not establish coverage.
These variables are API-only in this demo; shared Settings/Compose integration remains separate.

For historical page rankings, set `HISTORY_PAGE_INDEXES` to a JSON object mapping wiki to
an existing SQLite index built for the selected publication version. The API opens it
read-only, validates wiki/version/bounds and compares daily totals with the publication.
Missing page IDs are counted separately; the ranking is not a trend score. A missing or
incompatible index returns 503 with source `page_index` without affecting other endpoints.

Experimental opt-in `HISTORY_PAGE_ROLLUPS` is a JSON map from wiki to
`{"path":"<rollup.sqlite>","source_sha256":"<sha256>","rollup_sha256":"<sha256>"}`.
It requires that wiki's existing `HISTORY_PAGE_INDEXES` entry and a rollup built from the
same version-bound immutable daily index with `history_page_rollup.build_rollup`. The API
validates both hashes and identities once at startup; each request opens its own read-only
connections and checks file fingerprints. A selected but missing, modified or incompatible
rollup makes that wiki's ranking return 503; it never silently falls back. Unselected wikis
continue using the existing daily index. The rollup is a frozen publication optimization,
not a continuity index, T_x update or proof of source completeness. Use a private immutable
directory; file metadata checks are not a defense against an adversarial writer.

Each version is copied into a bounded private temporary snapshot and fully verified once at
process startup; the decoded daily counts and verifier use the same private files. The temporary
copy is removed after loading, while daily counts and whitelisted metadata stay frozen in memory.
GET does not rescan publication files. To select another version,
change the explicit configuration and reload the isolated API process. No auto-latest or HTTP
path selection. Before full verification, caps are manifest 1 MiB, three Parquets 32 GiB total,
revisions 180,000,000 rows, observations 360,000,000 rows, sources 32, daily rows 800, counts 4 MiB.
Counts metadata and schema are checked before decoding, with at most 2,400 rows across periods.
Responses allow at most 800 buckets or 200 coverage segments; excess returns
503 `CAPACITY_EXCEEDED`, never partial success. The row and byte caps are 24-month planning limits
extrapolated from the observed 25-day enwiki bridge (4,783,680 revision keys) and the October
enwiki monthly snapshot sample (1,032,534 rows): 139.9M bridge + 24.8M snapshots = about 164.7M revisions, rounded
to 180M; observations are capped at 2x revisions. The 32 GiB Parquet cap doubles the prior 16 GiB
planning cap. The 12-month dump manifest records `expected_bytes=7,339,974,354` while its status is
`downloaded_not_reconciled`; doubling gives 14,679,948,708 expected compressed bytes (13.67 GiB),
but compressed dump size does not predict Parquet size. These are planning limits, not a measured
24-month publication, startup-time guarantee, or coverage certification. Loading copies the
publication to a temporary directory, so allow up to another 32 GiB of free temporary disk.

Ranges are timezone-aware `[start,end)` UTC, nonempty, at most 24 calendar months, wholly
inside the selected publication. Omitting both bounds uses its full scope. Each bound must
be UTC midnight or the corresponding publication bound. Intraday slices return
422 `INVALID_QUERY`. Weeks start Monday UTC; months are calendar months; partial buckets
carry clipped interval bounds. Missing wiki selection returns 404 `HISTORY_NOT_FOUND`;
invalid/missing/corrupt sources return 503 `DEPENDENCY_UNAVAILABLE` with source
`revision_batch` or `recovery_registry`, without paths or raw exception details.

Counts represent observed eligible revisions, not all SSE events or complete-source totals.
Zero is an observed count; absence/error is unknown. Coverage remains `unverified` or `gap`,
with frozen evidence, even after recovery jobs complete. Provenance corrections apply to
the whole publication. Current public visibility is not rechecked by these endpoints.
The separate registry reader uses SQLite `mode=ro`, query_only, a consistent read transaction
and a 2-second total budget; it never invokes the recovery writer or resets running jobs.
Registry outage does not prevent revision/coverage responses.

Isolated example (choose free ports; leaves running services alone):

```powershell
$env:HISTORY_PUBLICATIONS = '{"viwiki":{"directory":"E:\\data\\wikipulse\\revision-batches\\<version>","version_id":"<version>","dataset_kind":"observed"}}'
.venv\Scripts\python -m uvicorn api.app.main:app --host 127.0.0.1 --port 18081
```

In a second terminal set `DASHBOARD_API_URL=http://127.0.0.1:18081`, then run
`.venv\Scripts\python -m streamlit run dashboard/app.py --server.address 127.0.0.1 --server.port 8502`.
Select **Lịch sử revision**. Existing LIVE services need no restart.

Reproduce backend history tests:
`.venv\Scripts\python -m pytest api/tests/test_history.py -q`.

## Revision continuity (separate opt-in reader)

This consumer implements the continuity draft associated with BL-THANH-58 and
[the API plan](../docs/plans/thanh-tx-continuity-api.md). This implementation and its
technical checks do not record human producer/consumer approval of that draft.
Publication readers and their frozen unverified/gap schemas retain their existing behavior.

| Endpoint | Required query | Optional query |
|---|---|---|
| GET /api/v1/history/continuity | wiki, start, end | none |
| GET /api/v1/history/continuous-revisions | wiki, start, end | period=day/week/month (default day) |

Set HISTORY_CONTINUITY_DATABASES to a nonempty JSON object mapping allowlisted wiki
names to existing continuity SQLite paths. For example, in an isolated API process:

    $env:HISTORY_CONTINUITY_DATABASES = '{"enwiki":"E:\\data\\wikipulse\\continuity\\enwiki.sqlite","viwiki":"E:\\data\\wikipulse\\continuity\\viwiki.sqlite"}'
    .venv\Scripts\python -m uvicorn api.app.main:app --host 127.0.0.1 --port 18089

Draft local scope locator: `GET /api/v2/history/continuity-scope?wiki=enwiki` reads the
same SQLite selection and returns the snapshot's `scope_start`, `tx`, `as_of`, generation
and policy version. It returns 503 while fenced or conflicted and sets `Cache-Control:
no-store` on success and errors. It does not return history counts, prove upstream
completeness, or prevent a fence appearing after the snapshot; the next history request
must validate independently. PostgreSQL is not supported by this endpoint. The endpoint
is not yet rolled out; see [contract draft](../docs/contracts.md).

Alternatively, the opt-in EKS draft supports `HISTORY_CONTINUITY_POSTGRES_DSN` for a
single producer-managed PostgreSQL database containing per-wiki state. Supply the DSN
through a Kubernetes Secret or other protected environment; do not put credentials in
the repository or logs. Do not configure both variables: ambiguous configuration
returns 503. PostgreSQL queries use one REPEATABLE READ, READ ONLY transaction for
state, fence, counts and segments. Missing/corrupt tables and connection errors return
503 without connection details. This adapter does not migrate or certify data.

### Frozen snapshot API prototype (not enabled for EKS)

`GET /api/v2/history/frozen-continuity` and `frozen-continuous-revisions` are separate
from v1. Opt in with trusted `HISTORY_FROZEN_SNAPSHOTS` JSON mapping wiki to
`{path, receipt, receipt_sha256}`, and `HISTORY_FROZEN_SNAPSHOTS_SHA256` holding the
SHA-256 of the canonical selection JSON (`sort_keys=True`, separators `(',', ':')`).
The independently trusted receipt digest must match the producer capture receipt;
an operator must protect both trusted selection and its digest against replacement.
Do not construct capture cutoff from `backup_started_at`: only a receipt from the
producer that records bounds around the pinned read is eligible.

The response labels the source `frozen`, supplies capture bounds and server time,
and treats `snapshot_cutoff` only as an event-time upper bound. State was captured
within the bounds, not necessarily at cutoff; `snapshot_backfill_lag_seconds` is
cutoff minus T_x, not the current LIVE lag. Queries past cutoff are rejected. Missing
or mismatched metadata/hash, future capture, fence, conflict, WAL/journal sidecar or
changed snapshot return 503. The v1 contract and its server-time `as_of` remain intact.

This prototype hashes the entire snapshot before and after **each request**. This is
expensive for enwiki and assumes the selection is on trusted read-only storage; do not
enable it in EKS until independent review, producer/consumer contract approval, an
immutable-copy design and realistic EBS performance/load tests are complete.
Both frozen v2 routes share one nonblocking slot per API **process**; a concurrent
request gets HTTP 503 `CAPACITY_EXCEEDED`. A cancelled client does not free that slot
until its worker finishes. `HISTORY_FROZEN_MAX_CONCURRENCY` defaults to `1` and currently
accepts only `1`; any other value fails closed. Multiple processes or replicas each
have their own slot, so do not scale them or claim a cluster-wide limit without an
independent shared coordinator. The proposed rollout uses a separate frozen API pod
with exactly one replica and `uvicorn --workers 1`; LIVE v1 stays on its own pod and
does not use this slot. Invalid request parameters, scope or cutoff are rejected
before acquiring the slot or hashing. Benchmark LIVE under competing frozen load
before activating the proposed rollout.

Replace the example paths with the producer's existing databases and select a free
port before starting. Query the selected process using URL-encoded ISO bounds:

    curl.exe --get http://127.0.0.1:18089/api/v1/history/continuity --data-urlencode wiki=enwiki --data-urlencode start=2026-11-01T00:00:00Z --data-urlencode end=2026-11-01T01:00:00Z
    curl.exe --get http://127.0.0.1:18089/api/v1/history/continuous-revisions --data-urlencode wiki=enwiki --data-urlencode start=2026-11-01T00:00:00Z --data-urlencode end=2026-11-01T01:00:00Z --data-urlencode period=day


The reader captures this configuration during startup. It opens a fresh
ContinuityStore(path, readonly=True) per request, so later committed worker progress
is visible without restarting the API. Each read/series call supplies one SQLite
snapshot for tx, counts, segments and generation. No writer, bootstrap, observe,
commit_interval, reset, schema creation or migration is invoked by the API.
Counts use transactionally maintained minute totals for complete minutes and the
revision time index for partial-minute boundaries, preserving exact [start,end)
bounds, including fractional seconds. Standalone store counts also pin a read
transaction; concurrent commits become visible on the next call.
Use database files created by the continuity producer; the reader cannot turn a
publication Parquet file or recovery registry into continuity state. When mounting
a writer's SQLite database, preserve access to its WAL/SHM sidecars; do not copy
only the main database file while a writer is active.

Bounds are required ISO timestamps with an explicit timezone, normalized to UTC.
The query is [start,end), with scope_start <= start < end <= as_of. The server fixes
UTC as_of once per request; clients cannot supply as_of or filesystem paths.
Lag consistency permits at most one microsecond of absolute floating-point rounding
error between epoch subtraction and datetime subtraction, with zero relative tolerance.
Unknown and duplicate query parameters are rejected. Queries allow intraday slices,
at most 24 calendar months (February 29 anniversaries clamp to February 28), at most
100,000 continuity segments and at most 733 calendar buckets. The store's current
range/segment limit raises ValueError and maps to 422 INVALID_QUERY; results are
never truncated. These caps bound requested/output scope, not a latency guarantee
or a measured 24-month LIVE capacity claim.

Both responses contain wiki, scope_start, tx, as_of, lag_seconds, policy_version=1,
generation, revision_count, conflict_count and segments with start/end/status.
revision_count counts observed canonical keys in the requested range; conflict_count
is the store's wiki-wide conflict count. full denotes the project's continuity policy
before tx, not absolute source completeness or publication verification. Beyond tx,
data denotes an observed minute and gap denotes no observation; gap does not prove
an event was lost. Segments clip at the requested bounds and tx.

The series response also includes period and data with bucket_start, bucket_end,
interval_start, interval_end, revision_count, observed_revision_count and coverage=full/data/gap.
Weeks begin Monday UTC; months follow the UTC calendar. Interval bounds clip partial buckets.
The most conservative overlapping segment determines coverage: gap wins over data, and
data wins over full. A gap bucket returns null revision_count, while observed_revision_count
retains the number of observed revisions without implying completeness. A full bucket with
zero revisions returns 0. Consult finer segments to see where mixed coverage changes.
Never combine responses from different generations as one consistent snapshot.

Errors use {"detail":{"code","message","source":"history_continuity"}}:

| Condition | Response |
|---|---|
| Configuration absent, empty, malformed, duplicate wiki keys, invalid paths or wiki outside the configured allowlist | 503 DEPENDENCY_UNAVAILABLE |
| Valid configuration, requested wiki has no selected database or no state in it | 404 HISTORY_NOT_FOUND |
| Missing/corrupt/incompatible SQLite, unavailable producer import or SQLite read error | 503 DEPENDENCY_UNAVAILABLE |
| Unresolved revision source conflict anywhere in the requested wiki, including outside the query interval | 503 DEPENDENCY_UNAVAILABLE; no continuity/count success until reconciled |
| RecentChanges reconciliation is in progress, interrupted, or awaiting recovery | 503 DEPENDENCY_UNAVAILABLE for that wiki until a complete interval commits; other LIVE endpoints remain independent |
| Server clock before tx, including advancement during the request | 503 DEPENDENCY_UNAVAILABLE with a clock message |
| Invalid wiki/query, timezone, scope, range, period or segment limit | 422 INVALID_QUERY |

Missing state never becomes a fabricated zero, gap or empty success. Error responses
omit paths and raw SQLite exceptions. Configuration/read failures remain isolated
from Cassandra health and publication endpoints. Schema validation errors retain
the application's structured INVALID_QUERY response with fields.

Reproduce the API tests against real SQLite bootstrap/observe/commit_interval state:

    .venv\Scripts\python -m pytest api/tests/test_continuity.py -q
    .venv\Scripts\python -m pytest api/tests/test_history.py api/tests/test_regression.py -q

Optional PostgreSQL integration tests require `WIKIPULSE_TEST_POSTGRES_DSN` pointing to a
disposable test database with permission to create and drop temporary test schemas:

    .venv\Scripts\python -m pytest api/tests/test_continuity_postgres.py -q

Regenerate OpenAPI after an intended schema change (PowerShell, repo root):

    $env:UPDATE_OPENAPI = '1'
    .venv\Scripts\python -m pytest api/tests/test_regression.py::test_openapi_matches_the_committed_snapshot -q
    Remove-Item Env:UPDATE_OPENAPI

Existing LIVE listeners on ports 18086/18088 are managed separately. Choose a free
port for any isolated process; changing this reader does not require restarting
those listeners. Trending60 CAPACITY_EXCEEDED remains an independent serving error.

## Experimental publication copy cache hint

`HISTORY_COPY_DROP_CACHE=1` enables an advisory `POSIX_FADV_DONTNEED` hint for
each source block after it has been copied into the private publication snapshot.
The default is disabled. On systems without `posix_fadvise` or when the hint fails,
copying and verification continue unchanged. The hint does not change snapshot
fingerprint checks or full publication verification. It may be ignored by the
kernel and may increase I/O; assess memory, startup time and other workloads on
an isolated canary before enabling it. It does not affect the LIVE configuration.

## Cassandra runbook

Host port `API_HOST_PORT` (default 18000 on the dev machine). Commands run from the repo root.

| Symptom | Check | Action |
|---|---|---|
| `/health` 503, every endpoint 503 `DEPENDENCY_UNAVAILABLE` | `docker compose ps cassandra`, `docker compose logs api` | Wait for Cassandra health; the API recovers by itself, no restart needed |
| Trends/suspicious always `data: []`, events 404 | `docker compose exec spark cat /data/progress.json` lists `trends_cassandra` | Spark runs with `SPARK_ANALYTICS_SINK=parquet`; set `cassandra` and restart Spark with a new `RUN_ID` |
| 503 `CAPACITY_EXCEEDED` | partition size, see `storage/cassandra/README.md` | Narrow `minutes`; a trend window above 5,000 pages needs a schema change (not MVP) |
| Event detail 404 for a known id | event older than 7 days | Expected (TTL); history stays in Bronze/Silver |
| 422 `INVALID_QUERY` | `detail.fields` names the parameter | Fix the request; `window` needs a timezone such as `Z` |
| Spark query fails with `ValidationError` from the store | `docker compose logs spark` | A row breaks contract v0.2; fix the producer, never relax the store |

Quick checks:

```bash
curl -s localhost:18000/health
curl -s "localhost:18000/api/v1/trends?wiki=enwiki&limit=5"
curl -s "localhost:18000/api/v1/suspicious-edits?wiki=enwiki&minutes=15&min_score=20"
```

Never fix a bad run by deleting Spark checkpoints or truncating serving tables; start a new
`RUN_ID` with a new `CASSANDRA_KEYSPACE` (`python -m api.app.init_db` creates it).
