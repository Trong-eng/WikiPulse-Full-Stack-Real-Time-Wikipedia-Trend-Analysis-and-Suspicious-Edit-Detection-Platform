# Replay producer — Thành

`python -m replay.replay_producer` publishes a JSONL fixture to `KAFKA_RAW_TOPIC`
without rewriting source IDs or event timestamps. It requires `PIPELINE_MODE=REPLAY`.
Operational replay inputs must have valid source timestamps spanning at least six calendar months
within the selected `[start, end)` record range. The default short fixture is for unit tests only;
it is intentionally rejected by the CLI.
Use real LIVE ingestion for normal operation. Run REPLAY only for a concrete source difficulty
or a special verification need, and select REPLAY explicitly for that process.

```bash
docker compose run --rm -e PIPELINE_MODE=REPLAY replay python -m replay.replay_producer --file /data/recentchange-6months.jsonl
docker compose run --rm -e PIPELINE_MODE=REPLAY replay python -m replay.replay_producer --file /data/recentchange-6months.jsonl --end 100 --interval 0
docker compose run --rm -e PIPELINE_MODE=REPLAY replay python -m replay.replay_producer --file /data/recentchange-6months.jsonl --start 10 --interval 0
```

| Flag | Default | Meaning |
| --- | --- | --- |
| `--file` | `tests/fixtures/recentchange.jsonl` | JSONL source; must exist and span six calendar months for CLI runs |
| `--start` / `--end` | `0` / none | zero-based record range `[start, end)`; blank lines count as records |
| `--interval` | `1.0` | seconds slept after every send, including the last |
| `--speed` | `REPLAY_SPEED_FACTOR` or `1` | divides the interval; only the sending cadence changes |
| `--timing` | `fixed` | `original` waits by event-time differences divided by speed; fixed preserves existing interval behavior |

Span validation uses the earliest and latest valid source timestamps in the selected range;
blank lines and records with invalid/missing timestamps do not extend coverage. Six months is a
calendar interval in UTC, not a fixed 180-day approximation. Original timing prefers timezone-aware `meta.dt`, falling back to numeric epoch `timestamp`. The
first selected event is sent immediately; missing/invalid timestamps and timestamps earlier than
the latest observed timestamp introduce no delay. The anchor never moves backwards, and the
original payload, ID and event time remain unchanged. Very long delays are interruptible chunks.

Sends are synchronous (`acks=all`; a record can block up to ~60 s: 30 s `max_block_ms` plus a
30 s ack wait) so a fixture run is deterministic. The first failed send stops the run; the
`index` in `replay_failed` is the record that failed, so `--start <index>` resumes it (records
sent just before a failure may be duplicated — at-least-once). Files are read as UTF-8 with an
optional BOM.

| Exit | Meaning | Log |
| --- | --- | --- |
| 0 | every selected record acknowledged | `replay_complete events_published=N` |
| 1 | send or flush failed mid-run | `replay_failed reason=send_error index=I sent=N` / `reason=flush_error` |
| 2 | usage: bad flags, speed/interval, range, missing file, mode not REPLAY, source span below six calendar months | argparse error |
| 3 | no broker reachable at startup | `replay_failed reason=broker_unavailable` |

## Envelope

`ingestion/envelope.py` is shared with the week-two LIVE collector:

- payload: source JSON unchanged plus `ingested_at` (ISO UTC) and `collector_version`
  (`replay-<COLLECTOR_VERSION>`, default `replay-0.1.0`; LIVE uses `live-…`). Compose forwards
  `COLLECTOR_VERSION` to replay and collector;
- key: `wiki:page_id`, falling back to `wiki:title` when page_id is missing or null; a missing,
  null or empty wiki/title becomes `unknown` (page_id 0 is kept);
- malformed or non-object JSON is sent unchanged and unkeyed so Spark quarantines it in
  `bronze/invalid`; an event with a lone surrogate escape (e.g. `\ud800`) is still stamped and
  keyed, but its whole payload is ASCII-escaped (`\uXXXX` for every non-ASCII character).

## Limits

Delivery is at-least-once. Replaying the same fixture again re-sends the same IDs; Silver drops
them only within the 10-minute dedup horizon, so a fresh run needs a new `RUN_ID`/namespace
(or `scripts/smoke_test.py`). `tests/fixtures/recentchange.jsonl` and
`expected_activity.json` are the CP0 contract: don't change their rows without updating the smoke
expectations with Linh and Trọng.
