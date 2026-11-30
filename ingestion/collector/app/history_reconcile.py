"""Compare snapshot and RecentChanges revision keys without exposing source payloads."""

import argparse
import json
import sqlite3
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path

from ingestion.collector.app.history_inventory import _utc, partition_bounds


def _utc_micros(value):
    if value is None:
        return None
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    delta = _utc(value) - datetime(1970, 1, 1, tzinfo=timezone.utc)
    return (delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds


def compare(snapshot, bridge, wiki, start, end, left_kind="snapshot"):
    start, end = _utc(start), _utc(end)
    if wiki not in {"viwiki", "enwiki"} or start >= end or left_kind not in {"snapshot", "live"}:
        raise ValueError("invalid wiki or interval")
    snapshot, bridge = Path(snapshot).resolve(), Path(bridge).resolve()
    uri = snapshot.as_uri() + "?mode=ro"
    other = bridge.as_uri() + "?mode=ro"
    args = (wiki, _utc_micros(start), _utc_micros(end))
    with closing(sqlite3.connect(uri, uri=True)) as db:
        db.create_function("utc_micros", 1, _utc_micros, deterministic=True)
        db.execute("ATTACH DATABASE ? AS bridge", (other,))
        db.execute("BEGIN")
        try:
            meta = dict(db.execute("SELECT key,value FROM metadata"))
            state = db.execute("SELECT wiki,start,end,complete,missing FROM bridge.run").fetchone()
            if state is None or meta["wiki"] != wiki or state[0] != wiki:
                raise ValueError("source metadata wiki mismatch")
            intervals = [(meta["start_utc"], meta["end_utc"]), (state[1], state[2])]
            guards = []
            for lower, upper in intervals:
                lo = _utc(datetime.fromisoformat(lower.replace("Z", "+00:00")))
                hi = _utc(datetime.fromisoformat(upper.replace("Z", "+00:00")))
                if start < lo or end > hi:
                    raise ValueError("requested interval outside source metadata")
                guards.extend(((start - lo).total_seconds(), (hi - end).total_seconds()))
            if left_kind == "snapshot":
                if meta.get("source") == "live_bronze_file_sample":
                    raise ValueError("LIVE sample is not a snapshot")
                version = meta["snapshot"]
                lo, hi = partition_bounds(meta["source_file"], wiki, version)
                if start < lo or end > hi:
                    raise ValueError("requested interval outside input partition")
                source, source_snapshot = "mediawiki_history_dump", version
            else:
                if meta.get("source") != "live_bronze_file_sample":
                    raise ValueError("source metadata is not a LIVE sample")
                source, source_snapshot = "live_bronze_file_sample", None
        except (sqlite3.Error, KeyError, TypeError) as exc:
            raise ValueError("source metadata missing or invalid") from exc
        condition = "wiki=? AND utc_micros(event_time)>=? AND utc_micros(event_time)<?"
        columns = {row[1] for row in db.execute("PRAGMA table_info(revisions)")}
        use_source = (left_kind == "live" and meta.get("time_basis") == "source_revision_time_or_meta_dt"
                      and "source_revision_time" in columns)
        left_time = "COALESCE(source_revision_time,event_time)" if use_source else "event_time"
        left_time_qualified = "COALESCE(s.source_revision_time,s.event_time)" if use_source else "s.event_time"
        left_condition = f"wiki=? AND utc_micros({left_time})>=? AND utc_micros({left_time})<?"
        n_snapshot = db.execute(f"SELECT COUNT(*) FROM revisions WHERE {left_condition}", args).fetchone()[0]
        n_bridge = db.execute(f"SELECT COUNT(*) FROM bridge.revisions WHERE {condition}", args).fetchone()[0]
        joined = db.execute(f"""
            WITH a AS (SELECT * FROM revisions WHERE {left_condition}),
                 b AS (SELECT * FROM bridge.revisions WHERE {condition})
            SELECT COUNT(*)
            FROM a JOIN b ON a.wiki=b.wiki AND a.revision_id=b.revision_id
        """, args + args).fetchone()
        mismatch = db.execute(f"""
            SELECT COUNT(*) FROM revisions s JOIN bridge.revisions b
              ON s.wiki=b.wiki AND s.revision_id=b.revision_id
            WHERE s.wiki=? AND utc_micros(s.event_time) != utc_micros(b.event_time)
              AND ((utc_micros({left_time_qualified})>=? AND utc_micros({left_time_qualified})<?)
                OR (utc_micros(b.event_time)>=? AND utc_micros(b.event_time)<?))
        """, (wiki, _utc_micros(start), _utc_micros(end),
              _utc_micros(start), _utc_micros(end))).fetchone()[0]
        source_times = None
        source_missing_all = source_mismatch_any = None
        if left_kind == "live":
            if "source_revision_time" in columns:
                source_times = db.execute(f"""
                    WITH a AS (SELECT * FROM revisions WHERE {left_condition}),
                         b AS (SELECT * FROM bridge.revisions WHERE {condition})
                    SELECT COALESCE(SUM(a.source_revision_time IS NULL), 0),
                           COALESCE(SUM(utc_micros(a.source_revision_time) = utc_micros(b.event_time)), 0),
                           COALESCE(SUM(utc_micros(a.source_revision_time) != utc_micros(b.event_time)), 0)
                    FROM a JOIN b ON a.wiki=b.wiki AND a.revision_id=b.revision_id
                """, args + args).fetchone()
                source_missing_all = db.execute(
                    f"SELECT COUNT(*) FROM revisions WHERE {left_condition} "
                    "AND source_revision_time IS NULL", args,
                ).fetchone()[0]
                source_mismatch_any = db.execute(f"""
                    SELECT COUNT(*) FROM revisions s JOIN bridge.revisions b
                      ON s.wiki=b.wiki AND s.revision_id=b.revision_id
                    WHERE s.wiki=? AND s.source_revision_time IS NOT NULL
                      AND utc_micros(s.source_revision_time) != utc_micros(b.event_time)
                      AND ((utc_micros({left_time_qualified})>=? AND utc_micros({left_time_qualified})<?)
                        OR (utc_micros(b.event_time)>=? AND utc_micros(b.event_time)<?))
                """, (wiki, _utc_micros(start), _utc_micros(end),
                      _utc_micros(start), _utc_micros(end))).fetchone()[0]
    matched = joined[0]
    result = {left_kind: n_snapshot, "bridge": n_bridge, "matched": matched,
              left_kind + "_only": n_snapshot - matched, "bridge_only": n_bridge - matched,
              "timestamp_mismatch": mismatch, "coverage": "unverified",
              "bridge_complete": bool(state[3]), "bridge_missing_id": state[4],
              "left_source": source, "left_snapshot": source_snapshot}
    if left_kind == "live":
        result.update(zip(("matched_source_revision_time_missing", "matched_source_revision_time_match",
                           "matched_source_revision_time_mismatch"), source_times or (None, None, None)))
        result["live_source_revision_time_missing"] = source_missing_all
        result["source_revision_time_mismatch_any_in_window"] = source_mismatch_any
        result["live_filter_time_basis"] = meta.get("time_basis", "meta_dt_legacy")
        result["declared_interval_padding_seconds"] = min(guards)
        result["mismatch_scope"] = "retained_keys_only"
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--snapshot", type=Path, required=True)
    parser.add_argument("--bridge", type=Path, required=True)
    parser.add_argument("--wiki", choices=("viwiki", "enwiki"), required=True)
    parser.add_argument("--start", required=True)
    parser.add_argument("--end", required=True)
    parser.add_argument("--left-kind", choices=("snapshot", "live"), default="snapshot")
    args = parser.parse_args()
    result = compare(args.snapshot, args.bridge, args.wiki,
                     datetime.fromisoformat(args.start.replace("Z", "+00:00")),
                     datetime.fromisoformat(args.end.replace("Z", "+00:00")), args.left_kind)
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
