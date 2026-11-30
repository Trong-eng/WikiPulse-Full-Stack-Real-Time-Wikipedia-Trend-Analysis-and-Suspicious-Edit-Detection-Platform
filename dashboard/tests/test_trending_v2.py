"""Trending v2 client and presentation use synthetic, deterministic data."""

from datetime import datetime, timedelta, timezone

import httpx
import pytest

from dashboard.api_client import APIClient

START = datetime(2026, 9, 28, 10, 0, tzinfo=timezone.utc)


def trend_row(key="42", title="Python", *, score=0.8, edits=12, editors=5):
    return {
        "wiki": "enwiki", "page_key": key, "page_title": title, "namespace": 0,
        "window_start": START.isoformat(), "window_end": (START + timedelta(minutes=5)).isoformat(),
        "edit_count": edits, "unique_editors": editors, "abs_byte_delta": 1400,
        "trend_score": score,
    }


def envelope(rows=None, **extra):
    return {
        "data": rows if rows is not None else [trend_row()], "window_start": START.isoformat(),
        "window_end": (START + timedelta(minutes=5)).isoformat(), "duration_minutes": 5,
        "namespace": None, "generated_at": START.isoformat(), "source": "cassandra",
        "pipeline_mode": "REPLAY", "provisional": True, **extra,
    }


def test_v2_ranking_sends_scope_and_rejects_wrong_wiki():
    requests = []

    def respond(request):
        requests.append(request)
        return httpx.Response(200, json=envelope())

    client = APIClient("http://fixture-api", transport=httpx.MockTransport(respond))
    result = client.get_trends_v2("enwiki", duration_minutes=5, limit=10)
    assert result.state == "ok"
    assert requests[0].url.path == "/api/v2/trends"
    assert requests[0].url.params["duration_minutes"] == "5"
    assert requests[0].url.params["limit"] == "10"
    assert client.get_trends_v2("viwiki", duration_minutes=5, limit=10).state == "error"


def test_minute_series_preserves_sparse_rows_and_rejects_duplicate_and_unknown_keys():
    start = START
    end = START + timedelta(minutes=2)
    row = {"page_key": "42", "window_start": start.isoformat(),
           "window_end": (start + timedelta(minutes=1)).isoformat(), "edit_count": 3,
           "updated_at": end.isoformat()}
    payload = {"data": [row], "start": start.isoformat(), "end": end.isoformat(),
               "generated_at": end.isoformat(), "source": "cassandra",
               "pipeline_mode": "REPLAY", "provisional": True}
    client = APIClient("http://fixture-api", transport=httpx.MockTransport(
        lambda request: httpx.Response(200, json=payload)))
    assert client.get_page_activity("enwiki", ["42"], start=start, end=end).state == "ok"
    payload["data"] = [row, row]
    assert client.get_page_activity("enwiki", ["42"], start=start, end=end).state == "error"
    payload["data"] = [{**row, "page_key": "other"}]
    assert client.get_page_activity("enwiki", ["42"], start=start, end=end).state == "error"


def test_page_activity_encodes_multiple_keys_and_rejects_private_fields():
    start, end = START, START + timedelta(minutes=2)
    captured = []
    row = {"wiki": "enwiki", "page_key": "42", "window_start": start.isoformat(),
           "window_end": (start + timedelta(minutes=1)).isoformat(), "edit_count": 1,
           "updated_at": end.isoformat()}
    payload = {"data": [row], "start": start.isoformat(), "end": end.isoformat(),
               "generated_at": end.isoformat(), "source": "cassandra",
               "pipeline_mode": "REPLAY", "provisional": True}

    def respond(request):
        captured.append(request)
        return httpx.Response(200, json=payload)

    client = APIClient("http://fixture-api", transport=httpx.MockTransport(respond))
    assert client.get_page_activity("enwiki", ["42", "43"], start=start, end=end).state == "ok"
    assert captured[-1].url.params.get_list("page_key") == ["42", "43"]
    row["user_hash"] = "secret"
    assert client.get_page_activity("enwiki", ["42", "43"], start=start, end=end).state == "error"


def test_history_uses_null_for_missing_minute_and_separate_segments():
    from dashboard.views.trending import _timeline, _timeline_chart

    end = START + timedelta(minutes=3)
    rows = [{"page_key": "42", "window_start": START.isoformat(), "edit_count": 0},
            {"page_key": "42", "window_start": (START + timedelta(minutes=2)).isoformat(),
             "edit_count": 4}]
    points = _timeline(rows, ["42"], {"42": "Page"}, START, end)
    assert [item["count"] for item in points] == [0, None, 4]
    assert points[0]["segment"] != points[2]["segment"]
    spec = _timeline_chart(points).to_dict()
    assert spec["encoding"]["x"]["scale"]["type"] == "utc"
    assert spec["encoding"]["detail"]["field"] == "segment"


def test_history_mode_must_match_current_ranking():
    from dashboard.api_client import APIResult
    from dashboard.views.trending import _matching_history_mode

    result = APIResult("ok", {"pipeline_mode": "REPLAY"}, 200)
    assert _matching_history_mode(result, "REPLAY") is result
    assert _matching_history_mode(result, "LIVE").state == "error"
    empty = APIResult("empty", {"pipeline_mode": "LIVE"}, 200)
    assert _matching_history_mode(empty, "REPLAY").state == "error"


def test_table_content_change_remains_numeric_for_sorting():
    from dashboard.views.trending import _table_rows

    small = {**trend_row(key="42"), "abs_byte_delta": 900}
    large = {**trend_row(key="43"), "abs_byte_delta": 1024}
    rows = _table_rows("enwiki", [small, large], {"42": "A", "43": "B"},
                       {"42": "—", "43": "—"})
    values = [row["Thay đổi nội dung"] for row in rows]
    assert values == [900, 1024]
    assert all(isinstance(value, int) for value in values)


def test_v2_exact_prior_and_namespace_must_match_requested_scope():
    requested = START - timedelta(minutes=1)
    client = APIClient("http://fixture-api", transport=httpx.MockTransport(
        lambda request: httpx.Response(200, json=envelope(namespace=0))))
    assert client.get_trends_v2("enwiki", duration_minutes=5, namespace=0, limit=10,
                                window_start=requested).state == "error"
    assert client.get_trends_v2("enwiki", duration_minutes=5, namespace=1, limit=10).state == "error"


def test_chart_and_table_selection_update_the_same_page(monkeypatch):
    from dashboard.views import trending

    state = {"chart": {"selection": {"page": [{"page_key": "43"}]}},
             "table": {"selection": {"rows": [0]}}}
    monkeypatch.setattr(trending.st, "session_state", state)
    trending._select_chart_page("chart", "detail", {"42", "43"})
    assert state["detail"] == "43"
    trending._select_table_page("table", "detail", ["42", "43"])
    assert state["detail"] == "42"


@pytest.mark.parametrize("old,old_has_window,expected", [
    (["x", "42"], True, "↑ 1"), (["42", "x"], True, "—"),
    (["x"], True, "Vào Top-N"), ([], False, "N/A"),
])
def test_rank_comparison_requires_comparable_prior(old, old_has_window, expected):
    from dashboard.views.trending import rank_changes

    current = [trend_row()]
    previous = [{"page_key": key} for key in old] if old_has_window else None
    assert rank_changes(current, previous)["42"] == expected
