"""Historical ranking scope, missing pages and safe title fallbacks."""

from datetime import date, datetime, timezone

import httpx
import pytest

from dashboard.api_client import APIClient
from dashboard.views.trending_history import history_bounds, resolve_titles

START = datetime(2025, 11, 26, 9, 28, 16, tzinfo=timezone.utc)
END = datetime(2026, 11, 26, 9, 28, 16, tzinfo=timezone.utc)
VERSION = "a" * 64


def payload(**extra):
    return {"wiki": "enwiki", "start": START.isoformat(), "end": END.isoformat(),
            "dataset_version": VERSION, "coverage": "unverified", "total_revision_count": 10,
            "indexed_revision_count": 7, "missing_page_id_count": 3,
            "data": [{"page_id": 1, "revision_count": 4}, {"page_id": 2, "revision_count": 3}],
            **extra}


def client_for(value):
    return APIClient("http://history.test", transport=httpx.MockTransport(
        lambda request: httpx.Response(200, json=value)))


def test_calendar_range_clips_partial_publication_boundaries():
    assert history_bounds(date(2025, 11, 26), date(2026, 11, 26), "Ngày", START, END) == (START, END)
    assert history_bounds(date(2026, 10, 15), date(2026, 10, 20), "Tháng", START, END) == (
        datetime(2026, 10, 1, tzinfo=timezone.utc), datetime(2026, 11, 1, tzinfo=timezone.utc))
    with pytest.raises(ValueError):
        history_bounds(date(2027, 1, 1), date(2027, 1, 2), "Ngày", START, END)


def test_history_pages_queries_exact_scope_and_validates_ranking():
    requests = []

    def respond(request):
        requests.append(request)
        return httpx.Response(200, json=payload())

    client = APIClient("http://history.test", transport=httpx.MockTransport(respond))
    assert client.get_history_pages("enwiki", start=START, end=END, expected_version=VERSION).state == "ok"
    assert requests[0].url.path == "/api/v1/history/pages"
    assert requests[0].url.params["limit"] == "20"
    assert client.get_history_pages("viwiki", start=START, end=END).state == "error"
    assert client.get_history_pages("enwiki", start=START, end=END, expected_version="b" * 64).state == "error"


@pytest.mark.parametrize("invalid", [
    {"missing_page_id_count": 1},
    {"data": [{"page_id": 1, "revision_count": 1}, {"page_id": 1, "revision_count": 1}]},
    {"data": [{"page_id": 1, "revision_count": 1}, {"page_id": 2, "revision_count": 2}]},
    {"data": [{"page_id": 1, "revision_count": 0}]},
])
def test_history_pages_rejects_bad_counts_and_order(invalid):
    result = client_for(payload(**invalid)).get_history_pages("enwiki", start=START, end=END)
    assert result.state == "error"


def test_missing_titles_use_page_id_when_wikipedia_unavailable(monkeypatch):
    def fail(*args):
        raise httpx.ConnectError("offline")

    monkeypatch.setattr("dashboard.views.trending_history._fetch_titles", fail)
    assert resolve_titles("enwiki", [1, 2]) == {}


@pytest.mark.parametrize("counts,rows,expected", [
    ((10, 7, 3), [{"page_id": 1, "revision_count": 7}], "7 / 10"),
    ((7, 7, 0), [{"page_id": 1, "revision_count": 7}], "7 / 7"),
    ((3, 0, 3), [], "0 / 3"),
    ((0, 0, 0), [], "0 / 0"),
])
def test_history_ranking_shows_page_id_scope_and_snapshot_end(server, monkeypatch, counts, rows, expected):
    from dashboard.api_client import APIResult
    from dashboard.tests.test_app import run_app

    total, indexed, missing = counts
    scope = {"scope_start": START.isoformat(), "as_of": END.isoformat(), 'tx': END.isoformat(),
             'generation': 1, 'policy_version': 2}
    ranking = payload(observed_revision_count=total, indexed_revision_count=indexed,
                      missing_page_id_count=missing, data=rows)
    monkeypatch.setattr(APIClient, "get_continuous_page_scope", lambda *_args, **_kwargs: APIResult("ok", scope))
    monkeypatch.setattr(APIClient, "get_continuous_pages", lambda *_args, **_kwargs:
                        APIResult("ok" if rows else "empty", ranking))
    monkeypatch.setattr("dashboard.views.trending_history.resolve_titles", lambda *_args: {})
    app = run_app()
    app.radio(key="page").set_value("Trending").run()
    app.selectbox(key="trends_period").set_value("Ngày").run()
    assert not app.exception
    assert len(app.metric) == 1 and app.metric[0].label == "Revision có thông tin trang"
    assert app.metric[0].value == expected
    assert len(app.dataframe) == int(bool(rows))
    assert len(app.selectbox) >= 2


def test_history_ranking_error_does_not_show_previous_counts(server, monkeypatch):
    from dashboard.api_client import APIResult
    from dashboard.tests.test_app import run_app

    state = {"ok": True}
    scope = {"scope_start": START.isoformat(), "as_of": END.isoformat(), 'tx': END.isoformat(),
             'generation': 1, 'policy_version': 2}
    monkeypatch.setattr(APIClient, "get_continuous_page_scope", lambda *_args, **_kwargs: APIResult("ok", scope))
    monkeypatch.setattr(APIClient, "get_continuous_pages", lambda *_args, **_kwargs:
                        APIResult("ok", payload(observed_revision_count=10)) if state["ok"] else
                        APIResult("unavailable", status_code=503, message="Chưa sẵn sàng"))
    monkeypatch.setattr("dashboard.views.trending_history.resolve_titles", lambda *_args: {})
    app = run_app()
    app.radio(key="page").set_value("Trending").run()
    app.selectbox(key="trends_period").set_value("Tháng").run()
    assert not app.exception and app.metric and app.dataframe
    state["ok"] = False
    app.run()
    assert not app.exception and not app.metric and not app.dataframe and app.warning


pytest_plugins = ("dashboard.tests.test_app",)
