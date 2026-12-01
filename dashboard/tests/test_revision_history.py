"""History HTTP/UI contract tests with independently counted, synthetic revisions."""

import json
from copy import deepcopy
from datetime import datetime
from pathlib import Path

import httpx
import pytest
from streamlit.testing.v1 import AppTest

from dashboard.api_client import APIClient

START = "2026-10-31T12:00:00Z"
END = "2026-11-02T06:00:00Z"
VERSION = "b" * 64
APP_PATH = Path(__file__).resolve().parents[1] / "app.py"


def publication(period="day", **extra):
    bounds = {
        "day": [("2026-10-31", "2026-11-01", START, "2026-11-01T00:00:00Z", 2),
                ("2026-11-01", "2026-11-02", "2026-11-01T00:00:00Z", "2026-11-02T00:00:00Z", 0),
                ("2026-11-02", "2026-11-03", "2026-11-02T00:00:00Z", END, 3)],
        "week": [("2026-10-26", "2026-11-02", START, "2026-11-02T00:00:00Z", 2),
                 ("2026-11-02", "2026-11-09", "2026-11-02T00:00:00Z", END, 3)],
        "month": [("2026-10-01", "2026-11-01", START, "2026-11-01T00:00:00Z", 2),
                  ("2026-11-01", "2026-12-01", "2026-11-01T00:00:00Z", END, 3)],
    }
    rows = [{"bucket_start": lower + "T00:00:00Z", "bucket_end": upper + "T00:00:00Z",
             "interval_start": first, "interval_end": last, "partial": first != lower + "T00:00:00Z"
             or last != upper + "T00:00:00Z", "revision_count": count, "coverage": "unverified"}
            for lower, upper, first, last, count in bounds[period]]
    return {"data": rows, "wiki": "enwiki", "start": START, "end": END, "period": period,
            "dataset_version": VERSION, "dataset_kind": "observed", "publication_start": START,
            "publication_end": END, "t0": "2026-11-03T00:00:00Z", "policy_version": 1,
            "provenance": {"sources": [{"source_id": "a" * 64, "source_kind": "snapshot",
                                       "snapshot": None, "start_utc": None, "end_utc": None}],
                           "correction_count": 0}, "coverage": "unverified",
            "generated_at": "2026-11-28T00:00:00Z", "source": "revision_batch", **extra}


def coverage(**extra):
    payload = publication()
    payload.pop("period")
    payload["data"] = [{"start": START, "end": END, "status": "unverified", "evidence": []}]
    return {**payload, **extra}


def jobs(rows=None, **extra):
    return {"wiki": "enwiki", "start": START, "end": END, "limit": 20, "has_more": False,
            "data": [] if rows is None else rows, "generated_at": "2026-11-28T00:00:00Z",
            "source": "recovery_registry", **extra}


def recovery_job(**extra):
    return {"id": 7, "wiki": "enwiki", "start": START, "end": END, "kind": "candidate",
            "coverage": "gap", "route": "snapshot", "status": "completed", "failures": 0,
            "next_attempt": "2026-11-03T00:00:00Z", "checked_at": "2026-11-03T00:00:00Z", "error_code": None,
            "observed_revision_rows": None, "snapshot_id": "2026-11", **extra}


def client_for(payload, status=200):
    return APIClient("http://history.test", transport=httpx.MockTransport(
        lambda request: httpx.Response(status, json=payload)))


@pytest.mark.parametrize("period", ["day", "week", "month"])
def test_history_revisions_preserve_zero_partial_and_calendar_buckets(period):
    result = client_for(publication(period)).get_history_revisions("enwiki", period=period)
    assert result.state == "ok"
    assert sum(row["revision_count"] for row in result.payload["data"]) == 5
    assert result.payload["data"][0]["partial"] is True
    if period == "day":
        assert result.payload["data"][1]["revision_count"] == 0


def test_history_contract_accepts_24_calendar_months_and_rejects_more():
    from datetime import timezone

    from dashboard.history_contract import _Revisions, window

    start = datetime(2024, 2, 29, tzinfo=timezone.utc)
    assert window(start, datetime(2026, 2, 28, tzinfo=timezone.utc))[1].day == 28
    with pytest.raises(ValueError):
        window(start, datetime(2026, 3, 1, tzinfo=timezone.utc))
    payload = publication()
    row = payload["data"][0]
    payload["data"] = [row] * 401
    assert _Revisions.model_validate(payload)


def test_recovery_job_scope_keeps_12_month_limit():
    from datetime import timezone

    from dashboard.history_contract import window

    with pytest.raises(ValueError):
        window(datetime(2024, 1, 1, tzinfo=timezone.utc),
               datetime(2025, 1, 2, tzinfo=timezone.utc), max_months=12)


def test_history_query_uses_three_exact_routes_and_timezone_equivalent_scope():
    requests = []

    def serve(request):
        requests.append(request)
        payload = {"revisions": publication(), "coverage": coverage(), "recovery-jobs": jobs()}
        return httpx.Response(200, json=payload[request.url.path.rsplit("/", 1)[1]])

    client = APIClient("http://history.test", transport=httpx.MockTransport(serve))
    start = datetime.fromisoformat("2026-10-31T08:00:00-04:00")
    end = datetime.fromisoformat("2026-11-02T01:00:00-05:00")
    assert client.get_history_revisions("enwiki", start=start, end=end).state == "ok"
    assert client.get_history_coverage("enwiki", start=start, end=end,
                                       expected_version=VERSION).state == "ok"
    assert client.get_history_recovery_jobs("enwiki", start=start, end=end).state == "empty"
    assert [request.url.path for request in requests] == [
        "/api/v1/history/revisions", "/api/v1/history/coverage", "/api/v1/history/recovery-jobs"]
    assert all(request.url.params["wiki"] == "enwiki" for request in requests)
    assert all(datetime.fromisoformat(request.url.params["start"]).utcoffset().total_seconds() == 0
               for request in requests)


@pytest.mark.parametrize("change", [
    {"wiki": "viwiki"}, {"start": "2026-11-01T00:00:00Z"}, {"period": "week"},
    {"publication_end": "2026-11-02T05:00:00Z"}, {"policy_version": True},
    {"coverage": "verified"}, {"source": "cassandra"}, {"dataset_kind": "LIVE"},
])
def test_history_rejects_mismatched_or_malformed_envelope(change):
    result = client_for(publication(**change)).get_history_revisions("enwiki")
    assert result.state == "error"
    assert result.payload is None


@pytest.mark.parametrize("defect", ["missing", "duplicate", "negative", "boolean", "partial"])
def test_history_rejects_unusable_revision_buckets(defect):
    payload = publication()
    if defect == "missing":
        payload["data"].pop(1)
    elif defect == "duplicate":
        payload["data"].insert(1, deepcopy(payload["data"][0]))
    elif defect == "partial":
        payload["data"][0]["partial"] = False
    else:
        payload["data"][0]["revision_count"] = -1 if defect == "negative" else True
    assert client_for(payload).get_history_revisions("enwiki").state == "error"


@pytest.mark.parametrize("location", ["envelope", "row", "provenance", "source", "evidence", "job"])
def test_history_whitelists_every_nested_payload(location):
    payload = coverage() if location == "evidence" else jobs([recovery_job()]) if location == "job" else publication()
    target = {"envelope": payload, "row": payload["data"][0],
              "provenance": payload.get("provenance", {}),
              "source": payload.get("provenance", {"sources": [{}]})["sources"][0],
              "job": payload["data"][0]}.get(location)
    if location == "evidence":
        target = {"start_utc": START, "end_utc": END, "status": "unverified", "source": "review",
                  "snapshot": None, "method": "manual_review", "checked_at": END,
                  "evidence_sha256": "c" * 64}
        payload["data"][0]["evidence"] = [target]
    target["private_extra"] = "synthetic-secret"
    client = client_for(payload)
    if location == "evidence":
        result = client.get_history_coverage("enwiki")
    elif location == "job":
        result = client.get_history_recovery_jobs("enwiki", start=datetime.fromisoformat(START),
                                                   end=datetime.fromisoformat(END))
    else:
        result = client.get_history_revisions("enwiki")
    assert result.state == "error"
    assert "synthetic-secret" not in repr(result)


def test_coverage_rejects_changed_version_and_missing_intervals():
    assert client_for(coverage()).get_history_coverage("enwiki", expected_version="d" * 64).state == "error"
    payload = coverage()
    payload["data"][0]["end"] = "2026-11-02T00:00:00Z"
    assert client_for(payload).get_history_coverage("enwiki").state == "error"


def test_coverage_accepts_microsecond_evidence_independent_of_json_key_order():
    evidence = {"evidence_sha256": "c" * 64, "checked_at": "2026-11-03T00:00:00.123456Z",
                "method": "manual_review", "snapshot": None, "source": "review", "status": "gap",
                "end_utc": END, "start_utc": START}
    payload = coverage(coverage="gap", data=[{"start": START, "end": END, "status": "gap",
                                             "evidence": [evidence]}])
    result = client_for(payload).get_history_coverage("enwiki", expected_version=VERSION)
    assert result.state == "ok"
    assert result.payload["data"][0]["evidence"][0]["checked_at"].endswith(".123456Z")


def test_revision_chart_preserves_utc_tooltips_and_uses_independent_zero_based_bars():
    from dashboard.views.revision_history import _chart

    spec = _chart(publication()["data"]).to_dict()
    assert spec["mark"]["type"] == "bar"
    assert spec["mark"]["orient"] == "vertical"
    assert spec["encoding"]["y2"] == {"datum": 0}
    assert spec["encoding"]["x"]["scale"]["type"] == "utc"
    assert spec["encoding"]["y"]["scale"]["zero"] is True
    assert spec["encoding"]["y"]["axis"]["values"] == [0, 1, 2, 3]
    timestamps = [tooltip for tooltip in spec["encoding"]["tooltip"]
                  if tooltip["field"].endswith(("_start", "_end"))]
    assert len(timestamps) == 4 and all(tooltip["type"] == "nominal" for tooltip in timestamps)


def test_revision_chart_hides_legacy_label_without_changing_raw_source():
    from dashboard.views.revision_history import _chart

    rows = publication()["data"]
    spec = _chart(rows, friendly_status=True).to_dict()
    assert "unverified" not in json.dumps(spec, ensure_ascii=False)
    assert "Không xác định" in json.dumps(spec, ensure_ascii=False)
    assert rows[0]["coverage"] == "unverified"


@pytest.mark.parametrize("change", [{"id": True}, {"status": "verified"}, {"wiki": "viwiki"},
                                    {"snapshot_id": "2026-13"}, {"observed_revision_rows": -1}])
def test_recovery_jobs_reject_invalid_records(change):
    result = client_for(jobs([recovery_job(**change)])).get_history_recovery_jobs(
        "enwiki", start=datetime.fromisoformat(START), end=datetime.fromisoformat(END))
    assert result.state == "error"


@pytest.mark.parametrize("status,code,state", [(404, "HISTORY_NOT_FOUND", "error"),
    (422, "INVALID_QUERY", "error"), (503, "DEPENDENCY_UNAVAILABLE", "unavailable"),
    (503, "CAPACITY_EXCEEDED", "error")])
def test_history_errors_do_not_expose_source_details_or_return_zero(status, code, state):
    result = client_for({"detail": {"code": code, "message": "synthetic-secret", "path": "private"}},
                        status).get_history_revisions("enwiki")
    assert result.state == state and result.error_code == code
    assert result.payload is None and "synthetic-secret" not in repr(result)
    assert "5.000" not in result.message


def test_history_unknown_error_code_is_not_forwarded_to_consumers():
    result = client_for({"detail": {"code": "synthetic-secret", "message": "private"}}, 503).get_history_revisions("enwiki")
    assert result.state == "unavailable"
    assert "synthetic-secret" not in repr(result)


@pytest.fixture
def history_server(monkeypatch):
    state = {"status": 200, "registry_status": 200, "coverage_version": VERSION,
             "changed_query_version": False, "publication_gap": False,
             "dataset_kind": "observed", "count_zero": False, "requests": []}

    def serve(request):
        state["requests"].append(request)
        path = request.url.path
        if path.endswith("/revisions"):
            if state["status"] != 200:
                return httpx.Response(state["status"], json={"detail": {
                    "code": "HISTORY_NOT_FOUND" if state["status"] == 404 else "DEPENDENCY_UNAVAILABLE",
                    "message": "synthetic-secret"}})
            payload = publication(request.url.params.get("period", "day"),
                                  dataset_kind=state["dataset_kind"])
            if state["count_zero"]:
                for row in payload["data"]:
                    row["revision_count"] = 0
            if state["publication_gap"]:
                payload["coverage"] = "gap"
                for row in payload["data"]:
                    row["coverage"] = "gap"
            if "start" in request.url.params:
                payload["start"] = request.url.params["start"]
                payload["end"] = request.url.params["end"]
                start, end = datetime.fromisoformat(payload["start"]), datetime.fromisoformat(payload["end"])
                payload["data"] = [row for row in payload["data"]
                                   if datetime.fromisoformat(row["interval_start"]) >= start
                                   and datetime.fromisoformat(row["interval_end"]) <= end]
                if state["changed_query_version"]:
                    payload["dataset_version"] = "d" * 64
        elif path.endswith("/coverage"):
            payload = coverage(dataset_version=state["coverage_version"], dataset_kind=state["dataset_kind"])
            if state["publication_gap"]:
                payload["coverage"] = "gap"
                payload["data"][0].update(status="gap", evidence=[{
                    "start_utc": START, "end_utc": END, "status": "gap", "source": "registry",
                    "snapshot": None, "method": "checkpoint_observation",
                    "checked_at": "2026-11-03T00:00:00.123456Z", "evidence_sha256": "c" * 64}])
        elif path.endswith("/recovery-jobs"):
            if state["registry_status"] != 200:
                return httpx.Response(503, json={"detail": {"code": "DEPENDENCY_UNAVAILABLE",
                                                           "message": "synthetic-secret"}})
            payload = jobs([recovery_job()])
        else:
            return httpx.Response(503, json={"detail": {"code": "DEPENDENCY_UNAVAILABLE", "message": "offline"}})
        if "start" in request.url.params and not path.endswith("/revisions"):
            payload["start"] = request.url.params["start"]
            payload["end"] = request.url.params["end"]
            if path.endswith("/coverage"):
                payload["data"][0].update(start=payload["start"], end=payload["end"])
        if request.url.params["wiki"] == "viwiki":
            payload["wiki"] = "viwiki"
            if path.endswith("/recovery-jobs"):
                payload["data"][0]["wiki"] = "viwiki"
            else:
                payload.update(dataset_version="e" * 64, dataset_kind="observed")
                payload.update(publication_start="2026-11-02T00:00:00Z", start="2026-11-02T00:00:00Z")
                if path.endswith("/revisions"):
                    payload["data"] = payload["data"][-1:]
                else:
                    payload["data"][0]["start"] = "2026-11-02T00:00:00Z"
        return httpx.Response(200, json=payload)

    original = httpx.Client
    transport = httpx.MockTransport(serve)
    monkeypatch.setattr(httpx, "Client", lambda **kwargs: original(**{**kwargs, "transport": transport}))
    monkeypatch.setenv("WIKI_ALLOWLIST", "enwiki,viwiki")
    monkeypatch.setenv("DASHBOARD_API_URL", "http://history.test")
    return state


def history_app():
    app = AppTest.from_file(str(APP_PATH), default_timeout=30).run()
    return app.button(key="nav_Revision History").click().run()


def visible_text(app):
    return "\n".join(str(element.value) for kind in ("caption", "warning", "info", "error", "markdown")
                     for element in app.get(kind))


def test_history_page_uses_publication_bounds_and_labels_fixture(history_server):
    history_server["dataset_kind"] = "replay_fixture"
    app = history_app()
    assert not app.exception
    assert app.text_input(key="history_start").value == START
    assert app.text_input(key="history_end").value == END
    assert app.metric[0].value == "5"
    assert len(app.get("arrow_vega_lite_chart")) == 1
    text = visible_text(app)
    assert "REPLAY" in text and "fixture" in text and VERSION in text
    assert "unverified" not in text and "exclusive" in text and "partial" in text
    assert "synthetic-secret" not in text
    app.selectbox(key="history_period").set_value("week").run()
    assert not app.exception and app.metric[0].value == "5"


def test_history_refresh_runs_each_minute_and_preserves_opt_out(history_server, monkeypatch):
    import streamlit as st

    intervals = []
    original_fragment = st.fragment

    def record_fragment(*args, **kwargs):
        intervals.append(kwargs.get("run_every"))
        return original_fragment(*args, **kwargs)

    monkeypatch.setattr(st, "fragment", record_fragment)
    app = history_app()
    assert not app.exception
    assert intervals[-1] == "60s"
    assert app.toggle(key="sidebar_auto_draft_history").value is True
    app.toggle(key="sidebar_auto_draft_history").set_value(False).run()
    app.button(key="refresh").click().run()
    assert not app.exception
    assert intervals[-1] is None
    app.button(key="nav_Overview").click().run()
    app.button(key="nav_Revision History").click().run()
    assert not app.exception
    assert app.toggle(key="sidebar_auto_draft_history").value is False
    assert intervals[-1] is None


def test_optional_registry_outage_does_not_hide_revision_chart(history_server):
    history_server["registry_status"] = 503
    app = history_app()
    assert not app.exception and app.metric[0].value == "5"
    assert len(app.get("arrow_vega_lite_chart")) == 1
    assert "registry" in visible_text(app).lower()


def test_coverage_version_mismatch_is_not_combined_with_revision_chart(history_server):
    history_server["coverage_version"] = "d" * 64
    app = history_app()
    assert not app.exception and app.metric[0].value == "5"
    assert app.warning or app.error
    assert not any("status" in table.value.columns for table in app.dataframe)


def test_zero_is_observed_and_outage_never_reuses_prior_chart(history_server):
    history_server["count_zero"] = True
    app = history_app()
    assert app.metric[0].value == "0" and len(app.get("arrow_vega_lite_chart")) == 1
    history_server["status"] = 503
    app.run()
    assert not app.exception
    assert not app.get("arrow_vega_lite_chart")
    assert not any(metric.value == "0" for metric in app.metric)
    assert "synthetic-secret" not in visible_text(app)
    history_server["status"] = 404
    app.run()
    assert "Chưa có dữ liệu publication" in visible_text(app)
    assert "được chọn cho Wikipedia này" in visible_text(app)
    assert app.metric[0].value == "—"
    assert app.selectbox(key="history_period").options == ["Nhóm theo ngày", "Nhóm theo tuần", "Nhóm theo tháng"]
    assert not app.get("arrow_vega_lite_chart")


def test_intraday_non_publication_boundary_does_not_show_default_chart(history_server):
    app = history_app()
    app.text_input(key="history_start").set_value("2026-10-31T13:00:00Z").run()
    assert not app.exception and (app.error or app.warning)
    assert not app.get("arrow_vega_lite_chart")


def test_selected_scope_counts_only_requested_days_and_rejects_version_race(history_server):
    app = history_app()
    app.text_input(key="history_start").set_value("2026-11-01T00:00:00Z").run()
    assert not app.exception and app.metric[0].value == "3"
    assert len(app.get("arrow_vega_lite_chart")) == 1
    history_server["changed_query_version"] = True
    app.run()
    assert not app.exception and not app.get("arrow_vega_lite_chart")
    assert not any(metric.value in {"3", "5"} for metric in app.metric)


@pytest.mark.parametrize("gap", [False, True])
def test_completed_job_does_not_upgrade_publication_coverage(history_server, gap):
    history_server["publication_gap"] = gap
    app = history_app()
    assert not app.exception
    if gap:
        assert any("gap" in element.value for element in app.warning)
    else:
        assert "unverified" not in visible_text(app)
    coverage_table = next(table.value for table in app.dataframe if "evidence" in table.value.columns)
    assert "unverified" not in coverage_table.to_string()
    evidence_text = coverage_table.iloc[0]["evidence"]
    assert isinstance(evidence_text, str)
    evidence = json.loads(evidence_text)
    assert bool(evidence) == gap
    if gap:
        assert evidence[0]["method"] == "checkpoint_observation"
    registry = next(table.value for table in app.dataframe if "Trạng thái" in table.value.columns)
    assert registry.iloc[0]["Trạng thái"] == "completed"
    assert registry.iloc[0]["Coverage"] == "gap"
    assert len(app.get("arrow_vega_lite_chart")) == 1


def test_wiki_change_resets_scope_and_does_not_reuse_fixture_label(history_server):
    history_server["dataset_kind"] = "replay_fixture"
    app = history_app()
    app.text_input(key="history_start").set_value("2026-11-01T00:00:00Z").run()
    app.selectbox(key="wiki").set_value("viwiki").run()
    app.button(key="refresh").click().run()
    assert not app.exception
    assert app.text_input(key="history_start").value == "2026-11-02T00:00:00Z"
    assert app.text_input(key="history_end").value == END
    assert app.metric[0].value == "3"
    assert "REPLAY" not in visible_text(app) and "observed" in visible_text(app)
    assert "e" * 64 in visible_text(app) and VERSION not in visible_text(app)


def test_wiki_change_on_another_page_resets_history_scope(history_server):
    app = history_app()
    app.button(key="nav_System Status").click().run()
    app.selectbox(key="wiki").set_value("viwiki").run()
    app.button(key="refresh").click().run()
    app.button(key="nav_Revision History").click().run()
    assert not app.exception
    assert app.text_input(key="history_start").value == "2026-11-02T00:00:00Z"
    assert app.text_input(key="history_end").value == END
    assert app.metric[0].value == "3"
    assert len(app.get("arrow_vega_lite_chart")) == 1


def test_return_to_history_after_widgets_are_removed_restores_scope(history_server):
    app = history_app()
    app.selectbox(key="wiki").set_value("viwiki").run()
    app.button(key="refresh").click().run()
    app.button(key="nav_System Status").click().run()
    app.button(key="nav_Revision History").click().run()
    assert not app.exception
    assert app.text_input(key="history_start").value == "2026-11-02T00:00:00Z"
    assert app.text_input(key="history_end").value == END
    assert app.metric[0].value == "3"
