import json
from datetime import date, datetime, timezone

from dashboard.api_client import APIClient, APIResult
from dashboard.tests.test_app import run_app

pytest_plugins = ('dashboard.tests.test_app',)


def test_history_window_clips_partial_publication_boundaries():
    from dashboard.views.overview import _history_window

    start = datetime(2026, 10, 31, 12, tzinfo=timezone.utc)
    end = datetime(2026, 11, 2, 6, tzinfo=timezone.utc)
    assert _history_window(date(2026, 10, 31), date(2026, 11, 2), 'day', start, end) == (start, end)
    assert _history_window(date(2026, 11, 1), date(2026, 11, 1), 'month', start, end) == (
        datetime(2026, 11, 1, tzinfo=timezone.utc), end)


def test_previous_history_window_uses_calendar_months():
    from dashboard.views.overview import _previous_history_window

    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    end = datetime(2026, 3, 1, tzinfo=timezone.utc)
    assert _previous_history_window(start, end, 'month') == (
        datetime(2025, 11, 1, tzinfo=timezone.utc), start)


def test_overview_history_switches_to_revision_data(server, monkeypatch):
    def history(self, wiki, *, start, end, period='day'):
        return APIResult('ok', payload={'wiki': wiki, 'scope_start': '2025-11-26T09:28:16Z',
            'generation': 1, 'revision_count': 5,
            'segments': [{'status': 'full'}], 'data': [{'interval_start': start.isoformat(),
                'interval_end': end.isoformat(), 'observed_revision_count': 5, 'coverage': 'full'}]})

    monkeypatch.setattr(APIClient, 'get_continuous_page_scope', lambda *_: APIResult('ok', payload={
        'scope_start': '2025-11-26T09:28:16Z', 'as_of': '2026-11-29T10:45:00Z'}))
    monkeypatch.setattr(APIClient, 'get_policy2_revisions', history)
    app = run_app()
    app.selectbox(key='overview_granularity').set_value('Ngày').run()
    assert not app.exception
    assert app.metric[0].label == 'Revision quan sát'
    assert app.metric[0].value == '5'
    assert not any('unverified' in x.value for x in app.info)
    assert not any('Dữ liệu lịch sử đến' in x.value or 'chỉ có dữ liệu trong một phần' in x.value
                   for x in app.caption)
    assert all(item.key != 'overview_minutes' for item in app.selectbox)
    app.selectbox(key='overview_granularity').set_value('Tháng').run()
    assert not app.exception
    assert app.metric[0].value == '5'


def test_history_selection_survives_navigation_and_mode_changes(server, monkeypatch):
    def history(self, wiki, *, start, end, period='day'):
        return APIResult('ok', payload={'wiki': wiki, 'scope_start': '2025-11-26T09:28:16Z',
            'generation': 1, 'revision_count': 5, 'segments': [{'status': 'full'}],
            'data': [{'interval_start': start.isoformat(), 'interval_end': end.isoformat(),
                      'observed_revision_count': 5, 'coverage': 'full'}]})
    monkeypatch.setattr(APIClient, 'get_continuous_page_scope', lambda *_: APIResult('ok', payload={
        'scope_start': '2025-11-26T09:28:16Z', 'as_of': '2026-11-29T10:45:00Z'}))
    monkeypatch.setattr(APIClient, 'get_policy2_revisions', history)
    app = run_app()
    app.selectbox(key='overview_granularity').set_value('Ngày').run()
    selected = (date(2026, 10, 1), date(2026, 10, 10))
    app.date_input[0].set_value(selected).run()
    app.selectbox(key='overview_granularity').set_value('Phút').run()
    app.button(key="nav_System Status").click().run()
    app.button(key="nav_Overview").click().run()
    app.selectbox(key='overview_granularity').set_value('Ngày').run()
    assert not app.exception
    assert app.date_input[0].value == selected


def test_overview_history_shows_error_without_zero(server, monkeypatch):
    monkeypatch.setattr(APIClient, 'get_continuous_page_scope',
                        lambda *args, **kwargs: APIResult('error', message='Không đọc được lịch sử'))
    app = run_app()
    app.selectbox(key='overview_granularity').set_value('Ngày').run()
    assert not app.metric
    assert any('Không đọc được lịch sử' in x.value for x in app.error)


def test_overview_history_chart_uses_continuity_labels(server, monkeypatch):
    monkeypatch.setattr(APIClient, 'get_continuous_page_scope', lambda *_: APIResult('ok', payload={
        'scope_start': '2025-11-26T09:28:16Z', 'as_of': '2026-11-29T10:45:00Z'}))
    def history(self, wiki, *, start, end, period='day'):
        return APIResult('ok', payload={'wiki': wiki, 'scope_start': '2025-11-26T09:28:16Z',
            'generation': 1, 'revision_count': 5,
            'segments': [{'status': 'data'}], 'data': [{'interval_start': start.isoformat(),
                'interval_end': end.isoformat(), 'observed_revision_count': 5, 'coverage': 'data'}]})
    monkeypatch.setattr(APIClient, 'get_policy2_revisions', history)
    app = run_app()
    app.selectbox(key='overview_granularity').set_value('Ngày').run()
    assert not app.exception
    spec = json.loads(app.get('arrow_vega_lite_chart')[0].proto.spec)
    assert spec['encoding']['color']['scale']['domain'] == ['full', 'data', 'gap']
    assert 'unverified' not in json.dumps(spec, ensure_ascii=False)
