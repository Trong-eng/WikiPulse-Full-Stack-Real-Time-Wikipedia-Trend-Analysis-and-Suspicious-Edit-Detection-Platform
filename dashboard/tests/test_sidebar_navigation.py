"""The sidebar navigation remains usable across pages and wiki changes."""

from dashboard.tests.test_app import run_app

pytest_plugins = ("dashboard.tests.test_app",)


def test_sidebar_groups_navigate_and_keep_selected_wiki(server, monkeypatch):
    from dashboard.views import revision_history

    monkeypatch.setattr(revision_history, "render", lambda *_args: None)
    app = run_app()
    assert not app.exception
    app.selectbox(key="wiki").set_value("viwiki").run()
    app.button(key="refresh").click().run()
    for page in ("Trending", "Suspicious Edits", "Revision History", "System Status", "Overview"):
        app.button(key=f"nav_{page}").click().run()
        assert not app.exception
        assert app.session_state["page"] == page
        assert app.selectbox(key="wiki").value == "viwiki"
    assert app.button(key="refresh").label == "Apply changes"


def test_sidebar_applies_only_pending_changes(server):
    app = run_app()
    assert app.button(key="refresh").disabled
    assert app.session_state["sidebar_applied_wiki"] == "enwiki"
    app.selectbox(key="wiki").set_value("viwiki").run()
    assert app.session_state["sidebar_applied_wiki"] == "enwiki"
    assert not app.button(key="refresh").disabled
    app.button(key="refresh").click().run()
    assert app.session_state["sidebar_applied_wiki"] == "viwiki"
    assert app.button(key="refresh").disabled


def test_auto_refresh_is_applied_only_on_confirmation(server):
    app = run_app()
    app.toggle(key="sidebar_auto_draft_overview").set_value(False).run()
    assert app.session_state["overview_auto_saved"] is True
    assert not app.button(key="refresh").disabled
    app.button(key="refresh").click().run()
    assert app.session_state["overview_auto_saved"] is False
    assert app.button(key="refresh").disabled
    app.button(key="nav_Trending").click().run()
    app.button(key="nav_Overview").click().run()
    assert app.toggle(key="sidebar_auto_draft_overview").value is False
