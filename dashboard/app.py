"""Run from the repository root with streamlit run dashboard/app.py."""

import base64
import os
import sys
from pathlib import Path

import streamlit as st
from wikipulse_core.config import Settings

# Streamlit adds the script directory to sys.path; imports also need the repo root.
REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
if str(REPOSITORY_ROOT) not in sys.path:
    sys.path.insert(0, str(REPOSITORY_ROOT))

from dashboard.api_client import APIClient  # noqa: E402
from dashboard.views import (  # noqa: E402
    overview,
    revision_history,
    suspicious_edits,
    system_status,
    trending,
)

st.set_page_config(page_title="WikiPulse", page_icon=str(Path(__file__).parent / "assets/wikipulse-icon.svg"), layout="wide")
st.markdown(
    """
    <style>
      .stApp { background: #ffffff; color: #182941; }
      [data-testid="stSidebar"] { background: #14233e; color: #e7eef9; }
      [data-testid="stSidebar"] [data-testid="stSidebarContent"] {
          display: flex; flex-direction: column; padding: 1rem .9rem; }
      [data-testid="stSidebar"] [data-testid="stSidebarHeader"] {
          position: absolute; top: .8rem; right: .5rem; padding: 0; z-index: 2; }
      [data-testid="stSidebar"] [data-testid="stLogoSpacer"] { display: none; }
      [data-testid="stSidebar"] [data-testid="stSidebarUserContent"] {
          display: flex; flex-direction: column; flex: 1 0 auto; padding: 0 0 .25rem; }
      [data-testid="stSidebar"] [data-testid="stSidebarUserContent"] > div,
      [data-testid="stSidebar"] [data-testid="stSidebarUserContent"] > div >
      [data-testid="stVerticalBlockBorderWrapper"],
      [data-testid="stSidebar"] [data-testid="stSidebarUserContent"] > div >
      [data-testid="stVerticalBlockBorderWrapper"] > div {
          display: flex; flex-direction: column; flex: 1 0 auto; }
      [data-testid="stSidebar"] [data-testid="stSidebarUserContent"] > div >
      [data-testid="stVerticalBlockBorderWrapper"] > div > [data-testid="stVerticalBlock"] {
          display: flex; flex-direction: column; flex: 1 0 auto; gap: .2rem; }
      [data-testid="stSidebar"] [data-testid="stSidebarUserContent"] > div >
      [data-testid="stVerticalBlockBorderWrapper"] > div > [data-testid="stVerticalBlock"] >
      [data-testid="stVerticalBlockBorderWrapper"]:has(.st-key-sidebar_settings) { margin-top: auto; }
      [data-testid="stSidebar"] .sidebar-brand {
          display: flex; align-items: center; gap: .65rem; padding: 0 2rem 0 .7rem; }
      [data-testid="stSidebar"] .sidebar-brand img { display: block; width: 38px; height: 38px; flex: none; }
      [data-testid="stSidebar"] .sidebar-brand span {
          color: #e7eef9; font-size: 1.35rem; font-weight: 700; line-height: 1; letter-spacing: -.025em; }
      [data-testid="stSidebar"] h1, [data-testid="stSidebar"] label,
      [data-testid="stSidebar"] p { color: #e7eef9; }
      [data-testid="stSidebar"] h1 { letter-spacing: -0.025em; font-size: 1.35rem; padding: 0; }
      [data-testid="stSidebar"] .sidebar-group { color: #aebfd8; font-size: .72rem;
          font-weight: 700; letter-spacing: .04em; margin: 1.25rem .7rem .3rem; }
      [data-testid="stSidebar"] .sidebar-current { position: absolute; width: 1px; height: 1px;
          padding: 0; margin: -1px; overflow: hidden; clip-path: inset(50%); white-space: nowrap; }
      [data-testid="stSidebar"] .st-key-sidebar_navigation { margin-top: .75rem; }
      [data-testid="stSidebar"] [class*="st-key-sidebar_navigation"] [data-testid="stVerticalBlock"] { gap: .1rem; }
      [data-testid="stSidebar"] [class*="st-key-sidebar_navigation"] button {
          justify-content: flex-start; text-align: left; min-height: 2.4rem;
          border: 0; border-radius: 6px; padding: .45rem .7rem; background: transparent; color: #dbe6f6;
      }
      [data-testid="stSidebar"] [class*="st-key-sidebar_navigation"] button p {
          font-size: .92rem; font-weight: 500; line-height: 1.25; }
      [data-testid="stSidebar"] [class*="st-key-sidebar_navigation"] [data-testid="stBaseButton-primary"] {
          background: #294f89; color: #fff; box-shadow: inset 3px 0 #58a6ff; }
      [data-testid="stSidebar"] [class*="st-key-sidebar_navigation"] [data-testid="stBaseButton-primary"] p {
          color: #fff; font-weight: 600; }
      [data-testid="stSidebar"] [class*="st-key-sidebar_navigation"] button:hover { background: #203b62; }
      [data-testid="stSidebar"] [class*="st-key-sidebar_navigation"] button:focus-visible {
          outline: 2px solid #a9caff; outline-offset: 2px; }
      [data-testid="stSidebar"] [class*="st-key-sidebar_settings"] [data-testid="stVerticalBlock"] { gap: .65rem; }
      [data-testid="stSidebar"] hr { border-color: #425673; margin: .4rem 0 .1rem; }
      [data-testid="stMainBlockContainer"] { padding-top: 2.25rem; max-width: 1500px; }
      [data-testid="stMainBlockContainer"] h1 { color: #122d54; letter-spacing: -0.035em; }
      [data-testid="stMainBlockContainer"] h2, [data-testid="stMainBlockContainer"] h3 {
          color: #173b72; letter-spacing: -0.02em;
      }
      [data-testid="stMetric"] {
          background: #fff; border: 1px solid #dbe6f2; border-radius: 6px;
          padding: 1rem; min-height: 112px;
      }
      [data-testid="stMetricValue"] { color: #123b79; }
      [data-testid="stMetricValue"] > div, [data-testid="stMetricLabel"] p {
          white-space: normal; overflow-wrap: anywhere; }
      [data-testid="stCaptionContainer"] { color: #52647c; }
      @media (max-width: 1100px) {
          .st-key-overview_secondary [data-testid="stHorizontalBlock"],
          .st-key-suspicious_charts [data-testid="stHorizontalBlock"] { flex-wrap: wrap; }
          .st-key-overview_secondary [data-testid="stColumn"],
          .st-key-suspicious_charts [data-testid="stColumn"] {
              width: 100% !important; min-width: 100% !important; flex: 1 1 100% !important; }
          [data-testid="stMetricValue"] { font-size: 1.6rem; }
      }
      @media (max-width: 640px) {
          [data-testid="stMainBlockContainer"] { padding-top: 1.5rem; }
      }
    </style>
    """,
    unsafe_allow_html=True,
)
settings = Settings.from_env()

# Streamlit otherwise removes widget values when a page or mode is not rendered.
_saved_filter_keys = {"overview_granularity", "overview_minutes", "overview_activity_metric",
                      "trends_period", "trends_duration", "trends_namespace", "history_period",
                      "overview_hours", "trends_hours", "status_auto_refresh", "status_interval", "status_history_minutes"}
_saved_filter_prefixes = ("trends_limit_", "trends_history_limit_", "suspicious_minutes_",
                          "suspicious_min_score_", "suspicious_signal_", "suspicious_limit_",
                          "suspicious_include_bots_", "suspicious_search_", "sidebar_auto_draft_")
for _key in list(st.session_state):
    if _key in _saved_filter_keys or _key.startswith(_saved_filter_prefixes):
        st.session_state[_key] = st.session_state[_key]


def apply_sidebar(auto_key):
    st.session_state["sidebar_applied_wiki"] = st.session_state["wiki"]
    if auto_key is not None:
        st.session_state[f"{auto_key}_auto_saved"] = st.session_state[f"sidebar_auto_draft_{auto_key}"]

with st.sidebar:
    with st.container(key="sidebar_brand"):
        icon = base64.b64encode((Path(__file__).parent / "assets/wikipulse-icon.svg").read_bytes()).decode("ascii")
        st.markdown(f'<div class="sidebar-brand"><img src="data:image/svg+xml;base64,{icon}" alt="">'
                    '<span>WikiPulse</span></div>', unsafe_allow_html=True)
    st.session_state.setdefault("page", "Overview")
    with st.container(key="sidebar_navigation"):
        st.markdown(f'<span class="sidebar-current" role="status">Trang hiện tại: {st.session_state["page"]}</span>',
                    unsafe_allow_html=True)
        for heading, pages in (
            ("WORKSPACE", (("Overview", "dashboard"), ("Trending", "trending_up"),
                           ("Suspicious Edits", "policy"))),
            ("DATA & INFRASTRUCTURE", (("Revision History", "history"), ("System Status", "monitor_heart"))),
        ):
            st.markdown(f'<div class="sidebar-group">{heading}</div>', unsafe_allow_html=True)
            for label, icon in pages:
                st.button(label, key=f"nav_{label}", icon=f":material/{icon}:", use_container_width=True,
                          type="primary" if st.session_state["page"] == label else "tertiary",
                          on_click=lambda selected=label: st.session_state.update(page=selected))
    page = st.session_state["page"]
    with st.container(key="sidebar_settings"):
        st.divider()
        st.session_state.setdefault("sidebar_applied_wiki", settings.wiki_allowlist[0])
        wiki_draft = st.selectbox("Wikipedia", settings.wiki_allowlist, key="wiki")
        wiki = st.session_state["sidebar_applied_wiki"]
        auto_key = {"Overview": "overview", "Trending": "trending", "Suspicious Edits": "suspicious",
                    "Revision History": "history"}.get(page)
        if auto_key == "history" and "DASHBOARD_FROZEN_WINDOWS" in os.environ:
            auto_key = "history_frozen"
        pending = wiki_draft != wiki
        auto_refresh = False
        if auto_key is not None:
            saved_key = f"{auto_key}_auto_saved"
            draft_key = f"sidebar_auto_draft_{auto_key}"
            st.session_state.setdefault(saved_key, auto_key != "history_frozen")
            st.session_state.setdefault(draft_key, st.session_state[saved_key])
            auto_draft = st.toggle("Auto refresh (60s)", key=draft_key)
            auto_refresh = st.session_state[saved_key]
            pending = pending or auto_draft != auto_refresh
            if page == "Suspicious Edits" and st.session_state.get(f"suspicious_paused_{wiki}"):
                st.info("Đang tạm dừng cập nhật khi xem chi tiết.")
                if st.button("Tiếp tục cập nhật", key="suspicious_resume"):
                    st.session_state[f"suspicious_paused_{wiki}"] = False
        st.button("Apply changes", key="refresh", use_container_width=True, disabled=not pending,
                  on_click=apply_sidebar, args=(auto_key,))

client = APIClient(os.getenv("DASHBOARD_API_URL", "http://localhost:18000"))
if page == "System Status":
    st.title("System Status")
    st.write("Theo dõi trạng thái hoạt động và khả năng cung cấp dữ liệu của hệ thống.")
    status_interval = system_status.controls()
else:
    status_interval = None
renderers = {
    "Overview": overview.render,
    "Trending": trending.render,
    "Suspicious Edits": suspicious_edits.render,
    "System Status": system_status.render,
    "Revision History": revision_history.render,
}


if page == "System Status":
    interval = f"{status_interval}s" if status_interval else None
elif page == "Suspicious Edits":
    interval = "60s" if auto_refresh and not st.session_state.get(f"suspicious_paused_{wiki}") else None
else:
    interval = "60s" if auto_refresh else None


@st.fragment(run_every=interval)
def render_current_page():
    renderers[page](client, wiki)


render_current_page()
