"""Run from the repository root with streamlit run dashboard/app.py."""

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

st.set_page_config(page_title="WikiPulse", page_icon="◉", layout="wide")
st.markdown(
    """
    <style>
      .stApp { background: #ffffff; color: #182941; }
      [data-testid="stSidebar"] { background: #ffffff; border-right: 1px solid #dbe6f2; }
      [data-testid="stSidebar"] h1 { color: #173b72; letter-spacing: -0.04em; }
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
      [data-testid="stCaptionContainer"] { color: #52647c; }
      @media (max-width: 640px) {
          [data-testid="stMainBlockContainer"] { padding-top: 1.5rem; }
      }
    </style>
    """,
    unsafe_allow_html=True,
)
settings = Settings.from_env()

with st.sidebar:
    st.title("◉ WikiPulse")
    page = st.radio(
        "Trang",
        ["Overview", "Trending", "Suspicious Edits", "System Status", "Revision History"],
        key="page",
        label_visibility="collapsed",
    )
    wiki = st.selectbox("Wikipedia", settings.wiki_allowlist, key="wiki")
    st.button("Xác nhận", key="refresh", use_container_width=True)
    if page in {"Overview", "Trending", "Suspicious Edits", "Revision History"}:
        auto_key = {"Overview": "overview", "Trending": "trending",
                    "Suspicious Edits": "suspicious", "Revision History": "history"}[page]
        frozen_history = page == "Revision History" and "DASHBOARD_FROZEN_WINDOWS" in os.environ
        if frozen_history:
            auto_key = "history_frozen"
        auto_refresh = st.toggle(
            "Tự động cập nhật mỗi phút",
            value=st.session_state.get(f"{auto_key}_auto_saved", not frozen_history),
            key=f"{auto_key}_auto_refresh",
        )
        st.session_state[f"{auto_key}_auto_saved"] = auto_refresh
        if page == "Suspicious Edits" and st.session_state.get(f"suspicious_paused_{wiki}"):
            st.info("Đang tạm dừng cập nhật khi xem chi tiết.")
            if st.button("Tiếp tục cập nhật", key="suspicious_resume"):
                st.session_state[f"suspicious_paused_{wiki}"] = False
    else:
        auto_refresh = False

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
