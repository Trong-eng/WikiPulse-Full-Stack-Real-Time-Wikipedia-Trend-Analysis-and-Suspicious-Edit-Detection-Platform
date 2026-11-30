"""Describe the freshness of an observed LIVE window."""

from datetime import datetime, timedelta, timezone

import streamlit as st


def freshness_text(mode: str, window_end: datetime | None, now: datetime) -> str | None:
    if mode != "LIVE":
        return None
    if window_end is None:
        return "LIVE · Chưa có dữ liệu"
    end = window_end.astimezone(timezone.utc)
    age = now.astimezone(timezone.utc) - end
    if age < -timedelta(minutes=1):
        status = "Chưa xác minh"
    elif age > timedelta(minutes=2):
        status = "Dữ liệu chậm"
    else:
        status = "LIVE"
    return f"{status} · Cửa sổ kết thúc: {end:%Y-%m-%d %H:%M UTC}"


def render_freshness(mode: str, window_end: datetime | None, now: datetime, *, show_live: bool = True) -> None:
    text = freshness_text(mode, window_end, now)
    if text is not None and (show_live or not text.startswith("LIVE ·")):
        st.caption(text)
