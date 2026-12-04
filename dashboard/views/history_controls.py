"""Shared history source selection and calendar controls."""

import os
from datetime import date

from wikipulse_core.hourly import HOURLY_WINDOWS

import streamlit as st


def history_uses_publication(wiki):
    enabled = os.environ.get("DASHBOARD_HISTORY_CONTINUITY_WIKIS", "").split(",")
    return (os.environ.get("DASHBOARD_HISTORY_SOURCE") == "publication"
            and wiki not in {name.strip() for name in enabled})


def time_unit_selector(wiki, *, key):
    options = ["Phút", "Ngày", "Tháng"] if history_uses_publication(wiki) else ["Phút", "Giờ", "Ngày", "Tháng"]
    if key in st.session_state and st.session_state[key] not in options:
        st.session_state[key] = options[0]
    return st.selectbox("Đơn vị thời gian", options, key=key)


def hour_window(*, key):
    return st.selectbox("Khoảng thời gian", HOURLY_WINDOWS, format_func=lambda value: f"{value} giờ", key=key)


def valid_saved_range(value, minimum, maximum):
    return (isinstance(value, (list, tuple)) and len(value) == 2
            and all(isinstance(day, date) for day in value)
            and minimum <= value[0] <= value[1] <= maximum)


def date_range(label, *, default, minimum, maximum, key):
    saved_key = f"{key}_saved"
    saved = st.session_state.get(saved_key)
    if key not in st.session_state:
        st.session_state[key] = saved if valid_saved_range(saved, minimum, maximum) else default
    value = st.date_input(label, min_value=minimum, max_value=maximum, key=key)
    if valid_saved_range(value, minimum, maximum):
        st.session_state[saved_key] = tuple(value)
    return value
