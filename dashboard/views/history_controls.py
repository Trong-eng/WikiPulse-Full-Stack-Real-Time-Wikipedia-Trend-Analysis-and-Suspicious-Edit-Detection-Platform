"""Calendar controls which survive Streamlit widget cleanup across pages."""

from datetime import date

import streamlit as st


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
