import streamlit as st

from modules.common.theme import inject_global_theme, render_sidebar
from modules.whisky.whisky_view import render_expense_page as render_page


st.set_page_config(page_title="노벤타 지출관리", layout="wide")
inject_global_theme()

st.title("노벤타 지출관리")
render_sidebar(active="지출관리", business="whisky")

render_page()
