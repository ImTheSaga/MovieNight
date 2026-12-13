"""Launch the maintained Streamlit dashboard on every rerun."""
from runpy import run_module


run_module("movienight.dashboard.streamlit_app", run_name="__main__")
