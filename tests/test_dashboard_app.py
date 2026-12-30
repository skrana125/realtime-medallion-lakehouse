"""Headless UI tests for the Streamlit dashboard (no Spark, Kafka or network needed)."""

from pathlib import Path

import pytest

pytest.importorskip("streamlit.testing.v1")
from streamlit.testing.v1 import AppTest  # noqa: E402

APP = str(Path(__file__).resolve().parents[1] / "src" / "dashboard.py")


def _run(query: dict | None = None) -> AppTest:
    at = AppTest.from_file(APP, default_timeout=30)
    for key, value in (query or {}).items():
        at.query_params[key] = value
    return at.run()


def test_default_page_is_the_synthetic_source_with_no_errors():
    at = _run()
    assert not at.exception
    assert at.session_state["group"] == "synthetic"
    assert "Generate and send" in [b.label for b in at.button]


def test_every_source_renders_without_errors():
    for label in ("Synthetic data generator", "Upload my own file", "Real-time public feed"):
        at = _run({"group": label})
        assert not at.exception, label


def test_live_group_shows_feed_dropdown_with_all_six_feeds():
    at = _run({"group": "Real-time public feed"})
    assert not at.exception
    feeds = [s for s in at.selectbox if s.key == "feed"]
    assert len(feeds) == 1
    assert len(feeds[0].options) == 6


def test_feed_is_deep_linkable():
    at = _run({"group": "Real-time public feed", "feed": "Live Flights (adsb.fi)"})
    assert not at.exception
    assert at.session_state["feed"] == "flights"
