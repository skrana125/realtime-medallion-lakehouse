import pandas as pd
import pytest

import dashboard_charts as ch
import dashboard_data as dd


def test_throughput_option_formats_minutes_and_uses_a_dataset():
    df = pd.DataFrame({"minute": pd.to_datetime(["2026-12-29 10:00", "2026-12-29 10:01"]), "events": [5, 9]})
    opt = ch.throughput_option(df)
    assert opt["animation"] is False and opt["series"][0]["type"] == "line"
    source = opt["dataset"]["source"]
    assert source["minute"].tolist() == ["2026-12-29 10:00", "2026-12-29 10:01"] and source["events"].tolist() == [5, 9]


def test_histogram_marks_the_alert_limit_on_the_right_bin():
    hist = dd.amount_histogram(pd.Series([1, 10, 100, 1000, 10000, 100000]), bins=5)
    opt = ch.histogram_option(hist, threshold=5000, unit="bytes")
    mark = opt["series"][0]["markLine"]
    assert "5,000" in mark["label"]["formatter"] and "bytes" in mark["label"]["formatter"]
    row = hist[(hist["bin_start"] <= 5000) & (hist["bin_end"] >= 5000)].index[0]
    assert mark["data"][0]["xAxis"] == opt["dataset"]["source"]["amount"].iloc[row]


def test_histogram_omits_the_limit_when_it_is_outside_the_data_range():
    hist = dd.amount_histogram(pd.Series([5.0, 10.0, 20.0]), bins=4)
    assert "markLine" not in ch.histogram_option(hist, threshold=500)["series"][0]
    assert "markLine" not in ch.histogram_option(hist, threshold=None)["series"][0]


def test_category_chart_is_busiest_on_top_and_height_scales():
    df = pd.DataFrame({"category": list("abc"), "events": [30, 20, 10]})
    opt = ch.category_option(df, top=2)
    assert opt["dataset"]["source"]["category"].tolist() == ["b", "a"]  # reversed: ECharts draws the last bar on top
    assert ch.category_height(1) == 86 and ch.category_height(50) == ch.category_height(12) == 372
    assert ch.category_height(0) == 86


def test_severity_counts_always_return_all_three_levels():
    df = pd.DataFrame({"severity": ["high", "high", "low"]})
    assert ch.severity_counts(df) == {"high": 2, "medium": 0, "low": 1}
    assert ch.severity_counts(pd.DataFrame()) == {"high": 0, "medium": 0, "low": 0}


def test_alerts_option_uses_minute_labels():
    df = pd.DataFrame({"minute": pd.to_datetime(["2026-12-29 10:03"]), "alerts": [4]})
    assert ch.alerts_option(df)["dataset"]["source"]["minute"].tolist() == ["10:03"]


@pytest.mark.parametrize("builder", ["throughput_option", "alerts_option"])
def test_options_are_json_serializable_for_streamlit(builder):
    import json

    df = pd.DataFrame({"minute": pd.to_datetime(["2026-12-29 10:00"]), "events": [1], "alerts": [1]})
    option = getattr(ch, builder)(df)
    option = {**option, "dataset": {"source": option["dataset"]["source"].to_dict("list")}}
    json.dumps(option)
