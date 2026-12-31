from datetime import datetime, timedelta

import pandas as pd
import pyarrow as pa
import pytest

import dashboard_data as dd


def _alerts(rows):
    t0 = datetime(2026, 12, 29, 10, 0, 0)
    return pa.table(
        {
            "event_id": [f"e{i}" for i in range(len(rows))],
            "event_ts": [t0 + timedelta(minutes=m) for m, *_ in rows],
            "user_id": ["u"] * len(rows),
            "category": [c for _, c, *_ in rows],
            "amount": [float(a) for _, _, a, *_ in rows],
            "z_score": [z for *_, z, _ in rows],
            "alert_reason": [r for *_, r in rows],
        }
    )


def test_severity_rules():
    assert dd.alert_severity("HIGH_Z_SCORE_SPIKE", 5.0, 700, 500) == "high"  # spike AND over the limit
    assert dd.alert_severity("HIGH_Z_SCORE_SPIKE", 4.5, 300, 500) == "medium"  # spike only
    assert dd.alert_severity("HIGH_Z_SCORE_SPIKE", 9.0, 300, 500) == "high"  # extreme z-score
    assert dd.alert_severity("AMOUNT_THRESHOLD_BREACH", None, 600, 500) == "medium"
    assert dd.alert_severity("AMOUNT_THRESHOLD_BREACH", None, 1000, 500) == "high"  # twice the limit
    assert dd.alert_severity("USER_SPEND_VELOCITY", None, 100, 500) == "low"


def test_prepare_and_filter_alerts():
    table = _alerts(
        [
            (0, "a", 700, 5.0, "HIGH_Z_SCORE_SPIKE"),
            (5, "b", 520, None, "AMOUNT_THRESHOLD_BREACH"),
            (50, "a", 90, None, "USER_SPEND_VELOCITY"),
        ]
    )
    df = dd.prepare_alerts(table, 500)
    assert list(df["event_id"]) == ["e2", "e1", "e0"]  # newest first
    assert list(df["severity"]) == ["low", "medium", "high"]
    assert set(df["reason"]) == {"Statistical spike", "Over absolute limit", "High user velocity"}

    assert len(dd.filter_alerts(df)) == 3  # no selection = all
    assert list(dd.filter_alerts(df, categories=["a"])["event_id"]) == ["e2", "e0"]
    assert list(dd.filter_alerts(df, severities=["high"])["event_id"]) == ["e0"]
    assert list(dd.filter_alerts(df, reasons=["AMOUNT_THRESHOLD_BREACH"])["event_id"]) == ["e1"]
    assert list(dd.filter_alerts(df, window_minutes=10)["event_id"]) == ["e2"]  # relative to the newest alert
    assert dd.prepare_alerts(None, 500).empty and dd.filter_alerts(pd.DataFrame()).empty


def test_alerts_per_minute_buckets():
    table = _alerts(
        [(0, "a", 700, 5.0, "HIGH_Z_SCORE_SPIKE"), (0, "a", 800, 5.0, "HIGH_Z_SCORE_SPIKE"), (3, "a", 9, 5.0, "x")]
    )
    out = dd.alerts_per_minute(dd.prepare_alerts(table, 500))
    assert dict(zip(out["minute"].dt.minute, out["alerts"], strict=True)) == {0: 2, 3: 1}


def test_amount_histogram_is_log_scaled_for_wide_ranges_and_linear_otherwise():
    wide = dd.amount_histogram(pd.Series([1, 10, 100, 1000, 100000]), bins=4)
    assert wide["count"].sum() == 5 and wide["bin_end"].iloc[0] / wide["bin_start"].iloc[0] > 2  # geometric bins
    narrow = dd.amount_histogram(pd.Series([10.0, 20.0, 30.0]), bins=4)
    assert (narrow["bin_end"] - narrow["bin_start"]).round(6).nunique() == 1  # equal-width bins
    assert dd.amount_histogram(pd.Series([5.0, 5.0]))["count"].tolist() == [2]
    assert dd.amount_histogram(pd.Series([], dtype=float)).empty


def test_throughput_and_rate_ignore_the_still_filling_minute():
    base = datetime(2026, 12, 29, 10, 0, 0)
    stamps = [base + timedelta(seconds=s) for s in range(0, 180)]  # 60 events per minute for 3 minutes
    stamps += [base + timedelta(minutes=3, seconds=s) for s in range(5)]  # the newest minute has only 5 so far
    table = pa.table({"ingest_ts": stamps})
    series = dd.throughput_series(table)
    assert series["events"].tolist() == [60, 60, 60, 5]
    assert dd.events_per_second(series) == pytest.approx(1.0)  # 60/min, not dragged down by the partial minute
    assert dd.events_per_second(dd.throughput_series(None)) is None


def test_kpis_and_quarantine_percentage():
    counts = dd.LayerCounts(bronze=980, quarantine=20, silver=950, metrics=10, alerts=3)
    tp = pd.DataFrame(
        {"minute": pd.to_datetime(["2026-12-29 10:00", "2026-12-29 10:01", "2026-12-29 10:02"]), "events": [60, 60, 1]}
    )
    k = dd.compute_kpis(counts, {"bronze_to_silver": 0, "silver_to_gold": 2}, tp, 3, 12.0)
    assert k.quarantine_pct == pytest.approx(2.0)
    assert (k.bronze_to_silver_lag, k.silver_to_gold_lag, k.open_alerts) == (0, 2, 3)
    assert k.events_per_sec == pytest.approx(1.0)
    stale = dd.compute_kpis(counts, {}, tp, 3, 3600.0)
    assert stale.events_per_sec == 0.0
    assert (
        dd.compute_kpis(dd.LayerCounts(), {}, pd.DataFrame(columns=["minute", "events"]), None, None).quarantine_pct
        is None
    )
    assert dd.LayerCounts(bronze=5).has_data and not dd.LayerCounts().has_data


def test_humanize_age():
    assert dd.humanize_age(None) == "no data yet"
    assert dd.humanize_age(12) == "12s ago"
    assert dd.humanize_age(600) == "10 min ago"
    assert dd.humanize_age(2 * 3600) == "2.0 h ago"


def test_category_summary_uses_only_the_recent_window():
    t0 = datetime(2026, 12, 29, 10, 0, 0)
    table = pa.table(
        {
            "window_start": [t0, t0 + timedelta(minutes=90), t0 + timedelta(minutes=95)],
            "category": ["a", "a", "b"],
            "event_count": [10, 20, 5],
            "total_amount": [100.0, 400.0, 50.0],
            "max_amount": [20.0, 50.0, 30.0],
        }
    )
    out = dd.category_summary(table, minutes=60).set_index("category")
    assert out.loc["a", "events"] == 20 and out.loc["a", "avg_amount"] == 20.0 and out.loc["b", "events"] == 5
    assert dd.category_summary(None).empty


def test_group_validation_puts_failures_first():
    from checks_common import CheckResult

    results = [
        CheckResult("silver", "a", True, "", ""),
        CheckResult("bronze", "b", True, "", ""),
        CheckResult("gold_alerts", "c", False, "x", "y"),
        CheckResult("gold_alerts", "d", True, "", ""),
    ]
    groups = dd.group_validation(results)
    assert groups[0]["layer"] == "gold_alerts" and groups[0]["passed"] == 1 and groups[0]["total"] == 2
    assert [g["layer"] for g in groups[1:]] == ["bronze", "silver"]
    assert [r.check_name for r in groups[0]["failed"]] == ["c"]


def test_stream_lag_reads_checkpoints_and_delta_versions(tmp_path):
    mode = tmp_path / "mode"
    for name, version in (("silver_v2", 7), ("gold_v2", 3)):
        offsets = mode / "_checkpoints" / name / "offsets"
        offsets.mkdir(parents=True)
        (offsets / "0").write_text('{"conf":{}}\n{"reservoirVersion":1}\n')
        (offsets / "12").write_text(f'{{"conf":{{}}}}\n{{"reservoirVersion":{version}}}\n')
    paths = {}
    for key, latest in (("bronze", 9), ("silver", 3)):
        log = mode / key / "_delta_log"
        log.mkdir(parents=True)
        for v in range(latest + 1):
            (log / f"{v:020d}.json").write_text("{}")
        paths[key] = str(mode / key)
    assert dd.stream_lag(mode, paths) == {"bronze_to_silver": 2, "silver_to_gold": 0}
    assert dd.stream_source_offset(mode / "_checkpoints" / "nope", "delta") is None


def test_kafka_offset_sum(tmp_path):
    offsets = tmp_path / "offsets"
    offsets.mkdir()
    (offsets / "4").write_text('{"conf":{}}\n{"topic.x":{"0":10,"1":20,"2":5}}\n')
    assert dd.stream_source_offset(tmp_path, "kafka") == 35


def test_format_amount_is_unit_aware():
    assert dd.format_amount(12400.0, "USD") == "$12,400"
    assert dd.format_amount(9.5, "USD") == "$9.50"
    assert dd.format_amount(8040, "bytes") == "8,040 bytes"
    assert dd.format_amount(4.5, "mag") == "4.50 mag"
    assert dd.format_amount(463.0, "kn") == "463 kn"
    assert dd.format_amount(None) == "n/a" and dd.format_amount(float("nan"), "bytes") == "n/a"
    assert dd.format_amount(5.0) == "5"


def test_explain_alert_wording_per_reason():
    spike = {
        "alert_reason": "HIGH_Z_SCORE_SPIKE",
        "amount": 900.0,
        "baseline_avg": 60.0,
        "z_score": 6.2,
        "category": "gaming",
    }
    assert (
        dd.explain_alert(spike) == "900 is 6.2 standard deviations above the recent average of 60 for category gaming."
    )
    assert "absolute limit" in dd.explain_alert({"alert_reason": "AMOUNT_THRESHOLD_BREACH", "amount": 700.0}, "USD")
    velocity = {"alert_reason": "USER_SPEND_VELOCITY", "amount": 400.0, "user_spend_window": 1200.0}
    assert "$1,200" in dd.explain_alert(velocity, "USD") and "5-minute" in dd.explain_alert(velocity, "USD")
    assert "flagged by X" in dd.explain_alert({"alert_reason": "X", "amount": 1.0})


def test_csv_export_round_trips():
    df = pd.DataFrame({"a": [1, 2], "b": ["x", "y"]})
    assert pd.read_csv(__import__("io").BytesIO(dd.to_csv_bytes(df))).equals(df)


def _health(**over):
    base = dict(kafka_ok=True, running=3, total=3, has_data=True, age_s=5.0, lag_total=0, expects_stream=True)
    return dd.pipeline_health(**{**base, **over})


def test_health_reports_the_most_important_problem_first():
    assert _health(kafka_ok=False, running=0).level == "error"
    assert _health(running=0, has_data=False).title == "Ready to start"
    stopped = _health(running=0)
    assert stopped.level == "idle" and "Last event" in stopped.detail
    assert _health(running=2).title == "Pipeline partly running"
    assert _health(age_s=None).title == "Warming up"
    assert _health(lag_total=dd.LAG_WARN_BATCHES).title == "Falling behind"
    assert _health().level == "ok"


def test_silence_is_a_warning_for_live_feeds_but_normal_for_generated_data():
    live = _health(age_s=3600, expects_stream=True)
    assert live.level == "warning" and live.title == "Feed has gone quiet"
    generated = _health(age_s=3600, expects_stream=False)
    assert generated.level == "info" and generated.title == "Waiting for events"
