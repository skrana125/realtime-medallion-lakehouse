import pandas as pd
import pytest

import ingest


def test_read_table_handles_csv_json_and_jsonl():
    csv = ingest.read_table("a.csv", ingest.SAMPLE_CSV.encode())
    assert len(csv) == 3 and "transaction_id" in csv.columns
    arr = ingest.read_table("a.json", b'[{"user_id": "u1", "amount": 5}]')
    lines = ingest.read_table("a.jsonl", b'{"user_id": "u1", "amount": 5}\n{"user_id": "u2", "amount": 6}\n')
    assert len(arr) == 1 and len(lines) == 2


def test_suggest_mapping_matches_common_column_names():
    m = ingest.suggest_mapping(["transaction_id", "customer", "timestamp", "type", "category", "device", "price"])
    assert m["event_id"] == "transaction_id"
    assert m["user_id"] == "customer"
    assert m["event_ts"] == "timestamp"
    assert m["event_type"] == "type"
    assert m["amount"] == "price"
    assert m["device_id"] == "device"


def test_build_events_from_real_csv():
    df = ingest.read_table("a.csv", ingest.SAMPLE_CSV.encode())
    events, report = ingest.build_events(df, ingest.suggest_mapping(list(df.columns)))
    assert events[0] == {
        "event_id": "t-1001",
        "user_id": "alice",
        "event_ts": "2026-12-20T10:15:00+00:00",
        "event_type": "purchase",
        "category": "electronics",
        "device_id": "dev_1",
        "amount": 249.99,
    }
    assert report.likely_quarantined == 0 and not report.generated_ids


def test_missing_optional_columns_get_defaults_and_stable_ids():
    df = pd.DataFrame({"who": ["u1", "u2"], "spend": ["10", "20"]})
    mapping = {**ingest.suggest_mapping(list(df.columns)), "user_id": "who", "amount": "spend"}
    first, report = ingest.build_events(df, mapping)
    second, _ = ingest.build_events(df, mapping)
    assert report.generated_ids and report.warnings
    assert first[0]["event_type"] == "purchase" and first[0]["category"] == "uncategorized"
    assert [e["event_id"] for e in first] == [e["event_id"] for e in second]  # re-upload = same ids
    assert first[0]["event_id"] != first[1]["event_id"]


def test_bad_rows_are_flagged_not_dropped():
    df = pd.DataFrame(
        {"user_id": ["u1", "", "u3"], "amount": ["abc", "5", "7"], "ts": ["2026-01-01", "2026-01-01", "garbage"]}
    )
    events, report = ingest.build_events(df, {**ingest.suggest_mapping(list(df.columns)), "event_ts": "ts"})
    assert len(events) == 3 and report.likely_quarantined == 3
    assert events[0]["amount"] is None and events[1]["user_id"] is None and events[2]["event_ts"] is None


def test_epoch_timestamps_are_detected():
    df = pd.DataFrame({"user_id": ["u1"], "amount": ["5"], "ts": ["1766225700"]})
    events, _ = ingest.build_events(df, {**ingest.suggest_mapping(list(df.columns)), "event_ts": "ts"})
    assert events[0]["event_ts"].startswith("2025-12-20")


def test_required_mapping_is_enforced():
    df = pd.DataFrame({"foo": ["x"]})
    with pytest.raises(ValueError, match="user_id"):
        ingest.build_events(df, ingest.suggest_mapping(list(df.columns)))
