import json

import pandas as pd

import ingest
import producer


def _df(rows):
    return pd.DataFrame(rows)


def _validate(df):
    mapping = ingest.suggest_mapping(list(df.columns))
    events, report = ingest.build_events(df, mapping)
    return ingest.validate_upload(df, mapping, events, report), report, events


def _levels(issues):
    return {i.level for i in issues}


def test_clean_file_passes_validation():
    issues, report, _ = _validate(_df({"user_id": ["a", "b"], "amount": ["10", "20.5"]}))
    assert "error" not in _levels(issues) and len(report.valid_ids) == 2


def test_non_numeric_amount_column_blocks_send():
    issues, _, _ = _validate(_df({"user_id": ["a", "b"], "amount": ["x", "y"]}))
    assert "error" in _levels(issues)


def test_mostly_invalid_file_blocks_send_but_some_bad_rows_only_warn():
    bad = _df({"user_id": ["a", "b", "c", "d"], "amount": ["1", "x", "y", "z"]})
    assert "error" in _levels(_validate(bad)[0])
    some_bad = _df({"user_id": list("abcdefghij"), "amount": ["1"] * 9 + ["x"]})
    issues, report, _ = _validate(some_bad)
    assert "error" not in _levels(issues) and "warning" in _levels(issues) and report.likely_quarantined == 1


def test_zero_or_negative_amounts_are_predicted_as_quarantined():
    _, report, _ = _validate(_df({"user_id": ["a", "b", "c"], "amount": ["5", "0", "-3"]}))
    assert report.likely_quarantined == 2 and len(report.valid_ids) == 1


def test_empty_file_and_double_mapping_are_errors():
    assert _levels(
        ingest.validate_upload(pd.DataFrame({"user_id": [], "amount": []}), {}, [], ingest.IngestReport())
    ) == {"error"}
    df = _df({"user_id": ["a", "b"], "amount": ["1", "2"]})
    events, report = ingest.build_events(df, {"user_id": "amount", "amount": "amount"})
    assert "error" in _levels(ingest.validate_upload(df, {"user_id": "amount", "amount": "amount"}, events, report))


def test_upload_manifest_records_expected_counts(tmp_path):
    df = _df({"user_id": ["a", "b", ""], "amount": ["5", "6", "7"]})
    _, report, events = _validate(df)
    ingest.write_upload_manifest(tmp_path, "f.csv", events, report)
    line = json.loads((tmp_path / "uploads.jsonl").read_text().splitlines()[0])
    assert line["sent"] == 3 and line["expected_quarantined"] == 1 and line["expected_unique_valid"] == 2
    assert len((tmp_path / "valid_ids.txt").read_text().split()) == 2


def test_producer_reports_event_kind_for_every_event():
    recent: list = []
    kinds = {producer.build_event(recent, 0.2, 0.2, 0.2, 0.2)[3] for _ in range(500)}
    assert kinds == {"malformed", "duplicate", "late", "normal"}
