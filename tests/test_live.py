import live_wikimedia_producer as live


def _change(**over):
    base = {
        "id": 123,
        "type": "edit",
        "wiki": "enwiki",
        "user": "Alice",
        "bot": False,
        "timestamp": 1798442686,
        "length": {"old": 1000, "new": 4200},
        "meta": {"domain": "en.wikipedia.org"},
    }
    return {**base, **over}


def test_edit_maps_to_pipeline_event():
    event, reason = live.map_change_to_event(_change())
    assert reason is None
    assert event["event_id"] == "enwiki:123"
    assert event["user_id"] == "Alice" and event["category"] == "enwiki"
    assert event["amount"] == 3200.0 and event["event_type"] == "edit" and event["device_id"] == "human"
    assert event["event_ts"].endswith("+00:00")


def test_deletions_use_absolute_size_and_bots_are_labelled():
    event, _ = live.map_change_to_event(_change(length={"old": 9000, "new": 100}, bot=True))
    assert event["amount"] == 8900.0 and event["device_id"] == "bot"


def test_unusable_changes_are_skipped_with_a_reason():
    assert live.map_change_to_event(_change(meta={"domain": "canary"})) == (None, "canary")
    assert live.map_change_to_event(_change(type="log")) == (None, "unsized_type")
    assert live.map_change_to_event(_change(length={"old": 50, "new": 50})) == (None, "zero_delta")
    assert live.map_change_to_event(_change(user=None)) == (None, "incomplete")


def test_new_page_with_no_old_length():
    event, _ = live.map_change_to_event(_change(type="new", length={"new": 700}))
    assert event["amount"] == 700.0


def test_sse_parser_handles_comments_ids_and_multiline_data():
    lines = [
        ": hello",
        "event: message",
        'id: [{"offset":1}]',
        'data: {"a": 1}',
        "",
        ": keepalive",
        "",
        "data: x",
        "data: y",
        "",
    ]
    assert list(live.iter_sse(lines)) == [('[{"offset":1}]', '{"a": 1}'), ('[{"offset":1}]', "x\ny")]
