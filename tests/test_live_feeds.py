import re

import config
import live_feeds as lf
import live_wikimedia_producer as wiki
import validation


def test_coinbase_ticker_becomes_usd_notional():
    msg = {
        "type": "ticker",
        "product_id": "BTC-USD",
        "price": "50000.5",
        "last_size": "0.02",
        "side": "buy",
        "time": "2026-12-29T05:41:03.695420Z",
        "trade_id": 123,
    }
    event, reason = lf.map_coinbase(msg)
    assert reason is None
    assert event["event_id"] == "BTC-USD:123" and event["category"] == "BTC-USD" and event["device_id"] == "buy"
    assert event["amount"] == 1000.01 and event["user_id"] == "BTC-USD:buy"
    assert event["event_ts"].startswith("2026-12-29T05:41:03")


def test_coinbase_ignores_protocol_messages_and_flags_bad_ones():
    assert lf.map_coinbase({"type": "heartbeat"}) == (None, "_protocol")
    assert lf.map_coinbase({"type": "ticker", "product_id": "BTC-USD"})[1] == "incomplete"
    zero = {
        "type": "ticker",
        "product_id": "X-USD",
        "price": "1",
        "last_size": "0",
        "side": "sell",
        "time": "2026-12-29T05:41:03Z",
        "trade_id": 1,
    }
    assert lf.map_coinbase(zero)[1] == "zero_size"


def _post(text="hello world", **over):
    msg = {
        "did": "did:plc:abc123",
        "time_us": 1798522890523988,
        "kind": "commit",
        "commit": {
            "operation": "create",
            "collection": "app.bsky.feed.post",
            "rkey": "3n5rwz2qpwk2g",
            "record": {"$type": "app.bsky.feed.post", "text": text, "langs": ["en-US"]},
        },
    }
    msg.update(over)
    return msg


def test_bluesky_post_amount_is_text_length_and_id_is_did_plus_rkey():
    event, reason = lf.map_bluesky(_post("x" * 42))
    assert reason is None and event["amount"] == 42.0
    assert event["event_id"] == "did:plc:abc123:3n5rwz2qpwk2g" and event["user_id"] == "did:plc:abc123"
    assert event["category"] == "en-us" and event["event_type"] == "post"


def test_bluesky_replies_filters_and_noise():
    reply = _post()
    reply["commit"]["record"]["reply"] = {"parent": {}}
    assert lf.map_bluesky(reply)[0]["event_type"] == "reply"
    assert lf.map_bluesky(_post(), language="de")[1] == "_language_filter"
    assert lf.map_bluesky(_post(), language="en")[0] is not None  # "en-US" matches "en"
    assert lf.map_bluesky(_post(""))[1] == "empty_text"
    assert lf.map_bluesky({"kind": "identity"})[1] == "_protocol"
    delete = _post()
    delete["commit"]["operation"] = "delete"
    assert lf.map_bluesky(delete)[1] == "_protocol"


def test_flight_speed_mapping_and_skips():
    plane = {"hex": "A94B0B", "gs": 463.0, "category": "A3", "t": "B739", "seen_pos": 0.0}
    event, _ = lf.map_flight(plane, now_s=1_800_000_000)
    assert event["event_id"] == "a94b0b:1800000000" and event["amount"] == 463.0 and event["category"] == "A3"
    assert lf.map_flight({"hex": "a", "gs": 0}, 1)[1] == "stationary"
    assert lf.map_flight({"hex": "a"}, 1)[1] == "no_speed"
    assert lf.map_flight({"hex": "a", "gs": "ground"}, 1)[1] == "no_speed"
    assert lf.map_flight({"hex": "a", "gs": 400, "seen_pos": 300}, 1_800_000_000)[1] == "stale_position"
    # The id carries the time of the last position fix: a later poll returning the same fix (seen_pos grew by
    # exactly the poll gap) maps to the same id, so Silver dedups it instead of storing a phantom movement.
    again, _ = lf.map_flight({**plane, "seen_pos": 10.0}, now_s=1_800_000_010)
    assert again["event_id"] == event["event_id"]
    moved, _ = lf.map_flight({**plane, "seen_pos": 0.0}, now_s=1_800_000_010)
    assert moved["event_id"] != event["event_id"]


def test_flight_non_icao_address_is_kept_and_valid():
    event, _ = lf.map_flight({"hex": "~27B2CB", "gs": 249.3}, 1_800_000_000)
    assert event["event_id"] == "~27b2cb:1800000000" and event["category"] == "none"
    assert re.match(validation.LIVE_RULES["flights"]["id"], event["event_id"])


def test_citibike_status_mapping():
    info = {"s1": {"capacity": 30, "region_id": "71"}}
    st = {"station_id": "s1", "is_installed": 1, "num_bikes_available": 12, "last_reported": 1_800_000_000}
    event, _ = lf.map_citibike(st, info, now_s=1_800_000_100)
    assert event["amount"] == 12.0 and event["category"] == "medium" and event["event_id"] == "s1:1800000000"
    assert lf.map_citibike({**st, "num_bikes_available": 0}, info, 1_800_000_100)[1] == "no_bikes"
    assert lf.map_citibike({**st, "is_installed": 0}, info, 1_800_000_100)[1] == "not_installed"
    assert lf.map_citibike({**st, "last_reported": 86400}, info, 1_800_000_100)[1] == "never_reported"
    assert lf.map_citibike(st, info, now_s=1_800_000_000 + 5000)[1] == "stale"
    assert lf.map_citibike(st, {}, 1_800_000_100)[0]["category"] == "unknown"
    assert [lf.capacity_band(c) for c in (10, 20, 21, 35, 36, None)] == [
        "small",
        "small",
        "medium",
        "medium",
        "large",
        "unknown",
    ]


def test_quake_magnitude_mapping():
    feature = {
        "id": "aka2026ztbave",
        "properties": {"mag": 1.9, "time": 1798522404603, "net": "ak", "type": "earthquake", "status": "automatic"},
    }
    event, _ = lf.map_quake(feature)
    assert event["amount"] == 1.9 and event["user_id"] == "ak" and event["event_id"] == "aka2026ztbave"
    assert event["event_ts"].startswith("2026-12-2")
    assert lf.map_quake({**feature, "properties": {**feature["properties"], "mag": -0.3}})[1] == "no_positive_magnitude"
    assert lf.map_quake({**feature, "properties": {**feature["properties"], "mag": None}})[1] == "no_positive_magnitude"
    assert lf.map_quake({"properties": {}})[1] == "incomplete"
    ice = {**feature, "properties": {**feature["properties"], "type": "ice quake"}}
    assert lf.map_quake(ice)[0]["category"] == "ice_quake"


def test_area_parsing_rejects_bad_input():
    assert lf.parse_area("40.64,-73.78,250") == (40.64, -73.78, 250.0)
    for bad in ("abc", "91,0,10", "0,181,10", "0,0,300", "0,0,0", "1,2"):
        try:
            lf.parse_area(bad)
        except lf.FatalFeedError:
            continue
        raise AssertionError(f"{bad!r} should be rejected")


def test_every_mapper_output_satisfies_its_validation_rules():
    """The validator's per-source rules and the mappers must agree, or live validation would fail on real data."""
    samples = {
        "coinbase": lf.map_coinbase(
            {
                "type": "ticker",
                "product_id": "BTC-USD",
                "price": "5",
                "last_size": "2",
                "side": "sell",
                "time": "2026-12-29T05:41:03Z",
                "trade_id": 9,
            }
        )[0],
        "bluesky": lf.map_bluesky(_post("hello"))[0],
        "wikimedia": wiki.map_change_to_event(
            {
                "id": 5,
                "type": "edit",
                "wiki": "enwiki",
                "user": "A",
                "bot": False,
                "timestamp": 1798442686,
                "length": {"old": 1, "new": 9},
            }
        )[0],
        "flights": lf.map_flight({"hex": "a94b0b", "gs": 400.5, "category": "A3", "t": "B739"}, 1_800_000_000)[0],
        "citibike": lf.map_citibike(
            {
                "station_id": "66dc292c-0aca-11e7-82f6-3863bb44ef7c",
                "is_installed": 1,
                "num_bikes_available": 7,
                "last_reported": 1_800_000_000,
            },
            {},
            1_800_000_100,
        )[0],
        "earthquakes": lf.map_quake(
            {
                "id": "aka2026ztbave",
                "properties": {"mag": 2.5, "time": 1798522404603, "net": "ak", "type": "earthquake"},
            }
        )[0],
    }
    assert set(samples) == set(validation.LIVE_RULES) == set(config.LIVE_SOURCES)
    for source, event in samples.items():
        rules = validation.LIVE_RULES[source]
        assert re.match(rules["id"], event["event_id"]), (source, event["event_id"])
        assert re.match(rules["category"], event["category"]), (source, event["category"])
        assert event["event_type"] in rules["types"], source
        if rules["devices"]:
            assert event["device_id"] in rules["devices"], source
        assert 0 < event["amount"] <= rules["amount_max"], source
        if rules["whole"]:
            assert event["amount"] == int(event["amount"]), source
        assert not re.match(validation.UUID_ID, event["event_id"]), source


def test_every_live_source_has_profile_stream_and_mode():
    for key, spec in config.LIVE_SOURCES.items():
        assert spec["profile"] in config.ALERT_PROFILES and key in lf.STREAMS
        mode = config.MODES[f"live_{key}"]
        assert mode["group"] == "live" and mode["topic"].endswith(f".live.{key}")
    assert len({m["topic"] for m in config.MODES.values()}) == len(config.MODES)
