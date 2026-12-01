from ravenry.clickstream import VALID_EVENTS, build_clickstream_batch

REQUIRED_KEYS = {"event_id", "session_id", "user_email", "sku", "event_type", "event_ts"}

def test_batch_size_and_keys():
    events = build_clickstream_batch(clean_count=10)
    assert len(events) == 13  # 10 clean + 3 intentional dirty records
    for event in events:
        assert REQUIRED_KEYS.issubset(event.keys())

def test_clean_and_dirty_events():
    events = build_clickstream_batch(clean_count=10)
    clean_events = events[:10]
    dirty_events = events[10:]

    assert all(e["event_type"] in VALID_EVENTS and e["sku"] for e in clean_events)
    assert any(e["event_type"] not in VALID_EVENTS or not e["sku"] for e in dirty_events)