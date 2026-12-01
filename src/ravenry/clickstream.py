import random
import uuid
from datetime import datetime, timezone

VALID_EVENTS = {"page_view", "add_to_cart", "remove_from_cart", "checkout_start"}
SKUS = ["RVN-CLOAK-01", "RVN-SWORD-02", "RVN-SCROLL-03", "RVN-RAVEN-04", "RVN-GLASS-05"]

def build_clickstream_batch(clean_count: int = 50) -> list[dict]:
    now = datetime.now(timezone.utc).isoformat()
    events = []

    for i in range(clean_count):
        events.append({
            "event_id": str(uuid.uuid4()),
            "session_id": f"SESS-{100 + (i % 15)}",
            "user_email": f"user{i % 20}@westeros.io",
            "sku": random.choice(SKUS),
            "event_type": random.choice(tuple(VALID_EVENTS)),
            "event_ts": now,
        })

    # 3 intentional dirty records for Bronze/Silver quality checks
    events.extend([
        {
            "event_id": events[0]["event_id"],  # Duplicate event_id
            "session_id": "SESS-999",
            "user_email": "dup@westeros.io",
            "sku": "RVN-CLOAK-01",
            "event_type": "page_view",
            "event_ts": now,
        },
        {
            "event_id": str(uuid.uuid4()),
            "session_id": "SESS-998",
            "user_email": "bad1@westeros.io",
            "sku": None,
            "event_type": "add_to_cart",
            "event_ts": now,
        },
        {
            "event_id": str(uuid.uuid4()),
            "session_id": "SESS-997",
            "user_email": "bad2@westeros.io",
            "sku": "RVN-SWORD-02",
            "event_type": "BOT_SCRAPE",
            "event_ts": now,
        },
    ])
    return events