import random
from datetime import datetime, timezone
from uuid import uuid4


EVENT_TYPES = ("page_view", "add_to_cart", "purchase")


def create_event(
    user_id: int,
    seq: int,
    poison_rate: float = 0.02,
) -> dict:
    event_type = random.choice(EVENT_TYPES)

    return {
        "event_id": str(uuid4()),
        "user_id": user_id,
        "type": event_type,
        "seq": seq,
        "produced_at": datetime.now(timezone.utc).isoformat(),
        "payload": {
            "item_id": random.randint(1, 1000),
            "amount": (
                round(random.uniform(100, 10000), 2)
                if event_type == "purchase"
                else 0
            ),
            "poison": random.random() < poison_rate,
        },
    }
