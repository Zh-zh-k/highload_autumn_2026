import json
import logging
import os
import random
import signal
import time
from pathlib import Path

from confluent_kafka import Producer, KafkaException

from event import create_event


POD_ID = int(os.getenv("POD_ID", "1"))
BOOTSTRAP_SERVERS = os.getenv(
    "BOOTSTRAP_SERVERS",
    "kafka-1:9092,kafka-2:9092,kafka-3:9092",
)
EVENTS_PER_SECOND = float(os.getenv("EVENTS_PER_SECOND", "10"))
USERS_PER_POD = int(os.getenv("USERS_PER_POD", "5"))
KEY_MODE = os.getenv("KEY_MODE", "user_id")
POISON_RATE = float(os.getenv("POISON_RATE", "0.02"))

STATE_FILE = Path("/state/producer.json")

running = True

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)


def shutdown(signum, frame):
    global running
    running = False


def save_state(state):
    STATE_FILE.parent.mkdir(parents=True, exist_ok=True)
    temporary_file = STATE_FILE.with_suffix(".tmp")
    temporary_file.write_text(json.dumps(state))
    temporary_file.replace(STATE_FILE)


def load_state():
    if STATE_FILE.exists():
        return json.loads(STATE_FILE.read_text())

    return {"sequences": {}, "pending": None}


def send_event(producer, event):
    result = []

    def delivery_callback(error, message):
        result.append(error)

        if error is not None:
            logging.error(
                "Delivery failed: event_id=%s error=%s",
                event["event_id"],
                error,
            )

    key = (
        str(event["user_id"]).encode()
        if KEY_MODE == "user_id"
        else None
    )

    try:
        producer.produce(
            topic="events",
            key=key,
            value=json.dumps(event).encode(),
            on_delivery=delivery_callback,
        )

        producer.flush()

        return bool(result) and result[0] is None

    except (KafkaException, BufferError) as error:
        logging.error("Produce error: %s", error)
        return False


def main():
    if KEY_MODE not in ("user_id", "none"):
        raise ValueError(f"Unknown KEY_MODE: {KEY_MODE}")

    signal.signal(signal.SIGTERM, shutdown)
    signal.signal(signal.SIGINT, shutdown)

    producer = Producer({
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "client.id": f"producer-{POD_ID}",
        "acks": "all",
        "enable.idempotence": True,
        "message.timeout.ms": 10000,
        "partitioner": "consistent_random",
        "sticky.partitioning.linger.ms": 0,
    })

    first_user = (POD_ID - 1) * USERS_PER_POD + 1
    users = list(range(first_user, first_user + USERS_PER_POD))

    state = load_state()
    sent = 0

    logging.info(
        "Producer %s started: users=%s, key_mode=%s, rate=%s",
        POD_ID,
        users,
        KEY_MODE,
        EVENTS_PER_SECOND,
    )

    try:
        while running:
            started_at = time.monotonic()

            if state["pending"] is None:
                user_id = random.choice(users)
                seq = state["sequences"].get(str(user_id), 0) + 1

                state["pending"] = create_event(
                    user_id,
                    seq,
                    POISON_RATE,
                )

                save_state(state)

            event = state["pending"]

            if send_event(producer, event):
                state["sequences"][str(event["user_id"])] = event["seq"]
                state["pending"] = None
                save_state(state)

                sent += 1

                if sent % 20 == 0:
                    logging.info("Successfully sent %s events", sent)

                elapsed = time.monotonic() - started_at
                time.sleep(max(0, 1 / EVENTS_PER_SECOND - elapsed))

            elif running:
                logging.warning("Retrying the same event")
                time.sleep(1)

    finally:
        remaining = producer.flush(15)

        logging.info(
            "Producer stopped: sent=%s, buffered=%s, pending=%s",
            sent,
            remaining,
            state["pending"] is not None,
        )


if __name__ == "__main__":
    main()
