import json
import os
import time
from collections import defaultdict
from datetime import datetime, timezone
from uuid import uuid4

from confluent_kafka import Consumer, KafkaError, TopicPartition

from sink import get_connection


BOOTSTRAP_SERVERS = os.getenv(
    "BOOTSTRAP_SERVERS",
    "kafka-1:9092,kafka-2:9092,kafka-3:9092",
)


def read_topic(topic):
    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "group.id": f"verify-{uuid4()}",
        "enable.auto.commit": False,
        "enable.partition.eof": True,
    })

    events = []

    try:
        metadata = consumer.list_topics(topic, timeout=10)
        partitions = metadata.topics[topic].partitions

        assignments = []
        end_offsets = {}

        for partition in partitions:
            low, high = consumer.get_watermark_offsets(
                TopicPartition(topic, partition),
                timeout=10,
            )

            if low < high:
                assignments.append(
                    TopicPartition(topic, partition, low)
                )
                end_offsets[partition] = high

        if not assignments:
            return events

        consumer.assign(assignments)

        deadline = time.monotonic() + 60

        while end_offsets:
            if time.monotonic() > deadline:
                raise TimeoutError(f"Cannot finish reading {topic}")

            message = consumer.poll(1)

            if message is None:
                continue

            partition = message.partition()

            if message.error():
                if message.error().code() == KafkaError._PARTITION_EOF:
                    if (
                        partition in end_offsets
                        and message.offset() >= end_offsets[partition]
                    ):
                        end_offsets.pop(partition)
                    continue

                raise RuntimeError(message.error())

            if partition not in end_offsets:
                continue

            if message.offset() < end_offsets[partition]:
                events.append(json.loads(message.value()))

            if message.offset() + 1 >= end_offsets[partition]:
                end_offsets.pop(partition)

                consumer.pause([
                    TopicPartition(topic, partition)
                ])

        return events

    finally:
        consumer.close()


def read_sink():
    with get_connection() as conn:
        rows = conn.execute(
            """
            SELECT event_id, user_id, seq
            FROM processed_events
            ORDER BY write_id
            """
        ).fetchall()

        duplicates = conn.execute(
            """
            SELECT value
            FROM sink_stats
            WHERE name = 'duplicates'
            """
        ).fetchone()[0]

    events = [
        {
            "event_id": str(event_id),
            "user_id": user_id,
            "seq": seq,
        }
        for event_id, user_id, seq in rows
    ]

    return events, duplicates


def count_order_violations(events):
    max_seen = {}
    violations = 0

    for event in events:
        user_id = event["user_id"]
        seq = event["seq"]

        previous_max = max_seen.get(user_id, 0)

        if seq < previous_max:
            violations += 1

        max_seen[user_id] = max(seq, previous_max)

    return violations


def main():
    login = os.environ["GITHUB_LOGIN"]
    print(f"{login} | {datetime.now(timezone.utc).isoformat()}")

    source_records = read_topic("events")
    dlt_records = read_topic("events.dlt")
    sink_records, duplicates = read_sink()

    source = {
        event["event_id"]: event
        for event in source_records
    }

    dlt = {
        event["event_id"]: event
        for event in dlt_records
    }

    sink = {
        event["event_id"]: event
        for event in sink_records
    }

    processed = {**sink, **dlt}

    expected_sequences = defaultdict(set)
    actual_sequences = defaultdict(set)

    for event in source.values():
        expected_sequences[event["user_id"]].add(event["seq"])

    for event in processed.values():
        actual_sequences[event["user_id"]].add(event["seq"])

    missing_sequences = 0

    print("\n=== Sequence verification ===")

    for user_id in sorted(expected_sequences.keys() | actual_sequences.keys()):
        actual = actual_sequences[user_id]
        maximum = max(expected_sequences[user_id] | actual)

        missing = set(range(1, maximum + 1)) - actual

        missing_sequences += len(missing)

        print(
            f"User {user_id:2}: "
            f"seq=1..{maximum}, "
            f"missing={len(missing)}"
        )

    lost_events = set(source) - set(processed)
    unexpected_events = set(processed) - set(source)

    routing_errors = sum(
        1
        for event_id, event in source.items()
        if event_id in processed
        and (
            (event_id in dlt) != event["payload"]["poison"]
            or (event_id in sink) == event["payload"]["poison"]
        )
    )

    violations = count_order_violations(sink_records)

    print("\n=== Verification results ===")
    print(f"Produced unique events: {len(source)}")
    print(f"Stored in sink: {len(sink)}")
    print(f"Unique DLT events: {len(dlt)}")
    print(f"Duplicate deliveries discarded: {duplicates}")
    print(f"Duplicate source records: {len(source_records) - len(source)}")
    print(f"Duplicate DLT records: {len(dlt_records) - len(dlt)}")
    print(f"Missing sequences: {missing_sequences}")
    print(f"Lost events: {len(lost_events)}")
    print(f"Unexpected events: {len(unexpected_events)}")
    print(f"Incorrectly routed events: {routing_errors}")
    print(f"Order violations: {violations}")

    valid = bool(source) and not any([
        missing_sequences,
        lost_events,
        unexpected_events,
        routing_errors,
    ])

    print(f"\nData integrity: {'PASS' if valid else 'FAIL'}")
    print(f"Event ordering: {'PASS' if violations == 0 else 'FAIL'}")

    return 0 if valid else 1


if __name__ == "__main__":
    raise SystemExit(main())
