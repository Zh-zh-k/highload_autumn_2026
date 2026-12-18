import json
import logging
import os
import signal
import time

from confluent_kafka import (
    Consumer,
    Producer,
    KafkaException,
    TopicPartition,
)

from sink import get_connection, save_event


POD_ID = os.getenv("POD_ID", "1")
BOOTSTRAP_SERVERS = os.getenv(
    "BOOTSTRAP_SERVERS",
    "kafka-1:9092,kafka-2:9092,kafka-3:9092",
)

PROCESSING_DELAY_MS = int(os.getenv("PROCESSING_DELAY_MS", "60"))
COMMIT_INTERVAL_SECONDS = float(os.getenv("COMMIT_INTERVAL_SECONDS", "3"))
MAX_ATTEMPTS = 3

running = True

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)


def shutdown(signum, frame):
    global running
    running = False


class EventConsumer:

    def __init__(self):
        self.consumer_id = f"consumer-{POD_ID}"
        self.conn = get_connection()
        self.pending_offsets = {}
        self.processed = 0

        self.consumer = Consumer({
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "group.id": "events-processor",
            "client.id": self.consumer_id,
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "auto.offset.reset": "earliest",
            "partition.assignment.strategy": "range",
            "session.timeout.ms": 10000,
            "heartbeat.interval.ms": 3000,
        })

        self.dlt_producer = Producer({
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "client.id": f"{self.consumer_id}-dlt",
            "acks": "all",
            "enable.idempotence": True,
            "message.timeout.ms": 10000,
        })

    def commit_offsets(self, partitions=None):
        keys = (
            [(p.topic, p.partition) for p in partitions]
            if partitions is not None
            else list(self.pending_offsets)
        )

        offsets = [
            TopicPartition(topic, partition, self.pending_offsets[(topic, partition)])
            for topic, partition in keys
            if (topic, partition) in self.pending_offsets
        ]

        if not offsets:
            return

        try:
            committed = self.consumer.commit(
                offsets=offsets,
                asynchronous=False,
            )

            for partition in committed:
                if partition.error is None:
                    self.pending_offsets.pop(
                        (partition.topic, partition.partition),
                        None,
                    )

                    logging.info(
                        "Committed partition=%s next_offset=%s",
                        partition.partition,
                        partition.offset,
                    )
                else:
                    logging.error("Commit failed: %s", partition.error)

        except KafkaException as error:
            logging.error("Commit failed: %s", error)

    def on_assign(self, consumer, partitions):
        logging.info("Assigned partitions: %s", partitions)

        try:
            committed = consumer.committed(partitions, timeout=5)
            logging.info("Resume from committed offsets: %s", committed)
        except KafkaException as error:
            logging.warning("Cannot read committed offsets: %s", error)

    def on_revoke(self, consumer, partitions):
        logging.info("Revoking partitions: %s", partitions)

        self.commit_offsets(partitions)

        for partition in partitions:
            self.pending_offsets.pop(
                (partition.topic, partition.partition),
                None,
            )

    def on_lost(self, consumer, partitions):
        logging.warning("Lost partitions: %s", partitions)

        for partition in partitions:
            self.pending_offsets.pop(
                (partition.topic, partition.partition),
                None,
            )

    def send_to_dlt(self, message, reason):
        headers = [
            ("error", reason.encode()),
            ("original_topic", message.topic().encode()),
            ("original_partition", str(message.partition()).encode()),
            ("original_offset", str(message.offset()).encode()),
        ]

        while running:
            result = []

            def delivery_callback(error, delivered_message):
                result.append(error)

            try:
                self.dlt_producer.produce(
                    topic="events.dlt",
                    key=message.key(),
                    value=message.value(),
                    headers=headers,
                    on_delivery=delivery_callback,
                )

                self.dlt_producer.flush()

                if result and result[0] is None:
                    logging.warning(
                        "Sent to DLT: partition=%s offset=%s",
                        message.partition(),
                        message.offset(),
                    )
                    return True

                logging.error("DLT delivery failed: %s", result)

            except (KafkaException, BufferError) as error:
                logging.error("DLT produce error: %s", error)

            time.sleep(1)

        return False

    def process_message(self, message):
        event = json.loads(message.value())

        for attempt in range(1, MAX_ATTEMPTS + 1):
            time.sleep(PROCESSING_DELAY_MS / 1000)

            try:
                if event["payload"]["poison"]:
                    raise ValueError("Poison event")

            except ValueError as error:
                logging.warning(
                    "Processing failed: event_id=%s attempt=%s/%s",
                    event["event_id"],
                    attempt,
                    MAX_ATTEMPTS,
                )

                if attempt == MAX_ATTEMPTS:
                    return self.send_to_dlt(message, str(error))

                continue

            inserted = save_event(
                conn=self.conn,
                event=event,
                consumer_id=self.consumer_id,
                topic=message.topic(),
                partition=message.partition(),
                offset=message.offset(),
            )

            if not inserted:
                logging.warning(
                    "Duplicate discarded: event_id=%s partition=%s offset=%s",
                    event["event_id"],
                    message.partition(),
                    message.offset(),
                )

            return True

        return False

    def run(self):
        self.consumer.subscribe(
            ["events"],
            on_assign=self.on_assign,
            on_revoke=self.on_revoke,
            on_lost=self.on_lost,
        )

        last_commit = time.monotonic()

        logging.info("%s started", self.consumer_id)

        try:
            while running:
                message = self.consumer.poll(0.5)

                if message is not None:
                    if message.error():
                        logging.warning("Kafka error: %s", message.error())

                    else:
                        if not self.process_message(message):
                            break

                        self.pending_offsets[
                            (message.topic(), message.partition())
                        ] = message.offset() + 1

                        self.processed += 1

                        if self.processed % 20 == 0:
                            logging.info(
                                "Handled %s events",
                                self.processed,
                            )

                if time.monotonic() - last_commit >= COMMIT_INTERVAL_SECONDS:
                    self.commit_offsets()
                    last_commit = time.monotonic()

        finally:
            self.commit_offsets()
            self.consumer.close()
            self.dlt_producer.flush(15)
            self.conn.close()

            logging.info("%s stopped", self.consumer_id)


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, shutdown)
    signal.signal(signal.SIGINT, shutdown)

    EventConsumer().run()
