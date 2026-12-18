import os

import psycopg


def get_connection():
    return psycopg.connect(
        host=os.getenv("DB_HOST", "postgres"),
        port=5432,
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        connect_timeout=5,
        autocommit=True,
    )


def save_event(
    conn,
    event: dict,
    consumer_id: str,
    topic: str,
    partition: int,
    offset: int,
) -> bool:

    with conn.transaction():
        with conn.cursor() as cursor:
            cursor.execute(
                "SELECT pg_advisory_xact_lock(%s::bigint)",
                (event["user_id"],),
            )

            cursor.execute(
                """
                INSERT INTO processed_events (
                    event_id,
                    user_id,
                    seq,
                    consumer_id,
                    topic,
                    partition_id,
                    kafka_offset
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (event_id) DO NOTHING
                RETURNING write_id
                """,
                (
                    event["event_id"],
                    event["user_id"],
                    event["seq"],
                    consumer_id,
                    topic,
                    partition,
                    offset,
                ),
            )

            inserted = cursor.fetchone() is not None

            if not inserted:
                cursor.execute(
                    """
                    UPDATE sink_stats
                    SET value = value + 1
                    WHERE name = 'duplicates'
                    """
                )

    return inserted
