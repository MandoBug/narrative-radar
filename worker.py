"""Read posts from Redpanda and save every mention of a tracked name to Postgres."""

import json
import os
import time
from datetime import datetime, timedelta

import psycopg
from confluent_kafka import Consumer, KafkaException, TopicPartition
from prometheus_client import start_http_server

from metrics import DELAY, NEWEST_POST, PORT
from names import find_names

REDPANDA = os.environ.get("REDPANDA", "localhost:19092")
TOPIC = "posts"
BATCH_SIZE = 500
MAX_AGE = timedelta(days=1)


def main():
    start_http_server(PORT)
    consumer = Consumer({
        "bootstrap.servers": REDPANDA,
        "group.id": "mentions-worker",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe([TOPIC])
    try:
        with connect_to_postgres() as db:
            while True:
                process_batch(consumer, db)
    except KeyboardInterrupt:
        print("stopping")
    finally:
        consumer.close()


def connect_to_postgres():
    return psycopg.connect(
        host=os.environ.get("POSTGRES_HOST", "localhost"),
        user="radar",
        dbname="radar",
        password=os.environ["POSTGRES_PASSWORD"],
    )


def process_batch(consumer, db):
    messages = read_messages(consumer)
    if not messages:
        return

    events = [json.loads(message.value()) for message in messages]
    saved = sum(apply_event(db, event) for event in events)

    # Save first, then move our place in Redpanda. If we crash in between,
    # we read the batch again, and the table ignores what it already has.
    db.commit()
    consumer.commit(offsets=next_offsets(messages), asynchronous=False)
    report_delay(events)

    if saved:
        print(f"read {len(messages)} posts, saved {saved} mentions")


def read_messages(consumer):
    messages = consumer.consume(BATCH_SIZE, timeout=1)
    for message in messages:
        if message.error():
            raise KafkaException(message.error())
    return messages


def next_offsets(messages):
    """Return where to continue in each partition.

    We say it ourselves because the client refuses to commit after a replay.
    Its own check sees old messages behind a newer bookmark and does nothing.
    """
    last_read = {message.partition(): message.offset() for message in messages}
    return [
        TopicPartition(TOPIC, partition, offset + 1)
        for partition, offset in last_read.items()
    ]


def report_delay(events):
    """Tell Prometheus how old these posts were by the time we saved them."""
    now = time.time()
    seen_at = [datetime.fromisoformat(event["time"]).timestamp() for event in events]
    for seen in seen_at:
        DELAY.observe(now - seen)
    NEWEST_POST.set(max(seen_at))


def apply_event(db, event):
    """Update the table for one event and return how many mentions were added."""
    if event["operation"] == "create" and is_old(event):
        return 0

    post_uri = f"at://{event['did']}/{event['collection']}/{event['rkey']}"

    if event["operation"] != "create":
        db.execute("DELETE FROM mentions WHERE post_uri = %s", [post_uri])
    if event["operation"] == "delete":
        return 0

    return save_mentions(db, post_uri, event)


def is_old(event):
    """Jetstream sometimes re-sends an account's whole history as if it were new."""
    try:
        written = datetime.fromisoformat(event["record"]["createdAt"])
        return datetime.fromisoformat(event["time"]) - written > MAX_AGE
    except (KeyError, TypeError, ValueError):
        # The date is missing or broken, so we cannot call the post old.
        return False


def save_mentions(db, post_uri, event):
    post = event["record"]
    # Postgres cannot store the null character, and one bad post would stop the worker.
    text = post.get("text", "").replace("\x00", "")

    saved = 0
    for name in find_names(text):
        result = db.execute(
            """
            INSERT INTO mentions (post_uri, name, author_did, text, langs, seen_at)
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT DO NOTHING
            """,
            [post_uri, name, event["did"], text, post.get("langs") or [], event["time"]],
        )
        saved += result.rowcount
    return saved


if __name__ == "__main__":
    main()
