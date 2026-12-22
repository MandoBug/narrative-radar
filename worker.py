"""Read posts from Redpanda and save every mention of a tracked name to Postgres."""

import json
import os
from datetime import datetime, timedelta

import psycopg
from confluent_kafka import Consumer, KafkaException

from names import find_names

REDPANDA = os.environ.get("REDPANDA", "localhost:19092")
TOPIC = "posts"
BATCH_SIZE = 500
MAX_AGE = timedelta(days=1)


def main():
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
    events = read_events(consumer)
    if not events:
        return

    saved = sum(apply_event(db, event) for event in events)

    # Save first, then move our place in Redpanda. If we crash in between,
    # we read the batch again, and the table ignores what it already has.
    db.commit()
    consumer.commit(asynchronous=False)

    if saved:
        print(f"read {len(events)} posts, saved {saved} mentions")


def read_events(consumer):
    messages = consumer.consume(BATCH_SIZE, timeout=1)
    for message in messages:
        if message.error():
            raise KafkaException(message.error())
    return [json.loads(message.value()) for message in messages]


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
