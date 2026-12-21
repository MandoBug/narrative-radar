"""Send live Bluesky posts to Redpanda."""

import asyncio
import json
import os

from confluent_kafka import Producer

from jetstream import stream_events

REDPANDA = os.environ.get("REDPANDA", "localhost:19092")
TOPIC = "posts"
REPORT_EVERY_SECONDS = 10


def main():
    producer = Producer({
        "bootstrap.servers": REDPANDA,
        "enable.idempotence": True,
        "compression.type": "zstd",
    })
    try:
        asyncio.run(ingest(producer))
    except KeyboardInterrupt:
        print("stopping")
    finally:
        # Messages wait in memory for a moment, so send what is left before we exit.
        producer.flush()


async def ingest(producer):
    """Hand every event to Redpanda and report how fast it is going."""
    counts = {"sent": 0, "saved": 0}

    def on_delivery(error, message):
        if error:
            print(f"not saved: {error}")
        else:
            counts["saved"] += 1

    reporter = asyncio.create_task(report_progress(counts))
    try:
        async for event in stream_events():
            send(producer, event, on_delivery)
            counts["sent"] += 1
    finally:
        reporter.cancel()


def send(producer, event, on_delivery):
    producer.produce(
        TOPIC,
        # Same account, same partition, so a delete never gets ahead of its post.
        key=event["did"],
        value=json.dumps(event, ensure_ascii=False),
        on_delivery=on_delivery,
    )
    # Runs on_delivery for messages Redpanda has answered.
    producer.poll(0)


async def report_progress(counts):
    while True:
        saved_before = counts["saved"]
        await asyncio.sleep(REPORT_EVERY_SECONDS)
        speed = (counts["saved"] - saved_before) / REPORT_EVERY_SECONDS
        print(f"{speed:.1f} saved/sec, {counts['sent']} sent, {counts['saved']} saved")


if __name__ == "__main__":
    main()
