"""Send live Bluesky posts to Redpanda."""

import asyncio
import json
import os

from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition

from jetstream import stream_events

REDPANDA = os.environ.get("REDPANDA", "localhost:19092")
TOPIC = "posts"
REPORT_EVERY_SECONDS = 10


def main():
    last_event = find_last_event()
    producer = Producer({
        "bootstrap.servers": REDPANDA,
        "enable.idempotence": True,
        "compression.type": "zstd",
    })
    try:
        asyncio.run(ingest(producer, last_event))
    except KeyboardInterrupt:
        print("stopping")
    finally:
        # Messages wait in memory for a moment, so send what is left before we exit.
        producer.flush()


def find_last_event():
    """Find where we stopped by looking at the newest event in each partition."""
    consumer = Consumer({"bootstrap.servers": REDPANDA, "group.id": "ingester"})
    partitions = consumer.list_topics(TOPIC, timeout=10).topics[TOPIC].partitions
    newest = [read_newest(consumer, partition) for partition in partitions]
    consumer.close()

    # If we crashed, one partition may have missed a few posts. Starting from the
    # one furthest behind sends some posts twice, which is better than losing any.
    return min(filter(None, newest), key=lambda event: event["seq"], default=None)


def read_newest(consumer, partition):
    start, end = consumer.get_watermark_offsets(TopicPartition(TOPIC, partition), timeout=10)
    if start == end:
        return None

    consumer.assign([TopicPartition(TOPIC, partition, end - 1)])
    message = consumer.poll(10)
    if message is None or message.error():
        raise KafkaException(f"could not read partition {partition}")
    return json.loads(message.value())


async def ingest(producer, last_event):
    """Hand every event to Redpanda and report how fast it is going."""
    counts = {"sent": 0, "saved": 0}

    def on_delivery(error, message):
        if error:
            print(f"not saved: {error}")
        else:
            counts["saved"] += 1

    reporter = asyncio.create_task(report_progress(counts))
    try:
        async for event in stream_events(last_event):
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
