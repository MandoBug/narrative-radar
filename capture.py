"""Save live Bluesky posts to a file and measure how fast they arrive."""

import argparse
import asyncio
import json
import time
from datetime import datetime, timezone
from pathlib import Path
from statistics import median

import websockets

JETSTREAM_HOST = "wss://jetstream.us-west.bsky.network"
SUBSCRIBE_PATH = "/xrpc/network.bsky.jetstream.subscribeEvents"
POSTS_ONLY = "collections=app.bsky.feed.post&kinds=commit"

REPORT_EVERY_SECONDS = 5
PRINT_EVERY_N_EVENTS = 20
MAX_RETRY_SECONDS = 30


def main():
    args = parse_args()
    stats = Stats()
    try:
        asyncio.run(capture(args.host, args.out, args.minutes, stats))
    except KeyboardInterrupt:
        print("stopped early")
    stats.print_summary()


def parse_args():
    default_file = f"data/posts-{datetime.now():%Y%m%d-%H%M%S}.jsonl"
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--minutes", type=float, default=10)
    parser.add_argument("--out", type=Path, default=Path(default_file))
    parser.add_argument("--host", default=JETSTREAM_HOST)
    return parser.parse_args()


async def capture(host, path, minutes, stats):
    path.parent.mkdir(parents=True, exist_ok=True)
    reporter = asyncio.create_task(report_speed(stats))
    try:
        async with asyncio.timeout(minutes * 60):
            await save_events(host, path, stats)
    except TimeoutError:
        print("time is up")
    finally:
        reporter.cancel()


async def save_events(host, path, stats):
    with path.open("w", encoding="utf-8") as file:
        async for event in stream_events(host, stats):
            file.write(json.dumps(event, ensure_ascii=False) + "\n")
            stats.record(event)
            if stats.events % PRINT_EVERY_N_EVENTS == 0:
                print_post(event)


async def stream_events(host, stats):
    """Yield events forever, picking up where we left off after a disconnect."""
    last_seq = None
    retry_seconds = 1
    while True:
        try:
            async for event in read_connection(host, last_seq):
                # Jetstream resends the last event we saw when we reconnect.
                if event["seq"] == last_seq:
                    continue
                last_seq = event["seq"]
                retry_seconds = 1
                yield event
        except (OSError, websockets.WebSocketException) as error:
            print(f"disconnected: {error}")

        stats.reconnects += 1
        print(f"reconnecting in {retry_seconds}s")
        await asyncio.sleep(retry_seconds)
        retry_seconds = min(retry_seconds * 2, MAX_RETRY_SECONDS)


async def read_connection(host, last_seq):
    """Yield events from one connection until it closes."""
    url = f"{host}{SUBSCRIBE_PATH}?{POSTS_ONLY}"
    if last_seq is not None:
        url += f"&cursor={last_seq}"

    async with websockets.connect(url, subprotocols=["xrpc.v1.json"]) as socket:
        print("connected")
        async for message in socket:
            frame = json.loads(message)
            if frame["$type"] == "error":
                raise ConnectionError(frame)

            event = frame["payload"]
            if "seq" in event:
                yield event
            else:
                print(f"server notice: {event}")


async def report_speed(stats):
    while True:
        events_before = stats.events
        await asyncio.sleep(REPORT_EVERY_SECONDS)
        speed = (stats.events - events_before) / REPORT_EVERY_SECONDS
        print(f"{speed:.1f} events/sec, {stats.events} total")


def print_post(event):
    # Deleted posts have no record, so there is no text to show.
    text = event.get("record", {}).get("text", "")
    # Posts can hide control characters that would mess up the terminal.
    printable = "".join(c if c.isprintable() else " " for c in text)
    print(f"  {printable[:100]}")


class Stats:
    def __init__(self):
        self.started = time.monotonic()
        self.events = 0
        self.reconnects = 0
        self.lags = []

    def record(self, event):
        seen_by_jetstream = datetime.fromisoformat(event["time"])
        lag = datetime.now(timezone.utc) - seen_by_jetstream
        self.lags.append(lag.total_seconds())
        self.events += 1

    def print_summary(self):
        seconds = time.monotonic() - self.started
        print("\n--- summary ---")
        print(f"ran for     {seconds:.0f}s")
        print(f"events      {self.events}")
        print(f"average     {self.events / seconds:.1f} events/sec")
        print(f"reconnects  {self.reconnects}")
        if self.lags:
            print(f"median lag  {median(self.lags):.2f}s")


if __name__ == "__main__":
    main()
