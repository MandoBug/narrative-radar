"""Read live posts from Jetstream, Bluesky's public stream."""

import asyncio
import json
from datetime import datetime, timedelta, timezone

import websockets

HOST = "wss://jetstream.us-west.bsky.network"
PATH = "/xrpc/network.bsky.jetstream.subscribeEvents"
POSTS_ONLY = "collections=app.bsky.feed.post&kinds=commit"

MAX_RETRY_SECONDS = 30
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


async def stream_events(last_event=None):
    """Yield every event after last_event, and keep going through disconnects."""
    retry_seconds = 1
    while True:
        try:
            async for event in read_connection(last_event):
                # Jetstream resends the last event we saw when we reconnect.
                if last_event and event["seq"] == last_event["seq"]:
                    continue
                last_event = event
                retry_seconds = 1
                yield event
        except (OSError, websockets.WebSocketException) as error:
            print(f"disconnected: {error}")

        print(f"reconnecting in {retry_seconds}s")
        await asyncio.sleep(retry_seconds)
        retry_seconds = min(retry_seconds * 2, MAX_RETRY_SECONDS)


async def read_connection(last_event):
    """Yield events from one connection until it closes."""
    url = f"{HOST}{PATH}?{POSTS_ONLY}"
    if last_event:
        url += f"&cursor={resume_time(last_event)}"

    async with websockets.connect(url, subprotocols=["xrpc.v1.json"]) as socket:
        print("connected to Jetstream")
        async for message in socket:
            frame = json.loads(message)
            if frame["$type"] == "error":
                raise ConnectionError(frame)

            event = frame["payload"]
            if "seq" in event:
                yield event
            else:
                print(f"server notice: {event}")


def resume_time(event):
    """Return the event's time in microseconds, which Jetstream takes as a place to resume.

    If we were gone too long, a time gets us the oldest event it still has.
    A seq would be rejected instead.
    """
    seen = datetime.fromisoformat(event["witnessedAt"])
    return (seen - EPOCH) // timedelta(microseconds=1)
