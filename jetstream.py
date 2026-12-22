"""Read live posts from Jetstream, Bluesky's public stream."""

import asyncio
import json
from compression import zstd
from urllib.request import Request, urlopen

import websockets

EVENTS_URL = "wss://jetstream.us-west.bsky.network/xrpc/network.bsky.jetstream.subscribeEvents"
DICTIONARY_URL = "https://jetstream.us-west.bsky.network/xrpc/network.bsky.jetstream.getZstdDictionary"
POSTS_ONLY = "collections=app.bsky.feed.post&kinds=commit"

MAX_RETRY_SECONDS = 30
PING_TIMEOUT_SECONDS = 120

# Jetstream reads big numbers as a time. This one is in 2001, so we get the oldest event it has.
OLDEST_AVAILABLE = 10**15


async def stream_events(last_seq=None):
    """Yield every event after last_seq, and keep going through disconnects."""
    retry_seconds = 1
    while True:
        try:
            async for event in read_connection(last_seq):
                # Jetstream resends the last event we saw when we reconnect.
                if event["seq"] == last_seq:
                    continue
                last_seq = event["seq"]
                retry_seconds = 1
                yield event
        except websockets.InvalidStatus as error:
            print(f"rejected: {error.response.body}")
            if b"CursorTooOld" in error.response.body:
                last_seq = OLDEST_AVAILABLE
        except (OSError, websockets.WebSocketException) as error:
            print(f"disconnected: {error}")

        print(f"reconnecting in {retry_seconds}s")
        await asyncio.sleep(retry_seconds)
        retry_seconds = min(retry_seconds * 2, MAX_RETRY_SECONDS)


async def read_connection(last_seq):
    """Yield events from one connection until it closes."""
    dictionary = await asyncio.to_thread(fetch_dictionary)
    url = f"{EVENTS_URL}?{POSTS_ONLY}&zstdDictionary={dictionary.dict_id}"
    if last_seq is not None:
        url += f"&cursor={last_seq}"

    async with websockets.connect(
        url,
        subprotocols=["xrpc.v1.json"],
        # When posts flood in, the reply to our ping waits in line behind them.
        ping_timeout=PING_TIMEOUT_SECONDS,
    ) as socket:
        print("connected to Jetstream")
        async for message in socket:
            frame = json.loads(zstd.decompress(message, zstd_dict=dictionary))
            if frame["$type"] == "error":
                raise ConnectionError(frame)

            event = frame["payload"]
            if "seq" in event:
                yield event
            else:
                print(f"server notice: {event}")


def fetch_dictionary():
    """Get the list of common phrases that Jetstream shortens, so we can expand them again.

    They replace it now and then, so we ask for the current one on every connection.
    """
    request = Request(DICTIONARY_URL, headers={"User-Agent": "narrative-radar"})
    with urlopen(request, timeout=10) as response:
        return zstd.ZstdDict(response.read())