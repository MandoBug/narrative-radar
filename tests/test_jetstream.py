"""Runs the stream reader against a small fake Jetstream."""

import asyncio
import json
from urllib.parse import parse_qs, urlparse

import pytest
from compression import zstd
from websockets.asyncio.server import serve

import jetstream

SAME_TIME = "2026-12-22T01:30:11Z"
LAST_SEQ = 50


@pytest.fixture(autouse=True)
def no_waiting(monkeypatch):
    dictionary = zstd.train_dict([f"post number {i} about tesla".encode() for i in range(500)], 1000)
    monkeypatch.setattr(jetstream, "fetch_dictionary", lambda: dictionary)
    monkeypatch.setattr(jetstream, "MAX_RETRY_SECONDS", 0)


async def send_posts(socket):
    """Send posts that all share one time, and hang up after every 20."""
    query = parse_qs(urlparse(socket.request.path).query)
    start = int(query.get("cursor", [1])[0])
    for seq in range(start, min(start + 20, LAST_SEQ + 1)):
        frame = {"$type": "message", "payload": {"seq": seq, "time": SAME_TIME}}
        packed = zstd.compress(json.dumps(frame).encode(), zstd_dict=jetstream.fetch_dictionary())
        await socket.send(packed)


async def read_all():
    async with serve(send_posts, "127.0.0.1", 0, subprotocols=["xrpc.v1.json"]) as server:
        port = server.sockets[0].getsockname()[1]
        jetstream.EVENTS_URL = f"ws://127.0.0.1:{port}/events"
        received = []
        async with asyncio.timeout(10):
            async for event in jetstream.stream_events():
                received.append(event["seq"])
                if event["seq"] == LAST_SEQ:
                    return received


def test_disconnects_do_not_lose_or_repeat_posts_with_the_same_time():
    assert asyncio.run(read_all()) == list(range(1, LAST_SEQ + 1))
