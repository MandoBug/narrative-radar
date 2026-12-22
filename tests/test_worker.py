from types import SimpleNamespace

from worker import is_old, next_offsets


def post(created_at, seen="2026-12-21T23:30:06Z"):
    return {"time": seen, "record": {"createdAt": created_at}}


def test_a_post_from_2024_is_old():
    assert is_old(post("2024-03-04T10:00:00Z"))


def test_a_post_sent_a_few_hours_late_is_not_old():
    assert not is_old(post("2026-12-21T18:00:00Z"))


def test_a_broken_date_does_not_crash_the_worker():
    assert not is_old(post("not a date"))


def test_offsets_continue_after_the_last_message_in_each_partition():
    messages = [
        SimpleNamespace(partition=lambda: 0, offset=lambda: 10),
        SimpleNamespace(partition=lambda: 1, offset=lambda: 7),
        SimpleNamespace(partition=lambda: 0, offset=lambda: 11),
    ]
    assert [(o.partition, o.offset) for o in next_offsets(messages)] == [(0, 12), (1, 8)]
