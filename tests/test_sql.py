"""Runs the SQL files on a real Postgres."""

from datetime import datetime, timedelta, timezone

import psycopg
import pytest

NOON = datetime(2026, 12, 21, 12, 0, tzinfo=timezone.utc)


@pytest.fixture
def db():
    # Every test runs in a transaction that is thrown away.
    with psycopg.connect("") as connection:
        connection.execute("TRUNCATE mentions")
        yield connection
        connection.rollback()


def add_mention(db, account, when, name="Tesla", text="tesla"):
    db.execute(
        "INSERT INTO mentions VALUES (%s, %s, %s, %s, '{en}', %s)",
        [f"{account} {when}", name, account, text, when],
    )


def add_normal_day(db, people):
    """Fill two hours with the same number of people in every 10 minutes."""
    for window in range(1, 13):
        for person in range(people):
            add_mention(db, f"person {person}", NOON - timedelta(minutes=10 * window))


def spikes(db):
    return db.execute("SELECT people FROM activity WHERE is_spike").fetchall()


def copies(db):
    query = "SELECT accounts FROM copied_posts(%s, %s)"
    return db.execute(query, [NOON - timedelta(days=1), NOON + timedelta(days=1)]).fetchall()


def test_many_more_people_than_usual_is_a_spike(db):
    add_normal_day(db, people=5)
    for person in range(30):
        add_mention(db, f"new person {person}", NOON)
    assert spikes(db) == [(30,)]


def test_one_account_posting_a_lot_is_not_a_spike(db):
    add_normal_day(db, people=5)
    for second in range(300):
        add_mention(db, "loud bot", NOON + timedelta(seconds=second))
    assert spikes(db) == []


def test_same_text_from_three_accounts_is_a_copy(db):
    texts = [
        "BREAKING: Tesla lied about the brake safety report!! https://x.co/1",
        "@friend breaking tesla lied about the brake safety report",
        "Breaking - Tesla lied about the brake safety report, bit.ly/a",
    ]
    for minute, text in enumerate(texts):
        add_mention(db, f"account {minute}", NOON + timedelta(minutes=minute), text=text)
    assert copies(db) == [(3,)]


def test_one_account_repeating_itself_is_not_a_copy(db):
    text = "Tesla lied about the brake safety report and everyone should know"
    for minute in range(5):
        add_mention(db, "loud bot", NOON + timedelta(minutes=minute), text=text)
    assert copies(db) == []


def test_public_dashboard_can_see_counts_but_not_posts(db):
    add_mention(db, "someone", NOON)
    db.execute("SET ROLE grafana_public")
    assert db.execute("SELECT people FROM activity").fetchall() == [(1,)]
    with pytest.raises(psycopg.errors.InsufficientPrivilege):
        db.execute("SELECT text FROM mentions")
