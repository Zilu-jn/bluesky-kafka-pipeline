"""Shared database helpers: connection + table definitions."""
import os
import time

import psycopg
from dotenv import load_dotenv

load_dotenv()
DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://bluesky:bluesky@localhost:5432/bluesky")

SCHEMA = """
CREATE TABLE IF NOT EXISTS posts (
    post_id        TEXT PRIMARY KEY,      -- unique id: author DID + record key
    event_time     TIMESTAMPTZ NOT NULL,  -- when Bluesky published the post
    author_did     TEXT NOT NULL,
    lang           TEXT NOT NULL,         -- category: post language
    post_type      TEXT NOT NULL,         -- category: original / reply / quote
    has_media      BOOLEAN NOT NULL,
    text_length    INTEGER NOT NULL,      -- numeric
    hashtag_count  INTEGER NOT NULL,      -- numeric
    text           TEXT
);
CREATE INDEX IF NOT EXISTS posts_event_time_idx ON posts (event_time);

-- derived table written by consumer_stats.py
CREATE TABLE IF NOT EXISTS posts_per_minute (
    minute        TIMESTAMPTZ NOT NULL,
    lang          TEXT NOT NULL,
    post_count    INTEGER NOT NULL,
    reply_count   INTEGER NOT NULL,
    media_count   INTEGER NOT NULL,
    total_length  BIGINT NOT NULL,
    PRIMARY KEY (minute, lang)
);
"""


def connect():
    # keepalives stop idle cloud connections (e.g. Neon) from silently timing out
    conn = psycopg.connect(DATABASE_URL, keepalives=1, keepalives_idle=30,
                           keepalives_interval=10, keepalives_count=3)
    with conn.cursor() as cur:
        cur.execute("SELECT pg_advisory_xact_lock(706)")   # two consumers may start at once
        cur.execute(SCHEMA)
    conn.commit()
    return conn


def save_rows(conn, sql, rows):
    """Write a batch with executemany. If the connection drops, reconnect and retry the same
    batch, so no events are lost. Returns the connection to use next time."""
    while True:
        try:
            with conn.cursor() as cur:
                cur.executemany(sql, rows)
            conn.commit()
            return conn
        except psycopg.OperationalError as e:
            print(f"Database connection problem ({e}). Reconnecting in 5 s...")
            time.sleep(5)
            try:
                conn = connect()
            except psycopg.OperationalError:
                pass                                  # still down: the loop tries again
