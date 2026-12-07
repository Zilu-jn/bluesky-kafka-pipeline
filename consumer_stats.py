"""Consumer 2 (stream processing): computes per-minute totals by language as posts arrive
and writes them to the posts_per_minute table.

Run: python consumer_stats.py
"""
import json
import os
from collections import defaultdict
from datetime import datetime

from dotenv import load_dotenv
from kafka import KafkaConsumer

from db import connect

load_dotenv()
consumer = KafkaConsumer(
    "bluesky-posts",
    bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"),
    group_id="bluesky-stats",                 # separate group: gets its own copy of every post
    auto_offset_reset="earliest",
    enable_auto_commit=False,
)
conn = connect()

UPSERT = """
INSERT INTO posts_per_minute (minute, lang, post_count, reply_count, media_count, total_length)
VALUES (%s, %s, %s, %s, %s, %s)
ON CONFLICT (minute, lang) DO UPDATE SET
    post_count   = posts_per_minute.post_count   + EXCLUDED.post_count,
    reply_count  = posts_per_minute.reply_count  + EXCLUDED.reply_count,
    media_count  = posts_per_minute.media_count  + EXCLUDED.media_count,
    total_length = posts_per_minute.total_length + EXCLUDED.total_length
"""

print("Computing posts per minute by language...")
while True:
    batches = consumer.poll(timeout_ms=1000, max_records=500)
    posts = [json.loads(msg.value) for msgs in batches.values() for msg in msgs]
    if not posts:
        continue

    # aggregate this batch in memory: (minute, lang) -> [posts, replies, media, total length]
    totals = defaultdict(lambda: [0, 0, 0, 0])
    for p in posts:
        minute = datetime.fromisoformat(p["event_time"]).replace(second=0, microsecond=0)
        t = totals[(minute, p["lang"])]
        t[0] += 1
        t[1] += p["post_type"] == "reply"
        t[2] += p["has_media"]
        t[3] += p["text_length"]

    with conn.cursor() as cur:
        cur.executemany(UPSERT, [(m, lang, *vals) for (m, lang), vals in totals.items()])
    conn.commit()
    consumer.commit()
    print(f"updated {len(totals)} minute/language rows from {len(posts)} posts")
