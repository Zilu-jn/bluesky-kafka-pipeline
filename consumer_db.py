"""Consumer 1: reads every post from Kafka and stores it in the posts table.

Run: python consumer_db.py
"""
import json
import os

from dotenv import load_dotenv
from kafka import KafkaConsumer

from db import connect, save_rows

load_dotenv()
consumer = KafkaConsumer(
    "bluesky-posts",
    bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"),
    group_id="bluesky-db-writer",            # its own consumer group
    auto_offset_reset="earliest",
    enable_auto_commit=False,                # commit only after the rows are saved
)
conn = connect()

INSERT = """
INSERT INTO posts (post_id, event_time, author_did, lang, post_type,
                   has_media, text_length, hashtag_count, text)
VALUES (%(post_id)s, %(event_time)s, %(author_did)s, %(lang)s, %(post_type)s,
        %(has_media)s, %(text_length)s, %(hashtag_count)s, %(text)s)
ON CONFLICT (post_id) DO NOTHING
"""

total = 0
print("Writing posts to the database...")
while True:
    batches = consumer.poll(timeout_ms=1000, max_records=500)
    rows = [json.loads(msg.value) for msgs in batches.values() for msg in msgs]
    if not rows:
        continue
    for row in rows:                          # Postgres text cannot contain NUL characters
        row["text"] = row["text"].replace("\x00", "")
    conn = save_rows(conn, INSERT, rows)
    consumer.commit()                         # Kafka offsets are committed only after the save
    if (total + len(rows)) // 1000 > total // 1000:
        print(f"stored {total + len(rows):,} posts so far")
    total += len(rows)
