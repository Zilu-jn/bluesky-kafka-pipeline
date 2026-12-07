"""Reads live Bluesky posts from the public Jetstream websocket and writes each one to Kafka.

Run: python producer.py
"""
import asyncio
import json
import os
from datetime import datetime, timezone

import websockets
from dotenv import load_dotenv
from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

load_dotenv()
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = "bluesky-posts"
JETSTREAM = "wss://jetstream2.us-east.bsky.network/subscribe?wantedCollections=app.bsky.feed.post"


def create_topic():
    admin = KafkaAdminClient(bootstrap_servers=BOOTSTRAP)
    try:
        admin.create_topics([NewTopic(TOPIC, num_partitions=3, replication_factor=1)])
        print(f"Created topic {TOPIC}")
    except TopicAlreadyExistsError:
        pass
    admin.close()


def to_event(msg):
    """Turn one Jetstream message into a flat post event (or None if it is not a new post)."""
    commit = msg.get("commit", {})
    if msg.get("kind") != "commit" or commit.get("operation") != "create":
        return None
    record = commit["record"]
    text = record.get("text", "")
    embed_type = record.get("embed", {}).get("$type", "")
    langs = record.get("langs") or ["unknown"]
    tags = [f for facet in record.get("facets", []) for f in facet.get("features", [])
            if f.get("$type") == "app.bsky.richtext.facet#tag"]

    if "reply" in record:
        post_type = "reply"
    elif "embed.record" in embed_type:
        post_type = "quote"
    else:
        post_type = "original"

    return {
        "post_id": f"{msg['did']}/{commit['rkey']}",
        "event_time": datetime.fromtimestamp(msg["time_us"] / 1e6, tz=timezone.utc).isoformat(),
        "author_did": msg["did"],
        "lang": langs[0].split("-")[0].lower(),       # "en-US" -> "en"
        "post_type": post_type,
        "has_media": "images" in embed_type or "video" in embed_type,
        "text_length": len(text),
        "hashtag_count": len(tags),
        "text": text[:300],
    }


async def main():
    create_topic()
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP,
        key_serializer=lambda k: k.encode(),
        value_serializer=lambda v: json.dumps(v).encode(),
    )
    sent = 0
    while True:   # reconnect forever if the websocket drops
        try:
            async with websockets.connect(JETSTREAM) as ws:
                print("Connected to Bluesky Jetstream")
                async for raw in ws:
                    event = to_event(json.loads(raw))
                    if event is None:
                        continue
                    # key = author: all posts of one author go to the same partition, in order
                    producer.send(TOPIC, key=event["author_did"], value=event)
                    sent += 1
                    if sent % 500 == 0:
                        print(f"sent {sent} posts | latest [{event['lang']}] {event['text'][:60]!r}")
        except Exception as e:
            print(f"Websocket error: {e}. Reconnecting in 3 s...")
            await asyncio.sleep(3)


if __name__ == "__main__":
    asyncio.run(main())
