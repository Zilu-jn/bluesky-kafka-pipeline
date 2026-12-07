# 🦋 Bluesky Live Posts: Real-Time Streaming Pipeline with Kafka

**Live dashboard:** https://bluesky-live-posts.streamlit.app

## Story

Bluesky is a fast-growing social network, and every public post is broadcast in real time. I wanted to
see what the network looks like *right now*:

- How many posts per minute are published?
- In which languages?
- How much of the activity is conversation (replies) versus new posts?
- How often do people attach images or video?

This project streams every new Bluesky post through Apache Kafka into Postgres and shows it on a live
Streamlit dashboard. A stream-processing consumer keeps per-minute totals by language as posts arrive.

## Data source

**Real and live:** [Bluesky Jetstream](https://github.com/bluesky-social/jetstream), the public
websocket feed of the Bluesky network. It needs no account and no API key. The producer subscribes to
the `app.bsky.feed.post` collection, so it receives every new post (about 40 posts per second).

Each Jetstream message is turned into a flat event with 9 fields:

| Field | Type | Meaning |
|---|---|---|
| `post_id` | text | **Unique id**: author DID + record key |
| `event_time` | timestamp | **Timestamp**: when the post reached the network |
| `author_did` | text | Author's decentralized identifier (also the Kafka message key) |
| `lang` | text | **Category**: post language (`en`, `ja`, `pt`, … or `unknown`) |
| `post_type` | text | **Category**: `original`, `reply` or `quote` |
| `has_media` | boolean | Post has images or video |
| `text_length` | integer | **Numeric**: number of characters |
| `hashtag_count` | integer | **Numeric**: number of hashtags |
| `text` | text | First 300 characters of the post |

## Architecture

```mermaid
flowchart LR
    A[Bluesky Jetstream<br/>websocket] -->|~40 posts/s| B[producer.py]
    B -->|key = author_did| C[(Kafka topic<br/>bluesky-posts<br/>3 partitions)]
    C -->|group: bluesky-db-writer| D[consumer_db.py]
    C -->|group: bluesky-stats| E[consumer_stats.py<br/>per-minute totals]
    D --> F[(Postgres<br/>table: posts)]
    E --> G[(Postgres<br/>table: posts_per_minute)]
    F --> H[Streamlit dashboard<br/>auto-refresh 5 s]
    G --> H
```

| Part | File | What it does |
|---|---|---|
| 1. Source + producer | `producer.py` | Connects to Jetstream, converts each post to an event and sends it to Kafka; reconnects automatically if the websocket drops |
| 2. Kafka | `docker-compose.yml` | Single-node Kafka (KRaft). Topic **`bluesky-posts`** with 3 partitions |
| 3. Database | `consumer_db.py`, `db.py` | Consumer group **`bluesky-db-writer`** inserts every post into the `posts` table (one column per event field) |
| 4. Stream processing | `consumer_stats.py` | Consumer group **`bluesky-stats`** reads the same topic and keeps **posts per minute by language** (also replies, posts with media, total length) in a second table, `posts_per_minute`, updated with every batch |
| 5. Dashboard | `dashboard.py` | Streamlit page that re-queries Postgres every 5 seconds (`st.fragment(run_every="5s")`), with no manual reload. Its "last N minutes" windows are counted back from the newest post, so when the producer is stopped the page shows a "paused" banner and keeps the last data instead of going empty |

**Message key:** the key is `author_did`. This sends all posts from the same author to the same
partition, so each author's posts stay in order, while the many different authors spread the load
evenly across the 3 partitions.

Because the two consumers are in **different consumer groups**, each one receives its own full copy
of the stream. Both commit their Kafka offsets only after the database commit, so a crash never loses
a post. If the cloud database drops the connection, the consumers reconnect and retry the same batch
(`save_rows` in `db.py`); any posts that arrived meanwhile wait in Kafka and are caught up afterwards.

## How to run

You need Docker and Python 3.10+.

**1. Start Kafka and Postgres:**

```bash
docker compose up -d
```

**2. Install the Python packages and create your `.env`:**

```bash
python -m venv .venv && source .venv/bin/activate
```

```bash
pip install -r requirements.txt
```

```bash
cp .env.example .env
```

**3. Start each part with one command, each in its own terminal:**

```bash
python producer.py
```

```bash
python consumer_db.py
```

```bash
python consumer_stats.py
```

```bash
streamlit run dashboard.py
```

Open http://localhost:8501. New posts appear within a few seconds. To check that the table keeps
growing:

```bash
docker compose exec postgres psql -U bluesky -c "select count(*) from posts"
```

## Deploying the dashboard (Streamlit Community Cloud + Neon)

A deployed dashboard can't reach a database on your laptop, so for the public link the consumers write
to a free cloud Postgres instead:

1. **Create the database.** Sign up at [neon.tech](https://neon.tech), create a project, and copy the
   connection string (`postgresql://…neon.tech/neondb?sslmode=require`).
2. **Point the consumers at Neon.** Put the connection string in `.env` as `DATABASE_URL`, then
   restart `consumer_db.py` and `consumer_stats.py`. The tables are created automatically.
   Kafka and the producer stay local.
3. **Deploy the dashboard.**
   - Push this repository to GitHub. `.env` is git-ignored, so no password is committed.
   - At [share.streamlit.io](https://share.streamlit.io) click **Create app**, choose the repository
     and set the main file to `dashboard.py`.
   - Under **Advanced settings → Secrets**, add:
     ```toml
     DATABASE_URL = "postgresql://…neon.tech/neondb?sslmode=require"
     ```
4. **Add the link.** Put the app URL at the top of this README.

The posts table grows by roughly 55 MB per hour (~380 bytes per post), and Neon's free tier holds
0.5 GB, which is about 9 hours of stream. Run the producer while demonstrating, and empty the tables
with `TRUNCATE posts, posts_per_minute;` if needed.

## Outcome

The full pipeline ran end to end on my laptop:

- **Volume:** in the first ~5 minutes of unattended running (00:36–00:41 UTC) it stored
  **11,123 posts**, about **39 posts per second**.
- **Freshness:** new posts appear on the dashboard within ~5 seconds.
- **Consistency:** the derived table's total (`sum(post_count)` = 11,123) matches the `posts` table
  exactly, so each post was counted once.

![Dashboard](docs/dashboard.png)

What the stream showed in that window:

- **English dominates:** 71.8% of posts are in English. Next come posts with no language tag (10%),
  then Japanese (7.5%), Portuguese (4.3%), Spanish and Korean, for 34 languages in total.
- **Bluesky is conversational:** 44.5% of posts are replies and 6.8% are quote posts. Fewer than half
  are new original posts.
- **Posts are short:** the average is 97 characters, and 39% of posts are under 50 characters, far
  below the 300-character limit.
- **Media is less common:** 15.4% of posts include images or video.
