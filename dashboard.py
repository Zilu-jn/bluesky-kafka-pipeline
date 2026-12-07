"""Live Streamlit dashboard for the Bluesky post stream.

Run: streamlit run dashboard.py
"""
import os

import pandas as pd
import psycopg
import streamlit as st
from dotenv import load_dotenv

load_dotenv()
st.set_page_config(page_title="Bluesky Live Posts", page_icon="🦋", layout="wide")


def database_url():
    try:
        return st.secrets["DATABASE_URL"]        # Streamlit Cloud: set in app secrets
    except Exception:
        return os.getenv("DATABASE_URL", "postgresql://bluesky:bluesky@localhost:5432/bluesky")


def query(conn, sql):
    with conn.cursor() as cur:
        cur.execute(sql)
        return pd.DataFrame(cur.fetchall(), columns=[c.name for c in cur.description])


st.title("🦋 Bluesky Live Posts")
st.caption("New Bluesky posts → Kafka topic `bluesky-posts` → Postgres → this page. Refreshes every 5 seconds.")


@st.fragment(run_every="5s")
def live_view():
    with psycopg.connect(database_url()) as conn:
        # ---- summary numbers ------------------------------------------------------
        total = query(conn, "SELECT count(*) AS n FROM posts")["n"][0]
        recent = query(conn, """
            SELECT count(*) FILTER (WHERE event_time > now() - interval '1 minute') AS last_minute,
                   count(*)                                                       AS posts,
                   avg((post_type = 'reply')::int) * 100                          AS reply_pct,
                   avg(has_media::int) * 100                                      AS media_pct,
                   count(DISTINCT lang)                                           AS languages
            FROM posts WHERE event_time > now() - interval '10 minutes'
        """).iloc[0]

        c1, c2, c3, c4, c5 = st.columns(5)
        c1.metric("Posts stored (all time)", f"{total:,}")
        c2.metric("Posts in the last minute", f"{recent.last_minute:,}")
        c3.metric("Replies (last 10 min)", f"{recent.reply_pct or 0:.1f}%")
        c4.metric("With images/video (last 10 min)", f"{recent.media_pct or 0:.1f}%")
        c5.metric("Languages (last 10 min)", f"{recent.languages}")

        # ---- derived result from consumer_stats.py -----------------------------------
        st.subheader("Posts per minute by language (stream-processing result)")
        per_minute = query(conn, """
            WITH top AS (
                SELECT lang FROM posts_per_minute
                WHERE minute > now() - interval '30 minutes'
                GROUP BY lang ORDER BY sum(post_count) DESC LIMIT 5)
            SELECT minute, lang, post_count FROM posts_per_minute
            WHERE minute > now() - interval '30 minutes'
              AND minute < date_trunc('minute', now())          -- completed minutes only
              AND lang IN (SELECT lang FROM top)
            ORDER BY minute
        """)
        if per_minute.empty:
            st.info("Waiting for the first full minute of data... start the producer and consumers.")
        else:
            per_minute["minute (UTC)"] = pd.to_datetime(per_minute["minute"], utc=True).dt.tz_localize(None)
            chart = per_minute.pivot(index="minute (UTC)", columns="lang", values="post_count").fillna(0)
            st.line_chart(chart)

        # ---- charts on the raw posts (last 10 minutes) -------------------------------
        left, middle, right = st.columns(3)
        with left:
            st.subheader("Top languages")
            langs = query(conn, """
                SELECT lang, count(*) AS posts FROM posts
                WHERE event_time > now() - interval '10 minutes'
                GROUP BY lang ORDER BY posts DESC LIMIT 10
            """)
            st.bar_chart(langs, x="lang", y="posts", horizontal=True, sort="-posts")
        with middle:
            st.subheader("Post types")
            types = query(conn, """
                SELECT post_type, count(*) AS posts FROM posts
                WHERE event_time > now() - interval '10 minutes'
                GROUP BY post_type
            """)
            st.bar_chart(types, x="post_type", y="posts")
        with right:
            st.subheader("Post length (characters)")
            lengths = query(conn, """
                SELECT least(text_length / 50 * 50, 300) AS length_bucket, count(*) AS posts
                FROM posts WHERE event_time > now() - interval '10 minutes'
                GROUP BY 1 ORDER BY 1
            """)
            lengths["length_bucket"] = lengths["length_bucket"].map(
                lambda b: "300+" if b >= 300 else f"{b}-{b + 49}")
            st.bar_chart(lengths, x="length_bucket", y="posts", sort=False)

        # ---- latest posts --------------------------------------------------------------
        st.subheader("Latest posts")
        latest = query(conn, """
            SELECT event_time, lang, post_type, text_length, hashtag_count, text
            FROM posts ORDER BY event_time DESC LIMIT 15
        """)
        st.dataframe(latest, hide_index=True, use_container_width=True)


live_view()
