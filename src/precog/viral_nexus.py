"""
PreCog Viral Nexus — Trending Topics from Reddit + HN + Wikipedia
=================================================================
Fetches trending/viral content from free public APIs and serves it
in the format expected by kira-app's precog-bridge.ts:

    { pre_viral_topics: [...], trending_now: [...] }

Each topic: { topic, score, phase, what, why, first_seen }

Sources (all free, no API keys):
  - Reddit: /r/popular/hot.json (trending posts)
  - Hacker News: top/new stories API
  - Wikipedia: most-read articles API

Integrated into api_server.py as GET /api/viral
"""

from __future__ import annotations

import asyncio
import time
import hashlib
from datetime import datetime, timezone, timedelta

import httpx

# ── Cache ──
_cache: dict = {"data": None, "ts": 0}
CACHE_TTL = 120  # 2 minutes — matches precog-bridge.ts stale-while-revalidate


async def fetch_reddit_trending(client: httpx.AsyncClient) -> list[dict]:
    """Fetch top posts from /r/popular — free, no auth needed."""
    topics = []
    try:
        resp = await client.get(
            "https://www.reddit.com/r/popular/hot.json?limit=15",
            headers={"User-Agent": "PreCog/1.0 (viral-nexus)"},
            timeout=8,
        )
        if resp.status_code == 200:
            data = resp.json()
            for post in (data.get("data", {}).get("children", []))[:15]:
                d = post.get("data", {})
                score = d.get("score", 0)
                title = d.get("title", "")
                subreddit = d.get("subreddit", "")
                if not title or score < 100:
                    continue
                # Normalize score to 0-100
                norm_score = min(100, int((score / 50000) * 100))
                phase = (
                    "VIRAL" if score > 30000 else
                    "TIPPING" if score > 10000 else
                    "ACCELERATING" if score > 3000 else
                    "EMERGING"
                )
                topics.append({
                    "topic": title[:120],
                    "score": max(norm_score, 20),
                    "phase": phase,
                    "what": f"Trending on r/{subreddit} with {score:,} upvotes",
                    "why": f"High engagement on Reddit indicates broad cultural interest",
                    "first_seen": datetime.now(timezone.utc).isoformat(),
                    "source": "reddit",
                })
    except Exception as e:
        print(f"[VIRAL] Reddit fetch failed: {e}")
    return topics


async def fetch_hn_trending(client: httpx.AsyncClient) -> list[dict]:
    """Fetch top stories from Hacker News — free API, no auth."""
    topics = []
    try:
        resp = await client.get(
            "https://hacker-news.firebaseio.com/v0/topstories.json",
            timeout=8,
        )
        if resp.status_code != 200:
            return topics

        story_ids = resp.json()[:10]

        # Fetch stories in parallel
        tasks = [
            client.get(f"https://hacker-news.firebaseio.com/v0/item/{sid}.json", timeout=5)
            for sid in story_ids
        ]
        responses = await asyncio.gather(*tasks, return_exceptions=True)

        for r in responses:
            if isinstance(r, Exception) or r.status_code != 200:
                continue
            story = r.json()
            if not story:
                continue
            title = story.get("title", "")
            score = story.get("score", 0)
            if not title or score < 10:
                continue
            norm_score = min(100, int((score / 500) * 100))
            phase = (
                "VIRAL" if score > 400 else
                "TIPPING" if score > 200 else
                "ACCELERATING" if score > 100 else
                "EMERGING"
            )
            topics.append({
                "topic": title[:120],
                "score": max(norm_score, 15),
                "phase": phase,
                "what": f"Top story on Hacker News with {score} points",
                "why": "Tech community signal — early indicator of broader trends",
                "first_seen": datetime.now(timezone.utc).isoformat(),
                "source": "hackernews",
            })
    except Exception as e:
        print(f"[VIRAL] HN fetch failed: {e}")
    return topics


async def fetch_wikipedia_trending(client: httpx.AsyncClient) -> list[dict]:
    """Fetch most-read Wikipedia articles — free, no auth."""
    topics = []
    try:
        yesterday = (datetime.now(timezone.utc) - timedelta(days=1))
        date_path = yesterday.strftime("%Y/%m/%d")
        resp = await client.get(
            f"https://wikimedia.org/api/rest_v1/metrics/pageviews/top/en.wikipedia/all-access/{date_path}",
            headers={"User-Agent": "PreCog/1.0 (viral-nexus)"},
            timeout=8,
        )
        if resp.status_code == 200:
            data = resp.json()
            articles = data.get("items", [{}])[0].get("articles", [])
            # Skip generic pages
            skip = {"Main_Page", "Special:Search", "-", "Wikipedia:Main_Page", "Portal:Current_events"}
            for article in articles[:20]:
                title = article.get("article", "").replace("_", " ")
                views = article.get("views", 0)
                if title in skip or views < 100000:
                    continue
                norm_score = min(100, int((views / 5000000) * 100))
                topics.append({
                    "topic": title[:120],
                    "score": max(norm_score, 10),
                    "phase": "TIPPING" if views > 1000000 else "ACCELERATING",
                    "what": f"Wikipedia article with {views:,} views yesterday",
                    "why": "Mass lookup signals broad public curiosity about this topic",
                    "first_seen": datetime.now(timezone.utc).isoformat(),
                    "source": "wikipedia",
                })
    except Exception as e:
        print(f"[VIRAL] Wikipedia fetch failed: {e}")
    return topics


async def get_viral_topics() -> dict:
    """Main entry point — returns cached or fresh viral topics."""
    now = time.time()
    if _cache["data"] and (now - _cache["ts"]) < CACHE_TTL:
        return _cache["data"]

    async with httpx.AsyncClient() as client:
        reddit, hn, wiki = await asyncio.gather(
            fetch_reddit_trending(client),
            fetch_hn_trending(client),
            fetch_wikipedia_trending(client),
            return_exceptions=True,
        )

    # Handle exceptions gracefully
    if isinstance(reddit, Exception):
        reddit = []
    if isinstance(hn, Exception):
        hn = []
    if isinstance(wiki, Exception):
        wiki = []

    # Combine and sort by score
    all_topics = reddit + hn + wiki
    all_topics.sort(key=lambda t: t.get("score", 0), reverse=True)

    # Split into trending (VIRAL/TIPPING) and pre-viral (EMERGING/ACCELERATING)
    trending_now = [t for t in all_topics if t.get("phase") in ("VIRAL", "TIPPING")][:10]
    pre_viral = [t for t in all_topics if t.get("phase") in ("EMERGING", "ACCELERATING")][:10]

    result = {
        "ts": datetime.now(timezone.utc).isoformat(),
        "trending_now": trending_now,
        "pre_viral_topics": pre_viral,
        "sources": ["reddit", "hackernews", "wikipedia"],
        "total": len(all_topics),
    }

    _cache["data"] = result
    _cache["ts"] = now
    return result
