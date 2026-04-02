"""
PreCog API Server
=================
FastAPI backend that bridges the 5 SQLite signal collectors to the
Three.js WebGL dashboard.

Choice rationale:
  - FastAPI: async I/O, native SSE, auto-docs at /docs, no extra deps
    beyond what Flask already requires (both are ASGI/WSGI thin wrappers)
  - Single file: the backend is NOT the star. The 3D frontend is.
  - Runs alongside the existing sovereign dashboard (different port: 8502)

Usage:
    pip install fastapi uvicorn[standard] aiofiles

    # Dev (hot-reload)
    uvicorn src.precog.api_server:app --host 0.0.0.0 --port 8502 --reload

    # Production ($5 VPS — single worker is fine for this data volume)
    uvicorn src.precog.api_server:app --host 0.0.0.0 --port 8502 --workers 1

Update frequencies (tight loop, but SQLite reads are microseconds):
    /api/signals     — polled by frontend every 3s
    /api/tension     — polled every 3s
    /api/alerts      — polled every 5s
    /api/correlation — polled every 10s
    /api/events      — SSE stream, server pushes every 2s

Author: Taylor (Sovereign AI)
Date:   2026-03-15
"""

from __future__ import annotations

import asyncio
import json
import math
import os
import sqlite3
import time
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import AsyncGenerator

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles

from .viral_nexus import get_viral_topics

# ---------------------------------------------------------------------------
# CONFIGURATION — edit these paths if your collectors write elsewhere
# ---------------------------------------------------------------------------

BASE_DIR = Path(__file__).resolve().parent.parent.parent   # repo root
DATA_DIR = Path(os.environ.get("PRECOG_DATA_DIR", str(BASE_DIR / "data" / "precog")))

DB_PATHS = {
    "grid":      DATA_DIR / "grid_frequency.db",
    "cert":      DATA_DIR / "cert_transparency.db",
    "lightning": DATA_DIR / "lightning.db",
    "dns":       DATA_DIR / "dns_bgp.db",
    "lmp":       DATA_DIR / "lmp_pricing.db",
    "tension":   DATA_DIR / "tension.db",
    "alerts":    DATA_DIR / "alerts.db",
}

STATIC_DIR = BASE_DIR / "dashboard" / "static"
PORT       = int(os.environ.get("PORT", 9000))


# ---------------------------------------------------------------------------
# DATABASE HELPERS — all reads are synchronous SQLite (fast enough)
# ---------------------------------------------------------------------------

def _db(name: str) -> sqlite3.Connection:
    """Open a read-only connection to a signal DB. Returns None if missing."""
    path = DB_PATHS.get(name)
    if path is None or not path.exists():
        return None
    try:
        conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True,
                               check_same_thread=False)
        conn.row_factory = sqlite3.Row
        return conn
    except Exception:
        return None


def _query_one(conn, sql: str, params=()):
    if conn is None:
        return None
    try:
        cur = conn.execute(sql, params)
        row = cur.fetchone()
        return dict(row) if row else None
    except Exception:
        return None


def _query_many(conn, sql: str, params=(), limit: int = 100):
    if conn is None:
        return []
    try:
        cur = conn.execute(sql, params)
        return [dict(r) for r in cur.fetchmany(limit)]
    except Exception:
        return []


# ---------------------------------------------------------------------------
# SIGNAL READERS — one per collector; each returns a normalised dict
#
# If a DB doesn't exist yet (collector not running), we return a graceful
# placeholder so the frontend never crashes on missing data.
# ---------------------------------------------------------------------------

SIGNAL_META = {
    "grid":      {"label": "Grid Frequency",    "unit": "Hz",   "color": "#00fff7", "nominal": 60.0},
    "cert":      {"label": "Cert Transparency", "unit": "certs","color": "#00ff88", "nominal": 0.0},
    "lightning": {"label": "Lightning EM",      "unit": "strikes","color":"#ffb300","nominal": 0.0},
    "dns":       {"label": "DNS / BGP",         "unit": "events","color": "#c77dff","nominal": 0.0},
    "lmp":       {"label": "LMP Nodal Price",   "unit": "$/MWh", "color": "#4fc3f7","nominal": 50.0},
}


def _placeholder_signal(sig_id: str) -> dict:
    meta = SIGNAL_META[sig_id]
    return {
        "id":         sig_id,
        "label":      meta["label"],
        "unit":       meta["unit"],
        "color":      meta["color"],
        "value":      None,
        "value_str":  "— (no data)",
        "anomaly":    False,
        "anomaly_score": 0.0,
        "z_score":    0.0,
        "last_updated": None,
        "history":    [],          # last 100 readings for sparkline
    }


def read_grid_signal() -> dict:
    """
    Expected schema (grid_frequency.db):
        CREATE TABLE readings (
            ts          REAL,      -- Unix timestamp
            freq_hz     REAL,      -- e.g. 59.97
            z_score     REAL,      -- pre-computed by collector
            is_anomaly  INTEGER    -- 0/1
        );
    """
    conn = _db("grid")
    if conn is None:
        return _placeholder_signal("grid")

    latest = _query_one(conn, """
        SELECT ts, freq_hz, z_score, is_anomaly
        FROM readings
        ORDER BY ts DESC LIMIT 1
    """)
    history_rows = _query_many(conn, """
        SELECT freq_hz FROM readings ORDER BY ts DESC LIMIT 100
    """)
    conn.close()

    if not latest:
        return _placeholder_signal("grid")

    hz    = latest["freq_hz"]
    nom   = SIGNAL_META["grid"]["nominal"]
    delta = hz - nom

    return {
        "id":         "grid",
        "label":      SIGNAL_META["grid"]["label"],
        "unit":       SIGNAL_META["grid"]["unit"],
        "color":      SIGNAL_META["grid"]["color"],
        "value":      hz,
        "value_str":  f"{hz:.3f} Hz",
        "anomaly":    bool(latest["is_anomaly"]),
        "anomaly_score": min(abs(latest["z_score"]) / 5.0, 1.0),  # normalise to 0-1
        "z_score":    latest["z_score"],
        "delta":      f"{delta:+.4f} Hz",
        "last_updated": latest["ts"],
        "history":    [r["freq_hz"] for r in reversed(history_rows)],
    }


def read_cert_signal() -> dict:
    """
    Expected schema (cert_transparency.db):
        CREATE TABLE certs (
            ts          REAL,
            domain      TEXT,
            issuer      TEXT,
            is_anomaly  INTEGER,
            z_score     REAL
        );
    """
    conn = _db("cert")
    if conn is None:
        return _placeholder_signal("cert")

    count_row = _query_one(conn, """
        SELECT COUNT(*) as cnt, AVG(z_score) as avg_z,
               MAX(is_anomaly) as any_anomaly
        FROM certs
        WHERE ts > ?
    """, (time.time() - 3600,))   # last 1 hour

    history_rows = _query_many(conn, """
        SELECT ts, COUNT(*) as cnt
        FROM certs
        GROUP BY CAST(ts/60 AS INTEGER)
        ORDER BY ts DESC LIMIT 100
    """)
    conn.close()

    if not count_row:
        return _placeholder_signal("cert")

    cnt       = count_row["cnt"] or 0
    avg_z     = count_row["avg_z"] or 0.0
    is_anomaly = bool(count_row["any_anomaly"])

    return {
        "id":         "cert",
        "label":      SIGNAL_META["cert"]["label"],
        "unit":       SIGNAL_META["cert"]["unit"],
        "color":      SIGNAL_META["cert"]["color"],
        "value":      cnt,
        "value_str":  f"{cnt} certs/hr",
        "anomaly":    is_anomaly,
        "anomaly_score": min(abs(avg_z) / 5.0, 1.0),
        "z_score":    avg_z,
        "last_updated": time.time(),
        "history":    [r["cnt"] for r in reversed(history_rows)],
    }


def read_lightning_signal() -> dict:
    """
    Expected schema (lightning.db):
        CREATE TABLE strikes (
            ts          REAL,
            lat         REAL,
            lon         REAL,
            intensity_db REAL,
            cluster_id  INTEGER,
            is_anomaly  INTEGER,
            z_score     REAL
        );
    """
    conn = _db("lightning")
    if conn is None:
        return _placeholder_signal("lightning")

    latest = _query_one(conn, """
        SELECT COUNT(*) as cnt, AVG(intensity_db) as avg_db,
               MAX(is_anomaly) as any_anomaly, MAX(z_score) as max_z
        FROM strikes
        WHERE ts > ?
    """, (time.time() - 900,))    # last 15 min

    history_rows = _query_many(conn, """
        SELECT ts, COUNT(*) as cnt
        FROM strikes
        GROUP BY CAST(ts/60 AS INTEGER)
        ORDER BY ts DESC LIMIT 100
    """)
    conn.close()

    if not latest:
        return _placeholder_signal("lightning")

    cnt    = latest["cnt"] or 0
    avg_db = latest["avg_db"] or 0.0
    max_z  = latest["max_z"] or 0.0
    is_anomaly = bool(latest["any_anomaly"])

    return {
        "id":         "lightning",
        "label":      SIGNAL_META["lightning"]["label"],
        "unit":       SIGNAL_META["lightning"]["unit"],
        "color":      SIGNAL_META["lightning"]["color"],
        "value":      cnt,
        "value_str":  f"{cnt} strikes / 15min",
        "anomaly":    is_anomaly,
        "anomaly_score": min(abs(max_z) / 5.0, 1.0),
        "z_score":    max_z,
        "avg_intensity_db": avg_db,
        "last_updated": time.time(),
        "history":    [r["cnt"] for r in reversed(history_rows)],
    }


def read_dns_signal() -> dict:
    """
    Expected schema (dns_bgp.db):
        CREATE TABLE events (
            ts          REAL,
            event_type  TEXT,   -- 'bgp_withdrawal', 'ns_change', 'new_domain'
            asn         TEXT,
            prefix      TEXT,
            is_anomaly  INTEGER,
            z_score     REAL
        );
    """
    conn = _db("dns")
    if conn is None:
        return _placeholder_signal("dns")

    latest = _query_one(conn, """
        SELECT COUNT(*) as cnt, MAX(z_score) as max_z,
               MAX(is_anomaly) as any_anomaly
        FROM events
        WHERE ts > ?
    """, (time.time() - 3600,))

    history_rows = _query_many(conn, """
        SELECT ts, COUNT(*) as cnt
        FROM events
        GROUP BY CAST(ts/60 AS INTEGER)
        ORDER BY ts DESC LIMIT 100
    """)
    conn.close()

    if not latest:
        return _placeholder_signal("dns")

    cnt    = latest["cnt"] or 0
    max_z  = latest["max_z"] or 0.0
    is_anomaly = bool(latest["any_anomaly"])

    return {
        "id":         "dns",
        "label":      SIGNAL_META["dns"]["label"],
        "unit":       SIGNAL_META["dns"]["unit"],
        "color":      SIGNAL_META["dns"]["color"],
        "value":      cnt,
        "value_str":  f"{cnt} BGP/DNS events/hr",
        "anomaly":    is_anomaly,
        "anomaly_score": min(abs(max_z) / 5.0, 1.0),
        "z_score":    max_z,
        "last_updated": time.time(),
        "history":    [r["cnt"] for r in reversed(history_rows)],
    }


def read_lmp_signal() -> dict:
    """
    Expected schema (lmp_pricing.db):
        CREATE TABLE prices (
            ts          REAL,
            node        TEXT,
            price_mwh   REAL,
            z_score     REAL,
            is_anomaly  INTEGER
        );
    """
    conn = _db("lmp")
    if conn is None:
        return _placeholder_signal("lmp")

    latest = _query_one(conn, """
        SELECT ts, price_mwh, z_score, is_anomaly, node
        FROM prices
        ORDER BY ts DESC LIMIT 1
    """)
    history_rows = _query_many(conn, """
        SELECT price_mwh FROM prices ORDER BY ts DESC LIMIT 100
    """)
    conn.close()

    if not latest:
        return _placeholder_signal("lmp")

    price  = latest["price_mwh"]
    nom    = SIGNAL_META["lmp"]["nominal"]
    delta  = price - nom
    z      = latest["z_score"]
    is_anomaly = bool(latest["is_anomaly"])

    return {
        "id":         "lmp",
        "label":      SIGNAL_META["lmp"]["label"],
        "unit":       SIGNAL_META["lmp"]["unit"],
        "color":      SIGNAL_META["lmp"]["color"],
        "value":      price,
        "value_str":  f"${price:.2f}/MWh",
        "anomaly":    is_anomaly,
        "anomaly_score": min(abs(z) / 5.0, 1.0),
        "z_score":    z,
        "delta":      f"{delta:+.2f} $/MWh",
        "node":       latest["node"],
        "last_updated": latest["ts"],
        "history":    [r["price_mwh"] for r in reversed(history_rows)],
    }


SIGNAL_READERS = {
    "grid":      read_grid_signal,
    "cert":      read_cert_signal,
    "lightning": read_lightning_signal,
    "dns":       read_dns_signal,
    "lmp":       read_lmp_signal,
}


def read_all_signals() -> list[dict]:
    return [fn() for fn in SIGNAL_READERS.values()]


# ---------------------------------------------------------------------------
# TENSION SCORE READER
# ---------------------------------------------------------------------------

def read_tension() -> dict:
    """
    Expected schema (tension.db):
        CREATE TABLE scores (
            ts           REAL,
            score        REAL,   -- 0.0-1.0 (normalised epistemic tension)
            contributing TEXT,   -- JSON list of contributing signal IDs
            regime       TEXT    -- 'calm'|'elevated'|'alert'|'critical'
        );
    """
    conn = _db("tension")
    latest = None
    history = []

    if conn is not None:
        latest  = _query_one(conn, "SELECT * FROM scores ORDER BY ts DESC LIMIT 1")
        history = _query_many(conn, "SELECT score FROM scores ORDER BY ts DESC LIMIT 100")
        conn.close()

    if not latest:
        # Derive a live tension score from signal z-scores if tension DB missing
        signals    = read_all_signals()
        z_scores   = [s["z_score"] for s in signals if s.get("z_score") is not None]
        max_z      = max(z_scores, default=0.0)
        raw_score  = min(max_z / 5.0, 1.0)
        anomalies  = [s["id"] for s in signals if s.get("anomaly")]
        regime     = (
            "critical" if raw_score > 0.85 else
            "alert"    if raw_score > 0.65 else
            "elevated" if raw_score > 0.40 else
            "calm"
        )
        return {
            "score":          round(raw_score, 4),
            "score_pct":      int(raw_score * 100),
            "regime":         regime,
            "contributing":   anomalies,
            "ts":             time.time(),
            "history":        [],
        }

    score      = latest["score"]
    contrib    = json.loads(latest.get("contributing") or "[]")
    regime     = latest.get("regime", "calm")
    return {
        "score":        round(score, 4),
        "score_pct":    int(score * 100),
        "regime":       regime,
        "contributing": contrib,
        "ts":           latest["ts"],
        "history":      [r["score"] for r in reversed(history)],
    }


# ---------------------------------------------------------------------------
# ALERTS READER
# ---------------------------------------------------------------------------

def read_alerts(limit: int = 20) -> list[dict]:
    """
    Expected schema (alerts.db):
        CREATE TABLE alerts (
            id          INTEGER PRIMARY KEY,
            ts          REAL,
            signal_id   TEXT,
            severity    INTEGER,   -- 1-10
            headline    TEXT,
            body        TEXT,
            lead_time_s INTEGER    -- seconds before public knowledge
        );
    """
    conn = _db("alerts")
    if conn is None:
        return []

    rows = _query_many(conn, """
        SELECT id, ts, signal_id, severity, headline, body, lead_time_s
        FROM alerts
        ORDER BY ts DESC LIMIT ?
    """, (limit,), limit=limit)
    conn.close()

    alerts = []
    for r in rows:
        lead_s = r.get("lead_time_s") or 0
        alerts.append({
            "id":          r["id"],
            "ts":          r["ts"],
            "ts_human":    datetime.fromtimestamp(r["ts"], tz=timezone.utc).strftime("%H:%M:%S UTC"),
            "signal_id":   r["signal_id"],
            "severity":    r["severity"],
            "severity_label": (
                "CRITICAL" if r["severity"] >= 8 else
                "HIGH"     if r["severity"] >= 6 else
                "MEDIUM"   if r["severity"] >= 4 else
                "LOW"
            ),
            "color":       SIGNAL_META.get(r["signal_id"], {}).get("color", "#ffffff"),
            "headline":    r["headline"],
            "body":        r["body"],
            "lead_time_s": lead_s,
            "lead_time_human": (
                f"+{lead_s // 3600}h {(lead_s % 3600) // 60}m" if lead_s >= 3600
                else f"+{lead_s // 60}m {lead_s % 60}s"
            ) if lead_s else "unknown",
        })
    return alerts


# ---------------------------------------------------------------------------
# CORRELATION MATRIX
# ---------------------------------------------------------------------------

def read_correlation() -> dict:
    """
    Computes Pearson correlation across the last 100 readings of each signal.
    Falls back to identity matrix if data is missing.
    """
    signals_data: dict[str, list[float]] = {}
    for sig_id, reader in SIGNAL_READERS.items():
        try:
            s = reader()
            h = s.get("history", [])
            if h:
                signals_data[sig_id] = h
        except Exception:
            pass

    labels = list(SIGNAL_META.keys())   # canonical order
    n      = len(labels)
    mat    = [[1.0] * n for _ in range(n)]

    def pearson(a: list[float], b: list[float]) -> float:
        min_len = min(len(a), len(b))
        if min_len < 2:
            return 0.0
        a, b = a[:min_len], b[:min_len]
        mean_a = sum(a) / min_len
        mean_b = sum(b) / min_len
        cov    = sum((x - mean_a) * (y - mean_b) for x, y in zip(a, b))
        var_a  = sum((x - mean_a) ** 2 for x in a)
        var_b  = sum((y - mean_b) ** 2 for y in b)
        denom  = math.sqrt(var_a * var_b)
        return round(cov / denom, 4) if denom > 0 else 0.0

    for i, si in enumerate(labels):
        for j, sj in enumerate(labels):
            if i == j:
                mat[i][j] = 1.0
            elif i < j:
                r = pearson(
                    signals_data.get(si, []),
                    signals_data.get(sj, []),
                )
                mat[i][j] = r
                mat[j][i] = r   # symmetric

    return {
        "labels":  labels,
        "colors":  [SIGNAL_META[l]["color"] for l in labels],
        "matrix":  mat,
        "ts":      time.time(),
    }


# ---------------------------------------------------------------------------
# EVENT STREAM (SSE) — feeds the waterfall + 3D edge pulses in real-time
# ---------------------------------------------------------------------------

_event_queue: asyncio.Queue = None   # initialised in lifespan


async def _sse_generator(request: Request) -> AsyncGenerator[str, None]:
    """
    Server-Sent Events generator.
    - Checks for new alerts every 2s
    - Also synthesises signal tick events for the waterfall
    - Sends heartbeat comment every 15s to keep connection alive through proxies
    """
    last_alert_id  = None
    heartbeat_tick = 0

    while True:
        if await request.is_disconnected():
            break

        # --- Build events batch ---
        events_to_send = []

        # 1. Check for new alerts
        alerts = read_alerts(limit=1)
        if alerts:
            top = alerts[0]
            if top["id"] != last_alert_id:
                last_alert_id = top["id"]
                events_to_send.append({
                    "type":    "alert",
                    "payload": top,
                })

        # 2. Signal tick summary (all 5 signals, compressed)
        signals = read_all_signals()
        events_to_send.append({
            "type":    "tick",
            "payload": {
                "ts":      time.time(),
                "signals": [
                    {
                        "id":      s["id"],
                        "value":   s["value"],
                        "anomaly": s["anomaly"],
                        "score":   s.get("anomaly_score", 0.0),
                    }
                    for s in signals
                ],
            },
        })

        # 3. Waterfall line events (one per anomalous signal)
        for s in signals:
            if s["anomaly"]:
                ts_human = datetime.now(tz=timezone.utc).strftime("%H:%M:%S")
                events_to_send.append({
                    "type": "waterfall",
                    "payload": {
                        "line": f"{ts_human} {s['id'].upper()} ANOMALY {s['value_str']}  score={s.get('anomaly_score', 0):.2f}",
                    },
                })

        # Emit each event as SSE
        for evt in events_to_send:
            data = json.dumps(evt, default=str)
            yield f"data: {data}\n\n"

        # Heartbeat comment every 15s (keeps nginx/CloudFlare from timing out)
        heartbeat_tick += 1
        if heartbeat_tick % 7 == 0:
            yield ": heartbeat\n\n"

        await asyncio.sleep(2)


# ---------------------------------------------------------------------------
# FASTAPI APP
# ---------------------------------------------------------------------------

@asynccontextmanager
async def lifespan(app: FastAPI):
    global _event_queue
    _event_queue = asyncio.Queue(maxsize=1000)
    yield


app = FastAPI(
    title="PreCog Signal API",
    description="Real-time epistemic tension signals for the PreCog 3D dashboard.",
    version="1.0.0",
    lifespan=lifespan,
)

# CORS — allow the Three.js frontend (same host or localhost during dev)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],        # tighten to your domain in production
    allow_methods=["GET"],
    allow_headers=["*"],
)

# Serve the 3D dashboard HTML + JS as static files
if STATIC_DIR.exists():
    app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")


# ---------------------------------------------------------------------------
# ENDPOINTS
# ---------------------------------------------------------------------------

def _json(data, status: int = 200) -> JSONResponse:
    return JSONResponse(content=data, status_code=status)


@app.get("/")
async def root():
    """Redirect to the 3D dashboard."""
    from fastapi.responses import RedirectResponse
    return RedirectResponse(url="/static/precog_3d.html")


@app.get("/api/signals")
async def get_signals():
    """
    GET /api/signals
    All 5 signal states. Frontend polls every 3s.

    Response schema:
    {
      "ts": 1710000000.0,
      "signals": [
        {
          "id":            "grid",
          "label":         "Grid Frequency",
          "unit":          "Hz",
          "color":         "#00fff7",
          "value":         59.97,
          "value_str":     "59.970 Hz",
          "anomaly":       false,
          "anomaly_score": 0.12,       // 0.0-1.0 (used for 3D sphere radius)
          "z_score":       0.61,
          "history":       [59.98, 59.97, ...]  // last 100 readings for sparkline
        },
        ...
      ]
    }
    """
    signals = read_all_signals()
    return _json({"ts": time.time(), "signals": signals})


@app.get("/api/tension")
async def get_tension():
    """
    GET /api/tension
    Current epistemic tension score. Frontend polls every 3s.

    Response schema:
    {
      "score":        0.72,          // 0.0-1.0
      "score_pct":    72,            // integer percent
      "regime":       "alert",       // calm|elevated|alert|critical
      "contributing": ["grid","lmp"],// signal IDs driving the score
      "ts":           1710000000.0,
      "history":      [0.65, 0.70, 0.72, ...]  // last 100 scores
    }
    """
    return _json(read_tension())


@app.get("/api/alerts")
async def get_alerts(limit: int = 20):
    """
    GET /api/alerts?limit=20
    Recent alerts. Frontend polls every 5s.

    Response schema:
    {
      "ts": 1710000000.0,
      "count": 3,
      "alerts": [
        {
          "id":              1,
          "ts":              1710000000.0,
          "ts_human":        "14:32:01 UTC",
          "signal_id":       "grid",
          "severity":        8,
          "severity_label":  "CRITICAL",
          "color":           "#00fff7",
          "headline":        "WECC frequency drop -0.12 Hz",
          "body":            "...",
          "lead_time_s":     1800,
          "lead_time_human": "+30m 0s"
        }
      ]
    }
    """
    alerts = read_alerts(limit=min(limit, 50))
    return _json({"ts": time.time(), "count": len(alerts), "alerts": alerts})


@app.get("/api/correlation")
async def get_correlation():
    """
    GET /api/correlation
    Pearson correlation matrix across all signals. Frontend polls every 10s.

    Response schema:
    {
      "ts":     1710000000.0,
      "labels": ["grid","cert","lightning","dns","lmp"],
      "colors": ["#00fff7","#00ff88","#ffb300","#c77dff","#4fc3f7"],
      "matrix": [                    // 5×5 symmetric, diagonal=1.0
        [1.00, 0.43, 0.12, -0.05, 0.81],
        [0.43, 1.00, 0.22,  0.31, 0.19],
        ...
      ]
    }
    """
    return _json(read_correlation())


@app.get("/api/events")
async def get_events(request: Request):
    """
    GET /api/events  (Server-Sent Events)
    Real-time push stream. Frontend connects once on load.

    Event types (all use data: <JSON>\\n\\n format):
      {type: "tick",      payload: {ts, signals: [{id, value, anomaly, score}]}}
      {type: "alert",     payload: <full alert object>}
      {type: "waterfall", payload: {line: "HH:MM:SS GRID ANOMALY 59.85 Hz  score=0.91"}}

    Frontend listens:
      const es = new EventSource('/api/events');
      es.onmessage = e => handleEvent(JSON.parse(e.data));
    """
    return StreamingResponse(
        _sse_generator(request),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",   # disables nginx buffering
        },
    )


@app.get("/api/viral")
async def get_viral():
    """
    GET /api/viral
    Trending and pre-viral topics from Reddit, HN, Wikipedia.
    Consumed by kira-app's precog-bridge.ts for companion world-awareness.

    Response schema:
    {
      "ts": "2026-04-02T12:00:00Z",
      "trending_now": [{ "topic", "score", "phase", "what", "why", "source" }],
      "pre_viral_topics": [{ "topic", "score", "phase", "what", "why", "source" }],
      "sources": ["reddit", "hackernews", "wikipedia"],
      "total": 25
    }
    """
    data = await get_viral_topics()
    return _json(data)


@app.get("/api/status")
async def get_status():
    """Health check — returns which DBs are live."""
    db_status = {}
    for name, path in DB_PATHS.items():
        db_status[name] = path.exists()
    return _json({
        "ok":        True,
        "ts":        time.time(),
        "dbs":       db_status,
        "version":   "1.0.0",
    })


# ---------------------------------------------------------------------------
# ENTRY POINT
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    import uvicorn
    print(f"PreCog API → http://0.0.0.0:{PORT}")
    print(f"Docs       → http://0.0.0.0:{PORT}/docs")
    print(f"Dashboard  → http://0.0.0.0:{PORT}/static/precog_3d.html")
    uvicorn.run(
        "src.precog.api_server:app",
        host="0.0.0.0",
        port=PORT,
        reload=False,
        log_level="warning",
    )
