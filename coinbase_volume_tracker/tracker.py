#!/usr/bin/env python3
"""Coinbase Exchange volume tracker.

Pulls the public "all product volume" endpoint from Coinbase Exchange and turns
it into a signal you can track over time. Built for following Coinbase trading
activity as a leading indicator for COIN equity, since Coinbase's transaction
revenue moves with USD-notional trading volume on the exchange.

Data source (public, no auth required):
    GET https://api.exchange.coinbase.com/products/volume-summary

Key nuance: volumes in volume-summary are denominated in each product's BASE
currency (e.g. BTC-USD volume is in BTC, not dollars). Summing raw volumes across
products is meaningless. This tracker converts to USD notional by multiplying each
product's base volume by the USD price of its base currency, so the aggregate is
an apples-to-apples dollar figure.

Usage:
    python tracker.py snapshot            # fetch + store a snapshot, print summary
    python tracker.py report              # latest snapshot vs the previous one
    python tracker.py history BTC-USD     # time series for one product
    python tracker.py top --n 20          # top products by USD 24h volume (latest)
    python tracker.py export out.csv      # export snapshot aggregates to CSV

Stdlib only — no third-party packages required.
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import sqlite3
import sys
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

API_BASE = "https://api.exchange.coinbase.com"
VOLUME_SUMMARY_URL = f"{API_BASE}/products/volume-summary"
USER_AGENT = "coinbase-volume-tracker/1.0"

HERE = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(HERE, "data")
RAW_DIR = os.path.join(DATA_DIR, "raw")
DB_PATH = os.path.join(DATA_DIR, "volume.db")

# Quote currencies treated as ~1 USD. Used as a fast path so we can value
# pairs quoted in a stablecoin without a separate price lookup.
USD_STABLE = {"USD", "USDC", "USDT", "USDD", "PYUSD", "DAI", "GUSD", "USDP"}


# --------------------------------------------------------------------------- #
# HTTP
# --------------------------------------------------------------------------- #
def _get_json(url: str, timeout: int = 30, retries: int = 4):
    """GET a URL and parse JSON, with exponential backoff on failure."""
    last_err = None
    for attempt in range(retries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except (urllib.error.URLError, urllib.error.HTTPError, TimeoutError) as exc:
            last_err = exc
            if attempt < retries - 1:
                time.sleep(2 ** attempt)
    raise RuntimeError(f"Failed to GET {url}: {last_err}")


def fetch_volume_summary():
    """Return the raw list of product volume objects from Coinbase."""
    data = _get_json(VOLUME_SUMMARY_URL)
    if not isinstance(data, list):
        raise RuntimeError("Unexpected response shape from volume-summary")
    return data


# --------------------------------------------------------------------------- #
# Pricing / USD conversion
# --------------------------------------------------------------------------- #
def _to_float(value) -> float:
    """Coinbase returns numbers as strings, sometimes empty. Parse safely."""
    try:
        return float(value)
    except (TypeError, ValueError):
        return 0.0


def _fetch_one_price(cur):
    """Return (currency, usd_price) or (currency, None) on failure/no pair."""
    if cur in USD_STABLE:
        return cur, 1.0
    try:
        ticker = _get_json(f"{API_BASE}/products/{cur}-USD/ticker", retries=2)
        price = _to_float(ticker.get("price"))
        return cur, (price if price > 0 else None)
    except RuntimeError:
        # No {cur}-USD product, or transient failure: skip; we just won't be
        # able to value pairs based on this currency.
        return cur, None


def fetch_usd_prices(base_currencies, workers: int = 12):
    """Fetch the USD price for each base currency via its {BASE}-USD ticker.

    Lookups run concurrently. Returns a dict {currency: usd_price};
    currencies without a USD pair are omitted. USD/stablecoins resolve to 1.0.
    """
    unique = sorted(set(base_currencies))
    prices: dict[str, float] = {}
    with ThreadPoolExecutor(max_workers=workers) as pool:
        for cur, price in pool.map(_fetch_one_price, unique):
            if price is not None:
                prices[cur] = price
    return prices


def enrich_with_usd(products, prices):
    """Attach estimated USD 24h/30d notional volume to each product.

    USD volume = base_volume * USD price of the base currency. Products whose
    base currency has no known USD price get usd_* = None (uncovered).
    """
    enriched = []
    for p in products:
        base = p.get("base_currency", "")
        price = prices.get(base)
        spot_24 = _to_float(p.get("spot_volume_24hour"))
        spot_30 = _to_float(p.get("spot_volume_30day"))
        rec = {
            "id": p.get("id", ""),
            "base_currency": base,
            "quote_currency": p.get("quote_currency", ""),
            "spot_volume_24hour": spot_24,
            "spot_volume_30day": spot_30,
            "usd_volume_24hour": (spot_24 * price) if price else None,
            "usd_volume_30day": (spot_30 * price) if price else None,
            "base_usd_price": price,
        }
        enriched.append(rec)
    return enriched


# --------------------------------------------------------------------------- #
# Storage
# --------------------------------------------------------------------------- #
def _connect():
    os.makedirs(DATA_DIR, exist_ok=True)
    os.makedirs(RAW_DIR, exist_ok=True)
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn


def _init_db(conn):
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS snapshots (
            id                 INTEGER PRIMARY KEY AUTOINCREMENT,
            ts                 TEXT    NOT NULL,          -- ISO8601 UTC
            num_products       INTEGER NOT NULL,
            num_active         INTEGER NOT NULL,          -- nonzero 24h spot vol
            num_priced         INTEGER NOT NULL,          -- products valued in USD
            total_usd_24h      REAL    NOT NULL,          -- estimated USD notional
            total_usd_30d      REAL    NOT NULL,
            raw_file           TEXT
        );
        CREATE TABLE IF NOT EXISTS product_volumes (
            snapshot_id        INTEGER NOT NULL,
            product_id         TEXT    NOT NULL,
            base_currency      TEXT,
            quote_currency     TEXT,
            spot_volume_24hour REAL,
            spot_volume_30day  REAL,
            usd_volume_24hour  REAL,
            usd_volume_30day   REAL,
            base_usd_price     REAL,
            FOREIGN KEY (snapshot_id) REFERENCES snapshots(id)
        );
        CREATE INDEX IF NOT EXISTS idx_pv_product ON product_volumes(product_id);
        CREATE INDEX IF NOT EXISTS idx_pv_snapshot ON product_volumes(snapshot_id);
        """
    )
    conn.commit()


def store_snapshot(conn, enriched, raw, ts, store_all=False, top_n=250):
    """Persist a snapshot. By default stores per-product detail only for the
    top_n products by USD 24h volume (keeps the DB lean); full raw JSON is
    always written to disk so nothing is lost.
    """
    num_products = len(enriched)
    num_active = sum(1 for p in enriched if p["spot_volume_24hour"] > 0)
    priced = [p for p in enriched if p["usd_volume_24hour"] is not None]
    total_24 = sum(p["usd_volume_24hour"] for p in priced)
    total_30 = sum(p["usd_volume_30day"] for p in priced if p["usd_volume_30day"])

    # Persist full raw response for fidelity.
    raw_name = f"volume-summary-{ts.replace(':', '').replace('-', '')}.json"
    raw_path = os.path.join(RAW_DIR, raw_name)
    with open(raw_path, "w") as fh:
        json.dump(raw, fh)

    cur = conn.execute(
        """INSERT INTO snapshots
           (ts, num_products, num_active, num_priced, total_usd_24h, total_usd_30d, raw_file)
           VALUES (?, ?, ?, ?, ?, ?, ?)""",
        (ts, num_products, num_active, len(priced), total_24, total_30, raw_name),
    )
    snapshot_id = cur.lastrowid

    if store_all:
        to_store = enriched
    else:
        to_store = sorted(
            enriched,
            key=lambda p: p["usd_volume_24hour"] or 0.0,
            reverse=True,
        )[:top_n]

    conn.executemany(
        """INSERT INTO product_volumes
           (snapshot_id, product_id, base_currency, quote_currency,
            spot_volume_24hour, spot_volume_30day,
            usd_volume_24hour, usd_volume_30day, base_usd_price)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
        [
            (
                snapshot_id, p["id"], p["base_currency"], p["quote_currency"],
                p["spot_volume_24hour"], p["spot_volume_30day"],
                p["usd_volume_24hour"], p["usd_volume_30day"], p["base_usd_price"],
            )
            for p in to_store
        ],
    )
    conn.commit()
    return snapshot_id, {
        "num_products": num_products,
        "num_active": num_active,
        "num_priced": len(priced),
        "total_usd_24h": total_24,
        "total_usd_30d": total_30,
        "raw_file": raw_name,
    }


# --------------------------------------------------------------------------- #
# Formatting helpers
# --------------------------------------------------------------------------- #
def _human(n):
    if n is None:
        return "n/a"
    for unit, div in (("T", 1e12), ("B", 1e9), ("M", 1e6), ("K", 1e3)):
        if abs(n) >= div:
            return f"${n / div:.2f}{unit}"
    return f"${n:.2f}"


def _pct(new, old):
    if not old:
        return "n/a"
    return f"{(new - old) / old * 100:+.2f}%"


# --------------------------------------------------------------------------- #
# Commands
# --------------------------------------------------------------------------- #
def cmd_snapshot(args):
    print("Fetching Coinbase volume-summary ...", file=sys.stderr)
    raw = fetch_volume_summary()
    base_currencies = {p.get("base_currency", "") for p in raw if p.get("base_currency")}

    if args.no_usd:
        prices = {}
        print("Skipping USD conversion (--no-usd).", file=sys.stderr)
    else:
        # Only price base currencies that actually traded in the last 24h to
        # keep the number of ticker calls reasonable.
        active_bases = {
            p["base_currency"]
            for p in raw
            if _to_float(p.get("spot_volume_24hour")) > 0 and p.get("base_currency")
        }
        print(
            f"Fetching USD prices for {len(active_bases)} active base currencies ...",
            file=sys.stderr,
        )
        prices = fetch_usd_prices(active_bases)

    enriched = enrich_with_usd(raw, prices)
    ts = datetime.now(timezone.utc).isoformat(timespec="seconds")

    conn = _connect()
    _init_db(conn)
    snap_id, agg = store_snapshot(
        conn, enriched, raw, ts, store_all=args.store_all, top_n=args.top_n
    )
    conn.close()

    print(f"\nSnapshot #{snap_id}  @ {ts}")
    print(f"  Products tracked     : {agg['num_products']}")
    print(f"  Active (24h spot>0)  : {agg['num_active']}")
    print(f"  Priced in USD        : {agg['num_priced']}")
    print(f"  Est. USD 24h volume  : {_human(agg['total_usd_24h'])}")
    print(f"  Est. USD 30d volume  : {_human(agg['total_usd_30d'])}")
    if not args.no_usd:
        print(f"  Raw saved to         : data/raw/{agg['raw_file']}")


def cmd_report(args):
    conn = _connect()
    _init_db(conn)
    rows = conn.execute(
        "SELECT * FROM snapshots ORDER BY id DESC LIMIT 2"
    ).fetchall()
    if not rows:
        print("No snapshots yet. Run: python tracker.py snapshot")
        conn.close()
        return
    latest = rows[0]
    prev = rows[1] if len(rows) > 1 else None

    print(f"Latest snapshot #{latest['id']}  @ {latest['ts']}")
    print(f"  Est. USD 24h volume  : {_human(latest['total_usd_24h'])}", end="")
    if prev:
        print(f"   ({_pct(latest['total_usd_24h'], prev['total_usd_24h'])} vs prev)")
    else:
        print()
    print(f"  Est. USD 30d volume  : {_human(latest['total_usd_30d'])}", end="")
    if prev:
        print(f"   ({_pct(latest['total_usd_30d'], prev['total_usd_30d'])} vs prev)")
    else:
        print()
    print(f"  Active products      : {latest['num_active']}", end="")
    if prev:
        print(f"   ({latest['num_active'] - prev['num_active']:+d} vs prev)")
    else:
        print()

    # Top movers by USD 24h volume between the two snapshots.
    if prev:
        cur_map = {
            r["product_id"]: r["usd_volume_24hour"]
            for r in conn.execute(
                "SELECT product_id, usd_volume_24hour FROM product_volumes WHERE snapshot_id=?",
                (latest["id"],),
            )
            if r["usd_volume_24hour"]
        }
        prev_map = {
            r["product_id"]: r["usd_volume_24hour"]
            for r in conn.execute(
                "SELECT product_id, usd_volume_24hour FROM product_volumes WHERE snapshot_id=?",
                (prev["id"],),
            )
            if r["usd_volume_24hour"]
        }
        movers = []
        for pid, val in cur_map.items():
            old = prev_map.get(pid)
            if old:
                movers.append((pid, val, (val - old) / old * 100))
        movers.sort(key=lambda x: abs(x[2]), reverse=True)
        if movers:
            print("\n  Top movers (USD 24h vol, % change vs prev):")
            for pid, val, pct in movers[: args.n]:
                print(f"    {pid:<14} {_human(val):>10}   {pct:+.1f}%")
    conn.close()


def cmd_top(args):
    conn = _connect()
    _init_db(conn)
    snap = conn.execute("SELECT * FROM snapshots ORDER BY id DESC LIMIT 1").fetchone()
    if not snap:
        print("No snapshots yet. Run: python tracker.py snapshot")
        conn.close()
        return
    col = "usd_volume_24hour" if not args.thirty_day else "usd_volume_30day"
    rows = conn.execute(
        f"""SELECT product_id, {col} AS v FROM product_volumes
            WHERE snapshot_id=? AND {col} IS NOT NULL
            ORDER BY v DESC LIMIT ?""",
        (snap["id"], args.n),
    ).fetchall()
    label = "30d" if args.thirty_day else "24h"
    print(f"Top {args.n} products by est. USD {label} volume  (snapshot @ {snap['ts']})")
    for r in rows:
        print(f"  {r['product_id']:<14} {_human(r['v']):>12}")
    conn.close()


def cmd_history(args):
    conn = _connect()
    _init_db(conn)
    rows = conn.execute(
        """SELECT s.ts, pv.spot_volume_24hour, pv.usd_volume_24hour
           FROM product_volumes pv JOIN snapshots s ON s.id = pv.snapshot_id
           WHERE pv.product_id = ?
           ORDER BY s.id ASC""",
        (args.product,),
    ).fetchall()
    if not rows:
        print(f"No history for {args.product}. (It may be outside the stored top-N.)")
        conn.close()
        return
    print(f"History for {args.product}")
    print(f"  {'timestamp':<22} {'base 24h vol':>16} {'USD 24h vol':>14}")
    for r in rows:
        print(
            f"  {r['ts']:<22} {r['spot_volume_24hour']:>16.4f} "
            f"{_human(r['usd_volume_24hour']):>14}"
        )
    conn.close()


def _gather_dashboard_data(conn):
    """Collect everything the dashboard needs from the two most recent snapshots."""
    snaps = conn.execute(
        "SELECT * FROM snapshots ORDER BY id DESC LIMIT 2"
    ).fetchall()
    if not snaps:
        return None
    latest = snaps[0]
    prev = snaps[1] if len(snaps) > 1 else None

    rows = conn.execute(
        """SELECT product_id, base_currency, quote_currency,
                  usd_volume_24hour, usd_volume_30day
           FROM product_volumes
           WHERE snapshot_id=? AND usd_volume_24hour IS NOT NULL
           ORDER BY usd_volume_24hour DESC""",
        (latest["id"],),
    ).fetchall()
    products = [dict(r) for r in rows]

    prev_map = {}
    if prev:
        prev_map = {
            r["product_id"]: r["usd_volume_24hour"]
            for r in conn.execute(
                "SELECT product_id, usd_volume_24hour FROM product_volumes WHERE snapshot_id=?",
                (prev["id"],),
            )
            if r["usd_volume_24hour"]
        }
    for p in products:
        old = prev_map.get(p["product_id"])
        p["pct_24h"] = ((p["usd_volume_24hour"] - old) / old * 100) if old else None

    total = latest["total_usd_24h"] or 0.0
    btc = next((p["usd_volume_24hour"] for p in products if p["product_id"] == "BTC-USD"), 0.0)
    top10 = sum(p["usd_volume_24hour"] for p in products[:10])
    return {
        "latest": dict(latest),
        "prev": dict(prev) if prev else None,
        "products": products,
        "btc_dominance": (btc / total * 100) if total else 0.0,
        "top10_share": (top10 / total * 100) if total else 0.0,
    }


def _render_dashboard_body(data):
    """Return the inner HTML (a <style> block + markup) for the dashboard.

    Kept separate from the standalone wrapper so the same markup can be served
    as a full document or embedded as a body fragment.
    """
    latest = data["latest"]
    prev = data["prev"]
    products = data["products"]

    def delta_html(new, old, suffix=""):
        if not old:
            return '<span class="delta flat">—</span>'
        pct = (new - old) / old * 100
        cls = "up" if pct > 0.0001 else ("down" if pct < -0.0001 else "flat")
        arrow = "▲" if pct > 0.0001 else ("▼" if pct < -0.0001 else "■")
        return f'<span class="delta {cls}">{arrow} {abs(pct):.2f}%{suffix}</span>'

    # KPI cards
    kpis = [
        ("24h trading volume", _human(latest["total_usd_24h"]),
         delta_html(latest["total_usd_24h"], prev["total_usd_24h"]) if prev else
         '<span class="delta flat">vs prev: n/a</span>',
         "estimated USD notional, spot"),
        ("30d trading volume", _human(latest["total_usd_30d"]),
         delta_html(latest["total_usd_30d"], prev["total_usd_30d"]) if prev else
         '<span class="delta flat">vs prev: n/a</span>',
         "estimated USD notional, spot"),
        ("BTC-USD dominance", f"{data['btc_dominance']:.1f}%",
         f'<span class="delta flat">top 10 = {data["top10_share"]:.0f}% of volume</span>',
         "share of 24h USD volume"),
        ("Active markets", f"{latest['num_active']:,}",
         f'<span class="delta flat">{latest["num_priced"]:,} priced / {latest["num_products"]:,} total</span>',
         "products with 24h volume"),
    ]
    kpi_html = "\n".join(
        f'''<div class="kpi">
              <div class="kpi-label">{label}</div>
              <div class="kpi-value">{value}</div>
              <div class="kpi-sub">{delta}</div>
              <div class="kpi-note">{note}</div>
            </div>''' for label, value, delta, note in kpis
    )

    # Bar chart: top 15 by 24h USD volume
    top_bars = products[:15]
    bmax = top_bars[0]["usd_volume_24hour"] if top_bars else 1.0
    bar_rows = []
    for p in top_bars:
        w = max(p["usd_volume_24hour"] / bmax * 100, 0.4)
        bar_rows.append(
            f'''<div class="bar-row">
                  <div class="bar-label">{p["product_id"]}</div>
                  <div class="bar-track"><div class="bar-fill" style="width:{w:.2f}%"></div></div>
                  <div class="bar-value">{_human(p["usd_volume_24hour"])}</div>
                </div>'''
        )
    bars_html = "\n".join(bar_rows)

    # Table: top 25
    trows = []
    for i, p in enumerate(products[:25], 1):
        share = (p["usd_volume_24hour"] / (latest["total_usd_24h"] or 1) * 100)
        d = ""
        if p.get("pct_24h") is not None:
            pct = p["pct_24h"]
            cls = "up" if pct > 0.0001 else ("down" if pct < -0.0001 else "flat")
            sign = "+" if pct >= 0 else ""
            d = f'<span class="delta {cls}">{sign}{pct:.2f}%</span>'
        else:
            d = '<span class="delta flat">—</span>'
        trows.append(
            f'''<tr>
                  <td class="rank">{i}</td>
                  <td class="sym">{p["product_id"]}</td>
                  <td class="num">{_human(p["usd_volume_24hour"])}</td>
                  <td class="num">{_human(p["usd_volume_30day"])}</td>
                  <td class="num">{share:.2f}%</td>
                  <td class="num">{d}</td>
                </tr>'''
        )
    table_html = "\n".join(trows)

    ts = latest["ts"].replace("T", " ").replace("+00:00", " UTC")
    compare_note = (
        f'Δ compared with snapshot {prev["ts"].replace("T", " ").replace("+00:00", " UTC")}'
        if prev else "First snapshot — deltas appear once a second snapshot exists."
    )

    return f'''<style>
  .cbvt {{
    --bg:#0A0E17; --surface:#121A28; --surface-2:#0E1521; --border:#1E2A3D;
    --text:#D4DCEA; --muted:#7C8AA0; --accent:#2F6BFF; --accent-soft:#1b3a78;
    --up:#16C784; --down:#F6465D;
    --mono:ui-monospace,"SF Mono","JetBrains Mono",Menlo,Consolas,monospace;
    --sans:system-ui,-apple-system,"Segoe UI",Roboto,sans-serif;
    background:var(--bg); color:var(--text); font-family:var(--sans);
    min-height:100vh; line-height:1.5;
    -webkit-font-smoothing:antialiased;
  }}
  .cbvt * {{ box-sizing:border-box; }}
  .cbvt .wrap {{ max-width:1080px; margin:0 auto; padding:48px 28px 72px; }}

  .cbvt .eyebrow {{
    font-family:var(--mono); font-size:11px; letter-spacing:.18em;
    text-transform:uppercase; color:var(--accent); font-weight:600;
  }}
  .cbvt h1 {{
    font-size:clamp(26px,4vw,38px); font-weight:700; letter-spacing:-.02em;
    margin:10px 0 6px; text-wrap:balance;
  }}
  .cbvt .lede {{ color:var(--muted); max-width:64ch; font-size:15px; }}
  .cbvt .stamp {{
    display:inline-flex; align-items:center; gap:8px; margin-top:18px;
    font-family:var(--mono); font-size:12px; color:var(--muted);
    background:var(--surface); border:1px solid var(--border);
    padding:6px 12px; border-radius:999px;
  }}
  .cbvt .dot {{ width:7px; height:7px; border-radius:50%; background:var(--up);
    box-shadow:0 0 0 3px rgba(22,199,132,.15); }}

  .cbvt .kpis {{
    display:grid; grid-template-columns:repeat(4,1fr); gap:14px; margin:36px 0 14px;
  }}
  .cbvt .kpi {{
    background:linear-gradient(180deg,var(--surface),var(--surface-2));
    border:1px solid var(--border); border-radius:12px; padding:18px 18px 16px;
    display:flex; flex-direction:column; gap:6px;
  }}
  .cbvt .kpi-label {{ font-size:11px; letter-spacing:.06em; text-transform:uppercase;
    color:var(--muted); }}
  .cbvt .kpi-value {{ font-family:var(--mono); font-size:26px; font-weight:600;
    letter-spacing:-.01em; font-variant-numeric:tabular-nums; }}
  .cbvt .kpi-sub {{ font-family:var(--mono); font-size:12.5px; }}
  .cbvt .kpi-note {{ font-size:11px; color:var(--muted); margin-top:2px; }}

  .cbvt .delta {{ font-variant-numeric:tabular-nums; }}
  .cbvt .delta.up {{ color:var(--up); }}
  .cbvt .delta.down {{ color:var(--down); }}
  .cbvt .delta.flat {{ color:var(--muted); }}

  .cbvt .panel {{
    background:var(--surface); border:1px solid var(--border);
    border-radius:14px; padding:24px 24px 26px; margin-top:22px;
  }}
  .cbvt .panel-head {{ display:flex; align-items:baseline; justify-content:space-between;
    gap:16px; margin-bottom:20px; flex-wrap:wrap; }}
  .cbvt .panel-head h2 {{ font-size:16px; font-weight:600; letter-spacing:-.01em; margin:0; }}
  .cbvt .panel-head .meta {{ font-family:var(--mono); font-size:11.5px; color:var(--muted); }}

  .cbvt .bar-row {{ display:grid; grid-template-columns:96px 1fr 92px; align-items:center;
    gap:14px; padding:5px 0; }}
  .cbvt .bar-label {{ font-family:var(--mono); font-size:12.5px; color:var(--text); }}
  .cbvt .bar-track {{ background:var(--surface-2); border-radius:5px; height:18px;
    overflow:hidden; border:1px solid rgba(255,255,255,.03); }}
  .cbvt .bar-fill {{ height:100%;
    background:linear-gradient(90deg,var(--accent-soft),var(--accent));
    border-radius:5px 0 0 5px; min-width:3px; }}
  .cbvt .bar-value {{ font-family:var(--mono); font-size:12.5px; text-align:right;
    color:var(--muted); font-variant-numeric:tabular-nums; }}

  .cbvt .table-scroll {{ overflow-x:auto; margin:0 -4px; }}
  .cbvt table {{ width:100%; border-collapse:collapse; min-width:520px; }}
  .cbvt thead th {{ font-size:10.5px; letter-spacing:.08em; text-transform:uppercase;
    color:var(--muted); text-align:right; padding:0 0 12px; font-weight:600;
    border-bottom:1px solid var(--border); }}
  .cbvt thead th:nth-child(1),.cbvt thead th:nth-child(2) {{ text-align:left; }}
  .cbvt tbody td {{ padding:9px 0; border-bottom:1px solid rgba(30,42,61,.5);
    font-family:var(--mono); font-size:12.5px; text-align:right;
    font-variant-numeric:tabular-nums; }}
  .cbvt tbody tr:hover {{ background:rgba(47,107,255,.05); }}
  .cbvt td.rank {{ color:var(--muted); text-align:left; width:34px; }}
  .cbvt td.sym {{ text-align:left; color:var(--text); font-weight:600; }}
  .cbvt td.num {{ color:var(--text); }}

  .cbvt .foot {{ margin-top:30px; color:var(--muted); font-size:12.5px; max-width:74ch;
    line-height:1.65; }}
  .cbvt .foot strong {{ color:var(--text); font-weight:600; }}
  .cbvt a {{ color:var(--accent); text-decoration:none; }}
  .cbvt a:hover {{ text-decoration:underline; }}

  @media (max-width:720px) {{
    .cbvt .kpis {{ grid-template-columns:repeat(2,1fr); }}
    .cbvt .bar-row {{ grid-template-columns:72px 1fr 76px; gap:10px; }}
  }}
</style>
<div class="cbvt">
  <div class="wrap">
    <header>
      <div class="eyebrow">Coinbase Exchange · COIN trading signal</div>
      <h1>Coinbase Trading Volume</h1>
      <p class="lede">Estimated USD-notional spot volume across all Coinbase markets — a
        proxy for the transaction revenue that drives <strong>COIN</strong>. Volumes are
        converted from each market's base currency to dollars at current prices.</p>
      <div class="stamp"><span class="dot"></span> Snapshot {ts}</div>
    </header>

    <section class="kpis">
      {kpi_html}
    </section>

    <section class="panel">
      <div class="panel-head">
        <h2>Top markets by 24h volume</h2>
        <span class="meta">est. USD notional</span>
      </div>
      {bars_html}
    </section>

    <section class="panel">
      <div class="panel-head">
        <h2>Market leaderboard</h2>
        <span class="meta">{compare_note}</span>
      </div>
      <div class="table-scroll">
        <table>
          <thead>
            <tr>
              <th>#</th><th>Market</th><th>24h USD vol</th>
              <th>30d USD vol</th><th>Share</th><th>Δ 24h</th>
            </tr>
          </thead>
          <tbody>
            {table_html}
          </tbody>
        </table>
      </div>
    </section>

    <p class="foot">
      <strong>Method.</strong> Source: Coinbase Exchange public
      <a href="https://api.exchange.coinbase.com/products/volume-summary">volume-summary</a>
      endpoint. Each market's volume is reported in its base currency and converted to USD
      using the live <span style="font-family:var(--mono)">{{BASE}}-USD</span> price, then
      summed. Figures are an <strong>estimate</strong> for trend and relative comparison —
      they cover {latest['num_priced']:,} of {latest['num_products']:,} markets (those with a
      USD pair) and use point-in-time prices. Δ is change versus the previous stored snapshot.
    </p>
  </div>
</div>'''


def _render_dashboard_standalone(data):
    body = _render_dashboard_body(data)
    return (
        '<!doctype html>\n<html lang="en">\n<head>\n'
        '<meta charset="utf-8">\n'
        '<meta name="viewport" content="width=device-width, initial-scale=1">\n'
        '<title>Coinbase Trading Volume</title>\n'
        '<style>*{margin:0;padding:0}body{margin:0}</style>\n'
        '</head>\n<body>\n' + body + '\n</body>\n</html>\n'
    )


def cmd_html(args):
    conn = _connect()
    _init_db(conn)
    data = _gather_dashboard_data(conn)
    conn.close()
    if not data:
        print("No snapshots yet. Run: python tracker.py snapshot")
        return
    html = (_render_dashboard_body(data) if args.body_only
            else _render_dashboard_standalone(data))
    with open(args.outfile, "w") as fh:
        fh.write(html)
    print(f"Wrote dashboard to {args.outfile}  (snapshot @ {data['latest']['ts']})")


def cmd_export(args):
    conn = _connect()
    _init_db(conn)
    rows = conn.execute("SELECT * FROM snapshots ORDER BY id ASC").fetchall()
    if not rows:
        print("No snapshots to export.")
        conn.close()
        return
    with open(args.outfile, "w", newline="") as fh:
        writer = csv.writer(fh)
        writer.writerow(
            ["ts", "num_products", "num_active", "num_priced",
             "total_usd_24h", "total_usd_30d"]
        )
        for r in rows:
            writer.writerow(
                [r["ts"], r["num_products"], r["num_active"], r["num_priced"],
                 r["total_usd_24h"], r["total_usd_30d"]]
            )
    conn.close()
    print(f"Exported {len(rows)} snapshots to {args.outfile}")


# --------------------------------------------------------------------------- #
# CLI
# --------------------------------------------------------------------------- #
def build_parser():
    p = argparse.ArgumentParser(
        description="Track Coinbase Exchange trading volume (USD-notional) over time.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    sub = p.add_subparsers(dest="command", required=True)

    s = sub.add_parser("snapshot", help="fetch + store a snapshot")
    s.add_argument("--no-usd", action="store_true",
                   help="skip USD price conversion (faster, base-currency volumes only)")
    s.add_argument("--store-all", action="store_true",
                   help="store every product's detail (default: top-N only)")
    s.add_argument("--top-n", type=int, default=250,
                   help="how many products' detail to store per snapshot (default 250)")
    s.set_defaults(func=cmd_snapshot)

    r = sub.add_parser("report", help="latest snapshot vs previous, with top movers")
    r.add_argument("-n", type=int, default=10, help="number of movers to show")
    r.set_defaults(func=cmd_report)

    t = sub.add_parser("top", help="top products by USD volume in latest snapshot")
    t.add_argument("-n", type=int, default=20)
    t.add_argument("--thirty-day", action="store_true", help="rank by 30d instead of 24h")
    t.set_defaults(func=cmd_top)

    h = sub.add_parser("history", help="time series for one product")
    h.add_argument("product", help="product id, e.g. BTC-USD")
    h.set_defaults(func=cmd_history)

    w = sub.add_parser("html", help="render a self-contained HTML dashboard")
    w.add_argument("outfile", nargs="?", default="dashboard.html",
                   help="output HTML path (default dashboard.html)")
    w.add_argument("--body-only", action="store_true",
                   help="emit only the body fragment (no <html>/<head>), for embedding")
    w.set_defaults(func=cmd_html)

    e = sub.add_parser("export", help="export snapshot aggregates to CSV")
    e.add_argument("outfile", help="output CSV path")
    e.set_defaults(func=cmd_export)
    return p


def main(argv=None):
    parser = build_parser()
    args = parser.parse_args(argv)
    args.func(args)


if __name__ == "__main__":
    main()
