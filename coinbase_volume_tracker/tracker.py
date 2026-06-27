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
