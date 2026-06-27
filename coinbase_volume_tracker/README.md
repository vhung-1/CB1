# Coinbase Volume Tracker

A lightweight tracker for **Coinbase Exchange trading volume**, built to follow
exchange activity as a leading indicator for trading **COIN** (Coinbase Global)
equity. Coinbase's transaction revenue moves with USD-notional trading volume on
the platform, so watching volume trend up or down ahead of earnings — or
intraday — can inform an equity view.

It pulls Coinbase's public *all product volume* endpoint, converts each product's
volume into **USD notional**, and stores time-stamped snapshots so you can track
the trend, rank products, and see day-over-day changes.

## Data source

```
GET https://api.exchange.coinbase.com/products/volume-summary
```

Public, **no authentication required**. Returns ~3,100 products with 24h/30d
spot, RFQ, and conversion volumes.

> **Important nuance:** volumes from this endpoint are denominated in each
> product's **base currency** (e.g. `BTC-USD` volume is in BTC, not dollars), so
> summing raw volumes across products is meaningless. This tracker converts to a
> common USD scale by multiplying each product's base volume by the USD price of
> its base currency (fetched from the per-product ticker). The resulting
> aggregate is an apples-to-apples dollar figure. Treat it as a solid **estimate**
> — it omits products whose base currency has no `{BASE}-USD` pair, and prices are
> point-in-time.

## Requirements

Python 3.9+. **Standard library only** — nothing to `pip install`.

## Usage

```bash
# Take a snapshot: fetch, convert to USD, store, and print a summary
python3 tracker.py snapshot

# Compare the latest snapshot to the previous one, with top movers
python3 tracker.py report

# Top products by estimated USD 24h volume in the latest snapshot
python3 tracker.py top -n 20
python3 tracker.py top -n 20 --thirty-day      # rank by 30d instead

# Time series for one product across all snapshots
python3 tracker.py history BTC-USD

# Export snapshot aggregates to CSV (for plotting / correlating with COIN)
python3 tracker.py export data/volume_history.csv

# Render a self-contained HTML dashboard (open in any browser)
python3 tracker.py html dashboard.html
```

### HTML dashboard

`html` renders a standalone, dependency-free dashboard from the latest snapshot:
KPI band (24h/30d USD volume with deltas, BTC dominance, active markets), a
top-markets bar chart, and a leaderboard table with per-market 24h change. Open
the file directly in a browser — no server needed.

```bash
python3 tracker.py html dashboard.html        # full standalone HTML document
python3 tracker.py html out.html --body-only  # body fragment, for embedding
```

### Example

```
Snapshot #3  @ 2026-06-27T08:03:45+00:00
  Products tracked     : 3145
  Active (24h spot>0)  : 526
  Priced in USD        : 2847
  Est. USD 24h volume  : $1.59B
  Est. USD 30d volume  : $47.96B
```

```
Latest snapshot #3  @ 2026-06-27T08:03:45+00:00
  Est. USD 24h volume  : $1.59B   (-3.05% vs prev)
  Est. USD 30d volume  : $47.96B  (-0.07% vs prev)
  Active products      : 526      (+0 vs prev)
```

## Tracking over time

The whole point is the trend, so take snapshots on a schedule. A wrapper is
included:

```bash
# hourly, via cron
0 * * * * /path/to/coinbase_volume_tracker/run_snapshot.sh >> /path/to/coinbase_volume_tracker/data/cron.log 2>&1
```

Then `python3 tracker.py export data/volume_history.csv` gives you a CSV of the
USD volume time series to chart against COIN's price.

## How it works

- `snapshot` fetches `volume-summary`, then fetches `{BASE}-USD` ticker prices
  **concurrently** (only for currencies that actually traded in the last 24h) to
  convert volumes to USD. A typical run takes ~15–20s.
- Data is stored in `data/volume.db` (SQLite):
  - `snapshots` — one row per run with aggregate USD totals and market breadth.
  - `product_volumes` — per-product detail. By default only the **top 250**
    products by USD 24h volume are stored per snapshot (keeps the DB small);
    pass `--store-all` to keep every product.
- The full raw API response for each snapshot is saved to `data/raw/` so nothing
  is ever lost, regardless of what's stored in the DB.

### `snapshot` options

| Flag | Effect |
|------|--------|
| `--no-usd` | Skip USD conversion (instant; base-currency volumes only). |
| `--store-all` | Store every product's detail, not just the top-N. |
| `--top-n N` | How many products' detail to store per snapshot (default 250). |

## Notes & caveats

- **Estimate, not exact.** USD totals depend on which base currencies have a USD
  pair and on point-in-time prices. Use it for *trend* and *relative* comparison.
- The endpoint reports **spot** volume (this tracker aggregates spot); RFQ and
  conversion volumes are present in the raw data if you want to extend it.
- `data/` (the DB, raw dumps, and CSV exports) is gitignored.
