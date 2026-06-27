#!/usr/bin/env bash
# Convenience wrapper for taking a snapshot on a schedule (e.g. via cron).
# Resolves its own directory so it works regardless of the caller's CWD.
set -euo pipefail
DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$DIR"
python3 tracker.py snapshot "$@"

# Example crontab entry — snapshot hourly and log output:
#   0 * * * * /path/to/coinbase_volume_tracker/run_snapshot.sh >> /path/to/coinbase_volume_tracker/data/cron.log 2>&1
