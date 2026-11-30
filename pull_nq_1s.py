"""Pull NQ 1-second OHLCV from Databento (START to latest) and resample to 15s and 30s.

Reads the key from the DATABENTO_API_KEY environment variable.
Usage: python pull_nq_1s.py cost
       python pull_nq_1s.py pull
Monthly files are resumable: existing months are skipped.
"""
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

import databento as db
import pandas as pd

DATASET = "GLBX.MDP3"
SYMBOL = "NQ.v.0"
SCHEMA = "ohlcv-1s"
START = datetime(2024, 7, 1, tzinfo=timezone.utc)
MAX_COST = 112.0  # abort above this (remaining credit ~$116)
OUT = Path(__file__).parent / "data"

client = db.Historical(os.environ["DATABENTO_API_KEY"])
end_ts = datetime.fromisoformat(
    str(client.metadata.get_dataset_range(DATASET)["end"]).replace("Z", "+00:00")
)


def months():
    y, m = START.year, START.month
    while True:
        start = datetime(y, m, 1, tzinfo=timezone.utc)
        if start >= end_ts:
            return
        y2, m2 = (y + 1, 1) if m == 12 else (y, m + 1)
        end = min(datetime(y2, m2, 1, tzinfo=timezone.utc), end_ts)
        yield f"{y}-{m:02d}", start.isoformat(), end.isoformat()
        y, m = y2, m2


def kw(start, end):
    return dict(dataset=DATASET, symbols=[SYMBOL], stype_in="continuous",
                schema=SCHEMA, start=start, end=end)


def total_cost():
    return client.metadata.get_cost(**kw(START.isoformat(), end_ts.isoformat()))


def resample(df, rule):
    out = df.resample(rule).agg(
        {"open": "first", "high": "max", "low": "min", "close": "last", "volume": "sum"}
    )
    return out.dropna(subset=["open"])


def pull():
    c = total_cost()
    print(f"Total cost: ${c:.2f}")
    if c > MAX_COST:
        sys.exit(f"Aborting: ${c:.2f} exceeds MAX_COST ${MAX_COST}")
    OUT.mkdir(exist_ok=True)
    for label, start, end in months():
        p1 = OUT / f"nq_1s_{label}.parquet"
        if p1.exists():
            print(f"{label}: exists, skipping")
            continue
        df = client.timeseries.get_range(**kw(start, end)).to_df()
        df = df[["open", "high", "low", "close", "volume"]]
        df.to_parquet(p1)
        resample(df, "15s").to_parquet(OUT / f"nq_15s_{label}.parquet")
        resample(df, "30s").to_parquet(OUT / f"nq_30s_{label}.parquet")
        print(f"{label}: {len(df):,} 1s rows")


if __name__ == "__main__":
    if sys.argv[1] == "cost":
        print(f"${total_cost():.2f}")
    else:
        pull()
