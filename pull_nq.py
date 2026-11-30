"""Pull NQ 1-minute OHLCV from Databento, 2020-01-01 to now.

Reads the key from the DATABENTO_API_KEY environment variable.
Usage: python pull_nq.py cost   (estimate only, no spend)
       python pull_nq.py pull   (download to data/nq_1m_<year>.parquet)
"""
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

import databento as db

DATASET = "GLBX.MDP3"
SYMBOL = "NQ.v.0"  # front month by volume
SCHEMA = "ohlcv-1m"
START_YEAR = 2020
OUT = Path(__file__).parent / "data"

client = db.Historical(os.environ["DATABENTO_API_KEY"])
end_available = client.metadata.get_dataset_range(DATASET)["end"]
end_ts = datetime.fromisoformat(str(end_available).replace("Z", "+00:00"))


def windows():
    for year in range(START_YEAR, end_ts.year + 1):
        start = datetime(year, 1, 1, tzinfo=timezone.utc)
        end = min(datetime(year + 1, 1, 1, tzinfo=timezone.utc), end_ts)
        yield year, start.isoformat(), end.isoformat()


def cost():
    total = 0.0
    for year, start, end in windows():
        c = client.metadata.get_cost(
            dataset=DATASET, symbols=[SYMBOL], stype_in="continuous",
            schema=SCHEMA, start=start, end=end,
        )
        print(f"{year}: ${c:.4f}")
        total += c
    print(f"TOTAL: ${total:.4f}")


def pull():
    OUT.mkdir(exist_ok=True)
    for year, start, end in windows():
        path = OUT / f"nq_1m_{year}.parquet"
        if path.exists():
            print(f"{year}: exists, skipping")
            continue
        store = client.timeseries.get_range(
            dataset=DATASET, symbols=[SYMBOL], stype_in="continuous",
            schema=SCHEMA, start=start, end=end,
        )
        df = store.to_df()
        df.to_parquet(path)
        print(f"{year}: {len(df):,} rows -> {path.name}")


if __name__ == "__main__":
    {"cost": cost, "pull": pull}[sys.argv[1]]()
