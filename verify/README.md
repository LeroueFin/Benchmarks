# Verify the Leroue archive results yourself

Run the open storage baselines on a complete real trading day, then compare with Leroue.

```
pip install zstandard pyarrow
python3 run-baselines.py 2024-01-01      # or: 2024-03-05, 2024-08-05
```

The script downloads that day's official Binance spot trades (BTCUSDT, LTCUSDT, LINKUSDT), checks every file against the SHA-256 values in `days.json`, stores the day as JSON + zstd, JSON + gzip and tuned Parquet, restores each one and compares it with the source. Add `--clickhouse /path/to/clickhouse` for the tuned ClickHouse row. It writes `leroue-verify-<day>.json`.

Load that file at **https://leroue.com/verify** to see your numbers beside Leroue on the same trades and download a report.

| Day | Trades | Raw JSON | ClickHouse | Parquet | JSON + zstd-19 | **Leroue Dense** | Dense vs ClickHouse |
|---|---:|---:|---:|---:|---:|---:|---:|
| 2024-01-01 · Quiet day | 1,278,589 | 148.94 MB | 11.66 MB | 12.89 MB | 12.57 MB | **4.77 MB** | **59.1% smaller** |
| 2024-03-05 · Busy day | 6,722,540 | 781.33 MB | 63.68 MB | 69.61 MB | 66.29 MB | **26.29 MB** | **58.7% smaller** |
| 2024-08-05 · Heaviest day | 8,498,211 | 988.59 MB | 72.67 MB | 80.98 MB | 74.97 MB | **30.22 MB** | **58.4% smaller** |

Every recorded size, including the Fast and Balanced presets, is in [recorded-results.csv](recorded-results.csv). Sizes depend only on the data and the tool versions noted in `days.json`, so your baseline sizes should match ours closely; speeds depend on your machine.

This folder contains no Leroue code. To run Leroue on these days or on your own feed, request an evaluation at https://leroue.com/licensing.

## Share your run

Open an issue in this repository and attach your `leroue-verify-<day>.json`, or the report downloaded from the Verify page, with your CPU and operating system.
