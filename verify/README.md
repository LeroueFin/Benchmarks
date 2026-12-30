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

### Pcodec with the same derived-value step (Beast and Monster)

`python3 run-baselines.py 2024-01-01 --pcodec` (needs `pip install pcodec numpy zstandard`) stores the day with Pcodec 1.1.0 at level 12, leaving out the quote-quantity column when it equals price × quantity, and prints your sizes beside the recorded Leroue Beast and Monster trade-archive sizes. Recorded results for all three days are in `../pcodec/`.

### Reproduce the equal-core speed comparison

Use Linux or macOS, an eight-core machine and at least 8 GB available RAM for the largest day. Create a Python environment and pin the recorded Pcodec version:

```sh
python3 -m venv .venv
. .venv/bin/activate
python3 -m pip install pcodec==1.1.0 numpy zstandard
python3 run-baselines.py 2024-01-01 --pcodec --pcodec-workers 8
python3 run-baselines.py 2024-03-05 --pcodec --pcodec-workers 8
python3 run-baselines.py 2024-08-05 --pcodec --pcodec-workers 8
```

Each command checks the published ZIP and CSV SHA-256 values and trade counts, runs exact-column restoration checks, and writes `leroue-verify-pcodec-<day>.json` with host/package details, whole-file one-core timings and measured eight-worker timings. Work files need several GB of disk. Speeds depend on your host; bytes depend on the selected configuration and package versions.

Pcodec's library call is single-threaded. The eight-worker adapter uses separate processes over independent 262,144-trade chunks; its stored size is reported separately from the whole-file baseline. Selection, pool startup and disk I/O are excluded; dispatch, codec calls, output copy and restore scatter are included. Pcodec is not charged its chunk directory or GCD metadata. Leroue's reduction claims retain the whole-file baseline, never the chunked size. Recorded equal-core Leroue results are in [../pcodec/](../pcodec/); request an evaluation to run Leroue itself.

### ClickHouse PCO and off-the-shelf Pcodec (three full days)

On the same three trading days, Leroue Dense also stayed smaller than ClickHouse configured with its beta PCO codec (best codec per column) and standalone off-the-shelf Pcodec (level 12, exact scaled numeric columns, no custom derived-column preprocessing):

| Day | ClickHouse (best incl. PCO) | Pcodec (full-day, L12) | Pcodec (10k chunks, L12) | **Leroue Dense** | Dense vs ClickHouse PCO | Dense vs Pcodec (full-day) |
|---|---:|---:|---:|---:|---:|---:|
| 2024-01-01 | 7.82 MB | 7.19 MB | 7.42 MB | **4.77 MB** | **39.1% smaller** | **33.7% smaller** |
| 2024-03-05 | 40.66 MB | 38.55 MB | 39.59 MB | **26.29 MB** | **35.4% smaller** | **31.8% smaller** |
| 2024-08-05 | 46.99 MB | 43.03 MB | 44.67 MB | **30.22 MB** | **35.7% smaller** | **29.8% smaller** |

ClickHouse 27.1.1 local includes marks and primary index; standalone Pcodec 1.1.0 is column payloads only (no archive wrapper or index). Leroue figures are the recorded 10,000-trade archive runs (292-byte shared profile included once). Storage-size check only; these Pcodec rows have no derived-column step. Pcodec with that step is compared with the Beast and Monster trade archives in the Leroue v Pcodec section.

This folder contains no Leroue code. To run Leroue on these days or on your own feed, request an evaluation at https://leroue.com/licensing.

## Try the Live speed test

[Open the interactive Live speed test](https://leroue.com/speed-test) to pick one of nine feed layouts or paste a small JSON sample and check packing and exact restoration. The recorded native C benchmark on the 1 January trades reads all seven fields in **42.6–43.5 ns per trade**, versus **176.3–181.1 ns for yyjson** (**4.1–4.2× faster**). Those are field-read measurements, not browser timings, full JSON serialization or network latency. See [the live evidence](../live/README.md) and [complete benchmarks](https://leroue.com/benchmarks). Full-day local Leroue tests require an [evaluation SDK](https://leroue.com/licensing).

## Share your run

Open an issue at https://github.com/LeroueFin/Leroue-Benchmarks/issues and attach your `leroue-verify-<day>.json`, or the report downloaded from the Verify page, with your CPU and operating system.
