# Leroue v Pcodec

Frozen results measured 30 December 2026. Data: `beast-monster.json` (everything), `beast-monster-markets.csv` (one row per market file).
To reproduce the Pcodec column on your own machine: `pip install pcodec numpy zstandard`, then `python3 ../verify/run-baselines.py 2024-01-01 --pcodec`. For eight-worker timing add `--pcodec-workers 8` (Linux/macOS). Repeat for 2024-03-05 and 2024-08-05. Selection and startup are outside the timed region; stored chunked bytes and exact-column checks are included in your JSON output.
Leroue's rows are recorded results; request an evaluation at https://leroue.com/licensing to run them yourself. Commands in the step-by-step section below are relative to the repository root; if you are already in `pcodec/`, return to the root first.

Leroue's Trade Archive has two modes for whole trade tapes: **Beast** (built for speed) and **Monster** (built for the smallest file).
On three complete Binance spot trading days (16,499,340 trades, nine market files), both were smaller than Pcodec on **all nine files**,
with Pcodec given the same derived-value step:

- **Monster: 13.1–14.1% smaller** than Pcodec per day (6.0–15.5% per file).
- **Beast: 9.6–11.6% smaller** than Pcodec per day (4.3–12.9% per file), and **1.2–2.1× faster to write on one core** on every file.
- Against off-the-shelf Pcodec (all columns as published): Beast 63.5–64.4% smaller, Monster 64.5–65.3% smaller.
- Against Leroue's own standard Dense archive: Beast 44.9–48.4% smaller, Monster 46.5–50.4% smaller.
- Every archive restored the exchange's CSV file byte for byte; the C, Node.js and Python kits wrote identical bytes and restored each other's files.

| Day | Trades | Original CSV | Pcodec, off the shelf | Pcodec, same derived-value step | Leroue Dense (standard archive) | **Beast** | **Monster** | Beast vs Pcodec | Monster vs Pcodec |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 2024-01-01 · Quiet | 1,278,589 | 93.96 MB | 7.19 MB | 2.97 MB | 4.77 MB | **2.63 MB** | **2.55 MB** | **11.6% smaller** | **14.1% smaller** |
| 2024-03-05 · Busy | 6,722,540 | 492.26 MB | 38.55 MB | 15.38 MB | 26.29 MB | **13.74 MB** | **13.36 MB** | **10.7% smaller** | **13.1% smaller** |
| 2024-08-05 · Heaviest | 8,498,211 | 623.17 MB | 43.03 MB | 17.24 MB | 30.22 MB | **15.58 MB** | **14.99 MB** | **9.6% smaller** | **13.1% smaller** |

Pcodec 1.1.0 at level 12 was given the same head start as Leroue: the quote-quantity column was left out because it equals price × quantity on these days, sequential trade ids and the constant best-match flag were not charged, each numeric column used the smaller of its original and tick-normalised integers with the best of five delta settings, the maker flag was bit-packed and compressed with zstd-19, and no container bytes were added. Leroue Beast and Monster sizes are the complete archive files, which restore the exchange's CSV file byte for byte. Leroue Dense is the recorded standard archive of the same days in 10,000-trade files.

### Speed on the largest market-day (BTCUSDT 2024-08-05, 7,568,497 trades)

#### One core vs one core

| Method | Write | Restore |
|---|---:|---:|
| **Beast** | 1.27 s | 1.46 s |
| **Monster** | 3.16 s | 3.38 s |
| Pcodec 1.1.0, level 12 (whole-file columns) | 1.65 s | 0.15 s |

#### Eight cores vs eight cores

| Method | Write | Restore | Stored size, this file |
|---|---:|---:|---:|
| **Beast**, eight threads | 0.18 s | 0.21 s | 13.63 MB |
| **Monster**, eight threads | 0.46 s | 0.49 s | 13.08 MB |
| Pcodec, eight worker processes (chunked) | 0.22 s | 0.023 s | 15.12 MB |

The eight-worker Pcodec row is measured, not a repeated one-core number or a speed estimate. Its chunked size differs from the whole-file Pcodec baseline (15.12 MB for this file) used in the reduction claims. Chunk directories and GCD metadata are not charged to Pcodec; Leroue sizes include the complete archive. Leroue bytes do not change with thread count.

Equal budgets: one core versus one core, and eight Leroue threads versus eight Pcodec worker processes. The Pcodec library is single-threaded; its measured eight-worker adapter splits all columns into independent 262,144-trade chunks. Both methods use the same chunk boundaries at eight cores. Numeric columns are already in memory, median of three after an untimed warm-up, measured in sequential passes on the same shared Linux Xeon host. Pcodec selection and pool startup are excluded; worker dispatch, codec calls, shared-output copying and restore scatter are included. Leroue includes its in-memory archive allocation and checks. CSV parsing/formatting and disk I/O are excluded for both. Process-file timings remain the earlier 30 December study, not these codec-only timings. Shared-host results are not production-host certification. See the separate equal-core restore figures; neither mode claims universal restore-speed leadership. Monster writes slower than Pcodec on one core on the larger files.
Streaming CSV file to archive file, both modes peaked at 14–75 MiB of process memory on one core and 14–587 MiB on eight.

### Every file

| Day | Market | Trades | Pcodec, same step | Beast | Monster | Beast vs Pcodec | Monster vs Pcodec |
|---|---|---:|---:|---:|---:|---:|---:|
| 2024-01-01 | BTCUSDT | 1,114,623 | 2,530,313 B | 2,204,814 B | 2,138,437 B | 12.9% smaller | 15.5% smaller |
| 2024-01-01 | LTCUSDT | 65,631 | 191,316 B | 183,135 B | 179,899 B | 4.3% smaller | 6.0% smaller |
| 2024-01-01 | LINKUSDT | 98,335 | 250,177 B | 238,113 B | 233,974 B | 4.8% smaller | 6.5% smaller |
| 2024-03-05 | BTCUSDT | 5,310,706 | 12,103,299 B | 10,738,136 B | 10,419,052 B | 11.3% smaller | 13.9% smaller |
| 2024-03-05 | LTCUSDT | 626,825 | 1,558,224 B | 1,443,942 B | 1,422,295 B | 7.3% smaller | 8.7% smaller |
| 2024-03-05 | LINKUSDT | 785,009 | 1,719,884 B | 1,556,728 B | 1,518,928 B | 9.5% smaller | 11.7% smaller |
| 2024-08-05 | BTCUSDT | 7,568,497 | 15,118,348 B | 13,627,371 B | 13,077,539 B | 9.9% smaller | 13.5% smaller |
| 2024-08-05 | LTCUSDT | 513,935 | 1,189,098 B | 1,091,580 B | 1,061,338 B | 8.2% smaller | 10.7% smaller |
| 2024-08-05 | LINKUSDT | 415,779 | 931,915 B | 863,622 B | 846,947 B | 7.3% smaller | 9.1% smaller |

### Reproduce the baseline, step by step

Use Linux or macOS for eight-worker timing, with eight available cores, at least 8 GB available RAM and several GB of working disk. From the repository root:

```sh
python3 -m venv .venv
. .venv/bin/activate
python3 -m pip install pcodec==1.1.0 numpy zstandard
python3 verify/run-baselines.py 2024-01-01 --pcodec --pcodec-workers 8
python3 verify/run-baselines.py 2024-03-05 --pcodec --pcodec-workers 8
python3 verify/run-baselines.py 2024-08-05 --pcodec --pcodec-workers 8
```

Each command downloads the three official market files, verifies ZIP and CSV SHA-256 values and trade counts, runs exact-column checks, and writes `leroue-verify-pcodec-<day>.json` with host/package details, whole-file one-core timing, eight-worker timing and chunked sizes. To run only the one-core baseline omit `--pcodec-workers 8`. Windows users can run the ordinary baseline; the fork-based eight-worker adapter requires Linux/macOS (or Linux under WSL). Your timings will vary by host.

The public script contains no Leroue code: the Leroue rows are recorded results. Qualified evaluators can request the licensed C, Node.js or Python kit to reproduce Leroue's exact archives on these same files. No private SDK, profiles or owner instructions are included here.

Scope: three days of one exchange's spot trades. Beast and Monster take trade tapes in the exchange file layout (id, price, quantity, quote quantity, time, two flags, fixed decimals);
other feeds use the standard Leroue Archive. Results on other schemas and venues will differ.
