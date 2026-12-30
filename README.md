# Leroue Benchmarks - Live Speed, Archive Storage and the Complete Flow

Measured, reproducible benchmarks for **Leroue**, the lossless codec for financial market data.
Website: [leroue.com](https://leroue.com) · [Benchmarks](https://leroue.com/benchmarks) · [Live speed test](https://leroue.com/speed-test)

**Complete public evidence release:** Live + Archive + real-day flow together, with all original JSON results preserved, complete CSV exports, current and historical measurements clearly separated, and SHA-256 checksums. No proprietary SDKs, generated profiles, licence keys or private operator instructions are included.

**Start here:** [Complete results](BENCHMARK-RESULTS.md) · [CSV directory](CSV-INDEX.md) · [Methodology and limits](METHODOLOGY.md) · [Contributing](CONTRIBUTING.md).

This repository publishes measured results and methodology only. Leroue implementations and Leroue benchmark runners are not included. Results are frozen measurement files, not a new benchmark run.

<!-- verify:start -->
**Verify it yourself:** the [verify/](verify/README.md) folder has one open script that downloads 3 complete real trading days (1,278,589, 6,722,540, 8,498,211 trades), runs ClickHouse, Parquet and JSON + zstd on them and writes a results file you can compare at [leroue.com/verify](https://leroue.com/verify). It contains no Leroue code.
<!-- verify:end -->

---

## What is Leroue?

Leroue replaces verbose JSON market feeds (trades, quotes, order-book updates, tickers) with compact, feed-specific binary frames, and stores history in a compact archive. Every price, quantity, timestamp and flag is restored exactly - no rounding, no lost decimals.

One feed profile and one licence give you two modes. Use either on its own, or both as one complete flow:

| Mode | Built for | Headline (real exchange trades) |
|---|---|---|
| **Leroue Live** - speed first | Wire, shared memory, trading and risk systems | **42 ns** native C field reads - **over 4× faster than yyjson**; **74–78% less bandwidth** (3.9–4.5× smaller) with **no block-buffering delay** |
| **Leroue Archive** - storage first | Tick history, end-of-day files, compliance copies, research | **59.1% smaller than ClickHouse**, **63.0% smaller than Parquet**, **62.1% smaller than JSON + zstd-19** - less than half the size in every preset |
| **Complete flow** - Live → Archive → Replay | Firms that trade on the feed and keep its history | Receive and read at 42 ns, roll straight into archive, restore at about **1.0 GB/s** back into Live frames |

### Choose the archive preset that suits you

| Preset | Best for | Measured highlight (native C, complete real trading day, JSON in to archive out) |
|---|---|---|
| **Fast** (level 3) | Rolling files during the trading day | Writes at **42.0 MB/s** in about **8.1 MiB** of memory - **5.8× faster than ClickHouse in 56× less memory**, and 55.3% smaller |
| **Balanced** (level 7) | Daily tick archives | Writes at **37.7 MB/s**, smaller again than Fast (56.4% below ClickHouse) |
| **Dense** (level 19) | Cold storage, audit and compliance | **2.6× faster writes** than JSON + zstd-19 (9.7 vs 3.7 MB/s) with **55% less memory** (16.5 vs 36.4 MiB), and the smallest files: 59.1% below ClickHouse |
| **Indexed** (opt-in) | Reading selected rows or time windows | Independent 1,000-message chunks behind a small directory, so a range opens only the chunks it needs |

---

## Advantages at a glance

**Live**
- **Over 4× faster reads than yyjson:** all seven trade fields read in **42.6–43.5 ns** vs **176.3–181.1 ns** for yyjson, one of the fastest C JSON parsers.
- **74–78% less bandwidth:** live messages **3.9–4.5× smaller** than JSON.
- **No batching delay:** every message is encoded and read on its own.
- **No allocation on the read path** and exact decimals on every field.

**Archive**
- **All three solid presets are less than half the size of every storage baseline on the measured whole day:** Dense **59.1% smaller than ClickHouse**, **63.0% smaller than tuned Parquet**, **62.1% smaller than JSON + zstd-19**, **72.1% smaller than JSON + gzip-9**. This covers solid archives of a trade feed that publishes a trade value; indexed archives were not re-measured for this release.
- **Fast is less than half too:** 55.3% below ClickHouse, 59.6% below Parquet, 58.6% below JSON + zstd-19.
- **31.2× smaller than the raw feed** (148.94 MB → 4.77 MB), and **85.5% smaller than the Live stream itself**.
- **Fast writes 5.8× faster than ClickHouse in 56× less memory**; Dense writes **2.6× faster than JSON + zstd-19 with 55% less memory**.
- **About 1.0 GB/s restore in about 5 MiB**, returning frames ready for 42 ns reads; 24–34× less restore memory than Parquet or ClickHouse.
- **New Beast and Monster trade archives beat Pcodec on every file:** Monster **13.1–14.1% smaller** and Beast **9.6–11.6% smaller** per day with Pcodec given the same derived-value step; Beast also writes **1.3–3.0× faster** on one core.
- **Smallest stored form in every market tested** (BTCUSDT, LTCUSDT, LINKUSDT).
- **Exact restoration:** all recorded archive restores preserve the original values and decimal spelling; results are scoped to the measured workloads.
- **Node.js, Python and C** all restore each other's archives exactly; Python exports to **Apache Arrow and Parquet** with exact decimal strings.

---

## The dataset: a complete real trading day

- Official **Binance Vision** spot trades for **BTCUSDT, LTCUSDT and LINKUSDT**, **1 January 2024 UTC** - **1,278,589 trades**.
- All seven fields kept: trade id, price, quantity, quote quantity, timestamp, buyer-maker flag, best-match flag. Every decimal digit kept; no events invented.
- Processed as **129 rolling files of 10,000 trades**. Source checksums are in `flow/sources.json`.
- **Every trade restored exactly**; whole-day counts and SHA-256 hashes match.

---

## 1. Live speed results

[Try the interactive Live speed test](https://leroue.com/speed-test): choose one of nine feed layouts or paste a small JSON sample to check packing and exact restoration. The native C field-read measurements below are recorded benchmark results, not timings measured on your computer by the browser demo; they are not end-to-end network latency. Run Leroue locally on full days with an [evaluation SDK](https://leroue.com/licensing).

Native C, reading all seven fields of every trade (median of three passes):

| Market | Trades | yyjson | **Leroue Live** | **Faster** |
|---|---:|---:|---:|---:|
| BTCUSDT | 1,114,623 | 178.5 ns | **42.7 ns** | **4.2×** |
| LTCUSDT | 65,631 | 181.1 ns | **42.6 ns** | **4.2×** |
| LINKUSDT | 98,335 | 176.3 ns | **43.5 ns** | **4.1×** |

| Live size, full day | Size | vs raw JSON |
|---|---:|---:|
| Raw JSON | 148.94 MB | — |
| **Leroue Live payload** | **32.79 MB** | **78.0% smaller (4.5×)** |
| **Leroue Live with frame boundaries** | **37.91 MB** | **74.5% smaller (3.9×)** |

---

## 2. Archive results

### Full-day storage (1,278,589 trades; Leroue includes its 292-byte shared profile once)

| Stored as | Size | **Leroue Fast · 5.21 MB** | **Leroue Balanced · 5.08 MB** | **Leroue Dense · 4.77 MB** |
|---|---:|---:|---:|---:|
| ClickHouse, tuned zstd-19 | 11.66 MB | **55.3% smaller** | **56.4% smaller** | **59.1% smaller** |
| JSON + zstd-19 | 12.57 MB | **58.6% smaller** | **59.6% smaller** | **62.1% smaller** |
| Parquet + zstd-19, tuned | 12.89 MB | **59.6% smaller** | **60.6% smaller** | **63.0% smaller** |
| JSON + zstd-7 | 16.75 MB | **68.9% smaller** | **69.7% smaller** | **71.6% smaller** |
| JSON + gzip-9 | 17.09 MB | **69.5% smaller** | **70.2% smaller** | **72.1% smaller** |
| JSON + zstd-3 | 19.19 MB | **72.9% smaller** | **73.5% smaller** | **75.2% smaller** |
| Leroue Live stream (not archived) | 32.79 MB | **84.1% smaller** | **84.5% smaller** | **85.5% smaller** |
| Raw JSON | 148.94 MB | **28.6× smaller** | **29.3× smaller** | **31.2× smaller** |

These trades publish a trade value beside price and size, which is where the current archive gains most. Feeds without such a field keep their existing archive results.

### By market (archive bytes, before the shared profile)

| Market | ClickHouse, tuned | JSON + zstd-19 | Parquet, tuned | **Leroue Fast** | **Leroue Balanced** | **Leroue Dense** | **Dense vs ClickHouse** |
|---|---:|---:|---:|---:|---:|---:|---:|
| BTCUSDT | 9.85 MB | 10.83 MB | 11.08 MB | **4.34 MB** | **4.24 MB** | **3.95 MB** | **59.9% smaller** |
| LTCUSDT | 0.74 MB | 0.72 MB | 0.73 MB | **0.36 MB** | **0.35 MB** | **0.34 MB** | **54.1% smaller** |
| LINKUSDT | 1.08 MB | 1.02 MB | 1.09 MB | **0.51 MB** | **0.50 MB** | **0.48 MB** | **55.3% smaller** |

### The three presets in full (native C, whole day, one core)

| Preset | Stored | Write: JSON in, archive out | Write memory | Restore to Live frames | Replay to original JSON | Restore memory |
|---|---:|---:|---:|---:|---:|---:|
| **Fast** | **5.21 MB** | **42.0 MB/s** | **8.1 MiB** | **1,044 MB/s** | **420 MB/s** | **5.1 MiB** |
| **Balanced** | **5.08 MB** | **37.7 MB/s** | **13.1 MiB** | **1,042 MB/s** | **418 MB/s** | **5.1 MiB** |
| **Dense** | **4.77 MB** | **9.7 MB/s** | **16.5 MiB** | **1,015 MB/s** | **412 MB/s** | **5.2 MiB** |

### Leroue against the top three alternatives

| Compared with | Storage reduction | Write memory | Restore memory |
|---|---|---|---|
| ClickHouse, tuned zstd-19 | **55.3–59.1% smaller** | **27–56× less (8.1–16.5 vs 451.7 MiB)** | **34× less (5.1–5.2 vs 173.8 MiB)** |
| Parquet + zstd-19, tuned | **59.6–63.0% smaller** | **5.5–11× less (8.1–16.5 vs 90.8 MiB)** | **24–25× less (5.1–5.2 vs 126.4 MiB)** |
| JSON + zstd-19 | **58.6–62.1% smaller** | **2.2–4.5× less (8.1–16.5 vs 36.4 MiB)** | Within 0.4 MiB (5.1–5.2 vs 4.8 MiB) |

### Leroue vs ClickHouse

All three presets lead on the measured full-day trades test: **55.3–59.1% smaller archives**, **1.3–5.8× faster writes** (ClickHouse: 7.2 MB/s), **27–56× less write memory** and **34× less restore memory**.

Same machine, one core per tool, median of three whole-day runs. Memory is whole-process peak, not codec working memory. These are archive measurements, not equivalent database-query or restore-speed comparisons. Parquet writes faster; plain zstd and gzip restore JSON faster. Every measured row, including historical results, remains in `archive/real-day-current.csv` and `BENCHMARK-RESULTS.md`.

<!-- beast-monster:start -->
### Leroue v Pcodec: Beast and Monster trade archives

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

#### Speed on the largest market-day (BTCUSDT 2024-08-05, 7,568,497 trades)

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

#### Every file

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

#### Reproduce the baseline, step by step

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

Files: `pcodec/beast-monster.json`, `pcodec/beast-monster-markets.csv`. Reproduce the Pcodec column with `python3 verify/run-baselines.py 2024-01-01 --pcodec`.
<!-- beast-monster:end -->







### Leroue vs ClickHouse PCO and off-the-shelf Pcodec (three full days)

Because ClickHouse also offers a beta Pcodec (`PCO`) codec and Pcodec can be used directly on numeric columns, we measured both across all three real Binance spot trading days (16.5 million trades total, every value restored exactly):

| Day | Trades | ClickHouse (best incl. PCO) | Pcodec (full-day, L12) | Pcodec (10k chunks, L12) | **Leroue Fast** | **Leroue Dense** | Dense vs ClickHouse PCO | Dense vs Pcodec (full-day) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 2024-01-01 · Quiet | 1,278,589 | 7.82 MB | 7.19 MB | 7.42 MB | **5.21 MB** | **4.77 MB** | **39.1% smaller** | **33.7% smaller** |
| 2024-03-05 · Busy | 6,722,540 | 40.66 MB | 38.55 MB | 39.59 MB | **28.34 MB** | **26.29 MB** | **35.4% smaller** | **31.8% smaller** |
| 2024-08-05 · Heaviest | 8,498,211 | 46.99 MB | 43.03 MB | 44.67 MB | **32.55 MB** | **30.22 MB** | **35.7% smaller** | **29.8% smaller** |

Measured 28 December 2026. ClickHouse 27.1.1 local (`enable_pco_codec=1`, one merged part per market, smallest measured codec per numeric column, marks and primary index included). Pcodec 1.1.0 applied directly to exact scaled numeric columns (level 12, best delta setting per chunk; booleans bit-packed + zstd-19) with no archive wrapper or index, and without custom derived-column preprocessing. Leroue sizes are the recorded 10,000-trade archive runs (shared 292-byte profile included once). Storage-size comparison only; these Pcodec rows have no derived-column step. Pcodec with that step is compared with the Beast and Monster trade archives in the Leroue v Pcodec section above.

---

## 3. The complete flow

```text
 Exchange feed
      |
      v
 1. RECEIVE   Live frames, 3.9-4.5x smaller than JSON, no batching delay
      |
      v
 2. ACT       native C reads every field in ~42 ns, over 4x faster than yyjson
      |
      v
 3. ROLL      every 10,000 messages into an independent archive file
      |
      v
 4. STORE     Fast / Balanced / Dense, or Indexed for range reads
              Dense: 59.1% < ClickHouse, 63.0% < Parquet, 62.1% < JSON + zstd-19
      |
      v
 5. REPLAY    about 1.0 GB/s back to Live frames, exact original JSON,
              or Arrow / Parquet for analytics
```

1. **Receive:** each feed runs one ordered Live session; sender and receiver share the profile.
2. **Act:** your execution, risk or monitoring code reads exact fields straight from the frame.
3. **Roll:** history is cut into independent files so any file opens on its own.
4. **Store:** choose Fast, Balanced or Dense for independent, lossless archive files.
5. **Replay:** restore a whole day, a row range or a time window, in Node.js, Python or C.

Measured on this day: every trade restored exactly in Live and all three solid archive presets. Indexed range measurements belong to the separately labelled historical study.

---

## 4. Nine feed formats

Leroue ships layouts for nine venue formats: Binance trades, best bid/ask and order-book updates, Coinbase matches and ticker, OANDA FX pricing, Bybit perpetual trades, OKX trades and Alpaca US stock trades. All nine were checked on 90 generated streams of 10,000 messages at every preset with the previous archive release: every message restored exactly, and no file grew. None of these layouts publishes a derived trade value, so the current release writes the same archives for them (checked byte for byte on 54 generated streams). Results are in `archive/column-delta-synthetic.json` and `live/`. Your own feed will have its own numbers - send a sample for a measured pilot.

---

## Repository layout

| Folder | Contents |
|---|---|
| `live/` | Native C read benchmarks and nine-format live results |
| `archive/` | Full-day archive results, per-market and per-file rows, speed and memory phases, competitor baselines |
| `flow/` | Real-day per-batch results, native read results, summary and source checksums |
| [`wire/`](https://github.com/LeroueFin/Leroue-Benchmarks/tree/main/wire) (generated release) | Measured binary payload sizes and clearly labelled transmission-time estimates |
| `verify/` | Public data sources, recorded sizes and one open standard-baseline runner |
| `pcodec/` | Leroue v Pcodec: Beast and Monster trade-archive sizes, speed and memory on three full trading days |

Each result folder includes its own README. Every source JSON has a matching `-all-fields.csv`, preserving all scalar values (including metadata, hashes and historical totals), in addition to convenient measurement tables. Current results use `archive/real-day-current.*`; `archive/column-delta-*` and `archive/current-*` hold the **previous archive release**, and `flow/summary.json` and its CSVs preserve the **original** study. Do not substitute those older totals for the current headline.

### Evidence and integrity

JSON results are authoritative. CSV exports include per-market, per-preset and phase measurements. `SHA256SUMS.txt` records file hashes and `RELEASE-MANIFEST.json` records the public inventory. Source dataset URLs and hashes are in `flow/sources.json`; raw exchange data is not redistributed.

The binary payload study in [wire/binary-wire-results.json](https://github.com/LeroueFin/Leroue-Benchmarks/blob/main/wire/binary-wire-results.json) is generated reference data. Transmission estimates count payload bytes at a stated link rate, not real network latency. It contains no measured end-to-end ranking against SBE, Protobuf, FlatBuffers or MessagePack.

## How it was measured

- Intel Xeon 2.30 GHz cloud VM, gcc -O3, Node.js v22. Current-release whole-day figures: every format in the same sitting, one core per tool, median of three whole-day runs. Earlier phase measurements use median of three; historical native generated archive timings use best of five; the original Parquet/ClickHouse study used a single full-day pass. See each JSON's metadata. MB/s means original JSON bytes per second, not compressed bytes.
- Memory is whole-process peak (Linux VmHWM), each step in its own process.
- Current-release native C timing starts from JSON text and ends with the archive, then goes back to the exact JSON text; the archive-only and frames-only steps are recorded beside it. Leroue and the JSON codecs are timed in memory; Parquet timing includes its file write, and ClickHouse includes start-up, insert and merge. Network and licence checks are excluded. Earlier native C phase rows start from Live frames and end with Live frames.
- Field-read times are per-message codec reads, not network latency or strategy time.
- JSON and Parquet use 10,000-trade files like Leroue; ClickHouse uses one merged part per market including marks and indexes. ClickHouse and Parquet also restored every value exactly.
- This is an accelerated replay of a historical day, not a 24-hour live soak. kdb+ was not tested (no licensed runtime).
- Results are for this dataset and hardware; repeat on yours before you buy.

---

## Links

[Leroue website](https://leroue.com) · [GitHub](https://github.com/LeroueFin/Leroue-Benchmarks) · [Medium](https://medium.com/@bengrenier)

© 2026 Leroue · All Rights Reserved. Results and documentation only; no codec, SDK, profiles or keys.
