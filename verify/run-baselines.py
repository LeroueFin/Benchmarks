#!/usr/bin/env python3
"""Leroue verification kit: the open storage baselines on a complete real trading day.

  pip install zstandard pyarrow
  python3 run-baselines.py 2024-01-01            # or 2024-03-05, 2024-08-05
  python3 run-baselines.py 2024-01-01 --clickhouse /path/to/clickhouse   # adds the ClickHouse row
  python3 run-baselines.py 2024-01-01 --pcodec     # Pcodec only (pip install pcodec numpy zstandard)

Downloads the day's official Binance spot trades (BTCUSDT, LTCUSDT, LINKUSDT), checks every file against the
SHA-256 values in days.json, then stores the day as JSON + zstd, JSON + gzip, tuned Parquet and (optionally)
tuned ClickHouse, restoring each one and comparing it with the source. Writes leroue-verify-<day>.json, which
you can load at https://leroue.com/verify to see your numbers beside the recorded Leroue archive sizes.

--pcodec stores the day's numeric columns with Pcodec 1.1.0 at level 12, restores them and compares them with the
source. Pcodec gets the same head start as Leroue's Beast and Monster trade archives: the quote-quantity column
is left out when it equals price x quantity, sequential trade ids and a constant best-match flag are not stored,
each column uses the smaller of its original and tick-normalised integers with the best of five delta settings,
and no container bytes are added. Anything that does not hold on your day is stored and counted.

This file contains no Leroue code. Leroue's own rows are recorded results; to run Leroue on the same day on
your hardware, request an evaluation at https://leroue.com/licensing."""
import argparse, csv, gzip, hashlib, io, json, os, platform, shutil, subprocess, sys, time, urllib.request, zipfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
BLOCK = 10000  # trades per rolling file, as in the recorded study
LABEL = {"json-zstd-3": "JSON + zstd-3", "json-zstd-19": "JSON + zstd-19", "json-gzip-9": "JSON + gzip-9",
         "parquet-19": "Parquet + zstd-19, tuned", "clickhouse-19": "ClickHouse, tuned zstd-19"}
CH_COLS = ("t UInt64 CODEC(DoubleDelta,ZSTD(19)), p Decimal64(8) CODEC(Delta(8),ZSTD(19)), q Decimal64(8) CODEC(Delta(8),ZSTD(19)), "
           "quoteQty Decimal64(8) CODEC(Delta(8),ZSTD(19)), T UInt64 CODEC(DoubleDelta,ZSTD(19)), m Bool CODEC(ZSTD(19)), M Bool CODEC(ZSTD(19))")
CH_REPLAY = ("SELECT concat('{\"t\":',toString(t),',\"p\":\"',toString(p),'\",\"q\":\"',toString(q),'\",\"quoteQty\":\"',toString(quoteQty),"
             "'\",\"T\":',toString(T),',\"m\":',if(m,'true','false'),',\"M\":',if(M,'true','false'),'}') FROM trades ORDER BY t FORMAT TabSeparatedRaw")


def sha_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for part in iter(lambda: f.read(1 << 20), b""):
            h.update(part)
    return h.hexdigest()


def fetch(market, folder):
    target = folder / (market["symbol"] + ".zip")
    if not target.exists() or sha_file(target) != market["zipSha256"]:
        print("downloading", market["url"], flush=True)
        with urllib.request.urlopen(market["url"]) as r, open(target, "wb") as f:
            shutil.copyfileobj(r, f)
    if sha_file(target) != market["zipSha256"]:
        sys.exit(f"{target.name}: SHA-256 does not match days.json")
    return target


def blocks(zip_path):
    """Yield rolling blocks of canonical JSON lines; every source value is kept exactly as published."""
    with zipfile.ZipFile(zip_path) as z, z.open(z.infolist()[0]) as f:
        lines = []
        for row in csv.reader(io.TextIOWrapper(f, newline="")):
            t, p, q, quote, ts, maker, best = row
            lines.append(('{"t":%d,"p":"%s","q":"%s","quoteQty":"%s","T":%d,"m":%s,"M":%s}\n' % (
                int(t), p, q, quote, int(ts), "true" if maker == "True" else "false", "true" if best == "True" else "false")).encode())
            if len(lines) == BLOCK:
                yield lines
                lines = []
        if lines:
            yield lines


RECORDED_TRADE_ARCHIVE = {"2024-01-01": {"pcodec": 2971806, "beast": 2626062, "monster": 2552310}, "2024-03-05": {"pcodec": 15381407, "beast": 13738806, "monster": 13360275}, "2024-08-05": {"pcodec": 17239361, "beast": 15582573, "monster": 14985824}}  # bytes, measured 30 December 2026


# Forked workers share read-only input and explicit shared output buffers. Pool startup,
# configuration selection and verification are outside the timed region; dispatch, codec
# calls, output copy and restore scatter are inside it. This is a chunked Pcodec adapter,
# not a claim that the Pcodec library itself is multithreaded.
_PCO = {}


def _pco_config(i):
    from pcodec import ChunkConfig, DeltaSpec
    specs = (None, DeltaSpec.try_consecutive(1), DeltaSpec.try_consecutive(2), DeltaSpec.try_lookback(), DeltaSpec.no_op())
    return ChunkConfig(compression_level=12) if i == 0 else ChunkConfig(compression_level=12, delta_spec=specs[i])


def _pco_job(job):
    import numpy as np, zstandard
    from pcodec import standalone
    k, start, end = job
    if _PCO['phase'] == 'select':
        if k == 'maker':
            raw = np.packbits(_PCO['columns'][k][start:end], bitorder='little').tobytes()
            return len(zstandard.ZstdCompressor(level=19).compress(raw)), 0, 0
        best = None
        for rep, arr in enumerate(_PCO['variants'][k]):
            for spec in range(5):
                blob = standalone.simple_compress(arr[start:end], _pco_config(spec))
                choice = (len(blob), rep, spec)
                if best is None or choice[0] < best[0]: best = choice
        return best
    size, rep, spec = _PCO['selected'][job]
    offset = _PCO['offsets'][job]
    buffer = memoryview(_PCO['packed']).cast('B')[offset:offset + size]
    if _PCO['phase'] == 'encode':
        if k == 'maker':
            blob = zstandard.ZstdCompressor(level=19).compress(np.packbits(_PCO['columns'][k][start:end], bitorder='little').tobytes())
        else:
            blob = standalone.simple_compress(_PCO['variants'][k][rep][start:end], _pco_config(spec))
        if len(blob) != size: raise RuntimeError('Pcodec size changed between selection and timing')
        buffer[:] = blob
    else:
        if k == 'maker':
            raw = zstandard.ZstdDecompressor().decompress(bytes(buffer))
            arr = np.unpackbits(np.frombuffer(raw, dtype=np.uint8), bitorder='little')[:end-start]
            target = np.frombuffer(_PCO['restored'][k], dtype=np.uint8)
        else:
            arr = standalone.simple_decompress(bytes(buffer))
            if rep: arr *= _PCO['gcd'][k]
            target = np.frombuffer(_PCO['restored'][k], dtype=np.int64)
        if len(arr) != end-start: raise RuntimeError('Pcodec restore count mismatch')
        target[start:end] = arr
    return size


def pcodec_parallel(columns, workers=8, chunk_trades=262144, repeats=3):
    """Measure independent chunks with up to eight forked processes (Linux/macOS).

    Same whole-file GCD and derived-value policy as the one-core baseline. Every
    chunk independently chooses the best original/normalised representation and
    delta setting. Stored size charges all Pcodec streams and maker streams but
    gives the baseline free chunk directories, GCDs and derivable columns.
    """
    import multiprocessing as mp, numpy as np, statistics
    if not 1 <= workers <= 8 or chunk_trades < 1 or not 1 <= repeats <= 9:
        raise ValueError('workers 1..8, positive chunk size and repeats 1..9 required')
    if 'fork' not in mp.get_all_start_methods():
        raise RuntimeError('This timed adapter requires fork; run it on Linux or macOS')
    c = {k: np.ascontiguousarray(columns[k], dtype=np.uint8 if k == 'maker' else np.int64) for k in ('price', 'quantity', 'time', 'maker')}
    n = len(c['price'])
    if not n or any(len(a) != n for a in c.values()): raise ValueError('matching nonempty columns required')
    gcd = {k: max(1, int(np.gcd.reduce(c[k]))) for k in ('price', 'quantity')}
    variants = {k: (c[k], c[k] // gcd[k]) if k in gcd else (c[k],) for k in ('price', 'quantity', 'time')}
    jobs = [(k, start, min(n, start + chunk_trades)) for start in range(0, n, chunk_trades) for k in c]
    ctx = mp.get_context('fork')
    _PCO.clear(); _PCO.update(columns=c, variants=variants, gcd=gcd, phase='select')
    with ctx.Pool(workers) as pool: selected = dict(zip(jobs, pool.map(_pco_job, jobs)))
    offsets, total = {}, 0
    for job in jobs: offsets[job] = total; total += selected[job][0]
    _PCO.update(selected=selected, offsets=offsets, packed=ctx.RawArray('B', total),
                restored={k: ctx.RawArray('B' if k == 'maker' else 'q', n) for k in c})
    samples = {}
    for phase in ('encode', 'decode'):
        _PCO['phase'] = phase
        with ctx.Pool(workers) as pool:
            pool.map(_pco_job, jobs)  # untimed warm-up
            times = []
            for _ in range(repeats):
                t = time.perf_counter(); pool.map(_pco_job, jobs); times.append(time.perf_counter() - t)
            samples[phase] = times
    for k, original in c.items():
        restored = np.frombuffer(_PCO['restored'][k], dtype=np.uint8 if k == 'maker' else np.int64)
        if not np.array_equal(original, restored): raise RuntimeError('Pcodec chunked restore mismatch: ' + k)
    result = {'workers': workers, 'chunkTrades': chunk_trades, 'chunks': (n + chunk_trades - 1) // chunk_trades,
              'storedBytes': total, 'exactColumns': True,
              'columnBytes': {k: sum(selected[j][0] for j in jobs if j[0] == k) for k in c},
              'codecOnly': {'encodeSeconds': round(statistics.median(samples['encode']), 4), 'decodeSeconds': round(statistics.median(samples['decode']), 4)},
              'samplesSeconds': {k: [round(v, 4) for v in a] for k, a in samples.items()},
              'method': '8-worker chunk adapter; pool startup/selection excluded; dispatch, codec, shared output copy and restore scatter included; chunk directory and GCD metadata uncharged'}
    _PCO.clear()
    return result


def pcodec_serial(c, repeats=3):
    """Whole-file single-core library calls; selection and verification are untimed."""
    import numpy as np, statistics, zstandard
    from pcodec import standalone
    selected = []
    for k in ('price', 'quantity', 'time'):
        variants = (c[k], c[k] // max(1, int(np.gcd.reduce(c[k])))) if k != 'time' else (c[k],)
        choices = []
        for a in variants:
            for i in range(5):
                cfg = _pco_config(i); b = standalone.simple_compress(a, cfg)
                choices.append((len(b), cfg, a))
        selected.append(min(choices, key=lambda x: x[0]))
    flags = np.packbits(c['maker'], bitorder='little').tobytes()
    z = zstandard.ZstdCompressor(level=19)
    es, ds = [], []
    for rep in range(repeats + 1):
        t = time.perf_counter(); blobs = [standalone.simple_compress(a, cfg) for _, cfg, a in selected]; fb = z.compress(flags); e = time.perf_counter()-t
        t = time.perf_counter(); restored = [standalone.simple_decompress(b) for b in blobs]; rb = zstandard.ZstdDecompressor().decompress(fb); d = time.perf_counter()-t
        if any(not np.array_equal(a, r) for (_, _, a), r in zip(selected, restored)) or rb != flags: raise RuntimeError('Pcodec one-core restore mismatch')
        if rep: es.append(e); ds.append(d)
    sizes = dict(zip(('price', 'quantity', 'time'), (v[0] for v in selected))); sizes['makerFlag'] = len(fb)
    return {'storedBytes': sum(sizes.values()), 'columnBytes': sizes, 'workers': 1, 'exactColumns': True,
            'codecOnly': {'encodeSeconds': round(statistics.median(es),4), 'decodeSeconds': round(statistics.median(ds),4)},
            'samplesSeconds': {'encode': [round(v,4) for v in es], 'decode': [round(v,4) for v in ds]}}


def pcodec_day(day, work, workers=1, chunk_trades=262144, repeats=3):
    """Pcodec on the day's numeric columns, with the derived quote quantity left out when it is exact."""
    import numpy as np, zstandard
    from pcodec import ChunkConfig, DeltaSpec, standalone
    if workers not in (1, 8) or chunk_trades < 1 or not 1 <= repeats <= 9: raise ValueError("valid worker budget, positive chunks and repeats 1..9 required")
    z19, total, out = zstandard.ZstdCompressor(level=19), 0, []

    def best(a):
        sizes = []
        for spec in (None, DeltaSpec.try_consecutive(1), DeltaSpec.try_consecutive(2), DeltaSpec.try_lookback(), DeltaSpec.no_op()):
            cfg = ChunkConfig(compression_level=12) if spec is None else ChunkConfig(compression_level=12, delta_spec=spec)
            blob = standalone.simple_compress(a, cfg)
            if not np.array_equal(standalone.simple_decompress(blob), a): sys.exit("Pcodec: restore mismatch")
            sizes.append(len(blob))
        return min(sizes)

    for market in day["markets"]:
        from array import array
        numeric = [array('q') for _ in range(5)]; makers, bests = bytearray(), bytearray()
        digest = hashlib.sha256()
        with zipfile.ZipFile(fetch(market, work)) as z, z.open(z.infolist()[0]) as f:
            # Confirm the exact published CSV before parsing it.
            for part in iter(lambda: f.read(1 << 20), b''): digest.update(part)
        if digest.hexdigest() != market['csvSha256']: sys.exit('CSV SHA-256 does not match days.json')
        with zipfile.ZipFile(fetch(market, work)) as z, z.open(z.infolist()[0]) as f:
            for row in csv.reader(io.TextIOWrapper(f, newline='')):
                if len(row) != 7: sys.exit('unexpected trade field count')
                for v in row[1:4]:
                    if len(v.split('.')[1]) != 8: sys.exit('unexpected decimals')
                for a, v in zip(numeric, (row[0], row[1].replace('.', ''), row[2].replace('.', ''), row[3].replace('.', ''), row[4])): a.append(int(v))
                if row[5] not in ('True', 'False') or row[6] not in ('True', 'False'): sys.exit('unexpected flag')
                makers.append(row[5] == 'True'); bests.append(row[6] == 'True')
        ids, p, q, quote, t = (np.frombuffer(a, dtype=np.int64) for a in numeric)
        maker, bestm = np.frombuffer(makers, dtype=np.uint8), np.frombuffer(bests, dtype=np.uint8)
        n = len(ids)
        if n != market['messages']: sys.exit('trade count does not match days.json')
        product = np.empty(n, dtype=np.int64)
        for start in range(0, n, 100000): product[start:start+100000] = (p[start:start+100000].astype(object) * q[start:start+100000].astype(object)) // 10**8
        serial = pcodec_serial({'price': p, 'quantity': q, 'time': t, 'maker': maker}, repeats)
        size = dict(serial['columnBytes'])
        if not np.array_equal(product, quote): size["quoteQuantityDifference"] = best(quote - product)
        if not np.array_equal(ids, ids[0] + np.arange(n)): size["tradeId"] = best(ids)
        if not (bestm == bestm[0]).all(): size["bestMatchFlag"] = len(z19.compress(np.packbits(bestm, bitorder="little").tobytes()))
        parallel = None
        if workers > 1:
            parallel = pcodec_parallel({'price': p, 'quantity': q, 'time': t, 'maker': maker}, workers, chunk_trades, repeats)
            # The recorded nine files have these three fields fully derivable; reject
            # a different source rather than silently omit its information.
            if not np.array_equal(product, quote) or not np.array_equal(ids, ids[0] + np.arange(n)) or not (bestm == bestm[0]).all():
                sys.exit('chunked timing requires the recorded derivable-field conditions')
        out.append({"symbol": market["symbol"], "trades": n, "storedBytes": sum(size.values()), "columnBytes": size, "oneCore": serial, **({'parallel': parallel} if parallel else {})})
        if parallel:
            print(f"  Eight workers: {parallel['storedBytes']:,} bytes, write {parallel['codecOnly']['encodeSeconds']:.4f} s, restore {parallel['codecOnly']['decodeSeconds']:.4f} s, exact columns", flush=True)
        print(f"  One core: write {serial['codecOnly']['encodeSeconds']:.4f} s, restore {serial['codecOnly']['decodeSeconds']:.4f} s, exact columns", flush=True)
        total += sum(size.values())
        print(f"{market['symbol']}: {n:,} trades, Pcodec {sum(size.values()):,} bytes", flush=True)
    rec = RECORDED_TRADE_ARCHIVE[day["date"]]
    print(f"\n{day['date']}: Pcodec with the same derived-value step, your run {total / 1e6:.2f} MB (recorded {rec['pcodec'] / 1e6:.2f} MB)")
    for k in ("beast", "monster"):
        print(f"Leroue {k.capitalize():8} recorded {rec[k] / 1e6:.2f} MB   {100 * (1 - rec[k] / total):.1f}% smaller than your Pcodec run")
    return {"storedBytes": total, "markets": out, "recorded": rec,
            "method": "One core: whole-file columns. Eight workers: independent 262144-trade chunks unless overridden. Both use level 12 and best original/normalised representation and delta setting. Pcodec gets free derivable fields and container metadata. Timings exclude selection, I/O and process startup; chunk adapter includes dispatch and output copying.",
            **({'parallelStoredBytes': sum(r['parallel']['storedBytes'] for r in out)} if workers > 1 else {})}


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("day")
    ap.add_argument("--work", default="leroue-verify-work")
    ap.add_argument("--clickhouse", default=shutil.which("clickhouse"))
    ap.add_argument("--pcodec", action="store_true", help="run only the Pcodec comparison (needs pcodec, numpy, zstandard)")
    ap.add_argument("--pcodec-workers", type=int, choices=(1, 8), default=1, help="8: also time a chunked eight-process Pcodec adapter (Linux/macOS)")
    ap.add_argument("--chunk-trades", type=int, default=262144)
    ap.add_argument("--repeats", type=int, choices=range(1, 10), default=3)
    ap.add_argument("--skip", default="", help="comma list: zstd3, zstd19, gzip, parquet, clickhouse")
    a = ap.parse_args()
    kit = json.loads((HERE / "days.json").read_text())
    day = next((d for d in kit["days"] if d["date"] == a.day), None)
    if not day:
        sys.exit("day must be one of: " + ", ".join(d["date"] for d in kit["days"]))
    skip = set(filter(None, a.skip.split(",")))
    if a.pcodec:
        work = Path(a.work) / a.day
        work.mkdir(parents=True, exist_ok=True)
        name = Path(f"leroue-verify-pcodec-{a.day}.json")
        name.write_text(json.dumps({"kit": kit["kit"], "day": a.day, "createdUtc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "machine": {"os": platform.platform(), "cpu": next((line.split(":", 1)[1].strip() for line in open("/proc/cpuinfo") if line.startswith("model name")), platform.processor()) if os.path.exists("/proc/cpuinfo") else platform.processor(), "python": platform.python_version(), "pcodec": __import__("importlib.metadata", fromlist=["version"]).version("pcodec"), "numpy": __import__("numpy").__version__, "zstandard": __import__("zstandard").__version__}, "pcodec": pcodec_day(day, work, a.pcodec_workers, a.chunk_trades, a.repeats)}, indent=1) + "\n")
        print(f"Saved {name}.")
        return
    import zstandard
    z3, z19, zd = zstandard.ZstdCompressor(level=3), zstandard.ZstdCompressor(level=19), zstandard.ZstdDecompressor()
    pa = None
    if "parquet" not in skip:
        try:
            import pyarrow as pa, pyarrow.compute as pc, pyarrow.json as pj, pyarrow.parquet as pq
        except ImportError:
            print("pyarrow not installed: skipping Parquet (pip install pyarrow)")
    work = Path(a.work) / a.day
    work.mkdir(parents=True, exist_ok=True)
    rows = {}

    def add(config, stored, seconds, files=1):
        r = rows.setdefault(config, {"config": config, "label": LABEL[config], "storedBytes": 0, "files": 0, "writeSeconds": 0.0, "exact": True})
        r["storedBytes"] += stored; r["files"] += files; r["writeSeconds"] += seconds

    def timed(fn, *args):
        t = time.perf_counter(); out = fn(*args)
        return out, time.perf_counter() - t

    sources = []
    for market in day["markets"]:
        s = market["symbol"]
        zip_path = fetch(market, work)
        digest, n, size = hashlib.sha256(), 0, 0
        jsonl = work / (s + ".jsonl")
        pq_dir = work / (s + "-parquet")
        shutil.rmtree(pq_dir, ignore_errors=True); pq_dir.mkdir()
        keep = a.clickhouse and "clickhouse" not in skip
        out = open(jsonl, "wb") if keep else None
        for i, lines in enumerate(blocks(zip_path)):
            block = b"".join(lines)
            digest.update(block); n += len(lines); size += len(block)
            if out: out.write(block)
            for name, flag, enc, dec in (("json-zstd-3", "zstd3", z3.compress, zd.decompress), ("json-zstd-19", "zstd19", z19.compress, zd.decompress),
                                         ("json-gzip-9", "gzip", lambda b: gzip.compress(b, 9, mtime=0), gzip.decompress)):
                if flag in skip: continue
                packed, sec = timed(enc, block)
                if dec(packed) != block: sys.exit(name + ": restore mismatch")
                add(name, len(packed), sec)
            if pa:
                schema = pa.schema([("t", pa.int64()), ("p", pa.string()), ("q", pa.string()), ("quoteQty", pa.string()), ("T", pa.int64()), ("m", pa.bool_()), ("M", pa.bool_())])
                target = pq_dir / f"{i:05d}.parquet"
                def write():
                    t = pj.read_json(io.BytesIO(block), parse_options=pj.ParseOptions(explicit_schema=schema), read_options=pj.ReadOptions(use_threads=False, block_size=1 << 24))
                    for k in ("p", "q", "quoteQty"):  # exact decimals as scaled integers (scale 8)
                        t = t.set_column(t.schema.get_field_index(k), k, pc.cast(pc.replace_substring(t[k], ".", ""), pa.int64()))
                    pq.write_table(t, target, compression="zstd", compression_level=19, use_dictionary=False, row_group_size=BLOCK, write_statistics=True,
                                   column_encoding={k: "DELTA_BINARY_PACKED" for k in ("t", "p", "q", "quoteQty", "T")})
                _, sec = timed(write)
                c = [pq.read_table(target, use_threads=False)[k].to_pylist() for k in ("t", "p", "q", "quoteQty", "T", "m", "M")]
                dec8 = lambda v: f"{v // 100000000}.{v % 100000000:08d}"
                back = "".join('{"t":%d,"p":"%s","q":"%s","quoteQty":"%s","T":%d,"m":%s,"M":%s}\n' % (t_, dec8(p_), dec8(q_), dec8(u_), T_, "true" if m_ else "false", "true" if M_ else "false")
                               for t_, p_, q_, u_, T_, m_, M_ in zip(*c)).encode()
                if back != block: sys.exit("Parquet: restore mismatch")
                add("parquet-19", target.stat().st_size, sec)
            if i % 20 == 0: print(f"{s}: {n:,} trades", flush=True)
        if out: out.close()
        if digest.hexdigest() != market["jsonSha256"] or n != market["messages"]:
            sys.exit(f"{s}: converted JSON does not match days.json")
        sources.append({"symbol": s, "messages": n, "jsonBytes": size, "jsonSha256": digest.hexdigest()})
        if keep:
            store = work / (s + "-clickhouse")
            shutil.rmtree(store, ignore_errors=True); store.mkdir()
            common = [a.clickhouse, "local", "--path", str(store), "--max_threads", "1", "--max_insert_threads", "1", "--multiquery"]
            query = (f"DROP TABLE IF EXISTS trades; CREATE TABLE trades ({CH_COLS}) ENGINE=MergeTree ORDER BY t SETTINGS index_granularity=8192; "
                     f"INSERT INTO trades SELECT * FROM file('{jsonl.resolve()}', 'JSONEachRow', 't UInt64,p Decimal64(8),q Decimal64(8),quoteQty Decimal64(8),T UInt64,m Bool,M Bool'); "
                     "OPTIMIZE TABLE trades FINAL; SELECT sum(bytes_on_disk) AS b, sum(rows) AS n FROM system.parts WHERE table='trades' AND active FORMAT JSONEachRow;")
            res, sec = timed(subprocess.check_output, common + ["--query", query])
            st = json.loads(res.decode().strip().splitlines()[-1])
            replay = hashlib.sha256()
            p = subprocess.Popen(common + ["--query", CH_REPLAY], stdout=subprocess.PIPE)
            for line in p.stdout:  # ClickHouse prints decimals without trailing zeros: pad back to scale 8 before hashing
                o = json.loads(line)
                for k in ("p", "q", "quoteQty"):
                    whole, _, frac = o[k].partition(".")
                    o[k] = whole + "." + frac.ljust(8, "0")
                replay.update((json.dumps(o, separators=(",", ":")) + "\n").encode())
            if p.wait() or replay.hexdigest() != market["jsonSha256"] or int(st["n"]) != n: sys.exit("ClickHouse: restore mismatch")
            add("clickhouse-19", int(st["b"]), sec)
            jsonl.unlink()

    def version(cmd):
        try: return subprocess.check_output(cmd, text=True, stderr=subprocess.STDOUT).strip().splitlines()[0]
        except Exception: return None
    cpu = next((l.split(":", 1)[1].strip() for l in open("/proc/cpuinfo") if l.startswith("model name")), None) if os.path.exists("/proc/cpuinfo") else platform.processor()
    result = {"kit": kit["kit"], "day": a.day, "createdUtc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
              "machine": {"cpu": cpu, "os": platform.platform(), "python": platform.python_version(), "zstd": ".".join(map(str, zstandard.ZSTD_VERSION)),
                          "pyarrow": pa.__version__ if pa else None, "clickhouse": version([a.clickhouse, "local", "--version"]) if a.clickhouse and "clickhouse" not in skip else None},
              "sources": sources, "rows": [dict(r, writeSeconds=round(r["writeSeconds"], 2)) for r in rows.values()]}
    name = Path(f"leroue-verify-{a.day}.json")
    name.write_text(json.dumps(result, indent=1) + "\n")
    rec = {r["config"]: r["storedBytes"] for r in day["recorded"]["rows"]}
    print(f"\n{a.day}: {sum(s['messages'] for s in sources):,} trades, {sum(s['jsonBytes'] for s in sources) / 1e6:.2f} MB of JSON, every format restored exactly\n")
    print(f"{'Stored as':28}{'Your run':>12}{'Recorded':>12}   Leroue Dense (recorded {rec['leroue-19'] / 1e6:.2f} MB)")
    for r in result["rows"]:
        print(f"{r['label']:28}{r['storedBytes'] / 1e6:>9.2f} MB{rec.get(r['config'], 0) / 1e6:>9.2f} MB   {100 * (1 - rec['leroue-19'] / r['storedBytes']):.1f}% smaller")
    print(f"\nSaved {name}. Load it at https://leroue.com/verify to compare and share your results.")


if __name__ == "__main__":
    main()
