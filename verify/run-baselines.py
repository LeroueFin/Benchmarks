#!/usr/bin/env python3
"""Leroue verification kit: the open storage baselines on a complete real trading day.

  pip install zstandard pyarrow
  python3 run-baselines.py 2024-01-01            # or 2024-03-05, 2024-08-05
  python3 run-baselines.py 2024-01-01 --clickhouse /path/to/clickhouse   # adds the ClickHouse row

Downloads the day's official Binance spot trades (BTCUSDT, LTCUSDT, LINKUSDT), checks every file against the
SHA-256 values in days.json, then stores the day as JSON + zstd, JSON + gzip, tuned Parquet and (optionally)
tuned ClickHouse, restoring each one and comparing it with the source. Writes leroue-verify-<day>.json, which
you can load at https://leroue.com/verify to see your numbers beside the recorded Leroue archive sizes.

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


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("day")
    ap.add_argument("--work", default="leroue-verify-work")
    ap.add_argument("--clickhouse", default=shutil.which("clickhouse"))
    ap.add_argument("--skip", default="", help="comma list: zstd3, zstd19, gzip, parquet, clickhouse")
    a = ap.parse_args()
    kit = json.loads((HERE / "days.json").read_text())
    day = next((d for d in kit["days"] if d["date"] == a.day), None)
    if not day:
        sys.exit("day must be one of: " + ", ".join(d["date"] for d in kit["days"]))
    skip = set(filter(None, a.skip.split(",")))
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
