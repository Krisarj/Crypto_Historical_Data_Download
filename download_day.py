"""Download one full day of CryptoHFTData and store it losslessly as Vortex files.

For every exchange, dataset and symbol, the 24 hourly Parquet files are downloaded,
merged into one daily file, and written with Vortex "compact" compression:

    <output>/<Exchange>/<Spot|Futures>/<Dataset>/<YYYY-MM-DD>/<SYMBOL>.vortex

The default output is the external drive: /Volumes/krisarj/cripto_data

Nothing is dropped: every row and column is kept. Price/quantity-like columns that the
source stores as decimal text (e.g. "93123.40") are stored as exact decimals
(decimal128) instead, which keeps the exact value and is much smaller.

Run (from the repo root, with the project virtualenv):
    .venv/bin/python download_day.py --date 2026-12-05
    .venv/bin/python download_day.py --date 2026-12-05 --exchanges binance_futures --datasets trades --limit-symbols 5

Re-running resumes: symbols that already have an output file are skipped.
The run stops by itself if free disk space falls below --min-free-gb.
"""
import argparse
import json
import os
import re
import shutil
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor, as_completed
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import vortex as vx

API = "https://api.cryptohftdata.com/v1"
ROOT = Path(__file__).resolve().parent
DEFAULT_OUTPUT = Path("/Volumes/krisarj/cripto_data")

# API exchange id -> (folder, market). Lighter uses one id for both markets (split by symbol).
EXCHANGES = {
    "binance_spot": ("Binance", "Spot"),
    "binance_futures": ("Binance", "Futures"),
    "bybit_spot": ("Bybit", "Spot"),
    "bybit": ("Bybit", "Futures"),
    "okx_spot": ("OKX", "Spot"),
    "okx_futures": ("OKX", "Futures"),
    "kraken_spot": ("Kraken", "Spot"),
    "kraken_derivatives": ("Kraken", "Futures"),
    "bitget_spot": ("Bitget", "Spot"),
    "bitget_futures": ("Bitget", "Futures"),
    "hyperliquid_spot": ("Hyperliquid", "Spot"),
    "hyperliquid_futures": ("Hyperliquid", "Futures"),
    "aster_futures": ("Aster", "Futures"),
    "bitmex": ("BitMEX", "Futures"),
    "lighter": ("Lighter", None),
}
DATASETS = {
    "trades": "Trade",
    "orderbook": "Order_Book",
    "ticker": "Ticker",
    "mark_price": "Mark_Price",
    "open_interest": "Open_Interest",
    "liquidations": "Liquidation",
}
TEXT_COLUMNS = {"symbol", "event_type", "side", "order_type"}  # never converted to decimals
DECIMAL_RE = r"^-?\d+(\.\d+)?$"
HOURS = [f"{h:02d}" for h in range(24)]


# ---------------------------------------------------------------- API access
def load_api_key():
    for line in (ROOT / ".env").read_text().splitlines():
        if line.startswith("CRYPTOHFTDATA_API_KEY="):
            return line.split("=", 1)[1].strip()
    sys.exit("CRYPTOHFTDATA_API_KEY not found in .env")


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


_opener = urllib.request.build_opener(_NoRedirect)
_token = {"value": None, "at": 0.0}
_token_lock = threading.Lock()


def jwt_token():
    """Short-lived bearer token, refreshed every 3 hours (it lasts 4)."""
    with _token_lock:
        if time.time() - _token["at"] > 3 * 3600:
            req = urllib.request.Request(f"{API}/jwt-token", method="POST", headers={"X-API-Key": load_api_key()})
            _token["value"] = json.load(urllib.request.urlopen(req, timeout=30))["jwt_token"]
            _token["at"] = time.time()
        return _token["value"]


def available_datasets(exchanges, datasets):
    """{exchange: [datasets that exist]}. Asking /symbols for a combination that doesn't exist
    (e.g. lighter + liquidations) hangs, so check the fast registry counts first."""
    q = urllib.parse.urlencode([("exchange", e) for e in exchanges] + [("data_type", d) for d in datasets])
    counts = json.load(urllib.request.urlopen(f"{API}/symbol-counts?{q}", timeout=120))["counts"]
    return {e: [d for d in datasets if (counts.get(e) or {}).get(d)] for e in exchanges}


def list_symbols(exchange, dataset):
    q = urllib.parse.urlencode({"exchange": exchange, "data_type": dataset})
    for attempt in range(6):
        try:
            return json.load(urllib.request.urlopen(f"{API}/symbols?{q}", timeout=120))["symbols"]
        except (urllib.error.URLError, TimeoutError, ConnectionError, OSError):
            if attempt == 5:
                raise
            time.sleep(2 ** attempt)


def download(remote_path, dest):
    """Download one hourly file to dest. Returns size in bytes, or 0 if the hour doesn't exist."""
    url = f"{API}/download?file={urllib.parse.quote(remote_path)}"
    for attempt in range(8):
        try:
            try:
                resp = _opener.open(urllib.request.Request(url, headers={"Authorization": f"Bearer {jwt_token()}"}), timeout=60)
            except urllib.error.HTTPError as e:
                if e.code != 302:
                    raise
                # signed storage URL: must be fetched WITHOUT the Authorization header
                resp = urllib.request.urlopen(e.headers["Location"], timeout=900)
            with open(dest, "wb") as f:
                shutil.copyfileobj(resp, f, 1 << 20)
            return dest.stat().st_size
        except urllib.error.HTTPError as e:
            if e.code == 404:
                return 0
            if e.code == 401:
                _token["at"] = 0  # force token refresh
            if e.code not in (401, 429, 500, 502, 503, 504):
                raise
        except (urllib.error.URLError, TimeoutError, ConnectionError, OSError):
            pass
        time.sleep(min(60, 2 ** attempt))
    raise RuntimeError(f"giving up on {remote_path}")


# ---------------------------------------------------------------- conversion
def day_schema(files):
    """Look at every hourly file and decide the daily output schema.

    String columns whose every value is a plain decimal number become decimal128 with
    the largest scale seen that day (exact). Everything else keeps its type.
    """
    types, decimal_ok, scale, int_digits = {}, {}, {}, {}
    order = []
    for f in files:
        pf = pq.ParquetFile(f)
        for field in pf.schema_arrow:
            if field.name not in types:
                order.append(field.name)
                types[field.name] = field.type
            elif pa.types.is_null(types[field.name]) and not pa.types.is_null(field.type):
                types[field.name] = field.type
        str_cols = [fl.name for fl in pf.schema_arrow
                    if fl.name not in TEXT_COLUMNS and (pa.types.is_string(fl.type) or pa.types.is_large_string(fl.type))]
        for batch in pf.iter_batches(batch_size=2_000_000, columns=str_cols):
            for name in str_cols:
                col = batch.column(name)
                if not decimal_ok.get(name, True):
                    continue
                valid = col.drop_null()
                if len(valid) == 0:
                    decimal_ok.setdefault(name, True)
                    continue
                if not pc.all(pc.match_substring_regex(valid, DECIMAL_RE)).as_py():
                    decimal_ok[name] = False
                    continue
                decimal_ok[name] = True
                dot = pc.find_substring(valid, ".")
                length = pc.utf8_length(valid)
                neg = pc.cast(pc.starts_with(valid, "-"), pa.int32())
                frac = pc.if_else(pc.equal(dot, -1), 0, pc.subtract(pc.subtract(length, dot), 1))
                whole = pc.subtract(pc.if_else(pc.equal(dot, -1), length, dot), neg)
                scale[name] = max(scale.get(name, 0), pc.max(frac).as_py() or 0)
                int_digits[name] = max(int_digits.get(name, 1), pc.max(whole).as_py() or 1)
    fields = []
    for name in order:
        t = types[name]
        if decimal_ok.get(name) and name in scale and int_digits[name] + scale[name] <= 38:
            t = pa.decimal128(38, scale[name])
        elif pa.types.is_large_string(t):
            t = pa.string()
        fields.append(pa.field(name, t))
    return pa.schema(fields)


def convert_batches(files, schema):
    """Yield record batches of all hours, converted to the daily schema."""
    for f in files:
        pf = pq.ParquetFile(f)
        for batch in pf.iter_batches(batch_size=1_000_000):
            cols = []
            for field in schema:
                if field.name in batch.schema.names:
                    col = batch.column(field.name)
                    if col.type != field.type:
                        col = pc.cast(col, field.type)
                else:
                    col = pa.nulls(batch.num_rows, field.type)
                cols.append(col)
            yield pa.RecordBatch.from_arrays(cols, schema=schema)


# ---------------------------------------------------------------- one job = one symbol/dataset/day
def output_path(data, exchange, dataset, symbol, date):
    folder, market = EXCHANGES[exchange]
    if market is None:  # Lighter: spot pairs look like ETH_USDC or ETH/USDC
        market = "Spot" if ("/" in symbol or symbol.endswith("_USDC")) else "Futures"
    safe = re.sub(r"[/:\\]", "-", symbol)
    return data / folder / market / DATASETS[dataset] / date / f"{safe}.vortex"


def run_job(exchange, dataset, symbol, date, data):
    data = Path(data)
    out = output_path(data, exchange, dataset, symbol, date)
    if out.exists():
        return {"status": "skipped", "in": 0, "out": out.stat().st_size, "rows": 0}
    work = data / "_tmp" / f"{exchange}__{dataset}__{re.sub(r'[^A-Za-z0-9_.-]', '-', symbol)}"
    work.mkdir(parents=True, exist_ok=True)
    try:
        def fetch(hour):
            dest = work / f"{hour}.parquet"
            size = download(f"{exchange}/{date}/{hour}/{symbol}_{dataset}.parquet", dest)
            return dest if size else None

        with ThreadPoolExecutor(24) as pool:  # all 24 hours at once: storage latency, not bandwidth, is the limit
            files = [f for f in pool.map(fetch, HOURS) if f is not None]
        if not files:
            return {"status": "no_data", "in": 0, "out": 0, "rows": 0}
        bytes_in = sum(f.stat().st_size for f in files)
        schema = day_schema(files)
        rows = sum(pq.ParquetFile(f).metadata.num_rows for f in files)
        out.parent.mkdir(parents=True, exist_ok=True)
        tmp_out = out.with_suffix(".vortex.part")
        reader = pa.RecordBatchReader.from_batches(schema, convert_batches(files, schema))
        vx.io.VortexWriteOptions.compact().write(reader, str(tmp_out))
        written = vx.open(str(tmp_out)).to_arrow().read_all().num_rows
        if written != rows:
            tmp_out.unlink()
            raise RuntimeError(f"row count mismatch: source {rows}, vortex {written}")
        tmp_out.rename(out)
        return {"status": "ok", "in": bytes_in, "out": out.stat().st_size, "rows": rows, "hours": len(files)}
    finally:
        shutil.rmtree(work, ignore_errors=True)


def _worker(args):
    try:
        return args, run_job(*args)
    except Exception as e:  # report and keep going
        return args, {"status": "error", "error": f"{type(e).__name__}: {e}", "in": 0, "out": 0, "rows": 0}


# ---------------------------------------------------------------- main
def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--date", required=True, help="UTC day, YYYY-MM-DD")
    ap.add_argument("--exchanges", nargs="*", default=list(EXCHANGES), choices=list(EXCHANGES))
    ap.add_argument("--datasets", nargs="*", default=list(DATASETS), choices=list(DATASETS))
    ap.add_argument("--symbols", nargs="*", help="only these symbols")
    ap.add_argument("--limit-symbols", type=int, help="only the first N symbols per exchange/dataset (for tests)")
    ap.add_argument("--workers", type=int, default=6, help="symbols processed in parallel")
    ap.add_argument("--output", default=str(DEFAULT_OUTPUT), help="where to save the data (default: external drive)")
    ap.add_argument("--min-free-gb", type=float, default=20, help="stop when free disk space drops below this")
    args = ap.parse_args()

    data = Path(args.output)
    if not data.parent.exists():
        sys.exit(f"{data.parent} not found - is the external drive connected?")
    logs = data / "_logs"
    logs.mkdir(parents=True, exist_ok=True)
    log_path = logs / f"{args.date}.jsonl"

    jobs = []
    available = available_datasets(args.exchanges, args.datasets)
    for ex in args.exchanges:
        for ds in available[ex]:
            syms = list_symbols(ex, ds)
            if args.symbols:
                syms = [s for s in syms if s in args.symbols]
            if args.limit_symbols:
                syms = syms[: args.limit_symbols]
            jobs += [(ex, ds, s, args.date, str(data)) for s in syms]
    # symbols that an earlier run found to have no data that day: don't re-ask 24 hours each
    if log_path.exists():
        no_data = set()
        for line in log_path.read_text().splitlines():
            r = json.loads(line)
            key = (r["exchange"], r["dataset"], r["symbol"])
            if r["status"] == "no_data":
                no_data.add(key)
            else:
                no_data.discard(key)
        before = len(jobs)
        jobs = [j for j in jobs if (j[0], j[1], j[2]) not in no_data]
        if before != len(jobs):
            print(f"skipping {before - len(jobs)} symbols already known to have no data", flush=True)
    print(f"{len(jobs)} symbol/dataset jobs for {args.date}", flush=True)

    totals = {"ok": 0, "skipped": 0, "no_data": 0, "error": 0, "in": 0, "out": 0}
    start = time.time()
    stopped = False
    with ProcessPoolExecutor(args.workers) as pool, open(log_path, "a") as log:
        pending = iter(jobs)
        running = {}

        def submit_next():
            nonlocal stopped
            if stopped:
                return
            free_gb = shutil.disk_usage(data).free / 1024**3
            if free_gb < args.min_free_gb:
                print(f"STOPPING: only {free_gb:.1f} GB free (limit {args.min_free_gb} GB)", flush=True)
                stopped = True
                return
            job = next(pending, None)
            if job:
                running[pool.submit(_worker, job)] = job

        for _ in range(args.workers * 2):
            submit_next()
        done_count = 0
        while running:
            for fut in as_completed(list(running)):
                running.pop(fut)
                job, res = fut.result()
                done_count += 1
                totals[res["status"]] += 1
                totals["in"] += res["in"]
                totals["out"] += res["out"]
                log.write(json.dumps({"exchange": job[0], "dataset": job[1], "symbol": job[2], **res}) + "\n")
                log.flush()
                if res["status"] == "error":
                    print(f"  ERROR {job[0]} {job[1]} {job[2]}: {res['error']}", flush=True)
                if done_count % 50 == 0 or done_count == len(jobs):
                    el = time.time() - start
                    print(f"[{done_count}/{len(jobs)}] {el/60:.1f} min | downloaded {totals['in']/1e9:.2f} GB -> "
                          f"saved {totals['out']/1e9:.2f} GB | ok {totals['ok']} skipped {totals['skipped']} "
                          f"no-data {totals['no_data']} errors {totals['error']}", flush=True)
                submit_next()
                break
    shutil.rmtree(data / "_tmp", ignore_errors=True)
    el = time.time() - start
    ratio = f"{totals['out']/totals['in']*100:.0f}%" if totals["in"] else "n/a"
    print(f"\nDONE in {el/60:.1f} min: downloaded {totals['in']/1e9:.2f} GB, saved {totals['out']/1e9:.2f} GB ({ratio}). "
          f"ok {totals['ok']}, skipped {totals['skipped']}, no data {totals['no_data']}, errors {totals['error']}. "
          f"Log: {log_path}", flush=True)


if __name__ == "__main__":
    main()
