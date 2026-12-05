"""Download every symbol listed for Hyperliquid on CryptoHFTData (all data types).

Saves one Parquet file per exchange ID to the shared Data/Exchange_Wise_Instruments_List/ folder
at the top of the repo, e.g. <exchange>_symbols.parquet.
Run: python3 get_symbols.py
"""
import json
import urllib.request
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

API_URL = "https://api.cryptohftdata.com/v1/symbols"
EXCHANGES = ["hyperliquid_spot", "hyperliquid_futures"]
DATA_DIR = Path(__file__).resolve().parent.parent / "Data" / "Exchange_Wise_Instruments_List"


def get_symbols(exchange):
    with urllib.request.urlopen(f"{API_URL}?exchange={exchange}", timeout=30) as resp:
        return json.load(resp)["symbols"]


def main():
    DATA_DIR.mkdir(exist_ok=True)
    for exchange in EXCHANGES:
        symbols = get_symbols(exchange)
        out_file = DATA_DIR / f"{exchange}_symbols.parquet"
        pq.write_table(pa.table({"symbol": symbols}), out_file)
        print(f"{exchange}: {len(symbols)} symbols -> {out_file}")


if __name__ == "__main__":
    main()
