"""Copy the cache files that ingesting a block range reads into fixtures/. Usage: record_fixture.py 26705550-26705649"""

import os
import shutil
import sys
from pathlib import Path

from solver_ledger import ingest, sources

os.environ["SOLVER_LEDGER_BLOCKS"] = sys.argv[1]
target = Path("fixtures")
shutil.rmtree(target, ignore_errors=True)
read_cache = sources._cached


def recording(kind, key, fetch):
    data = read_cache(kind, key, fetch)
    (target / kind).mkdir(parents=True, exist_ok=True)
    shutil.copy(Path(os.environ.get("SOLVER_LEDGER_CACHE", ".cache")) / kind / f"{key}.json.gz", target / kind)
    return data


sources._cached = recording
for part in ingest.parts():
    ingest.chain_rows(part), ingest.auction_rows(part), ingest.api_trade_rows(part)
(target / "range.txt").write_text(sys.argv[1] + "\n")
