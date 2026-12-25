"""Public CoW order book API and Ethereum RPC, throttled, retried and cached on disk.

Responses are cached as gzipped JSON under SOLVER_LEDGER_CACHE. Two are trimmed first: a competition response is about
800 KB, almost all of it the list of open orders, and a block is mostly calldata unrelated to CoW. With
SOLVER_LEDGER_OFFLINE=1 a cache miss is an error, so the recorded fixture is simply a small cache directory.
"""

import functools
import gzip
import json
import os
import random
import time
from pathlib import Path

import requests

SETTLEMENT = "0x9008d19f58aabd9ed0d60971565aa8510560ab41"
TRADE_TOPIC = "0xa07a543ab8a018198e99ca0184c93fe9050a79400a0a723441f84de1d972cc17"
SETTLEMENT_TOPIC = "0x40338ce1a7c49204f0099533b1e9a7ee0a3d261f84974ab7af36105b8c4e9db4"
SETTLE_SELECTOR = "13d79a0b"

API = "https://api.cow.fi/mainnet"
RPCS = ["https://ethereum-rpc.publicnode.com", "https://eth.drpc.org"]
MIN_INTERVAL_S = {API: 0.6, **dict.fromkeys(RPCS, 0.25)}
MAX_ATTEMPTS = 6

_session = requests.Session()
_session.headers["User-Agent"] = "solver-ledger/0.1"
_last_call: dict[str, float] = {}


class OfflineMiss(RuntimeError):
    pass


def _cached(kind: str, key: str, fetch):
    path = Path(os.environ.get("SOLVER_LEDGER_CACHE", ".cache")) / kind / f"{key}.json.gz"
    if path.exists():
        return json.loads(gzip.decompress(path.read_bytes()))
    if os.environ.get("SOLVER_LEDGER_OFFLINE") == "1":
        raise OfflineMiss(f"{path} is not recorded and SOLVER_LEDGER_OFFLINE=1")
    data = fetch()
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_bytes(gzip.compress(json.dumps(data, separators=(",", ":")).encode(), mtime=0))
    tmp.replace(path)  # a killed run never leaves half a file behind
    return data


def _throttle(host: str) -> None:
    # ponytail: per-process throttle, so run one ingesting process at a time (the Dagster job is in-process)
    wait = _last_call.get(host, 0) + MIN_INTERVAL_S[host] - time.monotonic()
    if wait > 0:
        time.sleep(wait)
    _last_call[host] = time.monotonic()


def _backoff(attempt: int, retry_after: str | None = None) -> None:
    floor = float(retry_after) if retry_after and retry_after.isdigit() else 0
    time.sleep(min(60, max(floor, 2**attempt * random.uniform(0.5, 1))))


def _get(path: str):
    """GET from the API. 404 returns None (the auction id does not exist); 429, 5xx and network errors are retried."""
    for attempt in range(MAX_ATTEMPTS):
        _throttle(API)
        try:
            r = _session.get(API + path, timeout=30)
        except (requests.ConnectionError, requests.Timeout):
            _backoff(attempt)
            continue
        if r.status_code == 404:
            return None
        if r.status_code == 429 or r.status_code >= 500:
            _backoff(attempt, r.headers.get("Retry-After"))
            continue
        r.raise_for_status()
        return r.json()
    raise RuntimeError(f"gave up on {path} after {MAX_ATTEMPTS} attempts")


def _rpc(method: str, params: list):
    """Alternates between the public nodes on failure. A null result is a failure: every block asked for exists."""
    error = None
    for attempt in range(MAX_ATTEMPTS):
        url = RPCS[attempt % len(RPCS)]
        _throttle(url)
        try:
            r = _session.post(url, json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params}, timeout=30)
            body = r.json()
        except (requests.RequestException, ValueError) as e:
            error = type(e).__name__
        else:
            if body.get("result") is not None:
                return body["result"]
            error = body.get("error")
        _backoff(attempt)
    raise RuntimeError(f"{method} {params} failed on every public node: {error}")


@functools.cache
def _finalized() -> int:
    return int(_rpc("eth_getBlockByNumber", ["finalized", False])["number"], 16)


def _require_final(number: int) -> None:
    """Refuse to record anything newer than the finalized block.

    A node answers eth_getLogs for a range that runs past its head with the logs it has and no error, so a partition
    fetched too early would be cached short for good. This happened once here: see "What went wrong" in the README.
    """
    if number > _finalized():
        raise RuntimeError(f"block {number} is not final yet (finalized: {_finalized()}); try again later")


def settlement_logs(first: int, last: int) -> list[dict]:
    """Trade and Settlement events of the settlement contract, as returned by eth_getLogs."""
    query = {
        "address": SETTLEMENT,
        "topics": [[TRADE_TOPIC, SETTLEMENT_TOPIC]],
        "fromBlock": hex(first),
        "toBlock": hex(last),
    }

    def fetch():
        _require_final(last)
        return _rpc("eth_getLogs", [query])

    return _cached("logs", f"{first}-{last}", fetch)


def block(number: int) -> dict:
    """Header plus every transaction with its receipt status. Failed transactions emit no logs, so only this finds them.

    Full calldata is kept only for transactions that call or embed the settlement contract.
    """

    def fetch():
        _require_final(number)
        b = _rpc("eth_getBlockByNumber", [hex(number), True])
        receipts = {r["transactionHash"]: r for r in _rpc("eth_getBlockReceipts", [hex(number)])}
        txs = []
        for t in b["transactions"]:
            r = receipts[t["hash"]]  # KeyError if the two calls saw different blocks: fail, don't store a mix
            topics = [x["topics"][0] for x in r["logs"] if x["address"].lower() == SETTLEMENT and x["topics"]]
            data = t["input"]
            keep = topics or t["to"] == SETTLEMENT or SETTLEMENT[2:] in data or SETTLE_SELECTOR in data
            txs.append(
                {
                    "hash": t["hash"],
                    "from": t["from"],
                    "to": t["to"],
                    "nonce": int(t["nonce"], 16),
                    "status": int(r["status"], 16),
                    "gasUsed": int(r["gasUsed"], 16),
                    "gasPrice": int(r["effectiveGasPrice"], 16),
                    "input": data if keep else data[:10],
                    "tradeLogs": topics.count(TRADE_TOPIC),
                    "settlementLogs": topics.count(SETTLEMENT_TOPIC),
                }
            )
        header = {k: b[k] for k in ("number", "hash", "parentHash", "timestamp", "miner", "extraData")}
        return {**header, "transactions": txs}

    return _cached("blocks", str(number), fetch)


def competition(auction_id: int) -> dict | None:
    """Solver competition without the open-order list; prices only for tokens in winning solutions."""

    def fetch():
        c = _get(f"/api/v2/solver_competition/{auction_id}")
        if c is None:
            return None
        _require_final(c["auctionDeadlineBlock"])  # transaction hashes are filled in after settlement
        auction = c.pop("auction")
        c["orderCount"] = len(auction["orders"])
        winners = [s for s in c["solutions"] if s["isWinner"]]
        tokens = {o[k] for s in winners for o in s["orders"] for k in ("sellToken", "buyToken")}
        c["prices"] = {t: p for t, p in auction["prices"].items() if t in tokens}
        for s in c["solutions"]:
            s["orderCount"] = len(s["orders"])
            if not s["isWinner"]:
                del s["orders"]
        return c

    return _cached("competitions", str(auction_id), fetch)


def order_trades(order_uid: str) -> list[dict]:
    """Every trade of one order, as the API indexed it. The endpoint has no block or transaction filter."""

    def fetch():
        trades = _get(f"/api/v2/trades?orderUid={order_uid}&limit=1000")
        if trades is None or len(trades) == 1000:
            raise RuntimeError(f"unexpected trade page for {order_uid}")
        return trades

    return _cached("trades", order_uid, fetch)
