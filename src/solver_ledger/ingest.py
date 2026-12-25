"""Turn source responses into raw rows for one partition of PART_SIZE blocks."""

import os

from . import decode, sources
from .sources import SETTLEMENT_TOPIC, TRADE_TOPIC

PART_SIZE = 50
SAMPLE_EVERY = 3  # auctions whose id is divisible by this are fetched
# Auction ids advance about once per block, so the start block predicts the id. Drift in the sampled range was one block
# in three hours; ID_SLACK covers it, and the real start block decides which partition an auction belongs to.
ID_OFFSET = 12_167_506
ID_SLACK = 3


def block_range() -> tuple[int, int]:
    first, last = map(int, os.environ.get("SOLVER_LEDGER_BLOCKS", "26705400-26706299").split("-"))
    if first % PART_SIZE or (last + 1) % PART_SIZE or last < first:
        raise ValueError(f"SOLVER_LEDGER_BLOCKS must cover whole partitions of {PART_SIZE} blocks")
    return first, last


def parts() -> list[int]:
    first, last = block_range()
    return list(range(first, last + 1, PART_SIZE))


def printable(hex_data: str) -> str:
    """Printable ASCII of a block's extra data. Builders and clients write free text there; nothing verifies it."""
    return "".join(chr(c) if 32 <= c < 127 else " " for c in bytes.fromhex(hex_data[2:])).strip()


def chain_rows(part: int) -> dict[str, list[dict]]:
    out = {"blocks": [], "txs": [], "trade_logs": [], "settlement_logs": []}
    for number in range(part, part + PART_SIZE):
        b = sources.block(number)
        n = int(b["number"], 16)
        out["blocks"].append(
            {
                "number": n,
                "hash": b["hash"],
                "parent_hash": b["parentHash"],
                "timestamp": int(b["timestamp"], 16),
                "fee_recipient": b["miner"],
                "builder_tag": printable(b["extraData"]),
            }
        )
        for i, t in enumerate(b["transactions"]):
            out["txs"].append(
                {
                    "block_number": n,
                    "tx_index": i,
                    "hash": t["hash"],
                    "from_address": t["from"],
                    "to_address": t["to"] or "",
                    "nonce": t["nonce"],
                    "status": t["status"],
                    "gas_used": t["gasUsed"],
                    "gas_price": t["gasPrice"],
                    "is_empty_self_transfer": t["from"] == t["to"] and t["input"] == "0x",
                    "auction_id": decode.auction_id(t["input"]),
                    "trade_logs": t["tradeLogs"],
                    "settlement_logs": t["settlementLogs"],
                }
            )
    for log in sources.settlement_logs(part, part + PART_SIZE - 1):
        common = {
            "block_number": int(log["blockNumber"], 16),
            "block_hash": log["blockHash"],
            "tx_hash": log["transactionHash"],
            "log_index": int(log["logIndex"], 16),
            "contract": log["address"].lower(),
        }
        if log["topics"][0] == TRADE_TOPIC:
            out["trade_logs"].append(common | decode.trade_log(log))
        elif log["topics"][0] == SETTLEMENT_TOPIC:
            out["settlement_logs"].append(common | {"solver": "0x" + log["topics"][1][-40:]})
    return out


def auction_rows(part: int) -> dict[str, list[dict]]:
    out = {"auctions": [], "solutions": [], "solution_orders": [], "prices": []}
    for auction_id in range(part - ID_OFFSET - ID_SLACK, part + PART_SIZE - ID_OFFSET + ID_SLACK):
        if auction_id % SAMPLE_EVERY:
            continue
        c = sources.competition(auction_id)
        if c is None or not part <= c["auctionStartBlock"] < part + PART_SIZE:
            continue  # None: no competition is recorded under this id
        out["auctions"].append(
            {
                "auction_id": auction_id,
                "start_block": c["auctionStartBlock"],
                "deadline_block": c["auctionDeadlineBlock"],
                "open_orders": c["orderCount"],
                "solutions": len(c["solutions"]),
            }
        )
        out["prices"] += [{"auction_id": auction_id, "token": t, "price": int(p)} for t, p in c["prices"].items()]
        for s in c["solutions"]:
            key = {"auction_id": auction_id, "ranking": s["ranking"], "solver": s["solverAddress"]}
            out["solutions"].append(
                key
                | {
                    "score": int(s["score"]),
                    "reference_score": int(s["referenceScore"]) if s["referenceScore"] else None,
                    "is_winner": s["isWinner"],
                    "filtered_out": s["filteredOut"],
                    "tx_hash": s["txHash"],
                    "orders": s["orderCount"],
                }
            )
            out["solution_orders"] += [
                key
                | {
                    "order_uid": o["id"],
                    "sell_token": o["sellToken"],
                    "buy_token": o["buyToken"],
                    "sell_amount": int(o["sellAmount"]),
                    "buy_amount": int(o["buyAmount"]),
                }
                for o in s.get("orders", [])
            ]
    return out


def api_trade_rows(part: int) -> dict[str, list[dict]]:
    """The API's view of this partition's trades.

    It is asked about every order seen in the partition's logs and in its winning solutions. The second set lets a trade
    that is missing from the logs show up.
    """
    logs = sources.settlement_logs(part, part + PART_SIZE - 1)
    uids = {decode.trade_log(log)["order_uid"] for log in logs if log["topics"][0] == TRADE_TOPIC}
    uids |= {o["order_uid"] for o in auction_rows(part)["solution_orders"]}
    rows = []
    for uid in sorted(uids):
        for t in sources.order_trades(uid):
            if part <= t["blockNumber"] < part + PART_SIZE:
                rows.append(
                    {
                        "block_number": t["blockNumber"],
                        "log_index": t["logIndex"],
                        "tx_hash": t["txHash"],
                        "order_uid": t["orderUid"],
                        "owner": t["owner"],
                        "sell_token": t["sellToken"],
                        "buy_token": t["buyToken"],
                        "sell_amount": int(t["sellAmount"]),
                        "sell_amount_before_fees": int(t["sellAmountBeforeFees"]),
                        "buy_amount": int(t["buyAmount"]),
                    }
                )
    return {"api_trades": rows}
