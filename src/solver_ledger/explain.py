"""Explain, from recorded evidence only, what happened to the winning solutions of one auction."""

from . import warehouse

MEANING = {
    "settled": "Settled in time: its orders traded on chain in a transaction of this auction.",
    "settled_late": "Settled, but after the deadline block.",
    "partly_settled": "Only some of its orders traded on chain.",
    "reverted": "Did not settle: a settlement transaction for this auction was mined and failed.",
    "cancelled": "Did not settle: consistent with a cancelled submission. No settlement was mined, and right after the "
    "deadline an account of this solver mined an empty transfer to itself, which is how a pending transaction is "
    "replaced. Whether it was this auction's submission cannot be proven from public data.",
    "unknown": "Did not settle, reason unknown: no settlement was found, and no failed or cancelling transaction that can "
    "be tied to it. A transaction that was never sent, or was sent privately and never included, leaves no public trace.",
    "unknown_range_ends": "Unknown: the recorded blocks end before the window after its deadline does.",
}


def _eth(wei: int) -> str:
    return f"{wei / 10**18:.9f} ETH"


def explain(auction_id: int) -> str:
    ch, db, raw = warehouse.client(), warehouse.db(), warehouse.raw_db()

    def rows(sql: str, **params) -> list[dict]:
        return list(ch.query(sql, parameters=params, settings={"join_use_nulls": 1}).named_results())

    solutions = rows(
        f"SELECT * FROM {db}.winning_solutions WHERE auction_id = {{a:UInt64}} ORDER BY ranking", a=auction_id
    )
    if not solutions:
        return f"Auction {auction_id} is not in the recorded sample. Nothing is known about it here."
    deadline = solutions[0]["deadline_block"]
    out = [
        f"Auction {auction_id}: started at block {solutions[0]['start_block']}, deadline block {deadline}, "
        f"{len(solutions)} winning solution(s)"
    ]
    for s in solutions:
        out += ["", f"#{s['ranking']} solver {s['solver']}, score {_eth(s['score'])}, {s['orders']} order(s)"]
        out.append(f"  outcome: {s['outcome']}. {MEANING[s['outcome']]}")
        for label, tx, block in (
            ("settlement tx", "settlement_tx", "settlement_block"),
            ("failed tx", "reverted_tx", "reverted_block"),
            ("empty self-transfer", "cancel_tx", "cancel_block"),
        ):
            if s[tx]:
                out.append(f"  {label}: {s[tx]} in block {s[block]} (deadline {s[block] - deadline:+d})")
        if s["outcome"] == "unknown" and (s["reverted_tx"] or s["cancel_tx"]):
            out.append(
                "  this solver lost several solutions of this auction and the transaction cannot be tied to one of them"
            )
        out.append(f"  API transaction hash: {s['api_tx_hash'] or 'none'}")
        if s["order_filled_tx"]:
            other = s["order_filled_auction_id"] or "an unidentified auction"
            out.append(
                f"  same order also traded in block {s['order_filled_block']} (deadline "
                f"{s['order_filled_block'] - deadline:+d}), auction {other}: {s['order_filled_tx']}"
            )
    context = rows(
        f"""SELECT b.number AS number, b.fee_recipient AS fee_recipient, b.builder_tag AS builder_tag,
               uniqExactIf(s.tx_hash, s.tx_hash IS NOT NULL) AS settlements
            FROM {raw}.blocks AS b LEFT JOIN {db}.settlements AS s ON s.block_number = b.number
            WHERE b.number = {{d:UInt64}} GROUP BY 1, 2, 3""",
        d=deadline,
    )
    for b in context:
        out += [
            "",
            f"Deadline block {b['number']}: {b['settlements']} settlement(s) from any auction, "
            f"fee recipient {b['fee_recipient']}, extra data {b['builder_tag']!r}",
        ]
    return "\n".join(out)
