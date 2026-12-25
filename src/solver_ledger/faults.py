"""Corrupt a copy of the raw tables in known ways and record which dbt tests notice.

Each fault is one kind of damage a pipeline like this can suffer. `{seed}` picks a different victim each time. The last
group is damage with no second source to compare against: it is here so the benchmark shows what the checks do not see.
"""

import json
import os
from pathlib import Path

from . import warehouse
from .dbt import dbt


def _pick(table: str, column: str, where: str = "1") -> str:
    """Subquery for one pseudo-random row's key."""
    return (
        f"(SELECT {column} FROM {{db}}.{table} WHERE {where} ORDER BY cityHash64(toString({column}), {{seed}}) LIMIT 1)"
    )


# Ten consecutive blocks that contain at least one trade, never touching the edges of the range.
_BLOCK = (
    "(SELECT block_number FROM {db}.trade_logs WHERE block_number > (SELECT min(number) + 10 FROM {db}.blocks) "
    "AND block_number < (SELECT max(number) - 10 FROM {db}.blocks) ORDER BY cityHash64(block_number, {seed}) LIMIT 1)"
)
_TRADE = _pick("trade_logs", "(block_number, log_index)")
_API_TRADE = _pick("api_trades", "(block_number, log_index)")
_SETTLED = _pick("solutions", "(auction_id, ranking)", "is_winner AND tx_hash IS NOT NULL")
_LOSER = _pick("solutions", "(auction_id, ranking)", "NOT is_winner")
_WINNER = _pick("solutions", "(auction_id, ranking)", "is_winner")
# A trade whose auction was not sampled, so there is no bid to compare it with.
_UNSAMPLED = _pick(
    "trade_logs",
    "(block_number, log_index)",
    "tx_hash IN (SELECT hash FROM {db}.txs WHERE auction_id IS NOT NULL AND auction_id NOT IN "
    "(SELECT auction_id FROM {db}.auctions))",
)

FAULTS = {
    "missing_log_range": [
        f"DELETE FROM {{db}}.{t} WHERE block_number >= {{block}} AND block_number < {{block}} + 5"
        for t in ("trade_logs", "settlement_logs")
    ],
    "missing_block_range": [
        "DELETE FROM {db}.blocks WHERE number >= {block} AND number < {block} + 5",
        *(
            f"DELETE FROM {{db}}.{t} WHERE block_number >= {{block}} AND block_number < {{block}} + 5"
            for t in ("txs", "trade_logs", "settlement_logs", "api_trades")
        ),
    ],
    "duplicate_logs": ["INSERT INTO {db}.trade_logs SELECT * FROM {db}.trade_logs WHERE block_number = {block}"],
    "duplicate_auction": [
        f"INSERT INTO {{db}}.{t} SELECT * FROM {{db}}.{t} WHERE auction_id = {{auction}}"
        for t in ("auctions", "solutions", "solution_orders")
    ],
    "chain_amount_off_by_one": [
        f"ALTER TABLE {{db}}.trade_logs UPDATE buy_amount = buy_amount + 1 WHERE (block_number, log_index) = {_TRADE}"
    ],
    "api_wrong_decimals": [
        "ALTER TABLE {db}.api_trades UPDATE sell_amount = sell_amount * toUInt256(1000000000000) "
        f"WHERE (block_number, log_index) = {_API_TRADE}"
    ],
    "wrong_token_address": [
        f"ALTER TABLE {{db}}.trade_logs UPDATE buy_token = sell_token WHERE (block_number, log_index) = {_TRADE}"
    ],
    "foreign_contract": [
        "ALTER TABLE {db}.trade_logs UPDATE contract = '0x0000000000000000000000000000000000000bad' "
        f"WHERE (block_number, log_index) = {_TRADE}"
    ],
    "stale_logs_after_reorg": [
        f"ALTER TABLE {{db}}.{t} UPDATE block_hash = concat('0xdead', substring(block_hash, 7)) "
        "WHERE block_number = {block}"
        for t in ("trade_logs", "settlement_logs")
    ],
    "replaced_block": [  # a whole block from a losing fork: header and logs agree with each other
        "ALTER TABLE {db}.blocks UPDATE hash = concat('0xdead', substring(hash, 7)) WHERE number = {block}",
        *(
            f"ALTER TABLE {{db}}.{t} UPDATE block_hash = concat('0xdead', substring(block_hash, 7)) "
            "WHERE block_number = {block}"
            for t in ("trade_logs", "settlement_logs")
        ),
    ],
    "missing_api_trades": ["DELETE FROM {db}.api_trades WHERE block_number = {block}"],
    "lost_api_settlement_link": [
        f"ALTER TABLE {{db}}.solutions UPDATE tx_hash = NULL WHERE (auction_id, ranking) = {_SETTLED}"
    ],
    "wrong_api_settlement_link": [
        "ALTER TABLE {db}.solutions UPDATE tx_hash = (SELECT max(tx_hash) FROM {db}.settlement_logs) "
        f"WHERE (auction_id, ranking) = {_SETTLED}"
    ],
    "missing_losing_solution": [f"DELETE FROM {{db}}.solutions WHERE (auction_id, ranking) = {_LOSER}"],
    "missing_last_blocks": [  # the range ends early, but what is there is contiguous
        "DELETE FROM {db}.blocks WHERE number > {last_block} - 5",
        *(
            f"DELETE FROM {{db}}.{t} WHERE block_number > {{last_block}} - 5"
            for t in ("txs", "trade_logs", "settlement_logs", "api_trades")
        ),
    ],
    "price_wrong_decimals": [
        "ALTER TABLE {db}.prices UPDATE price = price * toUInt256(1000000000000) "
        f"WHERE (auction_id, token) = {_pick('prices', '(auction_id, token)')}"
    ],
    # Damage with no second source to compare against.
    "same_amount_error_in_both_sources": [
        f"ALTER TABLE {{db}}.{t} UPDATE buy_amount = buy_amount + 1 WHERE (block_number, log_index) = {{unsampled}}"
        for t in ("api_trades", "trade_logs")
    ],
    "altered_score": [f"ALTER TABLE {{db}}.solutions UPDATE score = score + 1 WHERE (auction_id, ranking) = {_WINNER}"],
    "price_doubled": [
        "ALTER TABLE {db}.prices UPDATE price = price * 2 "
        f"WHERE (auction_id, token) = {_pick('prices', '(auction_id, token)')}"
    ],
}


def _clone(ch, source: str, target: str, parts: list[int] | None = None) -> None:
    ch.command(f"DROP DATABASE IF EXISTS {target}")
    warehouse.create(ch, target)
    where = f"WHERE part IN ({', '.join(map(str, parts))})" if parts else ""
    for table in warehouse.TABLES:
        ch.command(f"INSERT INTO {target}.{table} SELECT * FROM {source}.{table} {where}")


def _checks() -> list[str]:
    """Build the models, then run every test. `dbt build` would stop at the first failure and hide the other alarms."""
    dbt("run")
    return sorted(dbt("test"))


def run(out: Path, seeds: int = 5) -> dict:
    ch = warehouse.client()
    source, scratch = warehouse.raw_db(), "ledger_faults"
    before = os.environ.get("SOLVER_LEDGER_DB")
    os.environ["SOLVER_LEDGER_DB"] = scratch
    try:
        parts = [r[0] for r in ch.query(f"SELECT DISTINCT part FROM {source}.blocks ORDER BY part").result_rows]
        clean = {}
        for name, subset in {"all": None, **{str(p): [p] for p in parts}}.items():
            _clone(ch, source, scratch + "_raw", subset)
            clean[name] = _checks()
        faults = {}
        for name, statements in FAULTS.items():
            runs = []
            for seed in range(seeds):
                _clone(ch, source, scratch + "_raw")
                fmt = {"db": scratch + "_raw", "seed": seed}
                # Resolved once per run: a fault may delete the rows its own victim was picked from.
                fmt["block"] = ch.command("SELECT " + _BLOCK.format(**fmt))
                fmt["last_block"] = ch.command(f"SELECT max(number) FROM {scratch}_raw.blocks")
                fmt["auction"] = ch.command("SELECT " + _pick("auctions", "auction_id").format(**fmt))
                victim = ch.query("SELECT " + _UNSAMPLED.format(**fmt)).result_rows[0][0]
                fmt["unsampled"] = tuple(victim.values()) if isinstance(victim, dict) else tuple(victim)
                for sql in statements:
                    before_rows = _fingerprint(ch, scratch + "_raw")
                    ch.command(sql.format(**fmt), settings={"mutations_sync": 2, "allow_nondeterministic_mutations": 1})
                    if _fingerprint(ch, scratch + "_raw") == before_rows:
                        raise RuntimeError(f"fault {name} (seed {seed}) changed nothing: {sql.format(**fmt)}")
                runs.append(_checks())
            faults[name] = {
                "runs": seeds,
                "caught": sum(bool(r) for r in runs),
                "tests": sorted({t for r in runs for t in r}),
            }
            print(f"{name:36} {faults[name]['caught']}/{seeds}  {', '.join(faults[name]['tests']) or '-'}", flush=True)
    finally:
        for db in (scratch, scratch + "_raw"):
            ch.command(f"DROP DATABASE IF EXISTS {db}")
        if before is None:
            del os.environ["SOLVER_LEDGER_DB"]
        else:
            os.environ["SOLVER_LEDGER_DB"] = before
    report = {
        "partitions": parts,
        "clean_runs": len(clean),
        "false_alarms": {k: v for k, v in clean.items() if v},
        "faults": faults,
    }
    out.parent.mkdir(exist_ok=True)
    out.write_text(json.dumps(report, indent=2) + "\n")
    return report


def _fingerprint(ch, db: str) -> tuple:
    """Changes when any row changes, so a fault that silently missed its victim is an error, not a miss."""
    return tuple(
        ch.query(f"SELECT count(), sum(cityHash64(toString(tuple(*)))) FROM {db}.{t}").result_rows[0]
        for t in warehouse.TABLES
    )
