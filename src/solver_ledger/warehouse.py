"""Raw ClickHouse tables. A load replaces one partition atomically, so re-running it never duplicates or loses rows."""

import os

import clickhouse_connect

# Amounts are UInt256 token atoms: no floats and no decimals conversion anywhere before the last aggregate.
# Plain MergeTree on purpose: ReplacingMergeTree would silently hide the duplicate logs that the tests look for.
TABLES = {
    "blocks": "number UInt64, hash String, parent_hash String, timestamp DateTime('UTC'), "
    "fee_recipient String, builder_tag String",
    "txs": """block_number UInt64, tx_index UInt32, hash String, from_address String, to_address String, nonce UInt64,
        status UInt8, gas_used UInt64, gas_price UInt64, is_empty_self_transfer Bool, auction_id Nullable(UInt64),
        trade_logs UInt32, settlement_logs UInt32""",
    "trade_logs": """block_number UInt64, block_hash String, tx_hash String, log_index UInt32, contract String,
        owner String, sell_token String, buy_token String, sell_amount UInt256, buy_amount UInt256, fee_amount UInt256,
        order_uid String""",
    "settlement_logs": """block_number UInt64, block_hash String, tx_hash String, log_index UInt32, contract String,
        solver String""",
    "auctions": """auction_id UInt64, start_block UInt64, deadline_block UInt64, open_orders UInt32,
        solutions UInt32""",
    "solutions": """auction_id UInt64, ranking UInt32, solver String, score UInt256, reference_score Nullable(UInt256),
        is_winner Bool, filtered_out Bool, tx_hash Nullable(String), orders UInt32""",
    "solution_orders": """auction_id UInt64, ranking UInt32, solver String, order_uid String, sell_token String,
        buy_token String, sell_amount UInt256, buy_amount UInt256""",
    "prices": "auction_id UInt64, token String, price UInt256",
    "api_trades": """block_number UInt64, log_index UInt32, tx_hash Nullable(String), order_uid String, owner String,
        sell_token String, buy_token String, sell_amount UInt256, sell_amount_before_fees UInt256,
        buy_amount UInt256""",
}


def client(database: str | None = None):
    # the same variables and defaults as dbt/profiles.yml
    return clickhouse_connect.get_client(
        host=os.environ.get("CLICKHOUSE_HOST", "127.0.0.1"),
        port=int(os.environ.get("CLICKHOUSE_PORT", "18123")),
        username=os.environ.get("CLICKHOUSE_USER", "ledger"),
        password=os.environ.get("CLICKHOUSE_PASSWORD", "ledger"),
        database=database,
        autogenerate_session_id=False,
    )


def db() -> str:
    """Database of the dbt models. Raw tables live next to it in `<name>_raw`."""
    return os.environ.get("SOLVER_LEDGER_DB", "ledger")


def raw_db() -> str:
    return db() + "_raw"


def create(ch, db: str) -> None:
    ch.command(f"CREATE DATABASE IF NOT EXISTS {db}")
    for table, columns in TABLES.items():
        ch.command(
            f"CREATE TABLE IF NOT EXISTS {db}.{table} (part UInt64, {columns}) "
            "ENGINE = MergeTree PARTITION BY part ORDER BY tuple()"
        )


def replace_partition(ch, db: str, table: str, part: int, rows: list[dict]) -> int:
    """Load rows into a scratch table, then swap the partition in one step."""
    columns = [c.split()[0] for c in TABLES[table].replace("\n", " ").split(", ")]
    scratch = f"{db}.{table}__load_{part}"
    ch.command(f"CREATE OR REPLACE TABLE {scratch} AS {db}.{table}")
    if rows:
        ch.insert(scratch, [[part, *(r[c] for c in columns)] for r in rows], column_names=["part", *columns])
    ch.command(f"ALTER TABLE {db}.{table} REPLACE PARTITION {part} FROM {scratch}")
    ch.command(f"DROP TABLE {scratch}")
    return len(rows)
