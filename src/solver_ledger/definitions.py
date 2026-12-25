"""Dagster: raw assets partitioned by block range, then the dbt models. Every step can be re-run safely."""

import os

import dagster as dg
from dagster_dbt import DbtCliResource, DbtProject, dbt_assets

from . import ingest, warehouse
from .dbt import DBT_DIR, fresh_manifest

blocks = dg.StaticPartitionsDefinition([str(p) for p in ingest.parts()])


def raw_assets(name: str, tables: list[str], rows, deps=()):
    @dg.multi_asset(
        name=name,
        specs=[dg.AssetSpec(["raw", t], deps=deps, group_name="raw", kinds={"clickhouse"}) for t in tables],
        partitions_def=blocks,
    )
    def load(context: dg.AssetExecutionContext):
        part, db = int(context.partition_key), warehouse.raw_db()
        ch = warehouse.client()
        warehouse.create(ch, db)
        for table, table_rows in rows(part).items():
            n = warehouse.replace_partition(ch, db, table, part, table_rows)
            yield dg.MaterializeResult(asset_key=["raw", table], metadata={"rows": n})

    return load


chain = raw_assets("chain", ["blocks", "txs", "trade_logs", "settlement_logs"], ingest.chain_rows)
auctions = raw_assets("auctions", ["auctions", "solutions", "solution_orders", "prices"], ingest.auction_rows)
api_trades = raw_assets(
    "api_trades",
    ["api_trades"],
    ingest.api_trade_rows,
    deps=[dg.AssetKey(["raw", "trade_logs"]), dg.AssetKey(["raw", "solution_orders"])],
)


@dbt_assets(manifest=fresh_manifest())
def dbt_models(context: dg.AssetExecutionContext, dbt: DbtCliResource):
    yield from dbt.cli(["build"], context=context).stream()


raw = [chain, auctions, api_trades]
defs = dg.Definitions(
    assets=[*raw, dbt_models],
    jobs=[
        # in-process: the API throttle is per process, so partitions must not be fetched in parallel
        dg.define_asset_job("ingest", selection=dg.AssetSelection.assets(*raw), executor_def=dg.in_process_executor),
        dg.define_asset_job("transform", selection=dg.AssetSelection.assets(dbt_models)),
    ],
    resources={"dbt": DbtCliResource(DbtProject(DBT_DIR, profiles_dir=DBT_DIR))},
)


def run_all() -> None:
    """Every partition in order, then dbt build. What the `run` command and CI use."""
    os.environ.setdefault("DAGSTER_DISABLE_TELEMETRY", "1")
    with dg.DagsterInstance.ephemeral() as instance:
        for key in blocks.get_partition_keys():
            dg.materialize(raw, partition_key=key, instance=instance)
        # dbt after all partitions: the models read whole tables
        dg.materialize([*raw, dbt_models], selection=[dbt_models], resources=defs.resources, instance=instance)
