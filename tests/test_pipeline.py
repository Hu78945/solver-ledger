"""Integration tests on real recorded data, against a real ClickHouse."""

from solver_ledger import ingest, sources, warehouse
from solver_ledger.dbt import dbt
from solver_ledger.explain import explain


def snapshot(ch, db):
    tables = [r[0] for r in ch.query(f"SHOW TABLES FROM {db}").result_rows]
    return {
        t: ch.query(f"SELECT count(), sum(cityHash64(toString(tuple(*)))) FROM {db}.{t}").result_rows[0] for t in tables
    }


def test_rerunning_everything_changes_no_row(loaded):
    from solver_ledger.definitions import run_all

    before = snapshot(loaded, "ledger_test_raw"), snapshot(loaded, "ledger_test")
    assert before[0]["trade_logs"][0] > 0
    run_all()
    assert (snapshot(loaded, "ledger_test_raw"), snapshot(loaded, "ledger_test")) == before


def test_reloading_a_partition_drops_rows_that_disappeared(loaded):
    db, part = "ledger_test_raw", ingest.parts()[0]
    before = snapshot(loaded, db)
    rows = ingest.chain_rows(part)["trade_logs"]
    assert warehouse.replace_partition(loaded, db, "trade_logs", part, rows[1:]) == len(rows) - 1
    assert snapshot(loaded, db)["trade_logs"][0] == before["trade_logs"][0] - 1
    warehouse.replace_partition(loaded, db, "trade_logs", part, rows)
    assert snapshot(loaded, db) == before


def test_outcomes_match_a_recount_from_the_recorded_files(loaded):
    """Recount without SQL: a winning solution settled if its orders traded under its auction id."""
    trades = {}
    for part in ingest.parts():
        chain = ingest.chain_rows(part)
        auction_of = {t["hash"]: t["auction_id"] for t in chain["txs"]}
        for t in chain["trade_logs"]:
            trades[(auction_of[t["tx_hash"]], t["order_uid"])] = t["block_number"]
    expected = {}
    for part in ingest.parts():
        for auction_id in {a["auction_id"] for a in ingest.auction_rows(part)["auctions"]}:
            c = sources.competition(auction_id)
            for s in c["solutions"]:
                if s["isWinner"]:
                    expected[(auction_id, s["ranking"])] = all((auction_id, o["id"]) in trades for o in s["orders"])
    actual = loaded.query("SELECT auction_id, ranking, settlement_tx IS NOT NULL FROM ledger_test.winning_solutions")
    assert {(a, r): bool(s) for a, r, s in actual.result_rows} == expected
    assert {True, False} == set(expected.values())
    # an unsettled solution whose order never traded has NULL evidence, not '' or 0 from a join
    assert loaded.command("SELECT count() FROM ledger_test.winning_solutions WHERE order_filled_tx = ''") == 0


def test_a_log_range_cut_short_is_caught(loaded):
    """The real incident: eth_getLogs past the node's head returned part of the range without an error."""
    db, part = "ledger_test_raw", ingest.parts()[-1]
    rows = ingest.chain_rows(part)
    for table in ("trade_logs", "settlement_logs"):
        short = [r for r in rows[table] if r["block_number"] < part + 40]
        assert len(short) < len(rows[table])
        warehouse.replace_partition(loaded, db, table, part, short)
    try:
        dbt("run")
        assert "assert_logs_match_receipts" in dbt("test")
    finally:
        for table in ("trade_logs", "settlement_logs"):
            warehouse.replace_partition(loaded, db, table, part, rows[table])
        dbt("run")
    assert dbt("test") == []


def test_explain_reports_evidence_and_admits_unknowns(loaded):
    text = explain(14538102)  # five winners, none settled
    assert "outcome: reverted" in text and "failed tx: 0x" in text
    assert "outcome: cancelled" in text and "cannot be proven" in text
    assert text.count("outcome: unknown. Did not settle, reason unknown") == 3
    assert "0 settlement(s) from any auction" in text
    assert "outcome: settled." in explain(14538066)
    assert "not in the recorded sample" in explain(1)


def test_one_failed_transaction_does_not_explain_two_lost_solutions(loaded):
    """14538102 #5 has a failed transaction. If #4 had been the same solver's, it could belong to either."""
    where = "WHERE auction_id = 14538102 AND ranking = 4"
    solver = loaded.query(f"SELECT solver FROM ledger_test_raw.solutions {where}").result_rows[0][0]
    other = "(SELECT solver FROM ledger_test_raw.solutions WHERE auction_id = 14538102 AND ranking = 5)"
    outcomes = "SELECT outcome FROM ledger_test.winning_solutions WHERE auction_id = 14538102 AND ranking IN (4, 5)"
    update = "ALTER TABLE ledger_test_raw.solutions UPDATE solver = {} " + where
    sync = {"mutations_sync": 2, "allow_nondeterministic_mutations": 1}
    assert sorted(r[0] for r in loaded.query(outcomes).result_rows) == ["reverted", "unknown"]
    try:
        loaded.command(update.format(other), settings=sync)
        dbt("run")
        assert [r[0] for r in loaded.query(outcomes).result_rows] == ["unknown", "unknown"]
        assert "cannot be tied to one of them" in explain(14538102)
    finally:
        loaded.command(update.format(f"'{solver}'"), settings=sync)
        dbt("run")
