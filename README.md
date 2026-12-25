# solver-ledger

A small, tested ledger of CoW Protocol solver settlements on Ethereum mainnet, built only from public data. It loads the
order book API's auction results and the settlement contract's on-chain events into **ClickHouse** with **Dagster**,
models them with **dbt**, compares the two sources trade by trade, and explains why a winning solution did not settle, as
far as the evidence goes. A fault-injection benchmark measures which kinds of bad data the checks catch.

This is an independent learning project. It is not affiliated with CoW DAO, not production software, and it does **not**
reproduce official solver rewards. Scores and reference scores are public, but full payouts also need inputs that are not,
and no reward or penalty is calculated here.

```mermaid
flowchart LR
    api[CoW order book API<br/>solver competition, trades] --> cache
    rpc[Public Ethereum RPC<br/>eth_getLogs, blocks, receipts] --> cache
    cache[(on-disk cache<br/>fixtures/ = a small copy)] --> ing

    subgraph dagster [Dagster: one partition = 50 blocks]
        ing[chain · auctions · api_trades<br/>atomic REPLACE PARTITION] --> raw[(ClickHouse<br/>9 raw tables)]
        raw --> dbt[dbt: 3 staging views, 6 marts, 24 tests]
    end

    dbt --> rec[reconciliation<br/>chain vs API vs bid]
    dbt --> win[winning_solutions<br/>outcome + evidence]
    dbt --> led[solver_ledger<br/>builder_outcomes]
    win --> cli[solver-ledger explain]
    raw --> fb[solver-ledger faults<br/>corrupt a copy, run the tests]
```

## Quick start

Needs [uv](https://docs.astral.sh/uv/) and Docker. ClickHouse listens on `127.0.0.1:18123`.

```bash
make install          # Python 3.12 environment from uv.lock
make up               # ClickHouse 25.8
make test             # ruff + 20 tests on recorded real data, offline
make run-fixture      # Dagster ingest + dbt build on 100 recorded blocks, offline
uv run solver-ledger explain 14538102
make faults-fixture   # fault benchmark on the fixture, offline (about 30 s)

make run              # the full range. The first run fetches from the public endpoints; expect about half an hour
make faults           # fault benchmark on the full range (about 4 minutes)
make dagster          # Dagster UI on http://127.0.0.1:13000
```

`make run` covers blocks 26705400-26706299 by default. Set `SOLVER_LEDGER_BLOCKS=first-last` for another range (whole
multiples of 50, already finalized). The API is called at most 1.7 times a second and each RPC node at most 4, with
backoff on 429 and a generic User-Agent. No keys are needed.

## Results

Sample: blocks 26705400 to 26706299 (2026-12-25, 05:49 to 08:50 UTC, 900 blocks) and every third auction id in that range.
The numbers come from `make run` and `make faults`; the queries are under [Reproducing the numbers](#reproducing-the-numbers).

| | |
|---|---|
| Loaded | 192,812 transactions, 1,390 settlements, 1,487 on-chain trades, 279 auctions with 6,966 solutions |
| Chain vs API trade records | **1,487 of 1,487 exact**: same order, addresses and amounts, to the last token atom |
| Chain vs the winning bid, sampled auctions | **475 of 475 exact**. The other 1,012 trades have no bid to compare: 956 are from unsampled auctions, 56 have no known auction |
| Transaction linked to its auction two ways (calldata, API) | 427 of 427 agree (a decoder check, see below) |
| Winning solutions that settled | 450 of 763, one of them a block late |
| Second run over the same data | 0 rows changed (`test_rerunning_everything_changes_no_row`, on the fixture) |
| Injected faults caught | **80 of 95 runs**: 16 of 19 fault types every time, 3 types never ([table](#fault-injection)) |
| False alarms on clean data | 0 in 19 runs of all tests |

**Read the first match with care.** The API builds its trade records from the same events, so a perfect match shows that
neither pipeline lost or changed a trade. It is not independent proof of the amounts. The bid comparison says more: a
bid is made before the trade executes. It still comes from the same API, and CoW's rules require a solution to execute as
bid, so an exact match is what should happen. The two auction links are not independent either: CoW's
[autopilot](https://github.com/cowprotocol/services/blob/main/crates/autopilot/src/domain/settlement/transaction/mod.rs)
reads the auction id from the same last 8 bytes of calldata, so their agreement shows that this decoder matches CoW's.

### Why did 313 winning solutions not settle?

| Outcome | Winning solutions | Evidence |
|---|---|---|
| `settled` | 449 | The solution's orders traded in a transaction carrying this auction's id, by the deadline block |
| `settled_late` | 1 | The same, one block after the deadline |
| `reverted` | 9 | A settlement transaction for this auction was mined and failed. In 5 of the 9 it was mined a block after the deadline, so the solution had already missed it |
| `cancelled` | 66 | One block after the deadline, an account of the solver mined an empty transfer to itself |
| `unknown` | 238 | None of the above, or evidence that fits several solutions |

`unknown` is the largest group of failures, and it stays that way. A transaction that was never sent, or was sent privately
and never included, leaves nothing public behind. Three observations narrow it down without explaining it:

- **Every deadline in this sample is one block after the auction's start block.** A solution has one block to land in.
- **Failures come in whole auctions.** 208 of the 313 unsettled solutions belong to 59 auctions where no winner settled at
  all. In the other 220 auctions, 105 failed. That points to a shared cause per block more than to individual solvers.
- **The builder of the deadline block matters in this sample.** Builders label blocks in a free-text header field:

  | Label of the deadline block | Blocks | Winning solutions due | Settled in time |
  |---|---|---|---|
  | The 5 most frequent labels (Titan, BuilderNet, Eureka, Quasar, bombora) | 790 | 691 | 444 |
  | A node client's default label (geth, Nethermind, besu, ...) | 41 | 36 | 0 |
  | All others | 69 | 36 | 5 |

  This fits solvers sending transactions privately to some builders and not to others, but the data does not show where
  anything was sent. It also does not explain the auctions with 17 and 18 winners in Titan blocks where nothing settled.

An unsettled solution is not a lost order. In 164 of the 313 cases the same order traded after the deadline, within the
range, in a settlement of another or an unidentified auction.

**How reliable is `cancelled`?** The [open-source CoW driver](https://github.com/cowprotocol/services/blob/main/crates/driver/src/domain/mempools.rs)
replaces a pending settlement with an empty self-transfer when the deadline passes, or when the settlement starts to fail
in simulation. The replaced transaction itself is not public, so this is an inference. As a control, solutions that *did*
settle show the same pattern one block after the deadline in 2 of 450 cases. Widening the window to two blocks finds more
(113 unsettled solutions instead of 78, before the ambiguity rule), but the control rises to 16 of 450, partly because
neighbouring auctions are not in the sample. So the window is one block.

### Example: an auction where nothing settled

`uv run solver-ledger explain 14538102` (works on the fixture; shortened, 2 of 5 solutions shown):

```
Auction 14538102: started at block 26705608, deadline block 26705609, 5 winning solution(s)

#2 solver 0xa7842153fde380a864726d0e91f14f6ffab7d46c, score 0.004373577 ETH, 1 order(s)
  outcome: cancelled. Did not settle: consistent with a cancelled submission. [...]
  empty self-transfer: 0x8340bd451a9deca5ae1609bee1f26f73842947948c53c09d877ad9e2a5161194 in block 26705610 (deadline +1)
  API transaction hash: none
  same order also traded in block 26705610 (deadline +1), auction 14538103: 0xa242193db5d1cfb238db29aee41ee63eece70ec84c181d2cea102966a5e8fb33

#5 solver 0x5ed864e8f37dcb4f79c5172a815d1b3a9147eaab, score 0.000245311 ETH, 1 order(s)
  outcome: reverted. Did not settle: a settlement transaction for this auction was mined and failed.
  failed tx: 0x1583b100a326e44f00c6fa2aca4968b7b5746626f99f8f59471f287ae82a08d5 in block 26705610 (deadline +1)
  API transaction hash: none
  same order also traded in block 26705610 (deadline +1), auction 14538103: 0xe76c96b141fe0c2ffaddbadce8c4094556887a1a1041923252bc905bfa0cc1c8

Deadline block 26705609: 0 settlement(s) from any auction, fee recipient 0x9f4cf329f4cf376b7aded854d6054859dd102a2a, extra data 'geth go1.25.7 linux'
```

The deadline block carries a stock geth label and contains no CoW settlement at all. All five orders traded one block later
through the next auction. In that same block one solver's late transaction for this auction failed. The other three
solutions are reported as `unknown`.

### Fault injection

`make faults` copies the raw tables, damages the copy, rebuilds the models and runs every test. Each fault runs with 5
different victims. A fault that changes no row, or a test that errors instead of failing, aborts the benchmark, so neither
can count as a result.

| Fault | Caught | Tests that failed |
|---|---|---|
| events missing for 5 blocks | 5/5 | `assert_api_matches_chain`, `assert_logs_match_receipts`, `assert_settled_agrees_with_api` |
| 5 blocks missing everywhere | 5/5 | `assert_blocks_contiguous`, `assert_partitions_full`, `assert_settled_agrees_with_api` |
| one block's trade events loaded twice | 5/5 | `assert_logs_match_receipts`, `assert_logs_unique` |
| one auction loaded twice | 5/5 | `assert_competitions_complete`, `assert_ledger_conserves`, `unique(auction_id)` |
| one on-chain amount off by 1 atom | 5/5 | `assert_api_matches_chain` |
| one API amount times 10^12 | 5/5 | `assert_api_matches_chain` |
| one trade with the wrong buy token | 5/5 | `assert_api_matches_chain` |
| one event from another contract | 5/5 | `accepted_values(contract)` |
| events from a replaced block | 5/5 | `assert_logs_on_canonical_blocks` |
| a whole block from another fork, consistent with itself | 5/5 | `assert_blocks_contiguous` |
| one block's trades missing from the API | 5/5 | `assert_api_matches_chain` |
| API transaction hash missing for a settled solution | 5/5 | `assert_settled_agrees_with_api` |
| API transaction hash of another settlement | 5/5 | `assert_auction_links_agree`, `assert_settled_agrees_with_api` |
| one losing solution missing | 5/5 | `assert_competitions_complete` |
| range ends 5 blocks early | 5/5 | `assert_partitions_full` |
| one price times 10^12 | 5/5 | `assert_prices_plausible` |
| same error in chain and API, no bid | 0/5 | none |
| one score changed by 1 wei | 0/5 | none |
| one price doubled | 0/5 | none |

Clean data was checked 19 times: the full range, and each 50-block partition alone, where the edges cut auctions off
from their settlements.

The last three faults are never caught, and that is expected: nothing in the data contradicts them. A same-sized error in
both sources is visible only when a bid exists to compare with. Scores and small price errors have no second source here.
The faults and the tests have the same author, so this measures cover against known kinds of damage, not unknown ones.

## What went wrong, and what it changed

- **A log range silently came back short.** The first fetch asked for blocks 26706250-26706299 before the chain had got
  that far. `eth_getLogs` returned the events up to the node's head, with no error, and the cache would have kept them for
  good. `assert_logs_match_receipts` failed on 30 transactions, because the block receipts, fetched later, had more events.
  Nothing newer than the finalized block is recorded any more, and a test replays the incident.
- **One auction, one solver, two solutions.** A first version matched settlements on (auction, solver) and reported a
  settled transaction that the API lacked. The solver had won auction 14538033 with two solutions and settled one. The key
  is now the solution's own orders, and one failed transaction no longer explains two lost solutions.
- **The benchmark found a blind spot.** Deleting the API's link to a settlement went unnoticed in 1 of 5 runs. Some solver
  contracts encode calldata their own way, so for those the API link is the only one. The test now also flags an unsettled
  solution whose order traded in the deadline block through a settlement that names no auction.
- **The event's `solver` is not always the winner.** It is whoever called `settle()`. In 4 of 450 sampled settlements that
  was a shared contract, so the ledger takes the solver from the auction instead.
- **One price is 19x off its trade.** In auction 14538060 a small order sold a token for 1/19 of its value at the auction's
  own reference price, and settled exactly as bid. Whether the price or the trade was unusual is not known. The price test
  is therefore only strict enough to catch unit errors.

## Design decisions

- **Partition replacement, not upserts.** Each load fills a scratch table and swaps the partition in one step. Re-running
  is safe, and rows that disappeared upstream disappear here too.
- **Plain MergeTree for raw tables.** ReplacingMergeTree would hide duplicate logs, which are one of the things to detect.
- **Integers only.** Amounts are `UInt256` token atoms. Values use the auction's own prices, which already account for
  decimals, so there is no decimals table to get wrong.
- **Two RPC methods for the same events.** `eth_getLogs` supplies them and block receipts supply an independent count per
  transaction. Receipts are also the only way to find failed settlements, which emit no events.
- **Fixture = cache.** Offline mode reads the same files through the same code and treats a missing file as an error.
- **Trimmed records.** A competition response is about 800 KB, nearly all of it a list of open orders. The cache keeps the
  count, the solutions, the winners' orders and their prices. It also drops calldata unrelated to CoW.

## Limitations

- **Small sample:** three hours on one day, one chain, every third auction. Nothing here is a rate for the protocol or for
  a solver, and the settled share moved a lot within the sample: 46 of 57 in the first 100 blocks, 45 of 131 in the last.
- **Public endpoints:** the API keeps competitions for a limited time and free RPC nodes limit old blocks, so the full range
  may not be fetchable later. Only `fixtures/` (100 blocks) is in the repository.
- **Missing auctions:** 21 of the 300 sampled ids return 404. The open-source autopilot stores nothing when an auction gets
  no solutions, which would explain them, but this was not verified.
- **Unattributed settlements:** 79 of 1,390 settlements have calldata this decoder cannot read. The API link recovers 23;
  56 stay without an auction. A failed transaction of that kind would be reported as `unknown`.
- **Partial costs:** `gas_cost_wei` in the ledger covers settled solutions only, not failed or cancelling transactions.
- **Not verified:** why a mined transaction failed, whether a cancellation belonged to a given auction, builder labels,
  the API's scores and prices, and anything about solver intent.
- **Not run:** the Dagster UI and schedules were not part of the tests. The jobs run in one process, because the request
  throttle is per process.

## Reproducing the numbers

After `make run`, in `docker compose exec clickhouse clickhouse-client --user ledger --password ledger -d ledger`:

```sql
SELECT api_status, bid_status, count() FROM reconciliation GROUP BY ALL;
SELECT outcome, count(), countIf(order_filled_block > deadline_block) AS traded_later FROM winning_solutions GROUP BY ALL;
SELECT uniqExact(auction_id), sum(n) FROM (  -- auctions where no winner settled, and their solutions
    SELECT auction_id, count() AS n FROM winning_solutions GROUP BY auction_id HAVING countIf(settlement_tx IS NOT NULL) = 0);
SELECT intDiv(start_block - 26705400, 100) AS h, countIf(outcome = 'settled') / count() FROM winning_solutions GROUP BY h ORDER BY h;
SELECT count(), countIf(calldata_auction_id IS NULL), countIf(auction_id IS NULL),
       countIf(calldata_auction_id = api_auction_id) FROM settlements;
SELECT * FROM builder_outcomes ORDER BY blocks DESC;
SELECT * FROM solver_ledger ORDER BY winning_solutions DESC;
```

## Layout

```
src/solver_ledger/  sources (HTTP, cache), decode, ingest, warehouse, definitions (Dagster), dbt, explain, faults, cli
dbt/                staging views, marts, schema tests and 12 cross-source tests
fixtures/           100 recorded blocks (26705550-26705649) with their auctions and API trades
tests/              20 tests: decoding, HTTP behaviour, and integration against ClickHouse
reports/            fault benchmark output (faults.json: full range, faults-fixture.json: fixture)
scripts/            record_fixture.py
```

MIT licensed.
