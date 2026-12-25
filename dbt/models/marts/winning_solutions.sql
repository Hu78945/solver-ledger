-- One row per winning solution of a sampled auction: did it settle, and what does the chain show if it did not?
-- Outcomes describe on-chain evidence. They do not say why a solver acted as it did.
with

w as (
    select
        *,
        deadline_block + {{ var('lookahead_blocks') }} as last_block,
        (select max(number) from {{ source('raw', 'blocks') }}) as max_block
    from {{ ref('stg_winning_solutions') }}
),

orders as (
    select auction_id, ranking, order_uid from {{ source('raw', 'solution_orders') }}
),

-- Settled means the solution's own orders traded in a transaction carrying this auction's id.
settled as (
    select
        auction_id,
        ranking,
        min(tx_hash) as tx,
        min(block_number) as block,
        uniqExact(order_uid) as orders
    from {{ ref('trades') }}
    where ranking is not null
    group by auction_id, ranking
),

order_counts as (
    select auction_id, ranking, count() as orders from orders group by auction_id, ranking
),

-- The first time the same order traded, from the auction's start block on, in a transaction of another (or an
-- unidentifiable) auction. Earlier trades are left out: partially fillable orders trade many times.
elsewhere as (
    select
        auction_id,
        ranking,
        first_trade.1 as tx,
        first_trade.2 as block,
        first_trade.3 as other_auction_id
    from (
        select
            o.auction_id as auction_id,
            o.ranking as ranking,
            -- one tuple: argMin over a nullable column alone would skip NULLs and pair the hash with another row's auction
            argMin((t.tx_hash, t.block_number, t.auction_id), (t.block_number, t.log_index)) as first_trade
        from orders as o
        inner join w on w.auction_id = o.auction_id and w.ranking = o.ranking
        inner join {{ ref('trades') }} as t on t.order_uid = o.order_uid
        where t.block_number >= w.start_block and (t.auction_id is null or t.auction_id != o.auction_id)
        group by o.auction_id, o.ranking
    )
),

account_txs as (
    select a.solver as solver, t.*
    from {{ source('raw', 'txs') }} as t
    inner join {{ ref('stg_solver_accounts') }} as a on a.account = t.from_address
    where t.is_empty_self_transfer or (t.status = 0 and t.auction_id is not null)
),

reverted as (
    select
        w.auction_id as auction_id,
        w.solver as solver,
        count() as attempts,
        argMin(t.hash, t.block_number) as tx,
        min(t.block_number) as block
    from (select distinct auction_id, solver from w) as w
    inner join account_txs as t on t.solver = w.solver and t.auction_id = w.auction_id
    where t.status = 0
    group by w.auction_id, w.solver
),

-- An empty transfer to self replaces a pending transaction with the same nonce. The open-source CoW driver sends one when
-- the deadline passes or the settlement starts to fail in simulation.
cancelled as (
    select
        w.auction_id as auction_id,
        w.ranking as ranking,
        uniqExact(t.hash) as attempts,
        argMin(t.hash, t.block_number) as tx,
        min(t.block_number) as block
    from w
    inner join account_txs as t on t.solver = w.solver
    where t.is_empty_self_transfer and t.block_number > w.deadline_block and t.block_number <= w.last_block
    group by w.auction_id, w.ranking
),

-- A solver can lose several solutions of one auction. Failed or cancelling transactions name the auction at best, never the
-- solution, so they explain an outcome only when there are at least as many of them as unsettled solutions.
unsettled as (
    select w.auction_id as auction_id, w.solver as solver, count() as solutions
    from w
    left join settled as s on s.auction_id = w.auction_id and s.ranking = w.ranking
    where s.tx is null
    group by w.auction_id, w.solver
)

select
    w.auction_id as auction_id,
    w.ranking as ranking,
    w.solver as solver,
    w.score as score,
    w.start_block as start_block,
    w.deadline_block as deadline_block,
    oc.orders as orders,
    multiIf(
        s.tx is not null and s.orders < oc.orders, 'partly_settled',
        s.tx is not null and s.block > w.deadline_block, 'settled_late',
        s.tx is not null, 'settled',
        w.last_block > w.max_block, 'unknown_range_ends',
        r.attempts >= u.solutions, 'reverted',
        c.attempts >= u.solutions, 'cancelled',
        'unknown'
    ) as outcome,
    w.api_tx_hash as api_tx_hash,
    s.tx as settlement_tx,
    s.block as settlement_block,
    r.tx as reverted_tx,
    r.block as reverted_block,
    r.attempts as reverted_attempts,
    c.tx as cancel_tx,
    c.block as cancel_block,
    e.tx as order_filled_tx,
    e.block as order_filled_block,
    e.other_auction_id as order_filled_auction_id,
    b.builder_tag as deadline_builder_tag
from w
left join {{ source('raw', 'blocks') }} as b on b.number = w.deadline_block
left join order_counts as oc on oc.auction_id = w.auction_id and oc.ranking = w.ranking
left join settled as s on s.auction_id = w.auction_id and s.ranking = w.ranking
left join reverted as r on r.auction_id = w.auction_id and r.solver = w.solver
left join cancelled as c on c.auction_id = w.auction_id and c.ranking = w.ranking
left join unsettled as u on u.auction_id = w.auction_id and u.solver = w.solver
left join elsewhere as e on e.auction_id = w.auction_id and e.ranking = w.ranking
