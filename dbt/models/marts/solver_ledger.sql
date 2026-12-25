-- One row per solver over the sampled auctions. Activity and observed costs only: this is not a reward calculation.
-- unsettled_score_wei is not lost trading value: such an order often trades in a later auction. For the solver, though, a
-- missed score lowers its reward and can lead to a penalty, which is not calculated here.
-- gas_cost_wei covers settled solutions only, not failed or cancelling transactions.
with

outcomes as (
    select
        solver,
        count() as winning_solutions,
        countIf(outcome = 'settled') as settled,
        countIf(outcome in ('settled_late', 'partly_settled')) as settled_late_or_partly,
        countIf(outcome = 'reverted') as reverted,
        countIf(outcome = 'cancelled') as cancelled,
        countIf(startsWith(outcome, 'unknown')) as unknown,
        sumIf(score, settlement_tx is not null) as settled_score_wei,
        sumIf(score, settlement_tx is null) as unsettled_score_wei
    from {{ ref('winning_solutions') }}
    group by solver
),

volumes as (
    select
        t.solver as solver,
        count() as trades,
        sum(t.sell_value_wei) as sell_value_wei,
        countIf(t.sell_value_wei is null) as trades_without_price
    from {{ ref('trades') }} as t
    where t.solver is not null
    group by t.solver
),

gas as (
    select w.solver as solver, sum(s.gas_cost_wei) as gas_cost_wei
    from (select distinct solver, settlement_tx from {{ ref('winning_solutions') }} where settlement_tx is not null) as w
    inner join {{ ref('settlements') }} as s on s.tx_hash = w.settlement_tx
    group by w.solver
)

select
    o.solver as solver,
    o.winning_solutions as winning_solutions,
    o.settled as settled,
    o.settled_late_or_partly as settled_late_or_partly,
    o.reverted as reverted,
    o.cancelled as cancelled,
    o.unknown as unknown,
    o.settled_score_wei as settled_score_wei,
    o.unsettled_score_wei as unsettled_score_wei,
    coalesce(v.trades, 0) as trades,
    coalesce(v.trades_without_price, 0) as trades_without_price,
    coalesce(v.sell_value_wei, toUInt256(0)) as sell_value_wei,
    coalesce(g.gas_cost_wei, toUInt256(0)) as gas_cost_wei
from outcomes as o
left join volumes as v on v.solver = o.solver
left join gas as g on g.solver = o.solver
