-- No join drops or multiplies rows: trades match the raw logs one to one, and the ledger's totals match its inputs.
with

ledger as (
    select sum(winning_solutions) as solutions, sum(trades) as trades, sum(sell_value_wei) as sell_value
    from {{ ref('solver_ledger') }}
),

detail as (
    select
        (select count() from {{ ref('stg_winning_solutions') }}) as solutions,
        (select count() from {{ ref('trades') }} where solver is not null) as trades,
        (select sum(sell_value_wei) from {{ ref('trades') }} where solver is not null) as sell_value
)

select *
from ledger as l
cross join detail as d
where (select count() from {{ ref('trades') }}) != (select count() from {{ source('raw', 'trade_logs') }})
    or l.solutions != d.solutions or l.trades != d.trades or l.sell_value != coalesce(d.sell_value, 0)
