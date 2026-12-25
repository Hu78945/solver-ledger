-- One row per successful settlement transaction.
with

api_link as (
    select api_tx_hash as tx_hash, min(auction_id) as auction_id
    from {{ ref('stg_winning_solutions') }}
    where api_tx_hash is not null
    group by api_tx_hash
),

events as (
    select tx_hash, block_number, min(solver) as event_solver
    from {{ source('raw', 'settlement_logs') }}
    group by tx_hash, block_number
),

trades as (
    select tx_hash, count() as trades from {{ ref('stg_trades') }} group by tx_hash
)

select
    e.tx_hash as tx_hash,
    e.block_number as block_number,
    b.timestamp as block_time,
    e.event_solver as event_solver, -- msg.sender of settle(): can be a shared router, not the winning solver
    t.from_address as sender,
    t.auction_id as calldata_auction_id,
    a.auction_id as api_auction_id, -- only known for sampled auctions
    coalesce(t.auction_id, a.auction_id) as auction_id,
    coalesce(tr.trades, 0) as trades,
    toUInt256(t.gas_used) * t.gas_price as gas_cost_wei
from events as e
left join {{ source('raw', 'txs') }} as t on t.hash = e.tx_hash
left join {{ source('raw', 'blocks') }} as b on b.number = e.block_number
left join api_link as a on a.tx_hash = e.tx_hash
left join trades as tr on tr.tx_hash = e.tx_hash
