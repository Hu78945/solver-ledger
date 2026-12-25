-- One row per on-chain trade. Solver and value are known only when the trade's auction was sampled.
with bids as (
    select
        w.auction_id as auction_id,
        w.solver as solver,
        w.ranking as ranking,
        o.order_uid as order_uid,
        o.sell_amount as bid_sell_amount,
        o.buy_amount as bid_buy_amount,
        p.price as sell_token_price
    from {{ ref('stg_winning_solutions') }} as w
    inner join {{ source('raw', 'solution_orders') }} as o on o.auction_id = w.auction_id and o.ranking = w.ranking
    left join {{ source('raw', 'prices') }} as p on p.auction_id = w.auction_id and p.token = o.sell_token
)

select
    t.block_number as block_number,
    t.log_index as log_index,
    t.tx_hash as tx_hash,
    t.order_uid as order_uid,
    t.owner as owner,
    t.sell_token as sell_token,
    t.buy_token as buy_token,
    t.sell_amount as sell_amount,
    t.buy_amount as buy_amount,
    t.fee_amount as fee_amount,
    s.auction_id as auction_id,
    s.auction_id in (select auction_id from {{ source('raw', 'auctions') }}) as auction_sampled,
    b.solver as solver,
    b.ranking as ranking,
    b.bid_sell_amount as bid_sell_amount,
    b.bid_buy_amount as bid_buy_amount,
    intDiv(t.sell_amount * b.sell_token_price, toUInt256(1000000000000000000)) as sell_value_wei
from {{ ref('stg_trades') }} as t
left join {{ ref('settlements') }} as s on s.tx_hash = t.tx_hash
left join bids as b on b.auction_id = s.auction_id and b.order_uid = t.order_uid
