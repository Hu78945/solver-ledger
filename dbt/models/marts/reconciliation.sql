-- Trade by trade, two comparisons that answer different questions.
--   api_status: chain log vs the API's trade record. The API indexes the same logs, so a difference means one of the two
--               pipelines (theirs or this one) lost or changed something.
--   bid_status: chain log vs the amounts the winning solver bid in the auction. Made before the trade executed.
with

chain as (
    select *, 1 as present from {{ ref('trades') }}
),

api as (
    select *, 1 as present from {{ source('raw', 'api_trades') }}
)

select
    coalesce(c.block_number, a.block_number) as block_number,
    coalesce(c.log_index, a.log_index) as log_index,
    coalesce(c.tx_hash, a.tx_hash) as tx_hash,
    coalesce(c.order_uid, a.order_uid) as order_uid,
    c.auction_id as auction_id,
    c.solver as solver,
    c.sell_amount as chain_sell_amount,
    a.sell_amount as api_sell_amount,
    c.bid_sell_amount as bid_sell_amount,
    c.buy_amount as chain_buy_amount,
    a.buy_amount as api_buy_amount,
    c.bid_buy_amount as bid_buy_amount,
    multiIf(
        c.present is null, 'missing_on_chain',
        a.present is null, 'missing_in_api',
        c.tx_hash != a.tx_hash or c.order_uid != a.order_uid, 'different_trade',
        c.sell_token != a.sell_token or c.buy_token != a.buy_token or c.owner != a.owner, 'different_address',
        c.sell_amount != a.sell_amount or c.buy_amount != a.buy_amount, 'different_amount',
        'exact'
    ) as api_status,
    multiIf(
        c.present is null, 'not_on_chain',
        c.auction_id is null, 'auction_unknown',
        not c.auction_sampled, 'auction_not_sampled',
        c.solver is null, 'not_in_bid',
        c.sell_amount = c.bid_sell_amount and c.buy_amount = c.bid_buy_amount, 'exact',
        c.sell_amount <= c.bid_sell_amount and c.buy_amount >= c.bid_buy_amount, 'better_for_user',
        c.sell_amount >= c.bid_sell_amount and c.buy_amount <= c.bid_buy_amount, 'worse_for_user',
        'both_changed'
    ) as bid_status
from chain as c
full outer join api as a on a.block_number = c.block_number and a.log_index = c.log_index
