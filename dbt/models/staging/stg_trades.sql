-- One row per Trade event, with the transaction that emitted it.
select
    l.block_number as block_number,
    l.log_index as log_index,
    l.tx_hash as tx_hash,
    l.order_uid as order_uid,
    l.owner as owner,
    l.sell_token as sell_token,
    l.buy_token as buy_token,
    l.sell_amount as sell_amount,
    l.buy_amount as buy_amount,
    l.fee_amount as fee_amount
from {{ source('raw', 'trade_logs') }} as l
