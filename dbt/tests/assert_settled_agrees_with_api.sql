-- The API gives a winning solution a transaction hash exactly when its orders traded on chain in that transaction.
-- When neither link exists but the order still traded in the deadline block, by a settlement that names no auction, the API
-- link was probably lost: that settlement would be this solution's.
select auction_id, ranking, outcome, api_tx_hash, settlement_tx
from {{ ref('winning_solutions') }}
where outcome != 'unknown_range_ends'
    and (
        coalesce(api_tx_hash, '') != coalesce(settlement_tx, '')
        or (settlement_tx is null and order_filled_block = deadline_block and order_filled_auction_id is null)
    )
