-- The API gives a winning solution a transaction hash exactly when its orders traded on chain in that transaction.
select auction_id, ranking, outcome, api_tx_hash, settlement_tx
from {{ ref('winning_solutions') }}
where outcome != 'unknown_range_ends'
    and coalesce(api_tx_hash, '') != coalesce(settlement_tx, '')
