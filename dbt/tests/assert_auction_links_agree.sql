-- Two independent links from a transaction to its auction: the id in its calldata and the hash the API reports.
select tx_hash, calldata_auction_id, api_auction_id
from {{ ref('settlements') }}
where calldata_auction_id != api_auction_id
