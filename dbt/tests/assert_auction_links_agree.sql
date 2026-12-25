-- Two links from a transaction to its auction: the id in its calldata and the hash the API reports. Not independent:
-- CoW's autopilot reads the id from the same calldata, so this checks our decoder and the loaded data.
select tx_hash, calldata_auction_id, api_auction_id
from {{ ref('settlements') }}
where calldata_auction_id != api_auction_id
