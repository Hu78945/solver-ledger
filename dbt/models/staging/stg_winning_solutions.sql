-- One row per winning solution of a sampled auction. A solver can win one auction with several solutions, so the key is
-- (auction_id, ranking), not (auction_id, solver).
select
    s.auction_id as auction_id,
    s.ranking as ranking,
    s.solver as solver,
    s.score as score,
    s.tx_hash as api_tx_hash,
    a.start_block as start_block,
    a.deadline_block as deadline_block
from {{ source('raw', 'solutions') }} as s
inner join {{ source('raw', 'auctions') }} as a on a.auction_id = s.auction_id
where s.is_winner
