-- No sampled trade executed worse for the user than the winning bid, and every trade of a sampled auction was in a bid.
select * from {{ ref('reconciliation') }} where bid_status in ('worse_for_user', 'both_changed', 'not_in_bid')
