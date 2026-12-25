-- At the auction's own prices, what a winning order sells and what it buys are worth about the same. The limit is loose on
-- purpose: the largest real gap in the recorded range is 19x. It is meant for unit errors (6 vs 18 decimals), not bad prices.
select o.auction_id, o.order_uid, o.sell_amount, s.price as sell_price, o.buy_amount, b.price as buy_price
from {{ source('raw', 'solution_orders') }} as o
left join {{ source('raw', 'prices') }} as s on s.auction_id = o.auction_id and s.token = o.sell_token
left join {{ source('raw', 'prices') }} as b on b.auction_id = o.auction_id and b.token = o.buy_token
where s.price is null
    or b.price is null
    or o.sell_amount * s.price > 100 * o.buy_amount * b.price
    or o.buy_amount * b.price > 100 * o.sell_amount * s.price
