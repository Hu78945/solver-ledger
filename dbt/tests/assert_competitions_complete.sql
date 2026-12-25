-- Each sampled auction has all its solutions, distinct ranks and at least one winner with orders.
select a.auction_id, a.solutions, s.rows, s.ranks, s.winners, o.winners_with_orders
from {{ source('raw', 'auctions') }} as a
left join (
    select auction_id, count() as rows, uniqExact(ranking) as ranks, countIf(is_winner) as winners
    from {{ source('raw', 'solutions') }}
    group by auction_id
) as s on s.auction_id = a.auction_id
left join (
    select auction_id, uniqExact(ranking) as winners_with_orders
    from {{ source('raw', 'solution_orders') }}
    group by auction_id
) as o on o.auction_id = a.auction_id
where s.rows is null
    or s.rows != a.solutions
    or s.ranks != s.rows
    or s.winners = 0
    or coalesce(o.winners_with_orders, 0) != s.winners
