-- Winning solutions by who built their deadline block. The tag is free text that builders write into the block header.
-- This is an association: the data does not show which builders a solver sent its transaction to.
select
    b.builder_tag as builder_tag,
    count() as blocks,
    countIf(s.settlements is null) as blocks_without_settlement,
    sum(coalesce(w.solutions, 0)) as winning_solutions,
    sum(coalesce(w.settled, 0)) as settled_in_time
from {{ source('raw', 'blocks') }} as b
left join (
    select block_number, count() as settlements from {{ ref('settlements') }} group by block_number
) as s on s.block_number = b.number
left join (
    select deadline_block, count() as solutions, countIf(outcome = 'settled') as settled
    from {{ ref('winning_solutions') }}
    group by deadline_block
) as w on w.deadline_block = b.number
group by b.builder_tag
