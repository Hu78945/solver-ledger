-- Blocks form one chain with no gaps: each block's parent hash is the previous block's hash.
select number, hash, parent_hash, previous_number, previous_hash
from (
    select
        number,
        hash,
        parent_hash,
        lagInFrame(toNullable(number)) over w as previous_number,
        lagInFrame(toNullable(hash)) over w as previous_hash
    from {{ source('raw', 'blocks') }}
    window w as (order by number rows between unbounded preceding and unbounded following)
)
where previous_number is not null and (number != previous_number + 1 or parent_hash != previous_hash)
