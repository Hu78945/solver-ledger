-- Every loaded partition has exactly its 50 blocks. Contiguity alone cannot see blocks missing at the end of the range.
select part, count() as blocks, min(number) as first_block, max(number) as last_block
from {{ source('raw', 'blocks') }}
group by part
having blocks != 50 or first_block != part or last_block != part + 49
