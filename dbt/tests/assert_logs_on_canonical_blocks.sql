-- Every log carries the hash of the block recorded at its height. A mismatch means the log came from a replaced block.
select l.block_number, l.tx_hash, l.block_hash, b.hash as canonical_hash
from (
    select block_number, tx_hash, block_hash from {{ source('raw', 'trade_logs') }}
    union all
    select block_number, tx_hash, block_hash from {{ source('raw', 'settlement_logs') }}
) as l
left join {{ source('raw', 'blocks') }} as b on b.number = l.block_number
where b.hash is null or b.hash != l.block_hash
