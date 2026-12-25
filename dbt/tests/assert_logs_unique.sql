-- A log index occurs once per block, across both event types.
select block_number, log_index, count() as copies
from (
    select block_number, log_index from {{ source('raw', 'trade_logs') }}
    union all
    select block_number, log_index from {{ source('raw', 'settlement_logs') }}
)
group by block_number, log_index
having copies > 1
