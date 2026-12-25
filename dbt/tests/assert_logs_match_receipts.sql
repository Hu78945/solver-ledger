-- eth_getLogs and eth_getBlockReceipts are separate RPC calls. Per transaction they must report the same number of events.
with

logs as (
    select tx_hash, countIf(kind = 'trade') as trades, countIf(kind = 'settlement') as settlements
    from (
        select tx_hash, 'trade' as kind from {{ source('raw', 'trade_logs') }}
        union all
        select tx_hash, 'settlement' as kind from {{ source('raw', 'settlement_logs') }}
    )
    group by tx_hash
),

receipts as (
    select hash, trade_logs, settlement_logs
    from {{ source('raw', 'txs') }}
    where trade_logs + settlement_logs > 0
)

select coalesce(r.hash, l.tx_hash) as tx_hash, l.trades, r.trade_logs, l.settlements, r.settlement_logs
from receipts as r
full outer join logs as l on l.tx_hash = r.hash
where l.tx_hash is null or r.hash is null or l.trades != r.trade_logs or l.settlements != r.settlement_logs
