-- Accounts that send transactions for a solver: its own address, plus accounts seen calling the solver's address with a
-- settlement (some solvers are contracts, or accounts with delegated code, driven by separate submitter accounts).
select distinct solver, account
from (
    select solver, solver as account from {{ ref('stg_winning_solutions') }}
    union all
    select to_address as solver, from_address as account
    from {{ source('raw', 'txs') }}
    where (settlement_logs > 0 or auction_id is not null)
        and to_address in (select solver from {{ ref('stg_winning_solutions') }})
)
