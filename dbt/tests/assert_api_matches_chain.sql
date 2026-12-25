-- Every trade is in both places with the same order, addresses and amounts, to the last token atom.
select * from {{ ref('reconciliation') }} where api_status != 'exact'
