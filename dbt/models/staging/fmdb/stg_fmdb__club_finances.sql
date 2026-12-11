-- FMDB Pro, licensed data: internal use only.
-- Club finance snapshots (latest club version).
with latest as (
    {{ fmdb_latest('CLUBS') }}
)
select
    l.FMDB_ID                                         as fmdb_club_id,
    try_to_date(f.value:snapshotDate::varchar)        as snapshot_date,
    {{ fmdb_gbp('f.value:cash') }}                    as cash_gbp,
    {{ fmdb_gbp('f.value:transferBudget') }}          as transfer_budget_gbp,
    {{ fmdb_gbp('f.value:wageBudget') }}              as wage_budget_gbp,
    {{ fmdb_gbp('f.value:maxPlayerWage') }}           as max_player_wage_gbp,
    {{ fmdb_gbp('f.value:previousTurnover') }}        as previous_turnover_gbp,
    {{ fmdb_gbp('f.value:previousProfit') }}          as previous_profit_gbp
from latest l
join {{ ref('stg_fmdb__clubs') }} c on c.fmdb_club_id = l.FMDB_ID
, lateral flatten(input => l.RECORD:finances) f
