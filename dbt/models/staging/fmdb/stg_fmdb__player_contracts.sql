-- FMDB Pro, licensed data: internal use only.
with latest as (
    {{ fmdb_latest('PLAYERS') }}
)
select
    l.FMDB_ID as fmdb_player_id,
    f.index   as item_index,
    f.value:club:id::varchar                  as club_fmdb_id,
    f.value:club:name::varchar                as club_name,
    f.value:type::varchar                     as contract_type,
    f.value:job::varchar                      as job,
    f.value:isLoan::boolean                   as is_loan,
    try_to_date(f.value:dateFrom::varchar)    as date_from,
    try_to_date(f.value:dateTo::varchar)      as date_to,
    try_to_date(f.value:dateEnded::varchar)   as date_ended,
    f.value:yearsLeft::float                  as years_left,
    f.value:squadNumber::int                  as squad_number,
    f.value:squadStatus::varchar              as squad_status,
    {{ fmdb_gbp('f.value:wage') }}            as wage_gbp_per_week,
    {{ fmdb_gbp('f.value:buyAmount') }}       as buy_option_gbp,
    f.value:clauses                           as clauses
from latest l
join {{ ref('stg_fmdb__players') }} m on m.fmdb_player_id = l.FMDB_ID
, lateral flatten(input => l.RECORD:clubContracts) f
