-- FMDB Pro, licensed data: internal use only.
with latest as (
    {{ fmdb_latest('PLAYERS') }}
)
select
    l.FMDB_ID as fmdb_player_id,
    f.index   as item_index,
    f.value:injuryName::varchar               as injury_name,
    f.value:category::varchar                 as category,
    f.value:classification::varchar           as classification,
    f.value:subClassification::varchar        as sub_classification,
    f.value:seriousness::varchar              as seriousness,
    try_to_date(f.value:dateFrom::varchar)    as date_from,
    try_to_date(f.value:returnDate::varchar)  as return_date,
    f.value:daysInjured::int                  as days_injured
from latest l
join {{ ref('stg_fmdb__players') }} m on m.fmdb_player_id = l.FMDB_ID
, lateral flatten(input => l.RECORD:injuries) f
