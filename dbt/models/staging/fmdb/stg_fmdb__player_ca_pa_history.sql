-- FMDB Pro, licensed data: internal use only.
-- HISTORICAL_VALUES.values (date -> attributes) flattened to CA/PA per date.
-- FMDB_ID is 'players_<id>'; the bare player id is RECORD:typeId.
with latest as (
    {{ fmdb_latest('HISTORICAL_VALUES') }}
)
select
    l.RECORD:typeId::varchar                  as fmdb_player_id,
    try_to_date(f.key)                        as value_date,
    f.value:currentAbility::int               as current_ability,
    f.value:potentialAbility::int             as potential_ability,
    f.value:recommendedCurrentAbility::int    as recommended_current_ability
from latest l
join {{ ref('stg_fmdb__players') }} m on m.fmdb_player_id = l.RECORD:typeId::varchar
, lateral flatten(input => l.RECORD:values) f
where f.value:currentAbility is not null or f.value:potentialAbility is not null
