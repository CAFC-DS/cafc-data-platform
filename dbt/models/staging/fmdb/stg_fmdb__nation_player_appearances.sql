-- FMDB Pro, licensed data: internal use only.
-- Nation squad periods flattened to (nation, period, player).
with latest as (
    {{ fmdb_latest('NATION_PLAYER_APPEARANCES') }}
)
select
    l.FMDB_ID                                    as fmdb_period_id,
    l.RECORD:nationId::varchar                   as fmdb_nation_id,
    l.RECORD:name::varchar                       as period_name,
    try_to_date(l.RECORD:fromDate::varchar)      as from_date,
    try_to_date(l.RECORD:toDate::varchar)        as to_date,
    coalesce(p.value:id, p.value:playerId, p.value:player:id)::varchar as fmdb_player_id,
    p.value:appearances::int                     as appearances,
    p.value:goals::int                           as goals
from latest l
, lateral flatten(input => l.RECORD:players) p
where {{ fmdb_not_female('l.RECORD:gameType::varchar') }}
