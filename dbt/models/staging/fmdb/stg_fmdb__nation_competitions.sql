-- FMDB Pro, licensed data: internal use only.
with latest as (
    {{ fmdb_latest('NATION_COMPETITIONS') }}
)
select
    FMDB_ID as fmdb_nation_competition_id,
    RECORD:name::varchar                 as competition_name,
    RECORD:gameType::varchar             as game_type,
    RECORD:type::varchar                 as competition_type,
    RECORD:reputation::int               as reputation,
    RECORD:continent:name::varchar       as continent,
    RECORD:extinct::boolean              as extinct,
    LOADED_AT as valid_from
from latest
where {{ fmdb_not_female('RECORD:gameType::varchar') }}
