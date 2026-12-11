-- FMDB Pro, licensed data: internal use only.
-- Latest version per men's club competition.
with latest as (
    {{ fmdb_latest('CLUB_COMPETITIONS') }}
)
select
    FMDB_ID as fmdb_club_competition_id,
    RECORD:name::varchar                 as competition_name,
    RECORD:nameShort::varchar            as competition_name_short,
    RECORD:gameType::varchar             as game_type,
    RECORD:type::varchar                 as competition_type,
    RECORD:tier::int                     as tier,
    RECORD:GBEBand::int                  as gbe_band,
    RECORD:reputation::int               as reputation,
    RECORD:isAmateur::boolean            as is_amateur,
    RECORD:extinct::boolean              as extinct,
    RECORD:registeredClubs::int          as registered_clubs,
    nullif(trim(RECORD:externalIds:hudlWyscoutId::varchar), '') as wyscout_id,
    LOADED_AT as valid_from
from latest
where {{ fmdb_not_female('RECORD:gameType::varchar') }}
