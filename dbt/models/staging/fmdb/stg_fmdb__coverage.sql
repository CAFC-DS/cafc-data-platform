-- FMDB Pro, licensed data: internal use only.
with latest as (
    {{ fmdb_latest('COVERAGE') }}
)
select
    FMDB_ID as fmdb_coverage_id,
    RECORD:gameType::varchar             as game_type,
    RECORD:nation:name::varchar          as nation,
    RECORD:country:name::varchar         as country,
    RECORD:counts:clubCompetitions::int  as club_competitions,
    RECORD:counts:clubs::int             as clubs,
    RECORD:counts:players::int           as players,
    RECORD:counts:persons::int           as persons,
    RECORD:freeAgents:players::int       as free_agent_players,
    LOADED_AT as valid_from
from latest
where {{ fmdb_not_female('RECORD:gameType::varchar') }}
