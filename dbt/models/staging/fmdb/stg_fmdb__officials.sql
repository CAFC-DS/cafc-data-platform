-- FMDB Pro, licensed data: internal use only.
with latest as (
    {{ fmdb_latest('OFFICIALS') }}
)
select
    FMDB_ID as fmdb_official_id,
    RECORD:name::varchar                 as official_name,
    try_to_date(left(RECORD:dateOfBirth::varchar, 10)) as birth_date,
    RECORD:yearOfBirth::int              as year_of_birth,
    RECORD:country:name::varchar         as country,
    RECORD:category::varchar             as category,
    RECORD:fifaOfficial::boolean         as fifa_official,
    RECORD:currentAbility::int           as current_ability,
    RECORD:potentialAbility::int         as potential_ability,
    RECORD:reputation::int               as reputation,
    RECORD:clubCompetitions              as club_competitions,
    LOADED_AT as valid_from
from latest
