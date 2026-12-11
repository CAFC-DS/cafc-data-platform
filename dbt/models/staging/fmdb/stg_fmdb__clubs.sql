-- FMDB Pro, licensed data: internal use only.
-- Latest version per men's club.
with latest as (
    {{ fmdb_latest('CLUBS') }}
)
select
    FMDB_ID                                             as fmdb_club_id,
    RECORD:name::varchar                                as club_name,
    RECORD:nameShort::varchar                           as club_name_short,
    RECORD:gameType::varchar                            as game_type,
    RECORD:city::varchar                                as city,
    RECORD:country:name::varchar                        as country,
    RECORD:competition:id::varchar                      as competition_fmdb_id,
    RECORD:competition:name::varchar                    as competition_name,
    RECORD:reputation::int                              as reputation,
    RECORD:professionalStatus::varchar                  as professional_status,
    RECORD:stadium:id::varchar                          as stadium_fmdb_id,
    RECORD:stadium:name::varchar                        as stadium_name,
    RECORD:stadiumAttendanceAverage::int                as attendance_average,
    RECORD:trainingFacilities::int                      as training_facilities,
    RECORD:youth:youthFacilities::int                   as youth_facilities,
    RECORD:youth:youthRecruitment::int                  as youth_recruitment,
    RECORD:currentKit:shirtBgColor::varchar             as shirt_bg_color,
    RECORD:currentKit:shirtFgColor::varchar             as shirt_fg_color,
    RECORD:currentKit:shirtTrimColor::varchar           as shirt_trim_color,
    RECORD:extinct::boolean                             as extinct,
    nullif(trim(RECORD:externalIds:hudlWyscoutId::varchar), '') as wyscout_id,
    to_timestamp_ntz(RECORD:updated::number / 1000)     as fmdb_updated_at,
    LOADED_AT                                           as valid_from
from latest
where {{ fmdb_not_female('RECORD:gameType::varchar') }}
