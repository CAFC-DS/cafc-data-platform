-- FMDB Pro, licensed data: internal use only.
-- One row per player, season, team and competition (latest version).
with latest as (
    {{ fmdb_latest('PLAYER_APPEARANCES') }}
)
select
    l.FMDB_ID                                     as fmdb_appearance_id,
    l.RECORD:playerId::varchar                    as fmdb_player_id,
    l.RECORD:season::varchar                      as season,
    l.RECORD:teamName::varchar                    as team_name,
    l.RECORD:competitionName::varchar             as competition_name,
    l.RECORD:competitionType::varchar             as competition_type,
    try_to_date(l.RECORD:startDate::varchar)      as start_date,
    try_to_date(l.RECORD:endDate::varchar)        as end_date,
    l.RECORD:appearances::int                     as appearances,
    l.RECORD:starts::int                          as starts,
    l.RECORD:minutesPlayed::int                   as minutes_played,
    l.RECORD:goals::int                           as goals,
    l.RECORD:assists::int                         as assists,
    l.RECORD:yellowCards::int                     as yellow_cards,
    l.RECORD:redCards::int                        as red_cards,
    l.RECORD:matches                              as matches
from latest l
join {{ ref('stg_fmdb__players') }} m on m.fmdb_player_id = l.RECORD:playerId::varchar
