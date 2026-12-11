-- FMDB Pro, licensed data: internal use only.
-- Latest version per person (coaches and staff). Kept when based at a men's
-- club, or with no club and a latest history club that is a men's club.
with latest as (
    {{ fmdb_latest('PERSONS') }}
), last_club as (
    select l.FMDB_ID, h.value:club:id::varchar as club_id
    from latest l, lateral flatten(input => l.RECORD:history) h
    where h.value:club:id is not null
    qualify row_number() over (partition by l.FMDB_ID
        order by try_to_date(h.value:dateJoined::varchar) desc nulls last, h.index) = 1
)
select
    l.FMDB_ID                                                   as fmdb_person_id,
    coalesce(l.RECORD:commonName::varchar, l.RECORD:name::varchar) as person_name,
    l.RECORD:firstName::varchar                                 as first_name,
    l.RECORD:secondName::varchar                                as second_name,
    try_to_date(left(l.RECORD:dateOfBirth::varchar, 10))        as birth_date,
    l.RECORD:country:name::varchar                              as nationality,
    l.RECORD:currentJob::varchar                                as current_job,
    l.RECORD:basedClub:id::varchar                              as based_club_fmdb_id,
    l.RECORD:basedClub:name::varchar                            as based_club_name,
    l.RECORD:qualification::varchar                             as qualification,
    l.RECORD:coachingStyle::varchar                             as coaching_style,
    l.RECORD:currentAbility::int                                as current_ability,
    l.RECORD:potentialAbility::int                              as potential_ability,
    {{ fmdb_gbp('l.RECORD:currentWage') }}                      as wage_gbp_per_week,
    try_to_date(l.RECORD:permanentClubContract:dateFrom::varchar) as contract_start,
    try_to_date(l.RECORD:permanentClubContract:dateTo::varchar) as contract_end,
    l.RECORD:gbe:status::varchar                                as gbe_status,
    l.RECORD:gbe:headCoachStatus:status::varchar                as gbe_head_coach_status,
    l.RECORD:coaching                                           as coaching,
    l.RECORD:tactics                                            as tactics,
    l.RECORD:management                                         as management,
    l.LOADED_AT                                                 as valid_from
from latest l
left join last_club lc on lc.FMDB_ID = l.FMDB_ID
{% if not var('include_womens_competitions', false) %}
where coalesce(l.RECORD:basedClub:id::varchar, lc.club_id) is null
   or exists (select 1 from {{ ref('stg_fmdb__clubs') }} c
              where c.fmdb_club_id = coalesce(l.RECORD:basedClub:id::varchar, lc.club_id))
{% endif %}
