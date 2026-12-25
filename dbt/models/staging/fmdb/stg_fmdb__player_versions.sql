-- FMDB Pro, licensed data: internal use only.
-- One row per stored version of a men's player (a version is written only when
-- the record changed). valid_to is the next version's load time; null = current.
with versions as (
    {{ fmdb_versions('PLAYERS') }}
)
select

    FMDB_ID                                                     as fmdb_player_id,
    coalesce(RECORD:fullName::varchar, RECORD:name::varchar)    as full_name,
    coalesce(RECORD:commonName::varchar, RECORD:name::varchar)  as common_name,
    try_to_date(left(RECORD:dateOfBirth::varchar, 10))          as birth_date,
    RECORD:country:name::varchar                                as nationality,
    RECORD:secondCountry:name::varchar                          as second_nationality,
    RECORD:basedClub:id::varchar                                as based_club_fmdb_id,
    RECORD:basedClub:name::varchar                              as based_club_name,
    RECORD:clubCompetition:id::varchar                          as club_competition_fmdb_id,
    RECORD:clubCompetition:name::varchar                        as club_competition_name,
    RECORD:clubCompetitionTier::int                             as club_competition_tier,
    RECORD:position::varchar                                    as position,
    RECORD:bestPosition::varchar                                as best_position,
    RECORD:bestRole::varchar                                    as best_role,
    RECORD:currentAbility::int                                  as current_ability,
    RECORD:potentialAbility::int                                as potential_ability,
    RECORD:preferredFoot::varchar                               as preferred_foot,
    RECORD:height::int                                          as height_cm,
    {{ fmdb_gbp('RECORD:currentWage') }}                        as wage_gbp_per_week,
    {{ fmdb_gbp('RECORD:currentWageMin') }}                     as wage_min_gbp,
    {{ fmdb_gbp('RECORD:currentWageMax') }}                     as wage_max_gbp,
    try_to_date(RECORD:permanentClubContract:dateFrom::varchar) as contract_start,
    try_to_date(RECORD:permanentClubContract:dateTo::varchar)   as contract_end,
    RECORD:permanentClubContract:yearsLeft::float               as contract_years_left,
    coalesce(RECORD:tags:onLoan::boolean, false)                as on_loan,
    RECORD:loanClub:id::varchar                                 as loan_club_fmdb_id,
    RECORD:gbe:status::varchar                                  as gbe_status,
    RECORD:gbe:exemptionReason::varchar                         as gbe_exemption_reason,
    RECORD:gbe:qualified::boolean                               as gbe_qualified,
    RECORD:gbe:accuracy:level::varchar                          as gbe_accuracy_level,
    RECORD:gbe:detail:status:totalPoints::int                   as gbe_points,
    RECORD:gbe:detail:status:maxPoints::int                     as gbe_max_points,
    RECORD:gbe:detail:status:pointsBreakdown                    as gbe_points_breakdown,
    RECORD:clubsCompetitionGBEBand::int                         as club_competition_gbe_band,
    RECORD:esc:status::varchar                                  as esc_status,
    RECORD:esc:eligible::boolean                                as esc_eligible,
    RECORD:esc:youthPlayer::boolean                             as esc_youth_player,
    RECORD:esc:reason::varchar                                  as esc_reason,
    RECORD:esc:criteria                                         as esc_criteria,
    RECORD:isEUCitizen::boolean                                 as is_eu_citizen,
    RECORD:thirdCountry:name::varchar                           as third_nationality,
    RECORD:declaredNation:name::varchar                         as declared_nation,
    {{ fmdb_gbp('RECORD:estimatedPlayerValues:guidelineWage') }} as guideline_wage_gbp,
    {{ fmdb_gbp('RECORD:estimatedPlayerValues:askingPrice') }}  as asking_price_gbp,
    {{ fmdb_gbp('RECORD:estimatedPlayerValues:baseValue') }}    as base_value_gbp,
    RECORD:homegrownStatus::boolean                             as homegrown,
    RECORD:tags:hotProspect::boolean                            as hot_prospect,
    nullif(trim(RECORD:externalIds:hudlWyscoutId::varchar), '') as wyscout_id,
    to_timestamp_ntz(RECORD:updated::number / 1000)             as fmdb_updated_at,
    valid_from,
    valid_to
from versions
{% if not var('include_womens_competitions', false) %}
where RECORD:sex::varchar = 'Male'
{% endif %}
