/*
  core_player_iteration_kpis
  --------------------------
  Per-(player, season, squad, position, kpi) season values in IMPECT's
  season-KPI scale, for every iteration we hold data for.

  Two sources, chosen per iteration (value_source says which):

    MATCH_KPIS     Built from match-level player KPIs (stg_impect__match_player_kpis,
                   which the weekly impect-sync drain keeps current). Used for every
                   iteration in a live season (var impect_live_seasons, = the
                   sync's SYNC_SEASONS) and for older iterations with no
                   downloaded season rows. IMPECT's season value is the sum of
                   the match values divided by the player's summed match share (full
                   matches played), per (player, squad, position):
                       kpi_value = sum(match kpi_value) / sum(match_share)
                   Checked against IMPECT's /player-kpis for 10 squads in 10
                   26/27 and 2026 competitions (2026-12-13): 99.5-99.9% of values
                   within 1% where both sides cover the same matches. KPIs with no match-level row in any match
                   (season values < 0.02) are absent rather than near-zero.

    IMPECT_SEASON  IMPECT's own season aggregates (stg_impect__iteration_player_kpis),
                   for every other iteration (23/24 to 25/26, 2023 to 2025).
                   The weekly sync no longer downloads these; they are frozen history.

  A derived iteration is only as complete as its match data: matches still in
  the drain backlog are missing from both the sums and the match share.

  This differs from core_player_season_kpis, which keeps raw sums/averages per
  (player, season, competition) without IMPECT's per-position scaling.

  Grain: one row per (cafc_player_id, cafc_season_id, cafc_squad_id,
  position_code, cafc_kpi_id). cafc_squad_id is in the grain because a player
  can play for several squads in one season; position_code because IMPECT
  reports each position a player played separately. A CAFC player linked to
  two IMPECT ids has one set of rows per IMPECT id (source_player_id), so the
  enforced key (core_player_iteration_kpis_unique) uses source_player_id.

  Identity resolution:
    - cafc_player_id via core_player_id_resolutions (honours overrides).
    - cafc_squad_id via core_squads.
    - cafc_season_id via core_seasons.
*/

{{ config(materialized='table') }}

with match_rows as (
    select * from {{ ref('stg_impect__match_player_kpis') }}
),

downloaded_rows as (
    select * from {{ ref('stg_impect__iteration_player_kpis') }}
),

-- Build from match KPIs in live seasons, and in older iterations IMPECT's
-- season download never covered. A finished season we downloaded keeps
-- IMPECT's values even if a few of its matches are in match_rows (Championship
-- 25/26 has 528 of them, loaded only to April).
derived_iterations as (
    select distinct iteration_id
    from match_rows
    where season in ({{ "'" ~ var('impect_live_seasons') | join("', '") ~ "'" }})
       or iteration_id not in (select impect_iteration_id from downloaded_rows)
),

-- One row per (match, player, squad, position) spell: every KPI row of a spell
-- repeats its play duration and match share.
spells as (
    select
        iteration_id, impect_squad_id, impect_player_id, position_code, impect_match_id,
        max(play_duration_seconds) as play_duration_seconds,
        max(match_share)           as match_share
    from match_rows
    where iteration_id in (select iteration_id from derived_iterations)
    group by 1, 2, 3, 4, 5
),

spell_totals as (
    select
        iteration_id, impect_squad_id, impect_player_id, position_code,
        sum(play_duration_seconds) as play_duration_seconds,
        sum(match_share)           as match_share
    from spells
    group by 1, 2, 3, 4
),

kpi_totals as (
    select
        iteration_id, impect_squad_id, impect_player_id, position_code, impect_kpi_id,
        sum(kpi_value) as kpi_total
    from match_rows
    where iteration_id in (select iteration_id from derived_iterations)
    group by 1, 2, 3, 4, 5
),

derived as (
    select
        k.iteration_id                              as impect_iteration_id,
        k.impect_squad_id,
        k.impect_player_id,
        k.position_code,
        s.play_duration_seconds,
        s.match_share,
        k.impect_kpi_id,
        k.kpi_total / nullif(s.match_share, 0)      as kpi_value,
        'MATCH_KPIS'                                as value_source
    from kpi_totals k
    join spell_totals s
      on  s.iteration_id     = k.iteration_id
      and s.impect_squad_id  = k.impect_squad_id
      and s.impect_player_id = k.impect_player_id
      and s.position_code    = k.position_code
),

downloaded as (
    select
        impect_iteration_id,
        impect_squad_id,
        impect_player_id,
        position_code,
        play_duration_seconds,
        match_share,
        impect_kpi_id,
        kpi_value,
        'IMPECT_SEASON'                             as value_source
    from downloaded_rows
    where impect_iteration_id not in (select iteration_id from derived_iterations)
),

stg as (
    select * from derived
    union all
    select * from downloaded
),

players as (
    select source_player_id, cafc_player_id
    from {{ ref('core_player_id_resolutions') }}
    where source_system = 'IMPECT'
),

squads as (
    select cafc_squad_id, impect_squad_id from {{ ref('core_squads') }}
),

seasons as (
    select cafc_season_id, impect_iteration_id from {{ ref('core_seasons') }}
)

select
    pl.cafc_player_id,
    se.cafc_season_id,
    sq.cafc_squad_id,
    stg.impect_kpi_id           as cafc_kpi_id,    -- placeholder until kpi_definitions seed lands
    stg.kpi_value,
    stg.position_code,
    stg.play_duration_seconds,
    stg.match_share,
    stg.value_source,

    stg.impect_player_id        as source_player_id,
    stg.impect_squad_id         as source_squad_id,
    stg.impect_iteration_id     as source_iteration_id,
    'IMPECT'                    as source_system
from stg
join players pl on pl.source_player_id     = stg.impect_player_id::varchar
join squads  sq on sq.impect_squad_id      = stg.impect_squad_id
join seasons se on se.impect_iteration_id  = stg.impect_iteration_id
