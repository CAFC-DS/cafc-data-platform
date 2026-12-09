/*
  core_player_fixture_kpis
  ------------------------
  Per-(player, fixture, KPI, squad, position) values, canonicalised across
  providers. IMPECT logs each KPI once per position a player occupied during
  the match (a player who played CB then RB has that KPI on two rows with
  different position_code and play_duration_seconds), so position_code and
  impect_squad_id are part of the natural grain — NOT (player, fixture, kpi)
  alone, which collides ~1.3M times. Collapsing positions into a single
  per-(player, fixture, kpi) value is deferred to when kpi_definitions (plan
  §2.3) lands, since the correct collapse is per-KPI (sum for additive metrics,
  weighted-mean for rates) and can't be done safely without those rules.

  Materialization: incremental delete+insert by fixture. Every fixture in the
  batch has all its CORE rows deleted and replaced by staging's rows, the way
  the raw loader replaces a match. A MERGE on the natural grain (below) left
  rows behind when a recalculation changed a player's position or squad
  (248 of 14,563 rows on match 245449, 2026-12-09), which double-count in sums.
  The natural grain stays (cafc_player_id, cafc_fixture_id, cafc_kpi_id,
  impect_squad_id, position_code), enforced by core_player_fixture_kpis_unique.
  on_schema_change: append_new_columns (new IMPECT KPI fields auto-added).

  Incremental cursor:
    Process rows loaded in the 7 days before the highest loaded_at in the
    target. The lookback picks up rows whose player or fixture was linked to a
    CAFC id after they were loaded (the inner joins drop them until then);
    re-replacing a fixture is idempotent. IMPECT
    recalculates old matches (all of them in Nov 2026), and the impect-sync
    service re-downloads them, so a cursor on scheduled_at would miss those
    updates; loaded_at catches them at any age. Championship-table rows have
    null loaded_at and are picked up on a full refresh only.

  Provider scope:
    Today only IMPECT, every in-scope league (stg_impect__match_player_kpis:
    MATCH_PLAYER_KPIS plus the older CHAMPIONSHIP_PLAYER_KPIS). When other
    providers come online (Wyscout, Statsbomb), UNION ALL their staging
    models here — the resolution bridges already accept any source_system.

  CAFC_KPI_ID:
    Equal to impect_kpi_id today. Once the kpi_definitions seed lands
    (dbt/seeds/kpi_definitions.csv per plan §2.3), this resolves through
    that seed instead — provider-agnostic surrogate.
*/

{{ config(
    materialized='incremental',
    unique_key='cafc_fixture_id',
    on_schema_change='append_new_columns',
    incremental_strategy='delete+insert'
) }}

with stg as (
    select * from {{ ref('stg_impect__match_player_kpis') }}
),

resolved_player as (
    select * from {{ ref('core_player_id_resolutions') }}
),

resolved_fixture as (
    select * from {{ ref('core_fixture_id_resolutions') }}
),

joined as (
    select
        rp.cafc_player_id,
        rf.cafc_fixture_id,
        stg.impect_kpi_id           as cafc_kpi_id,    -- placeholder; canonicalises via kpi seed later
        stg.kpi_value,
        stg.scheduled_at,
        stg.season,
        stg.iteration_id            as cafc_season_id, -- from core_seasons surrogate
        stg.impect_competition_id   as cafc_competition_id,
        stg.impect_squad_id,
        stg.squad_side,
        stg.position_code,
        stg.play_duration_seconds,
        stg.match_share,
        'IMPECT'                    as source_system,
        stg.impect_player_id        as source_player_id,
        stg.impect_match_id         as source_fixture_id,
        stg.loaded_at
    from stg
    join resolved_player rp
      on  rp.source_system    = 'IMPECT'
      and rp.source_player_id = stg.impect_player_id::varchar
    join resolved_fixture rf
      on  rf.source_system     = 'IMPECT'
      and rf.source_fixture_id = stg.impect_match_id::varchar

    {% if is_incremental() %}
    where stg.loaded_at > (
        select dateadd(day, -7, coalesce(max(loaded_at), '1900-01-01'::timestamp_ntz))
        from {{ this }}
    )
    {% endif %}
)

select * from joined
