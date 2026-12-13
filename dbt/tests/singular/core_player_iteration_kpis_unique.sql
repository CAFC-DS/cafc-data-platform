/*
  Composite-uniqueness check for core_player_iteration_kpis.
  Fails if any (source_player_id, cafc_season_id, cafc_squad_id, position_code,
  cafc_kpi_id) appears more than once: e.g. an iteration taken from both the
  match-derived and the downloaded source, or a squad/season fan-out.

  Keyed on the IMPECT player id, not cafc_player_id: a CAFC player linked to
  two IMPECT ids (8 players in Dec 2026, a known identity issue that predates
  this model's match-derived source) gets one set of rows per IMPECT id.
*/

select
    source_player_id,
    cafc_season_id,
    cafc_squad_id,
    position_code,
    cafc_kpi_id,
    count(*) as n
from {{ ref('core_player_iteration_kpis') }}
group by 1, 2, 3, 4, 5
having count(*) > 1
