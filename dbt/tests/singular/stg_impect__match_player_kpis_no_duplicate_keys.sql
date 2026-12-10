/*
  A (player, match, KPI, squad, position) appears once in stg_impect__match_player_kpis.
  Guards the union of MATCH_PLAYER_KPIS and CHAMPIONSHIP_PLAYER_KPIS: a match in
  both tables must come from the new table only, or core_player_fixture_kpis's
  MERGE sees duplicate keys.
*/

select
    impect_player_id,
    impect_match_id,
    impect_kpi_id,
    impect_squad_id,
    position_code,
    count(*) as n
from {{ ref('stg_impect__match_player_kpis') }}
group by 1, 2, 3, 4, 5
having count(*) > 1
