{{ config(severity='warn', tags=['reep'], enabled=var('reep_enabled', false)) }}
/*
  Lists CAFC players that resolve to more than one Reep player. They get no
  row in int_reep__cafc_player_ids; this warns so they can be reviewed
  (likely a wrong IMPECT link in CORE or a Reep duplicate).
*/

select *
from {{ ref('int_reep__cafc_conflicts') }}
where conflict_type = 'cafc_to_many_reep'
