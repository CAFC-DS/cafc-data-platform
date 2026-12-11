{{ config(tags=['reep'], enabled=var('reep_enabled', false)) }}
/*
  Fails (returns rows) for any player photo whose licence is not a free one:
  CC0, CC BY*, CC BY-SA*, Public domain or GFDL.
*/

select cafc_player_id, file_name, license_short_name
from {{ ref('int_cafc_player_photos') }}
where not regexp_like(license_short_name, '^(CC0|CC BY|CC BY-SA|Public domain|GFDL).*', 'i')
