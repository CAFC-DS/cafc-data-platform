{{ config(tags=['reep'], enabled=var('reep_enabled', false)) }}
/*
  Fails (returns rows) for any player photo in int_cafc_player_photos whose
  licence is not free. Two independent checks so a regression in the model's
  filter (or the shared macro) is caught rather than echoed:
    1. the shared macro wikimedia_free_licence applied to the model's output;
    2. a literal NonCommercial/NoDerivatives check that does not use the macro.
*/

select cafc_player_id, file_name, license_short_name
from {{ ref('int_cafc_player_photos') }}
where not {{ wikimedia_free_licence('license_short_name') }}
   or license_short_name is null
   or regexp_like(license_short_name, '.*(^|[^A-Za-z])(NC|ND)([^A-Za-z]|$).*', 'i')
