{#
  wikimedia_free_licence(col)
  Predicate: the Commons LicenseShortName in `col` is a free licence we may show:
  CC0, CC BY, CC BY-SA, Public domain or GFDL, and not a NonCommercial (NC) or
  NoDerivatives (ND) variant (CC BY-NC, CC BY-ND, CC BY-NC-SA, ...). Spec: free
  licences only. Single definition, used by int_cafc_player_photos (filter) and
  tests/wikimedia_photo_free_licence.sql (guard on the model's output).
#}
{% macro wikimedia_free_licence(col) -%}
    (regexp_like({{ col }}, '^(CC0|CC BY|CC BY-SA|Public domain|GFDL).*', 'i')
     and not regexp_like({{ col }}, '.*\\b(NC|ND)\\b.*', 'i'))
{%- endmacro %}
