{#
  reep_stamp_order(col)
  Sortable form of a Reep release stamp ('2026-11-23.1'): the date, a dot, then
  the release number left-padded to 10 digits, so '2026-11-23.10' sorts after
  '2026-11-23.9'. Same transformation as python/extract/reep/store.py::_stamp_order;
  compare stamps only through this macro, never as raw strings.
#}
{% macro reep_stamp_order(col) -%}
    (split_part({{ col }}, '.', 1) || '.' || lpad(split_part({{ col }}, '.', 2), 10, '0'))
{%- endmacro %}
