{#
  reep_present(alias, table_name, key_cols)
  Predicate: the raw REEP_RAW row `alias` is currently in force, i.e. no REMOVALS
  row for its natural key was written in a release later than the row's
  FIRST_RELEASE. A key that was removed and later reappeared has a newer row
  (FIRST_RELEASE after the removal), so it counts as present again.

  Mirrors python/extract/reep/store.py::_present_sql exactly: TABLE_NAME is the
  upper-case raw table name and ROW_KEY is OBJECT_CONSTRUCT('<COL>', value, ...)
  over the key columns (plus ROW_HASH for ENTITIES). OBJECT_CONSTRUCT drops NULL
  values on both sides, so a NULL NAMESPACE matches a NULL NAMESPACE.
#}
{% macro reep_present(alias, table_name, key_cols) -%}
    not exists (
        select 1
        from {{ source('reep', 'REMOVALS') }} as r
        where r.table_name = '{{ table_name }}'
          and to_json(r.row_key) = to_json(object_construct(
              {%- for c in key_cols %}
              '{{ c }}', {{ alias }}.{{ c }}{{ "," if not loop.last }}
              {%- endfor %}
          ))
          and {{ reep_stamp_order('r.removed_in_release') }} > {{ reep_stamp_order(alias ~ '.first_release') }}
    )
{%- endmacro %}

{#
  reep_provider_id(provider, namespace=none)
  One provider id per group, or NULL when Reep carries more than one distinct id
  for it (never a guess). Equivalent to
  iff(count(distinct external_id) = 1, any_value(external_id), null) restricted to
  the provider/namespace; max() is used instead of any_value() because the
  CASE yields NULL for other providers' rows. namespace=none matches any namespace.
#}
{% macro reep_provider_id(provider, namespace=none) -%}
    {%- set cond -%}
        provider = '{{ provider }}'{% if namespace is not none %} and namespace = '{{ namespace }}'{% endif %}
    {%- endset -%}
    iff(
        count(distinct case when {{ cond }} then external_id end) = 1,
        max(case when {{ cond }} then external_id end),
        null
    )
{%- endmacro %}
