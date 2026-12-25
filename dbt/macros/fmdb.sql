{#- FMDB staging helpers (models/staging/fmdb). -#}

{#- Latest stored version per FMDB id of a raw FMDB table. -#}
{% macro fmdb_latest(table_name) -%}
    select FMDB_ID, RECORD, LOADED_AT
    from {{ source('fmdb', table_name) }}
    qualify row_number() over (partition by FMDB_ID order by LOADED_AT desc, LOAD_ID desc) = 1
{%- endmacro %}

{#- Every stored version with valid_from / valid_to (null = current). -#}
{% macro fmdb_versions(table_name) -%}
    select
        FMDB_ID,
        RECORD,
        LOADED_AT as valid_from,
        lead(LOADED_AT) over (partition by FMDB_ID order by LOADED_AT, LOAD_ID) as valid_to
    from {{ source('fmdb', table_name) }}
{%- endmacro %}

{#- Money object -> GBP amount. -#}
{% macro fmdb_gbp(expr) -%}
    try_to_number(({{ expr }}):amountGBP::varchar, 18, 2)
{%- endmacro %}

{#- Name key in the spirit of python.identity.matcher.normalize_name (not identical:
    only the letters listed are folded; others such as ß or æ are dropped): lower-case,
    common accents folded, everything but a-z0-9 removed. Use it on both sides of a join. -#}
{% macro fmdb_name_key(expr) -%}
    regexp_replace(
        translate(lower({{ expr }}),
                  'áàâäãåāăąçćčďéèêëēęěğíìîïīıłñńňóòôöõøōőřśšşťúùûüūůűýÿžźżđðþșțėţ',
                  'aaaaaaaaacccdeeeeeeegiiiiiilnnnoooooooorssstuuuuuuuyyzzzddtstet'),
        '[^a-z0-9]', '')
{%- endmacro %}

{#- Men's filter, skipped when include_womens_competitions is on. -#}
{% macro fmdb_not_female(expr) -%}
    {%- if var('include_womens_competitions', false) -%} true
    {%- else -%} coalesce({{ expr }}, '') <> 'Female'
    {%- endif -%}
{%- endmacro %}
