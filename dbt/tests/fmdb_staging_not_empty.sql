{{ config(enabled=var('fmdb_enabled', false), tags=['fmdb']) }}
-- A join on the wrong id silently empties a model; fail if any of these has no rows.
{% set models = ['stg_fmdb__players', 'stg_fmdb__player_ca_pa_history', 'stg_fmdb__player_appearances',
                 'stg_fmdb__clubs', 'stg_fmdb__persons', 'int_fmdb__club_squad_bridge'] %}
{% for m in models %}
select '{{ m }}' as empty_model where not exists (select 1 from {{ ref(m) }})
{% if not loop.last %}union all{% endif %}
{% endfor %}
