{% macro restore_recruitment_app_select(relation) -%}
    {# Restore the two existing production grants only. COPY GRANTS handles
       replacements without revoking other readers; this also handles missing
       permissions and first creation. Never grant on dev or CI relations. #}
    {%- if target.name == 'prod'
          and relation.database | upper == 'CAFC_DB'
          and relation.schema | upper == 'CORE'
          and relation.identifier | upper in ['CORE_SQUADS', 'CORE_SQUAD_ITERATION_KPIS'] -%}
        grant select on table {{ relation }} to role APP_ROLE
    {%- else -%}
        select 1
    {%- endif -%}
{%- endmacro %}
