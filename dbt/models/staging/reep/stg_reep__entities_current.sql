/*
  stg_reep__entities_current
  --------------------------
  One row per current Reep entity: the ENTITIES version that has not been
  removed since it last appeared (a changed entity gets a REMOVALS row for its
  old ROW_HASH, so exactly one version is present per reep_id).

  - Ids that are currently redirected (merged away) are excluded; their
    bridges are re-pointed at the surviving id in stg_reep__bridges_current.
  - Filtered on the entity's *current* gender: women never pass, blank/NULL
    gender is kept (coaches, matches, stages are mostly blank). An entity
    re-tagged women later drops out here even though its raw rows stay.
  - gender is normalised to lower case, blank -> NULL.
*/

with entities as (
    select t.*
    from {{ source('reep', 'ENTITIES') }} as t
    where {{ reep_present('t', 'ENTITIES', ['REEP_ID', 'ROW_HASH']) }}
)

select
    reep_id,
    entity_type,
    canonical_name,
    lower(nullif(trim(gender), ''))   as gender,
    country,
    first_release
from entities
where coalesce(lower(trim(gender)), '') <> 'women'
  and reep_id not in (select from_id from {{ ref('stg_reep__redirects_current') }})
