/*
  stg_reep__entities_current
  --------------------------
  One row per current Reep entity: the ENTITIES version that has not been
  removed since it last appeared (a changed entity gets a REMOVALS row for its
  old ROW_HASH, so exactly one version is present per reep_id).

  - Ids that are currently redirected (merged away) are excluded; their
    bridges are re-pointed at the surviving id in stg_reep__bridges_current.
  - Filtered on gender: women never pass, blank/NULL gender is kept
    (coaches, matches, stages are mostly blank). Women entities are never
    landed, and when an entity is re-tagged women the loader writes a REMOVALS
    row for its last men's/blank version, so it leaves current state here.
    Its BRIDGES/aliases/overlay rows are not removed in raw; they drop out of
    stg_reep__bridges_current through the inner join to this model. The
    women filter below is a backstop.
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
  and not exists (
      select 1
      from {{ ref('stg_reep__redirects_current') }} as r
      where r.from_id = entities.reep_id
  )
