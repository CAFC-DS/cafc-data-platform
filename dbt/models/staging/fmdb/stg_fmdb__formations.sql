-- FMDB Pro, licensed data: internal use only.
with latest as (
    {{ fmdb_latest('FORMATIONS') }}
)
select
    FMDB_ID as fmdb_formation_id,
    RECORD:name::varchar                 as formation_name,
    RECORD:inPossession::boolean         as in_possession,
    RECORD:outOfPossession::boolean      as out_of_possession,
    RECORD:obsolete::boolean             as obsolete,
    LOADED_AT as valid_from
from latest
