-- FMDB Pro, licensed data: internal use only.
-- Job history per person (latest version).
with latest as (
    {{ fmdb_latest('PERSONS') }}
)
select
    l.FMDB_ID                                    as fmdb_person_id,
    h.index                                      as item_index,
    h.value:job::varchar                         as job,
    h.value:club:id::varchar                     as club_fmdb_id,
    h.value:club:name::varchar                   as club_name,
    h.value:nation:name::varchar                 as nation,
    try_to_date(h.value:dateJoined::varchar)     as date_joined,
    try_to_date(h.value:dateDeparted::varchar)   as date_departed
from latest l
join {{ ref('stg_fmdb__persons') }} p on p.fmdb_person_id = l.FMDB_ID
, lateral flatten(input => l.RECORD:history) h
