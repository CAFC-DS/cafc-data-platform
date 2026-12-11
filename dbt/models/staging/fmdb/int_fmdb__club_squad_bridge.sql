-- FMDB Pro, licensed data: internal use only.
-- FMDB club <-> CAFC squad on Wyscout id, one-to-one only. Read by the kits stage
-- (FMDB_CLUB_ID) to pick which clubs' kits to fetch.
with pairs as (
    select c.fmdb_club_id, s.cafc_squad_id, s.impect_squad_id
    from {{ ref('stg_fmdb__clubs') }} c
    join {{ ref('core_squads') }} s on to_varchar(s.wyscout_id) = c.wyscout_id
    where c.wyscout_id is not null
)
select fmdb_club_id, cafc_squad_id, impect_squad_id
from pairs
qualify count(*) over (partition by fmdb_club_id) = 1
    and count(*) over (partition by cafc_squad_id) = 1
