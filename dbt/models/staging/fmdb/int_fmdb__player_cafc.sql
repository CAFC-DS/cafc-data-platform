-- FMDB Pro, licensed data: internal use only.
-- FMDB player -> CAFC player, from the identity links the fmdb linker wrote.
select
    i.SOURCE_PLAYER_ID                           as fmdb_player_id,
    i.CAFC_PLAYER_ID                             as cafc_player_id,
    i.SOURCE_CONTEXT                             as link_method,
    i.MATCH_CONFIDENCE                           as match_confidence
from {{ source('core', 'PLAYER_IDENTITIES') }} i
join {{ ref('stg_fmdb__players') }} p on p.fmdb_player_id = i.SOURCE_PLAYER_ID
where i.SOURCE_SYSTEM = 'FMDB'
