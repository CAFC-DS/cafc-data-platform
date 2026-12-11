-- FMDB Pro, licensed data: internal use only.
-- Latest version per men's player.
select * exclude (valid_to)
from {{ ref('stg_fmdb__player_versions') }}
where valid_to is null
