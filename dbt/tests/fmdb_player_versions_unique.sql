{{ config(enabled=var('fmdb_enabled', false), tags=['fmdb']) }}
-- One row per (player, version load time) in stg_fmdb__player_versions.
select fmdb_player_id, valid_from, count(*) as n
from {{ ref('stg_fmdb__player_versions') }}
group by 1, 2
having count(*) > 1
