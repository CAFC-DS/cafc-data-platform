-- One row per (match_id, player_id) in stg_skillcorner__gi_passes.
select match_id, player_id, count(*) as n
from {{ ref('stg_skillcorner__gi_passes') }}
group by match_id, player_id
having count(*) > 1
