-- One row per (match_id, player_id) in stg_skillcorner__physical_player_match.
select match_id, player_id, count(*) as n
from {{ ref('stg_skillcorner__physical_player_match') }}
group by match_id, player_id
having count(*) > 1
