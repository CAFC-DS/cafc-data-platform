-- One row per (match_id, player_id) in stg_skillcorner__gi_player_possessions.
select match_id, player_id, count(*) as n
from {{ ref('stg_skillcorner__gi_player_possessions') }}
group by match_id, player_id
having count(*) > 1
