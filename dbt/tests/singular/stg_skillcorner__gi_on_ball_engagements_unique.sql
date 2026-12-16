-- One row per (match_id, player_id) in stg_skillcorner__gi_on_ball_engagements.
select match_id, player_id, count(*) as n
from {{ ref('stg_skillcorner__gi_on_ball_engagements') }}
group by match_id, player_id
having count(*) > 1
