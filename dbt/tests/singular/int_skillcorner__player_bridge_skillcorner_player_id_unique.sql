-- int_skillcorner__player_bridge is one-to-one: each skillcorner_player_id appears once.
select skillcorner_player_id, count(*) as n
from {{ ref('int_skillcorner__player_bridge') }}
group by skillcorner_player_id
having count(*) > 1
