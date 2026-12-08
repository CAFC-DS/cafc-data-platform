-- int_skillcorner__player_bridge is one-to-one: each impect_player_id appears once.
select impect_player_id, count(*) as n
from {{ ref('int_skillcorner__player_bridge') }}
group by impect_player_id
having count(*) > 1
