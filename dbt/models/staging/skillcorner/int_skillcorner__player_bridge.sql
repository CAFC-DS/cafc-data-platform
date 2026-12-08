/*
  int_skillcorner__player_bridge
  ------------------------------
  SkillCorner player id -> IMPECT player id, from the skill_corner_id IMPECT
  ships on its players. Only one-to-one links are kept: a SkillCorner id seen
  on two IMPECT players (or an IMPECT player carrying two SkillCorner ids
  across iterations) is ambiguous and left out, as data_scoring's
  skillcorner_gi_sync.py::id_map does. Join SkillCorner staging models on
  player_id = skillcorner_player_id.
*/

with pairs as (
    select distinct
        try_to_number(skill_corner_id::varchar) as skillcorner_player_id,
        impect_player_id
    from {{ ref('stg_impect__players') }}
    where skill_corner_id is not null
      and try_to_number(skill_corner_id::varchar) is not null
)

select skillcorner_player_id, impect_player_id
from pairs
qualify count(*) over (partition by skillcorner_player_id) = 1
    and count(*) over (partition by impect_player_id) = 1
