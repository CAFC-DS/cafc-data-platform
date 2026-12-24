-- One row per (match_id) in stg_skillcorner__matches.
select match_id, count(*) as n
from {{ ref('stg_skillcorner__matches') }}
group by match_id
having count(*) > 1
