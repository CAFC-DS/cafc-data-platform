/*
  stg_reep__redirects_current
  ---------------------------
  One row per Reep id that is currently redirected (merged into another id),
  with the id it finally resolves to. Chains are followed to the end
  (A -> B -> C gives A -> C).

  final_id is NULL (the id is unresolvable and its bridges are dropped, never
  guessed) when:
    - a from_id has more than one current to_id (ambiguous), or the chain runs
      into such an id;
    - the chain is a cycle (A -> B -> A);
    - the chain is longer than 10 hops. The recursion is bounded at 10 as a
      cycle guard; a real merge chain is expected to be 1-2 hops. The
      not_null (warn) test on final_id surfaces any of these cases.
*/

with recursive

redirects as (
    -- Self-redirects (from_id = to_id) are dropped up front: they are no-ops,
    -- and kept they would make the id look redirected-but-unresolvable.
    select t.from_id, t.to_id
    from {{ source('reep', 'REDIRECTS') }} as t
    where {{ reep_present('t', 'REDIRECTS', ['FROM_ID', 'TO_ID']) }}
      and t.from_id <> t.to_id
),

ambiguous as (
    select from_id
    from redirects
    group by from_id
    having count(distinct to_id) > 1
),

edges as (
    select distinct from_id, to_id
    from redirects
    where from_id not in (select from_id from ambiguous)
),

chain (start_id, current_id, hops) as (
    select from_id, to_id, 1
    from edges
    union all
    select c.start_id, e.to_id, c.hops + 1
    from chain as c
    join edges as e
      on e.from_id = c.current_id
    where c.hops < 10
),

resolved as (
    select start_id, current_id as final_id, hops
    from chain
    where current_id not in (select from_id from edges)
      and current_id not in (select from_id from ambiguous)
)

select
    s.from_id,
    r.final_id,
    r.hops
from (select distinct from_id from redirects) as s
left join resolved as r
  on r.start_id = s.from_id
