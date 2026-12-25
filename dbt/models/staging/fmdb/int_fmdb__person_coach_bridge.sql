-- FMDB Pro, licensed data: internal use only.
-- FMDB person <-> IMPECT coach on normalised name + date of birth, one-to-one only.
with fm as (
    select fmdb_person_id, birth_date, {{ fmdb_name_key('person_name') }} as name_key
    from {{ ref('stg_fmdb__persons') }}
    where birth_date is not null
), im as (
    -- One row per coach (stg_impect__coaches is per coach x iteration). Men's game =
    -- seen in a men's IMPECT iteration, not the coach's own gender (see
    -- int_reep__coach_provider_ids: women coach men's teams).
    select distinct to_varchar(c.impect_coach_id) as impect_coach_id, c.birth_date,
           {{ fmdb_name_key('c.full_name') }} as name_key
    from {{ ref('stg_impect__coaches') }} as c
    join {{ source('impect', 'ITERATIONS') }} as i on i.id = c.iteration_id
    where c.birth_date is not null and i."COMPETITION.GENDER" = 'MALE'
), pairs as (
    select fm.fmdb_person_id, im.impect_coach_id
    from fm join im on im.name_key = fm.name_key and im.birth_date = fm.birth_date
    where fm.name_key <> ''
)
select fmdb_person_id, impect_coach_id
from pairs
qualify count(*) over (partition by fmdb_person_id) = 1
    and count(*) over (partition by impect_coach_id) = 1
