-- FMDB Pro, licensed data: internal use only.
-- FMDB person <-> IMPECT coach on normalised name + date of birth, one-to-one only.
with fm as (
    select fmdb_person_id, birth_date, {{ fmdb_name_key('person_name') }} as name_key
    from {{ ref('stg_fmdb__persons') }}
    where birth_date is not null
), im as (
    select impect_coach_id, birth_date, {{ fmdb_name_key('full_name') }} as name_key
    from {{ ref('stg_impect__coaches') }}
    where birth_date is not null and upper(gender) = 'MALE'
), pairs as (
    select fm.fmdb_person_id, im.impect_coach_id
    from fm join im on im.name_key = fm.name_key and im.birth_date = fm.birth_date
    where fm.name_key <> ''
)
select fmdb_person_id, impect_coach_id
from pairs
qualify count(*) over (partition by fmdb_person_id) = 1
    and count(*) over (partition by impect_coach_id) = 1
