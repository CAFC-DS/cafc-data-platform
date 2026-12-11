-- FMDB Pro, licensed data: internal use only.
-- Club wage history entries (latest club version). FMDB often leaves this null;
-- the entry is kept whole in `entry` alongside the common fields.
with latest as (
    {{ fmdb_latest('CLUBS') }}
)
select
    l.FMDB_ID                                         as fmdb_club_id,
    f.index                                           as item_index,
    coalesce(f.value:year::int, try_to_number(f.key)) as wage_year,
    {{ fmdb_gbp('coalesce(f.value:amount, f.value:wageBill, f.value)') }} as wage_bill_gbp,
    f.value                                           as entry
from latest l
join {{ ref('stg_fmdb__clubs') }} c on c.fmdb_club_id = l.FMDB_ID
, lateral flatten(input => l.RECORD:wageHistory) f
