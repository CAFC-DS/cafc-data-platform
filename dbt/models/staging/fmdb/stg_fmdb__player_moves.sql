-- FMDB Pro, licensed data: internal use only.
with latest as (
    {{ fmdb_latest('PLAYERS') }}
)
select
    l.FMDB_ID as fmdb_player_id,
    f.index   as item_index,
    try_to_date(f.value:date::varchar)        as move_date,
    f.value:dateIsEstimate::boolean           as date_is_estimate,
    f.value:isLoan::boolean                   as is_loan,
    f.value:isLoanReturn::boolean             as is_loan_return,
    f.value:fromClub:id::varchar              as from_club_fmdb_id,
    f.value:fromClub:name::varchar            as from_club_name,
    f.value:toClub:id::varchar                as to_club_fmdb_id,
    f.value:toClub:name::varchar              as to_club_name,
    {{ fmdb_gbp('f.value:fee') }}             as fee_gbp,
    f.value:feeIsEstimate::boolean            as fee_is_estimate
from latest l
join {{ ref('stg_fmdb__players') }} m on m.fmdb_player_id = l.FMDB_ID
, lateral flatten(input => l.RECORD:moves) f
