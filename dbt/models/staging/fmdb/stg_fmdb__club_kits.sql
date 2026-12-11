-- FMDB Pro, licensed data: internal use only.
-- One row per club kit part, with colours and the SVG key; svg is filled where
-- the kits stage has fetched it.
with latest as (
    {{ fmdb_latest('CLUBS') }}
), parts as (
    select
        l.FMDB_ID                                      as fmdb_club_id,
        k.value:id::varchar                            as kit_id,
        k.value:kitType::varchar                       as kit_type,
        k.value:year::int                              as kit_year,
        k.value:clubCompetition:id::varchar            as club_competition_fmdb_id,
        p.key                                          as part,
        p.value:bgColor::varchar                       as bg_color,
        p.value:fgColor::varchar                       as fg_color,
        p.value:trimColor::varchar                     as trim_color,
        regexp_substr(p.value:svg::varchar, '/kit/([^/]+)\\.svg', 1, 1, 'e') as kit_key
    from latest l
    join {{ ref('stg_fmdb__clubs') }} c on c.fmdb_club_id = l.FMDB_ID
    , lateral flatten(input => l.RECORD:kits) k
    , lateral flatten(input => k.value) p
    where p.key in ('shirt', 'shorts', 'socks')
)
select parts.*, kits.SVG as svg
from parts
left join {{ source('fmdb', 'KITS') }} kits on kits.KIT_KEY = parts.kit_key
