/*
  int_cafc_player_photos
  ---------------------
  One free-licensed photo reference per CAFC player. Chain: CAFC player ->
  Reep id (int_reep__cafc_player_ids) -> current Wikidata QID (OVERLAY_LINKS,
  not removed) -> current P18 file(s) (ENTITY_IMAGES minus later removals) ->
  Commons licence data (free licences only, no NC/ND). A player whose QID lists several images gets the one
  with the newest photo_date, then the first file name. A file with no stored
  Commons record, or a non-free licence, is not shown. Image files are not
  stored; thumbnail_url is a Commons redirect that serves a 400px render.
*/

with qids as (
    select
        ids.cafc_player_id,
        o.qid
    from {{ ref('int_reep__cafc_player_ids') }} as ids
    join {{ source('reep', 'OVERLAY_LINKS') }} as o
      on o.reep_id = ids.reep_id
    where o.entity_type = 'player'
      and o.qid is not null
      and {{ reep_present('o', 'OVERLAY_LINKS', ['REEP_ID', 'QID']) }}
),

current_images as (
    select i.qid, i.file_name
    from {{ source('wikimedia', 'ENTITY_IMAGES') }} as i
    where i.property = 'P18'
      and not exists (
          select 1
          from {{ source('wikimedia', 'ENTITY_IMAGE_REMOVALS') }} as r
          where r.qid = i.qid
            and r.property = i.property
            and r.file_name = i.file_name
            and r.loaded_at > i.loaded_at
      )
),

candidates as (
    select
        q.cafc_player_id,
        q.qid,
        f.file_name,
        f.image_url,
        f.description_url,
        f.width,
        f.height,
        f.license_short_name,
        f.license_url,
        f.artist,
        f.attribution_required,
        f.photo_date
    from qids as q
    join current_images as ci
      on ci.qid = q.qid
    join {{ ref('stg_wikimedia__commons_files') }} as f
      on f.file_name = ci.file_name
    where {{ wikimedia_free_licence('f.license_short_name') }}
)

select
    cafc_player_id,
    qid,
    file_name,
    image_url,
    -- file name URL-encoded: % first, then space -> _, then the characters that
    -- would break the query string or path
    'https://commons.wikimedia.org/wiki/Special:FilePath/'
        || replace(replace(replace(replace(replace(replace(replace(
               file_name, '%', '%25'), ' ', '_'), '?', '%3F'), '&', '%26'),
               '+', '%2B'), '"', '%22'), '#', '%23')
        || '?width=400' as thumbnail_url,
    description_url,
    width,
    height,
    license_short_name,
    license_url,
    artist,
    attribution_required,
    photo_date,
    'Photo: ' || coalesce(nullif(artist, ''), 'unknown author') || ', '
        || license_short_name || ', via Wikimedia Commons' as credit_line
from candidates
qualify row_number() over (
    partition by cafc_player_id
    order by photo_date desc nulls last, file_name
) = 1
