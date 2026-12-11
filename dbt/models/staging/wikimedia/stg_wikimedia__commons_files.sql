/*
  stg_wikimedia__commons_files
  ----------------------------
  Latest Commons imageinfo per file, flattened. artist and credit arrive as
  HTML (links, spans) and are stripped to text. photo_date is the leading
  YYYY-MM-DD (or YYYY) of extmetadata DateTimeOriginal, falling back to
  DateTime; NULL when neither parses.
*/

with latest as (
    select file_name, record
    from {{ source('wikimedia', 'COMMONS_FILES') }}
    qualify row_number() over (partition by file_name order by loaded_at desc) = 1
),

flat as (
    select
        file_name,
        record:url::string as image_url,
        record:descriptionurl::string as description_url,
        record:width::number as width,
        record:height::number as height,
        record:mime::string as mime,
        record:extmetadata:LicenseShortName:value::string as license_short_name,
        record:extmetadata:LicenseUrl:value::string as license_url,
        trim(regexp_replace(record:extmetadata:Artist:value::string, '<[^>]+>', '')) as artist,
        trim(regexp_replace(record:extmetadata:Credit:value::string, '<[^>]+>', '')) as credit,
        record:extmetadata:AttributionRequired:value::string as attribution_required,
        record:extmetadata:DateTimeOriginal:value::string as date_original_raw,
        record:extmetadata:DateTime:value::string as date_raw
    from latest
)

select
    file_name,
    image_url,
    description_url,
    width,
    height,
    mime,
    license_short_name,
    license_url,
    artist,
    credit,
    attribution_required,
    -- each candidate parsed on its own, so an unparseable DateTimeOriginal
    -- falls back to DateTime
    coalesce(
        try_to_date(regexp_substr(date_original_raw, '^\\d{4}-\\d{2}-\\d{2}')),
        try_to_date(regexp_substr(date_original_raw, '^\\d{4}') || '-01-01'),
        try_to_date(regexp_substr(date_raw, '^\\d{4}-\\d{2}-\\d{2}')),
        try_to_date(regexp_substr(date_raw, '^\\d{4}') || '-01-01')
    ) as photo_date
from flat
