-- FMDB Pro, licensed data: internal use only.
with latest as (
    {{ fmdb_latest('STADIUMS') }}
)
select
    FMDB_ID as fmdb_stadium_id,
    RECORD:name::varchar                 as stadium_name,
    RECORD:city::varchar                 as city,
    RECORD:capacity::int                 as capacity,
    RECORD:seatingCapacity::int          as seating_capacity,
    RECORD:latitude::float               as latitude,
    RECORD:longitude::float              as longitude,
    RECORD:pitchLength::int              as pitch_length,
    RECORD:pitchWidth::int               as pitch_width,
    RECORD:pitchSurfaceType::varchar     as pitch_surface_type,
    RECORD:isTrainingGround::boolean     as is_training_ground,
    RECORD:extinct::boolean              as extinct,
    LOADED_AT as valid_from
from latest
