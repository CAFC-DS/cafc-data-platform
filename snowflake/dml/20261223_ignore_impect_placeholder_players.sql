-- Ignore IMPECT placeholder players (Trialist / Dummy records).
-- Run by a person with write access, after PR #29 is merged and dbt has run.
-- Reversible: nothing is deleted. To undo, set STATUS back or delete these hold rows.

-- 0. Preview: how many IMPECT ids this will mark (expect about 2,985).
select count(distinct ID)
from CAFC_DB.IMPECT_RAW.PLAYERS
where regexp_like(lower(coalesce(COMMONNAME,'') || ' ' || coalesce(FIRSTNAME,'') || ' ' || coalesce(LASTNAME,'')),
                  '.*\\b(trialist|dummy)\\b.*');

-- 1. Mark every placeholder IMPECT id as IGNORED. core_player_id_resolutions
--    then resolves them to nobody, so their minutes leave every player stat.
merge into CAFC_DB.CORE.PLAYER_IDENTITY_HOLDS h
using (
    select ID::string as source_player_id,
           COMMONNAME  as source_name
    from CAFC_DB.IMPECT_RAW.PLAYERS
    where regexp_like(lower(coalesce(COMMONNAME,'') || ' ' || coalesce(FIRSTNAME,'') || ' ' || coalesce(LASTNAME,'')),
                      '.*\\b(trialist|dummy)\\b.*')
    qualify row_number() over (partition by ID order by ITERATION_ID desc) = 1
) p
on h.source_system = 'IMPECT' and h.source_player_id = p.source_player_id
when matched then update set
    status = 'IGNORED',
    reason = 'IMPECT placeholder record (Trialist/Dummy), not a real player',
    resolved_at = current_timestamp(),
    resolution_note = 'Discarded 2026-12-23'
when not matched then insert
    (source_system, source_player_id, source_name, reason, status, created_by, created_at, resolved_at, resolution_note)
values
    ('IMPECT', p.source_player_id, p.source_name,
     'IMPECT placeholder record (Trialist/Dummy), not a real player',
     'IGNORED', current_user(), current_timestamp(), current_timestamp(), 'Discarded 2026-12-23');

-- 2. Mark the CAFC players that exist only because of a placeholder as inactive.
--    Skips any CAFC player that also has a real (non-placeholder) link or a manual override.
update CAFC_DB.CORE.PLAYERS
set is_active = false, updated_at = current_timestamp()
where cafc_player_id in (
    select i.cafc_player_id
    from CAFC_DB.CORE.PLAYER_IDENTITIES i
    group by i.cafc_player_id
    having count_if(not exists (
               select 1 from CAFC_DB.CORE.PLAYER_IDENTITY_HOLDS h
               where h.status = 'IGNORED'
                 and h.source_system = i.source_system
                 and h.source_player_id = i.source_player_id)) = 0
)
and cafc_player_id not in (select cafc_player_id from CAFC_DB.CORE.PLAYER_IDENTITY_OVERRIDES);
