-- Silver: результати змагань з останнього завантаження, без дублікатів рядків.
-- Дублікати визначаються як повністю однакові рядки (так само, як у Частині 2).

with latest as (
    select distinct *
    from {{ source('bronze', 'athlete_event_results') }}
    where _loaded_at = (select max(_loaded_at) from {{ source('bronze', 'athlete_event_results') }})
)

select
    try_cast(result_id as bigint) as result_id,
    try_cast(athlete_id as bigint) as athlete_id,
    nullif(trim(athlete), '') as athlete_name,
    try_cast(edition_id as bigint) as edition_id,
    nullif(trim(edition), '') as edition,
    nullif(trim(country_noc), '') as country_noc,
    nullif(trim(sport), '') as sport,
    nullif(trim(event), '') as event,
    nullif(trim(medal), '') as medal,
    try_cast(isTeamSport as boolean) as is_team_sport
from latest
