-- Gold: середні зріст і вага за sport, medal, sex, country_noc.
-- Логіка та групування такі самі, як у Частині 2, щоб результати можна було порівняти.

with bio as (
    select athlete_id, sex, height_cm, weight_kg
    from {{ ref('athlete_bio') }}
    where is_valid_measurements
),

results as (
    select
        athlete_id,
        sport,
        coalesce(medal, 'No medal') as medal,
        country_noc
    from {{ ref('athlete_event_results') }}
)

select
    results.sport,
    results.medal,
    bio.sex,
    results.country_noc,
    avg(bio.height_cm) as avg_height,
    avg(bio.weight_kg) as avg_weight,
    count(*) as athletes
from results
inner join bio on results.athlete_id = bio.athlete_id
group by results.sport, results.medal, bio.sex, results.country_noc
