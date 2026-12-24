-- Silver: біографії спортсменів з останнього завантаження.
-- Типізація і очищення без втрати сирих значень: bronze не змінюється.
-- Рядки з некоректними вимірами не видаляються, а позначаються is_valid_measurements.
-- Gold відбирає лише позначені як валідні.

with latest as (
    select distinct *
    from {{ source('bronze', 'athlete_bio') }}
    where _loaded_at = (select max(_loaded_at) from {{ source('bronze', 'athlete_bio') }})
),

typed as (
    select
        try_cast(athlete_id as bigint) as athlete_id,
        nullif(trim(name), '') as name,
        nullif(trim(sex), '') as sex,
        nullif(trim(country), '') as country,
        nullif(trim(country_noc), '') as country_noc,
        -- Пробіли всередині числа прибираються ('124, 131' -> '124,131'), кома стає крапкою ('124,131' -> 124.131).
        -- Некоректне значення після цього стає null.
        try_cast(replace(regexp_replace(trim(height), '\s', '', 'g'), ',', '.') as double) as height_cm,
        try_cast(replace(regexp_replace(trim(weight), '\s', '', 'g'), ',', '.') as double) as weight_kg
    from latest
)

select
    *,
    coalesce(height_cm > 0, false) as has_valid_height,
    -- Межі 30–200 кг відсіюють помилки введення (наприклад, 25 або 158160 кг).
    coalesce(weight_kg between 30 and 200, false) as has_valid_weight,
    coalesce(height_cm > 0, false) and coalesce(weight_kg between 30 and 200, false) as is_valid_measurements
from typed
