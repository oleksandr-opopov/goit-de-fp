-- Singular test: середня вага в кожній групі gold має бути в межах 30–200 кг.
-- Тест повертає порушення; якщо рядків немає, тест проходить.

select *
from {{ ref('athlete_avg_stats') }}
where avg_weight < 30 or avg_weight > 200
