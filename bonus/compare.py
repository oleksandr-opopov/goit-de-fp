"""Порівняння результатів Частини 2 (Spark) і bonus (DuckDB + dbt).

Перевірки:
  1. Кількість рядків у silver athlete_bio і athlete_event_results.
  2. Мультимножина athlete_id у silver results (однакові рядки після дедублікації).
  3. Множина валідних біографій (зріст > 0, вага 30–200 кг).
  4. Gold: кількість груп, сума спортсменів, покриття ключів, спортсмени і середні по кожній групі.
  5. Експортований Parquet у bonus має стільки ж рядків, скільки gold.

Ключі груп нормалізуються однаково з обох боків: видаляються всі символи, крім латиниці й цифр.
Причина: clean_text у Частині 2 видаляв пробіли, дефіси й апострофи, а bonus їх зберігає.

Запуск (з папки bonus, після benchmark.py або після dbt run):
    .venv/bin/python compare.py
Результат пишеться в results/comparison.json. Код виходу 1, якщо будь-яка перевірка не пройшла.
"""
import json
import re
import sys
from collections import Counter
from pathlib import Path

import duckdb

BONUS_DIR = Path(__file__).resolve().parent
PART2_DIR = BONUS_DIR.parent / "part 2"
PART2_SILVER = PART2_DIR / "data" / "silver"
PART2_GOLD = PART2_DIR / "data" / "gold" / "athlete_avg_stats"
WAREHOUSE = BONUS_DIR / "data" / "warehouse.duckdb"
EXPORT = BONUS_DIR / "data" / "export" / "athlete_avg_stats.parquet"
RESULTS_DIR = BONUS_DIR / "results"
TOLERANCE = 1e-9


def norm(value):
    """Нормалізація назви для порівняння: лишаються тільки латиниця і цифри."""
    return None if value is None else re.sub(r"[^A-Za-z0-9]", "", value)


def to_double(value):
    """Те саме, що в Частині 2: кома -> крапка, некоректне значення -> None."""
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return float(value)
    try:
        return float(value.replace(",", "."))
    except ValueError:
        return None


def is_valid(height, weight):
    return height is not None and weight is not None and height > 0 and 30 <= weight <= 200


def check(name, passed, detail):
    return {"name": name, "passed": bool(passed), "detail": detail}


def main() -> int:
    part2 = duckdb.connect()
    bonus = duckdb.connect(str(WAREHOUSE), read_only=True)
    checks = []

    # 1. silver: кількості рядків
    p2_bio = part2.execute(
        f"select athlete_id, height, weight from read_parquet('{PART2_SILVER / 'athlete_bio' / '*.parquet'}')"
    ).fetchall()
    b_bio = bonus.execute("select athlete_id, height_cm, weight_kg, is_valid_measurements from silver.athlete_bio").fetchall()
    checks.append(check("silver athlete_bio: кількість рядків", len(p2_bio) == len(b_bio),
                        f"Частина 2: {len(p2_bio)}, bonus: {len(b_bio)}"))

    p2_res = part2.execute(
        f"select athlete_id from read_parquet('{PART2_SILVER / 'athlete_event_results' / '*.parquet'}')"
    ).fetchall()
    b_res = bonus.execute("select athlete_id from silver.athlete_event_results").fetchall()
    checks.append(check("silver athlete_event_results: кількість рядків", len(p2_res) == len(b_res),
                        f"Частина 2: {len(p2_res)}, bonus: {len(b_res)}"))

    # 2. мультимножина athlete_id у results (після дедублікації)
    p2_counter = Counter(row[0] for row in p2_res)
    b_counter = Counter(row[0] for row in b_res)
    diff = sum(((p2_counter - b_counter) + (b_counter - p2_counter)).values())
    checks.append(check("silver results: мультимножина athlete_id збігається", diff == 0,
                        f"розбіжних рядків: {diff}"))

    # 3. валідні біографії
    p2_valid = {
        row[0] for row in p2_bio if is_valid(to_double(row[1]), to_double(row[2]))
    }
    b_valid = {row[0] for row in b_bio if row[3]}
    mismatch = len(p2_valid ^ b_valid)
    checks.append(check("валідні біографії (зріст > 0, вага 30–200 кг): множини збігаються", mismatch == 0,
                        f"Частина 2: {len(p2_valid)}, bonus: {len(b_valid)}, розбіжних: {mismatch}"))

    # 4. gold
    p2_gold_rows = part2.execute(
        f"select sport, medal, sex, country_noc, athletes, avg_height, avg_weight "
        f"from read_parquet('{PART2_GOLD / '*.parquet'}')"
    ).fetchall()
    b_gold_rows = bonus.execute(
        "select sport, medal, sex, country_noc, athletes, avg_height, avg_weight from gold.athlete_avg_stats"
    ).fetchall()

    def index(rows):
        result, collisions = {}, 0
        for sport, medal, sex, country, athletes, avg_h, avg_w in rows:
            key = (norm(sport), norm(medal), norm(sex), norm(country))
            if key in result:
                collisions += 1
            result[key] = (athletes, avg_h, avg_w)
        return result, collisions

    p2_index, p2_collisions = index(p2_gold_rows)
    b_index, b_collisions = index(b_gold_rows)

    checks.append(check("gold: кількість груп", len(p2_gold_rows) == len(b_gold_rows),
                        f"Частина 2: {len(p2_gold_rows)}, bonus: {len(b_gold_rows)}"))
    p2_total = sum(row[4] for row in p2_gold_rows)
    b_total = sum(row[4] for row in b_gold_rows)
    checks.append(check("gold: сума спортсменів по групах", p2_total == b_total,
                        f"Частина 2: {p2_total}, bonus: {b_total}"))
    only_p2 = len(p2_index.keys() - b_index.keys())
    only_bonus = len(b_index.keys() - p2_index.keys())
    checks.append(check(
        "gold: ключі груп збігаються (без колізій нормалізації)",
        only_p2 == 0 and only_bonus == 0 and p2_collisions == 0 and b_collisions == 0,
        f"тільки в Частині 2: {only_p2}, тільки в bonus: {only_bonus}, колізій: {p2_collisions}/{b_collisions}",
    ))

    common = p2_index.keys() & b_index.keys()
    athletes_mismatch = sum(1 for k in common if p2_index[k][0] != b_index[k][0])
    checks.append(check("gold: кількість спортсменів у кожній групі збігається", athletes_mismatch == 0,
                        f"груп з розбіжністю: {athletes_mismatch} із {len(common)}"))

    max_h = max((abs(p2_index[k][1] - b_index[k][1]) for k in common), default=0.0)
    max_w = max((abs(p2_index[k][2] - b_index[k][2]) for k in common), default=0.0)
    checks.append(check(f"gold: середній зріст збігається (допуск {TOLERANCE})", max_h <= TOLERANCE,
                        f"максимальна різниця: {max_h:.2e}"))
    checks.append(check(f"gold: середня вага збігається (допуск {TOLERANCE})", max_w <= TOLERANCE,
                        f"максимальна різниця: {max_w:.2e}"))

    # 5. експорт
    if EXPORT.exists():
        export_rows = bonus.execute(f"select count(*) from read_parquet('{EXPORT}')").fetchone()[0]
        checks.append(check("bonus: експортований Parquet має стільки ж рядків, як gold", export_rows == len(b_gold_rows),
                            f"експорт: {export_rows}, gold: {len(b_gold_rows)}"))
    else:
        checks.append(check("bonus: експортований Parquet існує", False, f"немає файлу {EXPORT}"))

    passed = all(c["passed"] for c in checks)
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    (RESULTS_DIR / "comparison.json").write_text(
        json.dumps({"passed": passed, "checks": checks}, ensure_ascii=False, indent=2), encoding="utf-8"
    )

    for c in checks:
        mark = "PASS" if c["passed"] else "FAIL"
        print(f"[{mark}] {c['name']}: {c['detail']}")
    print("ВСІ ПЕРЕВІРКИ ПРОЙДЕНІ" if passed else "Є НЕПРОЙДЕНІ ПЕРЕВІРКИ")
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
