"""Вимірювання швидкодії: Частина 2 (Spark, три spark-submit) проти bonus (ingest + dbt run).

Кожен прогін повний: завантаження CSV з FTP, очищення, агрегація.
Перед кожним прогоном вихідні дані прибираються: bonus видаляє warehouse.duckdb (чистий bronze),
Частина 2 перезаписує свої папки (mode overwrite).
Для кожного кроку фіксуються:
  - wall-clock час у секундах;
  - пікова пам'ять (maximum resident set size) через /usr/bin/time -l (macOS, у байтах).

Тести dbt (dbt test) не входять у вимірювання: порівнюється сам пайплайн.
Запуск (з папки bonus): .venv/bin/python benchmark.py --runs 3
Результат: results/benchmark.json. Частина 2 має бути налаштована (part 2/.venv з pyspark і Java 21).
"""
import argparse
import json
import os
import re
import statistics
import subprocess
import sys
import time
from pathlib import Path

BONUS_DIR = Path(__file__).resolve().parent
PART2_DIR = BONUS_DIR.parent / "part 2"
RESULTS_DIR = BONUS_DIR / "results"
WAREHOUSE = BONUS_DIR / "data" / "warehouse.duckdb"
JAVA_HOME_DEFAULT = "/Library/Java/JavaVirtualMachines/amazon-corretto-21.jdk/Contents/Home"
RSS_RE = re.compile(r"(\d+)\s+maximum resident set size")


def spark_env():
    pyspark_dir = next(PART2_DIR.glob(".venv/lib/python*/site-packages/pyspark"))
    env = os.environ.copy()
    # Spark 4.0.1 працює на Java 21. Java 25 з оточення ламає запуск, тому JAVA_HOME задається явно.
    env["JAVA_HOME"] = os.environ.get("BENCH_JAVA_HOME", JAVA_HOME_DEFAULT)
    env["SPARK_HOME"] = str(pyspark_dir)
    env["SPARK_LOCAL_IP"] = "127.0.0.1"
    submit = [
        str(pyspark_dir / "bin" / "spark-submit"),
        "--conf", "spark.driver.bindAddress=127.0.0.1",
        "--conf", "spark.driver.host=127.0.0.1",
    ]
    return env, submit


def timed(name, cmd, cwd, env):
    """Запускає команду під /usr/bin/time -l. Повертає (секунди, пік RAM у MB)."""
    start = time.perf_counter()
    proc = subprocess.run(["/usr/bin/time", "-l", *cmd], cwd=cwd, env=env, capture_output=True, text=True)
    wall = time.perf_counter() - start
    if proc.returncode != 0:
        tail = "\n".join(proc.stderr.splitlines()[-30:])
        raise RuntimeError(f"крок {name} завершився з кодом {proc.returncode}:\n{tail}")
    match = RSS_RE.search(proc.stderr)
    rss_mb = int(match.group(1)) / 1024 / 1024 if match else None
    return wall, rss_mb


def part2_steps():
    env, submit = spark_env()
    return env, [
        ("part2_landing_to_bronze", [*submit, "landing_to_bronze.py"], PART2_DIR),
        ("part2_bronze_to_silver", [*submit, "bronze_to_silver.py"], PART2_DIR),
        ("part2_silver_to_gold", [*submit, "silver_to_gold.py"], PART2_DIR),
    ]


def run_part2(env, steps):
    results = {}
    for name, cmd, cwd in steps:
        wall, rss = timed(name, cmd, cwd, env)
        results[name] = {"wall_s": wall, "peak_rss_mb": rss}
    return results


def run_bonus():
    env = os.environ.copy()
    if WAREHOUSE.exists():
        WAREHOUSE.unlink()
    python = str(BONUS_DIR / ".venv" / "bin" / "python")
    dbt = str(BONUS_DIR / ".venv" / "bin" / "dbt")
    results = {}
    wall, rss = timed("bonus_ingest", [python, "ingest/ingest.py"], BONUS_DIR, env)
    results["bonus_ingest"] = {"wall_s": wall, "peak_rss_mb": rss}
    wall, rss = timed("bonus_dbt_run", [dbt, "run", "--profiles-dir", ".", "--target", "dev"], BONUS_DIR / "dbt", env)
    results["bonus_dbt_run"] = {"wall_s": wall, "peak_rss_mb": rss}
    return results


def summarize(runs):
    summary = {}
    for name in runs[0]:
        walls = [r[name]["wall_s"] for r in runs]
        rss = [r[name]["peak_rss_mb"] for r in runs if r[name]["peak_rss_mb"] is not None]
        summary[name] = {
            "median_wall_s": statistics.median(walls),
            "min_wall_s": min(walls),
            "max_wall_s": max(walls),
            "median_peak_rss_mb": statistics.median(rss) if rss else None,
        }
    return summary


def main() -> int:
    parser = argparse.ArgumentParser(description="Порівняння швидкодії Частини 2 і bonus.")
    parser.add_argument("--runs", type=int, default=3, help="кількість повних прогонів кожного пайплайну")
    args = parser.parse_args()

    env, steps = part2_steps()
    part2_runs, bonus_runs = [], []
    for i in range(1, args.runs + 1):
        print(f"прогін {i}/{args.runs}: Частина 2", flush=True)
        part2_runs.append(run_part2(env, steps))
        print(f"прогін {i}/{args.runs}: bonus", flush=True)
        bonus_runs.append(run_bonus())

    def pipeline_total(run):
        return sum(step["wall_s"] for step in run.values())

    java = subprocess.run([str(Path(env["JAVA_HOME"]) / "bin" / "java"), "-version"],
                          capture_output=True, text=True)
    report = {
        "runs": args.runs,
        "java": (java.stderr.splitlines() or ["n/a"])[0],
        "java_home": env["JAVA_HOME"],
        "part2": {
            "steps": summarize(part2_runs),
            "pipeline_median_wall_s": statistics.median(pipeline_total(r) for r in part2_runs),
            "raw_runs": part2_runs,
        },
        "bonus": {
            "steps": summarize(bonus_runs),
            "pipeline_median_wall_s": statistics.median(pipeline_total(r) for r in bonus_runs),
            "raw_runs": bonus_runs,
        },
    }
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    (RESULTS_DIR / "benchmark.json").write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")

    print("\nМедіана по кроках (секунди, пік RAM MB):")
    for label in ("part2", "bonus"):
        for step, stats in report[label]["steps"].items():
            rss = stats["median_peak_rss_mb"]
            rss_text = f"{rss:.0f} MB" if rss is not None else "n/a"
            print(f"  {step}: {stats['median_wall_s']:.2f} s, {rss_text}")
        print(f"  {label} pipeline total: {report[label]['pipeline_median_wall_s']:.2f} s")
    return 0


if __name__ == "__main__":
    sys.exit(main())
