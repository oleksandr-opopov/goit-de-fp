"""Unit-тести ingest: сирі значення зберігаються, завантаження дописуються, помилка FTP піднімається."""
from datetime import datetime

import duckdb
import pytest

import ingest


def test_load_bronze_keeps_raw_values_and_appends_batches(tmp_path):
    csv_path = tmp_path / "athlete_bio.csv"
    csv_path.write_text('athlete_id,weight\n1,"124,131"\n2,70\n', encoding="utf-8")
    con = duckdb.connect(str(tmp_path / "warehouse.duckdb"))

    first = datetime(2026, 1, 1)
    second = datetime(2026, 1, 2)
    assert ingest.load_bronze(con, "athlete_bio", csv_path, first) == 2
    assert ingest.load_bronze(con, "athlete_bio", csv_path, second) == 2

    rows = con.execute(
        "select weight, _loaded_at from bronze.athlete_bio order by _loaded_at, athlete_id"
    ).fetchall()
    con.close()

    assert len(rows) == 4
    assert rows[0][0] == "124,131"  # сире значення не змінене
    assert {row[1] for row in rows} == {first, second}


def test_download_raises_on_http_error(monkeypatch, tmp_path):
    class FakeResponse:
        status_code = 404
        content = b""

    monkeypatch.setattr(ingest.requests, "get", lambda *args, **kwargs: FakeResponse())
    with pytest.raises(RuntimeError, match="HTTP 404"):
        ingest.download("athlete_bio", tmp_path / "athlete_bio.csv")
