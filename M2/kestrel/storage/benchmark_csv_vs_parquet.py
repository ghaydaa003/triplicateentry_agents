"""Parquet vs CSV: size, query time, file count.

Owner: Mariam Hesham. The same table stored four ways, queried with the same engine
(DuckDB), each query run several times and the median kept."""
from __future__ import annotations

import statistics
import time
from pathlib import Path

import duckdb
import pandas as pd

from kestrel.storage.parquet_write import write_partitioned

QUERIES = {
    "Q1 whole table": "SELECT activity_type, count(*) AS n, sum(cost_usd) AS cost FROM {src} GROUP BY 1",
    "Q2 one day":     "SELECT activity_type, count(*) AS n, sum(cost_usd) AS cost FROM {src} "
                      "WHERE event_date = '2026-03-14' GROUP BY 1",
    "Q3 one tenant":  "SELECT activity_type, count(*) AS n, sum(cost_usd) AS cost FROM {src} "
                      "WHERE tenant_part = 'tn_003' GROUP BY 1",
}

# CSV and the single Parquet file have no folder columns, so they are computed on the fly
# (same names as the partition folders, so every source answers the same SQL)
_DERIVED = "strftime(event_time_utc, '%Y-%m-%d') AS event_date, coalesce(tenant_id, 'none') AS tenant_part"


def folder_stats(path: Path) -> tuple[int, float]:
    """(number of data files, total MB) for a file or a folder of files."""
    files = [path] if path.is_file() else [f for f in path.rglob("*") if f.is_file()]
    return len(files), round(sum(f.stat().st_size for f in files) / 1e6, 1)


def median_seconds(con, sql: str, repeats: int = 5) -> float:
    """Run sql `repeats` times and return the median wall-clock time in seconds."""
    times = []
    for _ in range(repeats):
        start = time.perf_counter()
        con.sql(sql).fetchall()
        times.append(time.perf_counter() - start)
    return round(statistics.median(times), 4)


def run_benchmark(df: pd.DataFrame, base_dir) -> pd.DataFrame:
    """Write df four ways under base_dir, time QUERIES on each, return one row per storage."""
    base = Path(base_dir)
    base.mkdir(parents=True, exist_ok=True)

    csv_path = base / "activity.csv"
    single_path = base / "activity_single.parquet"
    df.to_csv(csv_path, index=False)
    df.to_parquet(single_path, index=False, engine="pyarrow")
    write_partitioned(df, base / "activity_by_date", "date")
    write_partitioned(df, base / "activity_by_date_tenant", "date_tenant")

    sources = {
        "CSV (1 file)": (csv_path, f"(SELECT *, {_DERIVED} FROM read_csv_auto('{csv_path.as_posix()}'))"),
        "Parquet, 1 file": (single_path, f"(SELECT *, {_DERIVED} FROM read_parquet('{single_path.as_posix()}'))"),
        "Parquet by date": (base / "activity_by_date",
                            f"(SELECT *, coalesce(tenant_id, 'none') AS tenant_part "
                            f"FROM read_parquet('{(base / 'activity_by_date').as_posix()}/**/*.parquet', hive_partitioning = true))"),
        "Parquet by date+tenant": (base / "activity_by_date_tenant",
                                   f"read_parquet('{(base / 'activity_by_date_tenant').as_posix()}/**/*.parquet', hive_partitioning = true)"),
    }

    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    rows = []
    for name, (path, src) in sources.items():
        n_files, mb = folder_stats(path)
        row = {"storage": name, "files": n_files, "size_mb": mb}
        answers = []
        for qname, q in QUERIES.items():
            sql = q.format(src=src)
            row[f"{qname} (s)"] = median_seconds(con, sql)
            answers.append(sorted(con.sql(sql).fetchall()))
        row["answers"] = answers
        rows.append(row)
    con.close()

    result = pd.DataFrame(rows)
    first = result.loc[0, "answers"]
    result["same_answers_as_csv"] = result["answers"].apply(lambda a: _same(a, first))
    return result.drop(columns=["answers"])


def _same(a, b) -> bool:
    """True if two query results match (costs compared to the cent)."""
    norm = lambda res: [[(r[0], r[1], round(r[2] or 0, 2)) for r in q] for q in res]
    return norm(a) == norm(b)



if __name__ == "__main__":
    from kestrel.common import M1_CURATED_DIR, M2_DIR

    pd.set_option("display.width", 250)
    activity = pd.read_parquet(M1_CURATED_DIR / "canonical_activity.parquet")
    print(run_benchmark(activity, M2_DIR / "data" / "benchmark").to_string(index=False))