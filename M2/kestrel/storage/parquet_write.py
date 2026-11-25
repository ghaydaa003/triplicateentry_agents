"""Writes the curated activity table as partitioned Parquet.

Owner: Mariam Hesham. Partitioning splits the table into one folder per value of
the partition columns, so a query on one day opens one folder (partition pruning)."""
from __future__ import annotations

import shutil
from pathlib import Path

import pandas as pd

from kestrel.common import M2_DIR

LAYOUTS = {
    "date": ["event_date"],
    "date_tenant": ["event_date", "tenant_part"],
}


def add_partition_columns(df: pd.DataFrame) -> pd.DataFrame:
    """Helper columns used only for the folder layout; the original columns are untouched.
    event_date = UTC day of event_time_utc; tenant_part = tenant_id, or 'none' when missing
    (1,319 SIEM alerts have no tenant)."""
    out = df.copy()
    out["event_date"] = out["event_time_utc"].dt.strftime("%Y-%m-%d")
    out["tenant_part"] = out["tenant_id"].fillna("none")
    return out


def write_partitioned(df: pd.DataFrame, out_dir, layout: str = "date") -> dict:
    """Write df as Parquet partitioned by LAYOUTS[layout]. The output folder is deleted
    first, so running twice never leaves two copies. Returns size and file counts."""
    out = Path(out_dir).resolve()
    assert M2_DIR / "data" in out.parents, f"refusing to delete a folder outside M2/data: {out}"
    if out.exists():
        shutil.rmtree(out)

    data = add_partition_columns(df)
    if layout == "date":
        data = data.drop(columns=["tenant_part"])
    data.to_parquet(out, partition_cols=LAYOUTS[layout], index=False, engine="pyarrow")

    files = list(out.rglob("*.parquet"))
    return {
        "layout": layout,
        "folders": len({f.parent for f in files}),
        "files": len(files),
        "total_mb": round(sum(f.stat().st_size for f in files) / 1e6, 1),
        "smallest_file_kb": round(min(f.stat().st_size for f in files) / 1e3, 1),
    }


if __name__ == "__main__":
    from kestrel.common import M1_CURATED_DIR

    activity = pd.read_parquet(M1_CURATED_DIR / "canonical_activity.parquet")
    print(write_partitioned(activity, M2_DIR / "data" / "parquet" / "activity_by_date", "date"))