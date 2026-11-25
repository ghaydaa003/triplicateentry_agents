"""Source-file catalogue: path, format, size, content hash, row count, ingestion time.

Owner: Mariam Hesham. One row per raw file. The SHA-256 fingerprint proves which
exact version of each file the warehouse was built from."""
from __future__ import annotations

import csv
import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq

CATALOGUE_COLUMNS = [
    "source_file", "source_path", "source_format", "size_bytes",
    "content_sha256", "row_count", "row_count_rule", "ingested_at",
]

ROW_COUNT_RULES = {
    "csv": "records after the header (csv reader: a quoted line break stays one record)",
    "json": "elements of the top-level JSON list, or of the single list inside a top-level object " 
    "(siem_alerts.json: the 'alerts' list)",
    "log": "non-empty lines",
    "parquet": "rows from the Parquet footer metadata",
}


def file_sha256(path, chunk_size: int = 1024 * 1024) -> str:
    """SHA-256 of the file's bytes, read 1 MB at a time so big files never sit in memory."""
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(chunk_size), b""):
            h.update(block)
    return h.hexdigest()


def count_records(path, fmt: str) -> int:
    """Number of records, counted the way that is correct for each format."""
    if fmt == "csv":
        with open(path, newline="", encoding="utf-8", errors="replace") as f:
            return sum(1 for row in csv.reader(f) if row) - 1
    if fmt == "json":
        with open(path, encoding="utf-8") as f:
            data = json.load(f)
        if isinstance(data, list):
            return len(data)
        lists = [v for v in data.values() if isinstance(v, list)] if isinstance(data, dict) else []
        if len(lists) != 1:
            raise ValueError(f"{Path(path).name}: cannot tell which JSON list holds the records")
        return len(lists[0])
    if fmt == "log":
        with open(path, encoding="utf-8", errors="replace") as f:
            return sum(1 for line in f if line.strip())
    if fmt == "parquet":
        return pq.ParquetFile(path).metadata.num_rows
    raise ValueError(f"{Path(path).name}: no row-count rule for format '{fmt}'")


def build_catalogue(raw_dir, ingested_at=None) -> pd.DataFrame:
    """One row per raw file in raw_dir (hidden files such as .gitkeep skipped)."""
    raw_dir = Path(raw_dir)
    ingested_at = ingested_at or datetime.now(timezone.utc)
    rows = []
    for p in sorted(raw_dir.iterdir()):
        if not p.is_file() or p.name.startswith("."):
            continue
        fmt = p.suffix.lstrip(".").lower()
        rows.append({
            "source_file": p.name,
            "source_path": f"data/raw/{p.name}",
            "source_format": fmt,
            "size_bytes": p.stat().st_size,
            "content_sha256": file_sha256(p),
            "row_count": count_records(p, fmt),
            "row_count_rule": ROW_COUNT_RULES[fmt],
            "ingested_at": ingested_at,
        })
    cat = pd.DataFrame(rows, columns=CATALOGUE_COLUMNS)
    assert cat["source_file"].is_unique, "catalogue: a file name appears twice"
    return cat


if __name__ == "__main__":
    from kestrel.common import RAW_DIR

    pd.set_option("display.width", 200)
    print(build_catalogue(RAW_DIR).drop(columns=["row_count_rule"]).to_string(index=False))