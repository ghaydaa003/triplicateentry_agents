"""Write docs/metrics.md with all eleven required metrics.

Owner: Ghaydaa (Team Lead), because the document is one deliverable even though
the metrics are split three ways.

    docker compose --profile spark run --rm spark python scripts/write_metrics_doc.py

The three metric modules stay separate so that three people can work on them
without colliding, and they are joined here rather than inside any one of them:
metrics_hesham and metrics_nehad both import the shared row helpers from
metrics.py, so having metrics.py reach back the other way would be a circular
import.

Metric 10 is scored against predictions that detection.py has already frozen,
so run that first:

    python -m kestrel.spark.detection
    python scripts/write_metrics_doc.py

Each module returns its own rows in its own order. They are concatenated here
and then sorted on the number at the front of each label, so the finished table
reads 1 to 11 no matter who wrote which part.
"""
from __future__ import annotations

import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from kestrel.spark.metrics import compute_lead, to_markdown
from kestrel.spark.metrics_hesham import compute_hesham
from kestrel.spark.metrics_nehad import compute_nehad
from kestrel.spark.session import get_spark, stop_spark

OUT = Path(__file__).resolve().parent.parent / "docs" / "metrics.md"


def _order(row: dict) -> tuple:
    """Sort key from the label: '8a. trace completeness %' -> (8, 'a', ...).

    Keeps 2a next to 2b and before 3a, and keeps the primed 'effect only' rows
    immediately after the row they qualify.
    """
    match = re.match(r"(\d+)([a-z]?)('?)\.", row["metric"])
    if not match:
        return (99, "", "", row["metric"])
    number, letter, prime = match.groups()
    return (int(number), letter, prime, row["metric"])


def main() -> int:
    spark = get_spark()
    try:
        rows = compute_lead(spark) + compute_hesham(spark) + compute_nehad(spark)
    finally:
        stop_spark()

    rows.sort(key=_order)
    OUT.write_text(to_markdown(rows, "Milestone 2 metrics (Spark)") + "\n",
                   encoding="utf-8")
    pending = [r["metric"] for r in rows if r["value"] is None]
    print(f"{OUT.relative_to(OUT.parents[1])}: {len(rows)} rows")
    if pending:
        print("pending:", "; ".join(pending))
    return 0


if __name__ == "__main__":
    sys.exit(main())
