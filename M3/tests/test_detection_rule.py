"""The detection rule must never read the labels. Owner: Mariam Nehad.

A rule that reads incident_labels.csv is a failed deliverable (M2 brief), and it
is "trivially detectable in the code" - so this test detects it. It reads the
source of kestrel/spark/detection.py (no Spark needed) and fails if the rule
module imports the label reader, reads a CSV, or names the labels file anywhere
outside its own explanatory docstring.
"""
import ast
from pathlib import Path

import pytest

SPARK_DIR = Path(__file__).resolve().parent.parent / "kestrel" / "spark"
RULE = SPARK_DIR / "detection.py"


def _code_without_module_docstring(path: Path) -> ast.Module:
    tree = ast.parse(path.read_text(encoding="utf-8"))
    if tree.body and isinstance(tree.body[0], ast.Expr) and isinstance(
            getattr(tree.body[0], "value", None), ast.Constant):
        tree.body = tree.body[1:]
    return tree


def test_rule_does_not_import_the_label_reader():
    tree = _code_without_module_docstring(RULE)
    imported = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom):
            imported.add(node.module or "")
        elif isinstance(node, ast.Import):
            imported.update(a.name for a in node.names)
    assert not any("labels" in m for m in imported), imported


def test_rule_never_names_the_labels_file_or_reads_a_csv():
    tree = _code_without_module_docstring(RULE)
    strings = [n.value for n in ast.walk(tree)
               if isinstance(n, ast.Constant) and isinstance(n.value, str)]
    calls = [n.func.attr for n in ast.walk(tree)
             if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute)]
    assert not any("incident_label" in s for s in strings)
    assert not any(c in ("read_csv", "csv") for c in calls)


def test_only_labels_py_reads_the_labels_file():
    readers = []
    for path in SPARK_DIR.parent.rglob("*.py"):
        tree = _code_without_module_docstring(path)
        for node in ast.walk(tree):
            if isinstance(node, ast.Assign) and any(
                    isinstance(c, ast.Constant) and c.value == "incident_labels.csv"
                    for c in ast.walk(node.value)):
                readers.append(path.name)
    assert readers == ["labels.py"], readers


def test_precision_recall_and_undefined_cases():
    from kestrel.spark.labels import precision_recall
    assert precision_recall(1320, 74, 15) == (94.69, 98.88)
    assert precision_recall(0, 0, 5) == (None, 0.0)      # nothing predicted: undefined
    assert precision_recall(0, 3, 0) == (0.0, None)      # nobody rogue: undefined recall


def test_sql5_scores_labelled_sessions_only():
    from kestrel.spark.analyses_nehad import SQL5
    # labels on the left of an INNER join: unlabelled sessions never enter
    assert "FROM incident_label l" in SQL5 and "JOIN detection_prediction p" in SQL5
    assert "LEFT JOIN" not in SQL5.upper()


@pytest.mark.parametrize("status_set", ["('success','failure','timeout')",
                                        "('failure','timeout')"])
def test_sql2_uses_hesham_metric_6_definitions(status_set):
    from kestrel.spark.analyses_nehad import SQL2
    assert status_set in SQL2
