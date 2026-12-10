"""One CLI subcommand per Airflow task id. Owner: Ghaydaa (Team Lead).

Every Airflow task runs exactly one of these:

    /opt/kestrel-venv/bin/python -m kestrel.orchestration.cli <step>

The DAG never imports pipeline code and never uses XCom. Each step calls
existing M1/M2 functions and hands its output to the next step through files
and database tables, which is what the Milestone 3 brief asks for.

Steps live in three modules so that three people can work without colliding:

    tasks_core.py       Ghaydaa   ingest, validate, clean_integrate,
                                  warehouse_load, metrics, checks
    tasks_stream.py     Nehad     create_topics, replay_stream, run_consumer,
                                  spark_analyses
    tasks_dashboard.py  Hesham    dashboard_prep

Imports are deliberately lazy: a broken import inside one owner's module must
not stop the other ten steps from running, and `--list` must work anywhere.

Skeleton mode. With KESTREL_STUB=1 in the environment every step prints its
name and succeeds without touching anything. That is how the Wednesday-night
skeleton run goes green before the real task bodies exist. Take it out of
docker-compose.yml once the bodies are filled in.
"""
from __future__ import annotations

import argparse
import importlib
import os
import sys
import time

# task id  ->  (module, function). The Airflow task ids inside the
# stream_analytics group read stream_analytics.<step>; the CLI name is the
# bare step, without the group prefix.
STEPS: dict[str, tuple[str, str]] = {
    "ingest":          ("tasks_core",      "ingest"),
    "validate":        ("tasks_core",      "validate"),
    "clean_integrate": ("tasks_core",      "clean_integrate"),
    "warehouse_load":  ("tasks_core",      "warehouse_load"),
    "create_topics":   ("tasks_stream",    "create_topics"),
    "replay_stream":   ("tasks_stream",    "replay_stream"),
    "run_consumer":    ("tasks_stream",    "run_consumer"),
    "spark_analyses":  ("tasks_stream",    "spark_analyses"),
    "metrics":         ("tasks_core",      "metrics"),
    "dashboard_prep":  ("tasks_dashboard", "dashboard_prep"),
    "checks":          ("tasks_core",      "checks"),
}

# The order the brief names, used only by --list so the DAG and this file can
# be compared at a glance.
ORDER = ["ingest", "validate", "clean_integrate", "warehouse_load",
         "create_topics", "replay_stream", "run_consumer", "spark_analyses",
         "metrics", "dashboard_prep", "checks"]


def stub_mode() -> bool:
    return os.environ.get("KESTREL_STUB", "").strip().lower() in {"1", "true", "yes"}


def run_step(step: str) -> int:
    """Import the owner's module late, call the function, return an exit code."""
    module_name, func_name = STEPS[step]

    if stub_mode():
        print(f"[{step}] STUB: KESTREL_STUB is set, doing nothing", flush=True)
        return 0

    module = importlib.import_module(f"kestrel.orchestration.{module_name}")
    func = getattr(module, func_name)

    t0 = time.time()
    print(f"[{step}] start  ({module_name}.{func_name})", flush=True)
    result = func()
    print(f"[{step}] ok in {time.time() - t0:.0f}s", flush=True)

    # Only an int is an exit code. A step is free to return something else for
    # its own logging - dashboard_prep returns a dict of row counts per
    # aggregate table - and that is information, not a status, so it means
    # success. An earlier version did int(result) on whatever came back and
    # failed a task that had just done all its work correctly.
    # Failure is signalled by raising: the exception propagates, the process
    # exits non-zero, and Airflow marks the task failed.
    if isinstance(result, bool):
        return 0 if result else 1
    if isinstance(result, int):
        return result
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m kestrel.orchestration.cli",
        description="Run one pipeline step. One subcommand per Airflow task id.")
    parser.add_argument("step", nargs="?", choices=sorted(STEPS),
                        help="the step to run")
    parser.add_argument("--list", action="store_true",
                        help="print the steps in pipeline order and exit")
    args = parser.parse_args(argv)

    if args.list:
        for name in ORDER:
            module_name, func_name = STEPS[name]
            print(f"{name:18s} {module_name}.{func_name}")
        return 0

    if not args.step:
        parser.error("give a step, or --list")

    return run_step(args.step)


if __name__ == "__main__":
    sys.exit(main())
