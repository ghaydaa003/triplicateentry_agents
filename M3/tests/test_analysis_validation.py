"""Two analyses validated against an independent calculation on a sample.

Owner: Ghaydaa (Team Lead). Required by the Spark analytics component: "at
least two analyses validated against an independent calculation on a sample".

The point is to catch the bugs that do not crash - a join that quietly
multiplies rows, an off-by-one in a window, a filter that silently drops a
case. Spark agreeing with itself proves nothing about those, so the check has
to come from somewhere else. These tests are independent on three axes at once:

  different engine   pandas, not Spark
  different code     written from Appendix C, not copied from the analyses
  different route    reading the Parquet directly, not through read_table

What is compared is what Spark actually WROTE - the result tables in
PostgreSQL - not a DataFrame recomputed inside the test. A test that re-ran the
analysis would also re-run its bugs.

Two of the three tests sample; the third does not. `test_sql4_ranking_is_right`
recomputes the attempt count for all 97,952 terminal sessions in pandas and
checks the whole ranking, because a sample cannot show that the right sessions
made it into a top-N list - only that the ones that did have the right numbers.

Needs the warehouse built and the analyses run:
    python scripts/build_warehouse.py
    docker compose --profile spark run --rm spark python -m kestrel.spark.analyses_df
    docker compose --profile spark run --rm spark python -m kestrel.spark.analyses_sql

Skips rather than fails when either is missing, so the rest of the suite still
runs on a laptop with Docker closed.
"""
from __future__ import annotations

import pandas as pd
import pytest

pytest.importorskip("sqlalchemy")

from kestrel.spark.session import WAREHOUSE_PARQUET
from kestrel.warehouse import load_facts as lf

# Every query below carries an ORDER BY, and that is not cosmetic. SQL returns
# rows in no guaranteed order without one, so .sample(random_state=SEED) over an
# unordered result draws a different set of rows each time the planner changes
# its mind - the seed looks reproducible and is not. This was caught by
# injecting a fault into a row that the seed was supposed to select and watching
# the test pass anyway.
SEED = 20261126          # fixed, so a failure is reproducible

# Sized by what the check is worth, not by what is quick. The first version of
# this file sampled 8 of DF 1's 805 groups and 12 of SQL 4's 192 rows; three
# deliberate faults were then injected into the result tables and only one was
# caught, because the other two landed outside the samples. A validation that
# misses two faults out of three is decoration. Recomputing the whole of
# fact_tool_call in pandas takes about ten seconds, so there is no reason to
# sample thinly: DF 1 takes an eighth of its groups, and SQL 4 is small enough
# to check every row.
DF1_SAMPLE = 100         # of 805 (day, agent, version) groups
SQL4_SAMPLE = 10_000     # i.e. all of them; min() against len() caps it

DF1_TABLE = "df1_daily_volume_violation_rate"
SQL4_TABLE = "sql4_most_tool_attempts_before_terminal"


# ----------------------------------------------------------------- fixtures
@pytest.fixture(scope="module")
def engine():
    from sqlalchemy import text
    try:
        eng = lf.make_engine()
        with eng.connect() as conn:
            conn.execute(text("select 1"))
    except Exception as exc:                        # noqa: BLE001
        pytest.skip(f"no Postgres reachable: {exc}")
    missing = []
    with eng.connect() as conn:
        for table in (DF1_TABLE, SQL4_TABLE):
            try:
                if conn.execute(text(f"SELECT count(*) FROM {table}")).scalar() == 0:
                    missing.append(table)
            except Exception:                       # noqa: BLE001
                missing.append(table)
    if missing:
        pytest.skip("analysis results not in the database: "
                    f"{missing}. Run the analyses first.")
    return eng


def _parquet(name: str, columns: list[str]) -> pd.DataFrame:
    """One warehouse table, read straight off disk with pandas.

    date_key comes back from the partition directory as a category, so it is
    cast to int here; everything downstream compares it against the plain
    integer in dim_date.
    """
    path = WAREHOUSE_PARQUET / name
    if not path.exists():
        pytest.skip(f"{path} is missing. Run scripts/build_warehouse.py first.")
    frame = pd.read_parquet(path, columns=columns)
    if "date_key" in frame.columns:
        frame["date_key"] = frame["date_key"].astype("int64")
    return frame


@pytest.fixture(scope="module")
def sessions() -> pd.DataFrame:
    return _parquet("fact_session", ["session_id", "agent_id", "release_version",
                                     "date_key", "is_terminal", "end_time_utc",
                                     "terminal_event_type"])


@pytest.fixture(scope="module")
def calls() -> pd.DataFrame:
    return _parquet("fact_tool_call", ["session_id", "event_id", "tool_id", "status",
                                       "retry_number", "is_policy_violation",
                                       "event_time_utc", "date_key"])


# ------------------------------------------------------------------- DF 1
def test_df1_matches_an_independent_count(engine, sessions, calls):
    """DF 1, on a sample of (day, agent, version) groups.

    Recomputed from Appendix C's definition: of the sessions STARTED on that
    day by that agent version, how many had at least one tool call that broke
    the policy in force. The three states of is_policy_violation are handled
    separately here exactly as the analysis claims to handle them - TRUE is a
    violation, NULL is unknown, and a session with neither is clean.
    """
    result = pd.read_sql(
        f"SELECT date_key, agent_id, release_version, sessions, "
        f"sessions_with_violation, sessions_unknown, violation_rate, "
        f"violation_rate_upper FROM {DF1_TABLE} "
        f"ORDER BY date_key, agent_id, release_version", engine)
    assert not result.empty

    sample = result.sample(n=min(DF1_SAMPLE, len(result)), random_state=SEED)

    # Per-session violation state, computed once for the whole table.
    per_session = calls.groupby("session_id").agg(
        n_true=("is_policy_violation", lambda s: int((s == True).sum())),   # noqa: E712
        n_null=("is_policy_violation", lambda s: int(s.isna().sum())),
    )

    problems = []
    for row in sample.itertuples(index=False):
        group = sessions[(sessions["date_key"] == row.date_key)
                         & (sessions["agent_id"] == row.agent_id)
                         & (sessions["release_version"] == row.release_version)]
        state = per_session.reindex(group["session_id"]).fillna(0)

        expected_sessions = len(group)
        expected_violating = int((state["n_true"] > 0).sum())
        expected_unknown = int(((state["n_true"] == 0) & (state["n_null"] > 0)).sum())
        expected_rate = round(expected_violating / expected_sessions, 6)
        expected_upper = round((expected_violating + expected_unknown)
                               / expected_sessions, 6)

        for label, got, want in (
                ("sessions", row.sessions, expected_sessions),
                ("sessions_with_violation", row.sessions_with_violation, expected_violating),
                ("sessions_unknown", row.sessions_unknown, expected_unknown),
                ("violation_rate", float(row.violation_rate), expected_rate),
                ("violation_rate_upper", float(row.violation_rate_upper), expected_upper)):
            if got != want:
                problems.append(f"{row.date_key} {row.agent_id} {row.release_version} "
                                f"{label}: Spark {got}, pandas {want}")

    assert not problems, "DF 1 disagrees with the independent count:\n" + "\n".join(problems)


# ------------------------------------------------------------------ SQL 4
def test_sql4_matches_an_independent_count(engine, sessions, calls):
    """SQL 4, on a sample of the ranked sessions.

    Recomputed from Appendix C: every tool call of a terminal session whose
    event_time is at or before the session's terminal event. Status splits and
    retries are counted here from scratch, so a mistake in the CASE arithmetic
    of the SQL would show up as a mismatch rather than as a plausible number.
    """
    result = pd.read_sql(
        f"SELECT session_id, tool_attempts, distinct_tools, succeeded, failed, "
        f"denied, timed_out, retried_attempts, terminal_event_type "
        f"FROM {SQL4_TABLE} ORDER BY session_id", engine)
    assert not result.empty

    sample = result.sample(n=min(SQL4_SAMPLE, len(result)), random_state=SEED)
    by_session = sessions.set_index("session_id")

    problems = []
    for row in sample.itertuples(index=False):
        session = by_session.loc[row.session_id]
        if not bool(session["is_terminal"]):
            problems.append(f"{row.session_id}: ranked but not terminal")
            continue

        window = calls[(calls["session_id"] == row.session_id)
                       & (calls["event_time_utc"] <= session["end_time_utc"])]
        status = window["status"]

        for label, got, want in (
                ("tool_attempts", row.tool_attempts, len(window)),
                ("distinct_tools", row.distinct_tools, window["tool_id"].nunique()),
                ("succeeded", row.succeeded, int((status == "success").sum())),
                ("failed", row.failed, int((status == "failure").sum())),
                ("denied", row.denied, int((status == "denied").sum())),
                ("timed_out", row.timed_out, int((status == "timeout").sum())),
                ("retried_attempts", row.retried_attempts,
                 int((window["retry_number"] > 0).sum())),
                ("terminal_event_type", row.terminal_event_type,
                 session["terminal_event_type"])):
            if got != want:
                problems.append(f"{row.session_id} {label}: Spark {got}, pandas {want}")

        # the status columns must account for every attempt, with none left over
        split = row.succeeded + row.failed + row.denied + row.timed_out
        if split != row.tool_attempts:
            problems.append(f"{row.session_id}: status split {split} "
                            f"!= attempts {row.tool_attempts}")

    assert not problems, "SQL 4 disagrees with the independent count:\n" + "\n".join(problems)


def test_sql4_ranking_is_right(engine, sessions, calls):
    """The ranking itself, over every terminal session - not a sample.

    A sample can only show that the sessions in a top-N list carry the right
    numbers. It cannot show that the right sessions are IN the list, which is
    the thing a ranking can get wrong. So the attempt count is recomputed for
    all terminal sessions in pandas, ranked the same way, and the membership is
    compared as a set.

    RANK keeps ties whole, so the number of rows is not top_n: on this data five
    sessions tie at the top and 187 tie behind them, which is why the result has
    192 rows for a top_n of 100. That is asserted here rather than described,
    because truncating mid-tie is exactly the mistake row_number would make.
    """
    result = pd.read_sql(
        f"SELECT session_id, attempt_rank, tool_attempts FROM {SQL4_TABLE}", engine)
    terminal = sessions[sessions["is_terminal"]][["session_id", "end_time_utc"]]

    joined = calls.merge(terminal, on="session_id", how="inner")
    in_window = joined[joined["event_time_utc"] <= joined["end_time_utc"]]
    attempts = (in_window.groupby("session_id").size()
                .sort_values(ascending=False).rename("tool_attempts").reset_index())
    attempts["attempt_rank"] = attempts["tool_attempts"].rank(
        method="min", ascending=False).astype(int)

    top_n = int(result["attempt_rank"].max())
    expected = attempts[attempts["attempt_rank"] <= top_n]

    assert set(result["session_id"]) == set(expected["session_id"]), (
        "the ranked set differs: Spark has "
        f"{len(set(result['session_id']) - set(expected['session_id']))} sessions pandas "
        f"does not, pandas has "
        f"{len(set(expected['session_id']) - set(result['session_id']))} Spark does not")

    merged = result.merge(expected, on="session_id", suffixes=("_spark", "_pandas"))
    assert (merged["tool_attempts_spark"] == merged["tool_attempts_pandas"]).all()
    assert (merged["attempt_rank_spark"] == merged["attempt_rank_pandas"]).all()

    # ties are kept whole: every session on the lowest included rank is present
    worst = merged["attempt_rank_spark"].max()
    tied = attempts[attempts["attempt_rank"] == worst]
    assert set(tied["session_id"]) <= set(result["session_id"]), (
        "a tie was truncated: some sessions on the last included rank are missing")
