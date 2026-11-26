"""The three security facts: shape tests (no database) and the run-twice test.

Owner: Mariam Nehad.

The shape tests build the frames from the M1 outputs and check the rules the
tables promise: one row per key, nothing lost from the source, a SIEM match is
never forced, every sandbox line got the same clock offset.

The run-twice test loads a sample twice and compares row counts and checksums,
like tests/test_idempotency.py. It needs Postgres with the dimensions and
fact_session loaded (python scripts/build_warehouse.py) and skips otherwise.
"""
import pandas as pd
import pytest

from kestrel.common import M1_CURATED_DIR, RAW_DIR

pytestmark = pytest.mark.skipif(
    not (M1_CURATED_DIR / "canonical_activity.parquet").exists()
    or not (RAW_DIR / "network_flows.csv").exists(),
    reason="M1 canonical table or raw data not present")


@pytest.fixture(scope="module")
def frames():
    from kestrel.warehouse.load_security_facts import build_all
    return build_all()


# ---------------------------------------------------------------- shape
def test_one_row_per_source_record(frames):
    canonical = pd.read_parquet(M1_CURATED_DIR / "canonical_activity.parquet",
                                columns=["source_file"])
    counts = canonical["source_file"].value_counts()
    assert len(frames["fact_network_flow"]) == counts["network_flows.csv"]
    assert len(frames["fact_sandbox_decision"]) == counts["sandbox_audit.log"]
    assert len(frames["fact_siem_alert"]) == counts["siem_alerts.json"]


def test_natural_keys_are_unique(frames):
    from kestrel.warehouse.load_security_facts import SECURITY_FACT_KEYS
    for table, key in SECURITY_FACT_KEYS.items():
        assert not frames[table].duplicated(key).any(), f"{table}: duplicate {key}"
    assert frames["fact_sandbox_decision"]["source_line"].is_unique


def test_siem_match_is_never_forced(frames):
    alerts = frames["fact_siem_alert"]
    matched = alerts["match_quality"].eq("matched")
    assert alerts.loc[matched, "matched_session_id"].notna().all()
    assert alerts.loc[~matched, "matched_session_id"].isna().all()   # ambiguous + unmatched
    assert alerts.loc[~matched, "tenant_id"].isna().all()
    assert set(alerts["match_quality"]) <= {"matched", "ambiguous", "unmatched"}
    assert alerts["match_window_s"].nunique() == 1


def test_matched_alert_points_at_a_flow_of_the_same_session(frames):
    alerts, flows = frames["fact_siem_alert"], frames["fact_network_flow"]
    m = alerts.dropna(subset=["matched_flow_id"]).merge(
        flows[["flow_id", "session_id"]], left_on="matched_flow_id", right_on="flow_id")
    assert len(m) == alerts["matched_flow_id"].notna().sum()
    assert (m["matched_session_id"] == m["session_id"]).all()


def test_sandbox_clock_offset_is_one_constant(frames):
    offsets = frames["fact_sandbox_decision"]["clock_offset_h"]
    assert offsets.notna().all()
    assert offsets.nunique() == 1          # UTC+2 on every host (M1 N-10)


def test_logged_policy_version_never_disagrees(frames):
    d = frames["fact_sandbox_decision"]
    both = d["policy_version_logged"].notna() & d["policy_version_applied"].notna()
    assert (d.loc[both, "policy_version_logged"] == d.loc[both, "policy_version_applied"]).all()


def test_flows_and_lines_always_have_tenant_and_agent(frames):
    for table in ["fact_network_flow", "fact_sandbox_decision"]:
        f = frames[table]
        assert f[["session_id", "tenant_id", "agent_id", "release_version"]].notna().all().all()


# ---------------------------------------------------------------- run twice
SAMPLE_SESSIONS = 2000


@pytest.fixture(scope="module")
def engine():
    from sqlalchemy import text
    from kestrel.warehouse.load_facts import make_engine
    try:
        eng = make_engine()
        with eng.connect() as conn:
            n = conn.execute(text("SELECT count(*) FROM fact_session")).scalar()
    except Exception as exc:                       # noqa: BLE001
        pytest.skip(f"no warehouse reachable: {exc}")
    if not n:
        pytest.skip("fact_session is empty - run python scripts/build_warehouse.py first")
    return eng


def _sample(frames, engine):
    loaded = set(pd.read_sql(f"SELECT session_id FROM fact_session LIMIT {SAMPLE_SESSIONS}",
                             engine)["session_id"])
    flows = frames["fact_network_flow"]
    log = frames["fact_sandbox_decision"]
    alerts = frames["fact_siem_alert"]
    return {
        "fact_network_flow": flows[flows["session_id"].isin(loaded)],
        "fact_sandbox_decision": log[log["session_id"].isin(loaded)],
        "fact_siem_alert": alerts[alerts["matched_session_id"].isin(loaded)
                                  | alerts["matched_session_id"].isna()],
    }


def _fingerprint(engine, table, key):
    return pd.read_sql(f"SELECT count(*) AS n, md5(string_agg(md5(t::text), '' ORDER BY {key})) "
                       f"AS h FROM {table} t", engine).iloc[0].to_dict()


def test_loading_twice_changes_nothing(frames, engine):
    from kestrel.warehouse.load_security_facts import load_security_facts
    sample = _sample(frames, engine)
    keys = {"fact_network_flow": "flow_id", "fact_sandbox_decision": "source_line",
            "fact_siem_alert": "alert_id"}
    load_security_facts(engine, frames=sample)
    before = {t: _fingerprint(engine, t, k) for t, k in keys.items()}
    load_security_facts(engine, frames=sample)
    after = {t: _fingerprint(engine, t, k) for t, k in keys.items()}
    for table in keys:
        assert before[table] == after[table], f"{table}: changed on the second load"
