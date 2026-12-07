"""The Pandera zone schemas must pass real data and catch broken data.

Reads the Milestone 1 canonical table, which is committed at
M1/data/curated/canonical_activity.parquet, so these tests need no setup.
"""
import pandas as pd
import pytest

from kestrel.common import M1_CURATED_DIR
from kestrel.contracts.zones import curated_schema, validate_zone, warehouse_schema

CANONICAL = M1_CURATED_DIR / "canonical_activity.parquet"
pytestmark = pytest.mark.skipif(
    not CANONICAL.exists(), reason="M1 canonical table not present")


@pytest.fixture(scope="module")
def sample() -> pd.DataFrame:
    return pd.read_parquet(CANONICAL).head(3000).reset_index(drop=True)


def _run(df, schema=None):
    return validate_zone(df, schema or curated_schema(),
                         source_file="canonical_activity.parquet",
                         source_format="parquet")


def test_real_curated_data_passes_untouched(sample):
    # If this fails, the schema is wrong, not the data. M1 already cleaned it.
    accepted, rejects = _run(sample)
    assert len(rejects) == 0, rejects.reason.value_counts().to_dict()
    assert len(accepted) == len(sample)


def test_nothing_is_ever_silently_dropped(sample):
    df = sample.copy()
    df.loc[0, "tokens_in"] = -5
    accepted, rejects = _run(df)
    assert len(accepted) + len(rejects) == len(df)


@pytest.mark.parametrize("break_it,expected", [
    (lambda d: d.__setitem__(("tokens_in"), d["tokens_in"].mask(d.index == 0, -5)),
     "INVALID_NUMERIC_RANGE"),
    (lambda d: d.__setitem__(("activity_type"),
                             d["activity_type"].mask(d.index == 0, "teleportation")),
     "INVALID_EVENT_TYPE"),
    (lambda d: d.__setitem__(("event_time_utc"), d["event_time_utc"].mask(
        d.index == 0, pd.Timestamp("2030-01-01", tz="UTC"))),
     "MALFORMED_TIMESTAMP"),
    (lambda d: d.__setitem__(("source_file"),
                             d["source_file"].mask(d.index == 0, None)),
     "MISSING_REQUIRED_FIELD"),
])
def test_each_kind_of_break_gets_its_own_reason(sample, break_it, expected):
    df = sample.copy()
    break_it(df)
    accepted, rejects = _run(df)
    assert len(rejects) >= 1
    assert expected in set(rejects.reason), set(rejects.reason)


def test_duplicate_activity_id_is_a_duplicate_not_a_schema_error(sample):
    df = sample.copy()
    df.loc[3, "activity_id"] = df.loc[4, "activity_id"]
    _, rejects = _run(df)
    assert "DUPLICATE_EVENT_ID" in set(rejects.reason)


def test_every_rejected_row_carries_exactly_one_reason(sample):
    df = sample.copy()
    df.loc[0, "tokens_in"] = -5
    df.loc[1, "activity_type"] = "teleportation"
    df.loc[2, "event_time_utc"] = pd.Timestamp("2030-01-01", tz="UTC")
    _, rejects = _run(df)
    assert (rejects.groupby("record_key").reason.nunique() <= 1).all()


def test_warehouse_zone_catches_a_key_that_does_not_resolve(sample):
    df = sample.copy()
    tenants = set(df.tenant_id.dropna().unique())
    versions = {(a, v) for a, v in zip(df.agent_id.dropna(), df.release_version.dropna())}
    df.loc[0, "tenant_id"] = "tn_999"
    df.loc[1, "agent_id"] = "ag_ghost"
    _, rejects = _run(df, warehouse_schema(tenants, versions))
    assert {"UNKNOWN_TENANT_ID", "UNKNOWN_AGENT_ID"} <= set(rejects.reason)


def test_timestamp_resolution_is_coerced_not_rejected(sample):
    # ingest_time_utc arrives as microseconds, the schema declares nanoseconds.
    # That is a storage detail; coercing beats rejecting 1.15M rows.
    accepted, rejects = _run(sample)
    assert len(rejects) == 0
    assert str(accepted.ingest_time_utc.dtype) == "datetime64[ns, UTC]"
