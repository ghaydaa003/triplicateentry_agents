"""Cost per LLM turn at the price effective at turn time.
Owner: Mariam Hesham"""
from __future__ import annotations

import numpy as np
import pandas as pd


def _price_turns(turns, pricing, time_col, model_col, in_col, out_col):
    """Attach to each turn the price in force at its time. Internal helper.
    Returns a frame indexed like `turns` with prices, token counts and flags."""
    t = pd.DataFrame({
        "_row": range(len(turns)),
        "model_id": turns[model_col].astype("string").str.strip().str.lower().array,
        "_t": pd.to_datetime(turns[time_col], utc=True).dt.as_unit("ns").array,
        "_in": pd.to_numeric(turns[in_col], errors="coerce").array,
        "_out": pd.to_numeric(turns[out_col], errors="coerce").array,
    })
    p = pricing.dropna(subset=["effective_from_utc"]).copy()
    p["effective_from_utc"] = p["effective_from_utc"].dt.as_unit("ns")
    p = p.sort_values("effective_from_utc")[["model_id", "effective_from_utc", "effective_end_utc",
                                             "input_price_per_1k", "output_price_per_1k"]]

    ok = t["_t"].notna() & t["model_id"].notna()
    m = pd.merge_asof(t[ok].sort_values("_t"), p, left_on="_t", right_on="effective_from_utc",
                      by="model_id", direction="backward")      # latest price started at or before the turn
    in_force = m["effective_from_utc"].notna() & (m["effective_end_utc"].isna() | (m["_t"] < m["effective_end_utc"]))
    m.loc[~in_force, ["input_price_per_1k", "output_price_per_1k"]] = np.nan
    m["no_effective_price"] = ~in_force
    m["missing_price"] = in_force & (m["input_price_per_1k"].isna() | m["output_price_per_1k"].isna())

    out = t.drop(columns=["_t"]).merge(
        m[["_row", "input_price_per_1k", "output_price_per_1k", "no_effective_price", "missing_price"]],
        on="_row", how="left").sort_values("_row")
    out["no_effective_price"] = out["no_effective_price"].fillna(True).astype(bool)
    out["missing_price"] = out["missing_price"].fillna(False).astype(bool)
    out["missing_tokens"] = out["_in"].isna() | out["_out"].isna()
    out.index = turns.index
    return out


def cost_usd(turns: pd.DataFrame, pricing: pd.DataFrame, time_col: str = "event_time_utc",
             model_col: str = "model_id", in_col: str = "input_tokens", out_col: str = "output_tokens",
             missing_tokens: str = "null") -> pd.Series:
    """Estimated LLM cost per turn, in USD, 6 decimals:
    (input_tokens/1000 * input_price) + (output_tokens/1000 * output_price),
    using the price in force at the turn's time (latest effective_from <= time,
    before effective_end_utc).
    Null when: no price in force (H-13), price missing (H-11), or a token count
    is missing. Policy: missing_tokens="null" (our declared choice: missing is not
    zero). missing_tokens="zero" exists only to show the effect of the other choice."""
    if missing_tokens not in ("null", "zero"):
        raise ValueError("missing_tokens must be 'null' or 'zero'")
    x = _price_turns(turns, pricing, time_col, model_col, in_col, out_col)
    tin, tout = x["_in"], x["_out"]
    if missing_tokens == "zero":
        tin, tout = tin.fillna(0), tout.fillna(0)
    cost = tin / 1000 * x["input_price_per_1k"] + tout / 1000 * x["output_price_per_1k"]
    return cost.round(6).astype("Float64").rename("cost_usd")


def cost_quality_flags(turns: pd.DataFrame, pricing: pd.DataFrame, time_col: str = "event_time_utc",
                       model_col: str = "model_id", in_col: str = "input_tokens",
                       out_col: str = "output_tokens") -> pd.Series:
    """Pipe-separated cost flags per turn: no_effective_price | missing_price | missing_tokens."""
    x = _price_turns(turns, pricing, time_col, model_col, in_col, out_col)
    flags = pd.Series("", index=turns.index, dtype="string")
    for name in ["no_effective_price", "missing_price", "missing_tokens"]:
        flags = flags.where(~x[name], (flags + "|" + name).str.strip("|"))
    return flags.replace("", pd.NA)