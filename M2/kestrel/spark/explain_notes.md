# Spark plan explained

Owner: Ghaydaa (Team Lead). The analysis is **DF 1**, daily session volume and
policy-violation rate by agent/version, in `kestrel/spark/analyses_df.py`.

Everything quoted here is produced by one script, so it can be re-checked
rather than taken on trust:

```bash
docker compose --profile spark run --rm spark python scripts/explain_plan.py
```

DF 1 was chosen because it is the only one of my four that exercises all four
questions at once: it scans three tables, joins twice with two different
strategies, shuffles three times, and is keyed on a column whose distribution
I can compare against the documented tenant skew.

A note on how the plan was captured. `df.explain()` called before the query
runs reports `isFinalPlan=false`, because under adaptive query execution the
real plan is not settled until Spark has measured each shuffle. The script
calls `df.collect()` first and then `explain()` on the same DataFrame, which
reports `isFinalPlan=true` and prints both trees. `df.count()` would not work:
it replaces the projection with a count aggregate, so it runs a *different*
plan and leaves this one unexecuted. The initial plan is in the script output;
the final plan is below, with the long projection and file paths shortened.

## The plan

```
AdaptiveSparkPlan isFinalPlan=true
+- == Final Plan ==
   ResultQueryStage 5
   +- *(6) Sort [full_date#26 ASC NULLS FIRST, agent_id#2 ASC NULLS FIRST, release_version#3 ASC NULLS FIRST], true, 0
      +- AQEShuffleRead coalesced
         +- ShuffleQueryStage 4
            +- Exchange rangepartitioning(full_date#26 ASC NULLS FIRST, agent_id#2 ASC NULLS FIRST, release_version#3 ASC NULLS FIRST, 8), ENSURE_REQUIREMENTS, [plan_id=421]
               +- *(5) Project [full_date, date_key, iso_year_week, day_name, is_weekend, agent_id, release_version, sessions, sessions_with_violation, sessions_unknown, violation_rate, violation_rate_upper, tool_calls, violating_calls, unknown_calls, call_violation_rate]
                  +- *(5) BroadcastHashJoin [date_key#24], [date_key#37], LeftOuter, BuildRight, false, false
                     :- *(5) HashAggregate(keys=[date_key#24, agent_id#2, release_version#3], functions=[...])
                     :  +- AQEShuffleRead coalesced
                     :     +- ShuffleQueryStage 3
                     :        +- Exchange hashpartitioning(date_key#24, agent_id#2, release_version#3, 8), ENSURE_REQUIREMENTS, [plan_id=366]
                     :           +- *(4) HashAggregate(keys=[date_key#24, agent_id#2, release_version#3], functions=[...])
                     :              +- *(4) Project [agent_id#2, release_version#3, date_key#24, tool_calls#102L, violating_calls#103L, unknown_calls#104L, (violating_calls#103L > 0) AS has_violation#105, ((violating_calls#103L = 0) AND (unknown_calls#104L > 0)) AS is_unknown#106]
                     :                 +- *(4) Project [agent_id#2, release_version#3, date_key#24, coalesce(tool_calls#67L, 0) AS tool_calls#102L, coalesce(violating_calls#68L, 0) AS violating_calls#103L, coalesce(unknown_calls#69L, 0) AS unknown_calls#104L]
                     :                    +- *(4) BroadcastHashJoin [session_id#0], [session_id#40], LeftOuter, BuildRight, false, false
                     :                       :- *(4) ColumnarToRow
                     :                       :  +- FileScan parquet [session_id#0,agent_id#2,release_version#3,date_key#24] Batched: true, DataFilters: [], Format: Parquet, Location: InMemoryFileIndex[.../warehouse_parquet/<table>], PushedFilters: [], ReadSchema: struct<session_id:string,agent_id:string,release_version:string>
                     :                       +- BroadcastQueryStage 2
                     :                          +- BroadcastExchange HashedRelationBroadcastMode(List(input[0, string, true]),false), [plan_id=278]
                     :                             +- *(3) HashAggregate(keys=[session_id#40], functions=[...])
                     :                                +- AQEShuffleRead coalesced
                     :                                   +- ShuffleQueryStage 0
                     :                                      +- Exchange hashpartitioning(session_id#40, 8), ENSURE_REQUIREMENTS, [plan_id=125]
                     :                                         +- *(1) HashAggregate(keys=[session_id#40], functions=[...])
                     :                                            +- *(1) Project [session_id#40, is_policy_violation#60]
                     :                                               +- *(1) Filter isnotnull(session_id#40)
                     :                                                  +- *(1) ColumnarToRow
                     :                                                     +- FileScan parquet [session_id#40,is_policy_violation#60,date_key#66] Batched: true, DataFilters: [isnotnull(session_id#40)], Format: Parquet, Location: InMemoryFileIndex[.../warehouse_parquet/<table>], PushedFilters: [IsNotNull(session_id)], ReadSchema: struct<session_id:string,is_policy_violation:boolean>
                     +- BroadcastQueryStage 1
                        +- BroadcastExchange HashedRelationBroadcastMode(List(cast(input[4, int, true] as bigint)),false), [plan_id=151]
                           +- *(2) ColumnarToRow
                              +- FileScan parquet [full_date#26,day_name#32,is_weekend#33,iso_year_week#36,date_key#37] Batched: true, DataFilters: [], Format: Parquet, Location: InMemoryFileIndex[.../warehouse_parquet/<table>], PushedFilters: [], ReadSchema: struct<full_date:date,day_name:string,is_weekend:boolean,iso_year_week:string>```

## 1. What is scanned

Three `FileScan parquet` nodes, one per table, and nothing else — no table is
read twice and no intermediate result is written to disk.

The two interesting details are both about what Spark did **not** read.

`fact_session` is stored partitioned by `date_key`, one directory per day. In
the scan, `date_key#24` appears in the output column list but **not** in
`ReadSchema: struct<session_id,agent_id,release_version>`. That is the
partition column being recovered from the directory name instead of being read
out of the files. It costs nothing.

The `fact_tool_call` scan carries `PushedFilters: [IsNotNull(session_id)]`.
Spark pushed that predicate down into the Parquet reader, so rows failing it
are discarded while the file is being decoded rather than afterwards. Parquet
is columnar, so the scan also reads only the columns the query asks for: two
of `fact_tool_call`'s 28, plus `date_key` from the directory name. This is the
concrete payoff of the decision in `session.py` to have Spark read Parquet
rather than PostgreSQL over JDBC: a JDBC read appears as one opaque
`Scan JDBCRelation` with none of this visible.

`ColumnarToRow` above each scan is the handoff from Parquet's columnar batches
to row-at-a-time execution. `*(1)`, `*(4)` and so on mark whole-stage code
generation: everything sharing a number is compiled into a single Java method,
so no row is materialised between those operators.

## 2. How the joins are executed

Both joins are **`BroadcastHashJoin ... BuildRight`**, and neither side is sorted.

The second one is deliberate. `dim_date` is 120 rows, so `analyses_df.py` wraps
it in `F.broadcast(...)`: Spark ships the whole dimension to every executor and
builds a hash table there, and the fact side never moves. For a 120-row
dimension against an aggregate, any other strategy would be waste.

The first one is the more interesting case, because **I did not ask for it**.
The per-session rollup of `fact_tool_call` is an aggregate over 319,361 rows,
and its size is not knowable before it runs. Spark's cost-based planner
estimated it small enough to broadcast, and adaptive execution confirmed that
estimate against the measured 100,000-row result before committing — the
`BroadcastQueryStage 2` node is that confirmation. Had the rollup come out
large, AQE would have fallen back to a sort-merge join at that point without
the query being rewritten. The join on `session_id` is therefore a broadcast
join by Spark's choice, not mine, and the plan records the choice being made.

## 3. Where the shuffles are

Three `Exchange` nodes, which is three shuffles, and each one is there for a
reason the query cannot avoid:

| Node | Partitioning | Why |
|---|---|---|
| `plan_id=125` | `hashpartitioning(session_id, 8)` | every row of one session must meet, to count its violations |
| `plan_id=366` | `hashpartitioning(date_key, agent_id, release_version, 8)` | the group-by key of the final aggregate |
| `plan_id=421` | `rangepartitioning(full_date, agent_id, release_version, 8)` | the closing `orderBy`; a global sort needs range partitioning so partition *n* sorts entirely before partition *n+1* |

Both aggregates are split into a `HashAggregate(partial_…)` below the Exchange
and a full `HashAggregate` above it. That is Spark's map-side combine: each
partition reduces its own rows before anything crosses the network, so the
shuffle at `plan_id=125` carries 100,000 pre-aggregated rows rather than
319,361 raw ones.

Three `AQEShuffleRead coalesced` nodes sit directly above the shuffles. 8
partitions were requested; after each shuffle AQE measured what actually
landed and merged the undersized partitions, because scheduling an empty task
costs more than the work it does. The last aggregate produces only 805 rows,
so coalescing there is almost the whole benefit. This is the setting in
`session.py` that reduced `spark.sql.shuffle.partitions` from Spark's default
200 to 8 doing its job — 200 partitions over 805 rows would be 200 tasks and
199 of them nearly empty.

## 4. What the skew response changed — and where it did not

The documented skew is across tenants, and it is real:

| tenant | sessions | share | tool calls |
|---|---|---|---|
| tn_001 | 56,762 | 56.8% | 204,695 |
| tn_002 | 15,552 | 15.6% | 38,178 |
| tn_003 | 15,417 | 15.4% | 38,697 |
| tn_005 | 10,206 | 10.2% | 33,320 |
| tn_006 | 2,063 | 2.1% | 4,471 |

`tn_004` does not appear: it is the alias Hesham found (H-01) and
`dim_tenant` resolves it to `tn_003`, so it carries no sessions of its own.
Five keys, not six, is itself part of the skew.

**In DF 1 the skew response changes nothing, and that is the honest answer.**
The script runs DF 1 twice, with `spark.sql.adaptive.skewJoin.enabled` true and
false, and compares the plans with the per-run identifiers stripped:

```
plan identical with skewJoin on and off: True
```

That is the expected result rather than a disappointing one. DF 1 shuffles on
`session_id`, which is unique — 100,000 keys of one row each — and then on
`(date_key, agent_id, release_version)`, which spreads over 805 groups. Neither
key is the skewed one. Skew handling is not a setting that makes queries
faster; it is a repair for one specific failure, and claiming it helped here
would be claiming something I did not measure.

So I measured where it *would* matter. Partitioning the sessions on
`tenant_id` into 8 partitions, with and without salting the key:

```
no salt  non-empty 4/8  biggest  56,762   ['56,762', '15,552', '15,417', '12,269']
salt 2   non-empty 5/8  biggest  29,548   (+48% on the biggest partition)
salt 4   non-empty 7/8  biggest  28,473   (+50% on the biggest partition)
salt 8   non-empty 8/8  biggest  15,827   (+72% on the biggest partition)
salt 16  non-empty 8/8  biggest  17,513   (+69% on the biggest partition)
```

The salted row counts move by a few dozen between runs, because the salt is
drawn from `rand()` and the draw depends on how the input happens to be
partitioned. The unsalted line and the percentages are stable.

Unsalted, five tenant keys hash into **four** partitions: half the cores sit
idle, and one task handles 56,762 rows while its neighbours handle 12,000. A
stage finishes when its slowest task finishes, so that stage costs what the
biggest partition costs. An 8-way salt spreads the work across all eight
partitions and cuts the biggest to 15,749 — a **72% reduction**, and close to
the 12,500 that perfect balance would give. Salting past 8 is worse, not
better: 16 salts make 80 key combinations land unevenly in 8 buckets again.

I also checked whether Spark's *automatic* skew-join split would have saved the
trouble. It would not:

```
map-side partitions: {'fact_session': 20, 'fact_tool_call': 20}
threshold=256MB  factor=5 advisory=64MB   force=false -> split applied: False
threshold=1KB    factor=1 advisory=16KB   force=false -> split applied: False
threshold=1KB    factor=1 advisory=16KB   force=true  -> split applied: False
```

The split never engages — not at Spark's defaults, not with the threshold
driven down to 1 KB and the factor to 1, and not with
`forceOptimizeSkewedJoin` on. Every `AQEShuffleRead` in those plans reads
`coalesced`; none reads `skewed`. The map-side task count is reported because
AQE splits an oversized reduce partition along map-task boundaries, so it is
one of the things that has to be sufficient — and it varies with the machine:
20 tasks on a laptop with twelve cores, 2 on a two-core container, with the
same negative result either way.

I am recording this as a measurement, not as a diagnosis. The plan says the
rule did not apply; it does not say which of its preconditions failed, and I
am not going to guess at one. What matters for the project is the decision
that follows, and that decision does not depend on knowing why: **the response
to this dataset's skew cannot be a configuration flag, because the flag does
nothing here.** It has to be the salt, which is measured above and works.

`skewJoin.enabled` stays on in `session.py` because it costs nothing and
would help on a bigger warehouse, but it is not the response to *this*
dataset's skew. The response is salting, and it belongs in the analyses that
are actually keyed on tenant — DF 3 and SQL 5 — not in mine.

## A fourth shuffle, in SQL 4

Worth recording because it looks like a defect and is not. Running SQL 4
prints, fourteen times:

```
WARN WindowExec: No Partition Defined for Window operation!
Moving all data to a single partition
```

That is `RANK() OVER (ORDER BY tool_attempts DESC)`. Ranking sessions
*against each other* is a global ordering, so by definition it has no partition
key, and Spark must bring every row to one partition to produce it. The warning
is correct and the operation is unavoidable. It is affordable only because it
runs on the aggregate — roughly 98,000 one-row-per-session records — rather
than on the 319,361 raw tool calls, and because the aggregate happens before
the window, not after. On a larger warehouse the same query would need a
two-stage approach: rank within partitions, keep the top *n* of each, then rank
the survivors globally.
