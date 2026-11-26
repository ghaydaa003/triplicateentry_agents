# Bonus (+1): the window analysis checked against a non-window version

Owner: Ghaydaa (Team Lead).

The bonus asks for one Spark analysis computed with a window function and shown
to match a version written without one. The analysis is **DF 4**, the one
Appendix C marks `(window)`: the per-session escalation chain, each policy
violation in time order with the gaps between them.

Both versions live in `kestrel/spark/analyses_df.py`:

| | function | how it gets there |
|---|---|---|
| window | `session_escalation_chain` | `row_number`, `lag`, `first` and `count` over `partitionBy(session_id).orderBy(event_time_utc, source_line)` |
| non-window | `session_escalation_chain_without_windows` | a self-join counting predecessors, a join to `violation_seq - 1`, a join to `violation_seq = 1`, and `groupBy` |

The check is `tests/test_window_matches_non_window.py`:

```bash
docker compose --profile spark run --rm spark \
    python -m pytest tests/test_window_matches_non_window.py -v
```

## The result

```
window rows        6,583
non-window rows    6,583
only in window         0
only in non-window     0
```

Row for row, over every violating tool call in the warehouse - not a sample.

The comparison uses `exceptAll`, not `except`, in both directions. `exceptAll`
keeps duplicates, so two rows that should be distinct and have collapsed into
one are caught; `except` would forgive exactly the kind of duplicate a wrong
window frame produces. Running it only one way would miss rows the non-window
version invents.

## Why this is worth more than the mark

The four windowed columns fail quietly when they fail. A `lag` that reaches
across a session boundary because the partition key was wrong, an off-by-one in
`row_number`, a tie ordered differently on each run - none of them raise, and
all of them produce numbers that look reasonable. A reviewer cannot spot them by
reading the output, because the output is 6,583 plausible rows.

The only way to find that class of bug is to compute the same answer by a route
that shares no code with the first. That is also why the non-window version
spells out the ordering the long way:

```python
(b_time < a_time) | ((b_time == a_time) & (b_line <= a_line))
```

the same two-part ordering the window version declares, because otherwise the
two would disagree on tied rows for a reason that is not a bug. There are no
ties in this data - checked, zero sessions have two violations sharing an
`event_time_utc` - so the tiebreak is insurance, but leaving it out would make
the comparison weaker than it looks.

The test also asserts that it **can** fail. `test_the_comparison_can_actually_fail`
perturbs one row of the non-window result and checks the comparison notices. A
test asserting two things are equal is worth nothing if it would pass when they
are not.

## Which version ships, and why

The window version. Both are correct; they are not equally cheap:

| | window | non-window |
|---|---|---|
| `Window` nodes | 6 | 0 |
| `Exchange` (shuffles) | 8 | **94** |
| sort-merge joins | 0 | 8 |
| broadcast joins | 4 | 47 |
| wall time | 4.8 s | 5.8 s |

Eight shuffles against ninety-four. The wall times are close only because this
warehouse is small enough that 94 shuffles of a few thousand rows still fit in
seconds.

The gap would not stay small. The self-join is bounded by what one session
holds - 6,583 violations over 3,315 sessions, and the busiest session has 7, so
the join compares at most 7 x 7 rows per session rather than 6,583 x 6,583. On a
warehouse where one session held thousands of violations that bound disappears
and the join grows with the square of the worst session, while the window
version stays linear in the rows. That is the honest reason the window version
is the one in `run_lead()` and this one exists to check it.
