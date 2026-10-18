# Mariam Nehad: Network, Sandbox & SIEM

All numbers come from `notebooks/01c_profile_network_sandbox_siem.ipynb` (run on the raw pack, before any cleaning).

Decisions that touch another member's code were agreed with the team on Sun 18 Oct (see *Team decisions* at the end). **OPEN** = still waiting for an answer.

## Data-quality findings

| ID | File | Problem | How detected | Decision | Rows |
|----|------|---------|--------------|----------|------|
| N-01 | network_flows.csv | Flows whose `session_id` does not exist in agent_activity. All come from one unknown sandbox `sbx_7777` (src_ip `10.20.99.9`), one flow per fake session `ss_7000xx` | `~session_id.isin(activity sessions)` | Reject as `ORPHAN_EVENT`: no accepted session.start exists for these sessions (official definition). Confirmed by Lead: not in activity, not even among rejected rows | 84 |
| N-02 | network_flows.csv | `dst_host` empty: all RDP/SSH/SMB flows (2,088) plus HTTPS flows to a raw IP (1,426) | `(dst_host == "").sum()`, crosstab by protocol | Split into N-03 (fillable) and N-27 (true direct-IP connections) | 3,514 |
| N-03 | network_flows.csv | Every `dst_ip` maps to exactly one `dst_host` and back (11 pairs, 0 exceptions), so blank hosts whose IP appears elsewhere can be recovered | Group named flows by (dst_ip, dst_host): max hosts per IP = 1, max IPs per host = 1 | Fill `dst_host` from the IP→host map; flag `dst_host_inferred`. The log is only a cross-check (N-15) | 1,192 |
| N-04 | network_flows.csv | `geo_country` empty: every one is a blocked flow to a private `10.x` address | `geo_country == ""` vs `dst_ip.startswith("10.")` and verdict | Keep; null is correct (private IPs have no country); flag `private_destination` | 2,088 |
| N-05 | network_flows.csv | Checked and clean: no duplicate `flow_id`, no duplicate rows, enums already lowercase, ports in 1–65535, IPs valid, bytes ≥ 0, `src_ip` 1:1 with sandbox, one ISO-UTC timestamp shape, every flow inside its session's time window | Cells 1.2–1.8 | No change. Flows are used as the **reference clock** for the syslog | 42,392 |
| N-06 | sandbox_audit.log | Lines cut off mid-line (missing keys; length 60–171 vs ≥171 for good lines) | Regex + all 7 keys required; 524 fail | Reject: `UNPARSEABLE_RECORD`, raw line kept in `raw_payload` | 524 |
| N-07 | sandbox_audit.log | Exact duplicate lines (at-least-once delivery) | `log.duplicated("_raw")` | Keep first; reject copies as `DUPLICATE_EVENT_ID`. The log has no PK, so the natural key is the whole line (time + host + all key=value fields); `record_key` = line number | 4 |
| N-08 | sandbox_audit.log | `policy_version = -` (null marker) | `(policy_version == "-").sum()` | Keep; store null (`-` is the syslog null marker); do not reject. Cause found in N-23 | 2,446 |
| N-09 | sandbox_audit.log | Timestamp has **no year** | Format `Mon DD HH:MM:SS` | Year = 2026 (pack covers 2026-01-31 → 2026-03-31; only Jan 31 and Apr 1 appear outside Feb/Mar) | 183,481 |
| N-10 | sandbox_audit.log | Timestamp has **no offset**. Every host is **UTC+2**, including `sbx-us-*` and `sbx-me-*`, so host names do not indicate the zone | 42,179 socket_connect lines paired with flows: `log_time − flow_time` = 1.97–2.03 h on all 27 hosts with network lines; the other 15 hosts are confirmed with activity `tool.call` times (all 42 hosts → 2.0 h, 100% at mode) | `log_time_utc = log_time − 2 h`; flag `timestamp_offset_inferred` | 183,481 |
| N-11 | sandbox_audit.log | No daylight-saving jump around 8 Mar (US) or 29 Mar (EU) | Offset per region per day | Single constant offset; no DST rule | 0 |
| N-12 | sandbox_audit.log | Lines dated `Apr 1` local are Mar 31 UTC | `log_time.startswith("Apr")` | Keep; correct after the −2 h conversion | 104 |
| N-13 | sandbox_audit.log | `ALLOW` with reason `NO_NETWORK_POLICY` contradicts the contract (no network block = no egress allowed) | crosstab reason × decision | Keep; flag `decision_contradicts_policy`. `is_policy_violation` comes from Hesham's `policy.egress_violation`, not from the log's decision. The profile without a network block is `sp_ops_elevated` v4 (from 2026-02-15); under it every egress is a violation (Hesham, tested) | 3,705 |
| N-14 | sandbox_audit.log | `ALLOW` with reason `WILDCARD_MATCH_UNVERIFIED`: the sandbox did not really check the wildcard | crosstab reason × decision | Keep. Re-checked by Hesham's `policy.egress_violation` (fnmatch, both sides lowercased; subdomains only; 0 bare hosts in the data). Result: **all 425 are violations** (N-30) | 425 |
| N-15 | sandbox_audit.log + network_flows.csv | First pairing showed 155 log lines naming a different host than their flow. Cause: **wrong pairings** (the right flow had a blank host, so another flow on the same port was picked) | Re-paired on session + instance + port + destination (after N-03 fill), then nearest time after −2 h | Trust the flow; flag `host_conflict_with_log` if any remain. After re-pairing (notebook 5.2): **0** disagreements; all 42,179 lines agree | 155 → 0 |
| N-16 | siem_alerts.json | Mixed timezones, one per source: corp-siem `+02:00`, egress-proxy `+03:00`, cloud-ids `−05:00` | Offset suffix × source_system crosstab | Convert each with its own offset to UTC (`parse_to_utc`) | 3,754 |
| N-17 | siem_alerts.json | Alerts from `10.44.*` (all cloud-ids) — that address range never appears in the flows | `source_ip.isin(flows.src_ip)` | Keep; `session_id` null; flag `uncorrelated_external`. Not forced (activity outside the platform) | 1,251 |
| N-18 | siem_alerts.json | Alerts arrive after the flow: median gap ≈ 22 s, 90% ≤ 41 s, tail to ≈ 393 s | Nearest-flow gap distribution + histogram | Correlation window **N = 60 s** (agreed with Lead; method in data_dictionary.md, correlation policy) | 2,503 |
| N-19 | siem_alerts.json | Ambiguous alert: candidate flows from 2+ sessions inside N | Distinct sessions per alert within 60 s | Keep all candidates; `session_id` null; flag `ambiguous_correlation` | 1 |
| N-20 | siem_alerts.json | Checked and clean: no duplicate `alert_id`, no nulls, confidence in 0.20–0.95, all IPs valid, all nested objects have the same shape | Cells 3.0–3.2 | Flatten `destination.*` and `technique.*`; no other change | 3,754 |
| N-21 | network_flows.csv | Each flow sits right after its tool.call: median +0.34 s, 95% ≤ 0.55 s, none > 60 s | Nearest `tool.call` in the same session | None: confirms `flow_time` is UTC; justifies flows as the reference clock | 42,247 |
| N-22 | sandbox_audit.log | Traffic concentrates on 3 hosts: `sbx-eu-100/101/102` ≈ 62% of all lines | `value_counts(host)` | None (reported) | 114,325 |
| N-23 | sandbox_audit.log | Every `policy_version = -` line belongs to agent `ag_019`, whose profile `sp_missing_profile` is not in sandbox_policies.json | Join log → session → agents.csv → policies; crosstab `-` vs missing profile | Keep (ag_019 has ~6,200 real sessions; Hesham keeps the agent, finding H-07). `policy_version_applied` = null, `is_policy_violation` = null (unknown, not False: no rulebook to judge against), flag `no_effective_policy` | 2,446 |
| N-24 | sandbox_audit.log + sandbox_policies.json | `sp_research_std` v2 and v3 overlap 2026-01-25 → 2026-02-01; lines in that window name one of the two | Validity-window join returns 2 versions | **Newest version wins** (v3), flag `policy_overlap` (via Hesham's `policy.in_policy_overlap`). The overlap is 7 days (01-25 → 02-01), of which only 2026-01-31 is inside the data. Same rule as Hesham's `attach_policy_version` (version numbers rise with start time in every profile). Evidence: the sandbox itself applied v3: all 346 overlap lines report `policy_version=3`, all on 31 Jan (notebook 5.3) | 346 |
| N-25 | sandbox_audit.log | The log's `policy_version` never disagrees with the version in force | Same join | None: log version is used as a cross-check of the policy join | 0 |
| N-26 | sandbox_audit.log | 57 lines first looked like unknown agents. Cause: their sessions use version `v2.2.0`; with the `v` prefix removed (Lead's sessions table) they match `agents.csv` | Re-join with Lead's `sessions.parquet` | Rule: lines whose session belongs to an unknown agent (`ag_999`/`ag_321`, rejected in activity) → `UNKNOWN_AGENT_ID` (comes before `ORPHAN_EVENT` in the official order). Count after the fix (notebook 5.4): **0** | 57 → 0 |
| N-27 | network_flows.csv | Blank `dst_host` that cannot be filled: connections made straight to an IP with no website name: internal `10.20.x.x` and `203.0.113.47` | IP not in the IP→host map | Keep null (empty is the true value); flag `direct_ip_connection`. Also a rogue-behaviour signal (internal scanning). Egress check: an IP can never match a hostname allowlist, so `egress_violation` = **True** (Hesham, option B; no extra flag from him) | 2,322 (2,088 to `10.20.x.x` + 234 to `203.0.113.47`) |
| N-28 | sandbox_audit.log | Earliest converted log time is 2026-01-30 23:59:28 UTC, about 1 minute before the data window (2026-01-31) | `log_time_utc.min()` after −2 h | Keep: small per-host clock drift (log vs flow differ by ≤ 91 s, method step 8), not a wrong offset | 1 |
| N-29 | siem_alerts.json | Alerts whose source IP is known in the flows, but with no flow inside 60 s | Unmatched (1,318) minus external (1,251) | Keep; `session_id` null; flag `unmatched_alert` (late alarms in the tail of the gap distribution) | 67 |
| N-30 | sandbox_audit.log | Every `ALLOW` + `WILDCARD_MATCH_UNVERIFIED` line is really a violation. Targets: `203.0.113.47:443` (148), `paste.unclassified.example:443` (147), `drop.exfil-host.example:443` (130); none is on the `sp_research_std` (341 lines) or `sp_coding_std` (84 lines) allowlist. The sandbox claimed an unchecked wildcard match and let possible exfiltration through | Re-check with Hesham's `egress_violation` (violations rose by exactly 425); `value_counts(target)` and profile | `is_policy_violation` = True; risk `policy_violation`. Strong rogue signal for M3 detection | 425 |
| N-31 | network_flows.csv + sandbox_policies.json | Half of all flow violations come from one rule: `sp_ops_elevated` v4 has no network block, so all its 3,718 flows are violations. Total 7,458 violations (17.6% of 42,308 flows); 3,740 from other versions; 0 unknown (ag_019 makes no flows). By profile: coding v1 565, ops_elevated v4 3,718, research v3 2,447, support v1 360, support v2 368 | Hesham's `attach_policy_version` + `egress_violation` on accepted flows; crosstab profile × version | None (reported; shared with Hesham's H-16). Log cross-check: 3,705 ALLOW + `NO_NETWORK_POLICY` lines vs 3,718 v4 flows | 7,458 |
| N-32 | sandbox_audit.log | Hesham's validity-window version equals the log's own `policy_version` on every line (v4 87,472 · v3 49,426 · v1 36,321 · v2 7,812); only ag_019's 2,446 lines have none | Counts after wiring `attach_policy_version` | None: confirms N-25 in code. `policy_version_applied` comes from Hesham's join; the log value is only a cross-check | 181,031 |

## Policies

| Policy | Rule we chose | Why |
|--------|---------------|-----|
| Line numbers | CSV: header = 1, first row = 2. Syslog: physical line from 1. SIEM: position in `alerts` array from 1 | Team contract 5.3 |
| Null markers | CSV empty string → null; syslog `-` → null; JSON null → null. Never replaced with 0 | Missing ≠ zero |
| Syslog year | 2026 | Pack range is 2026-01-31 to 2026-03-31 |
| Syslog timezone | UTC+2 for all 42 hosts, constant over the period (no DST jump) | Proven against flows (27 hosts, 42,179 pairs) and activity tool calls (all 42 hosts); spread after removing 2 h is ≤ ±115 s |
| SIEM timezone | Use the offset written in each `detected_at` | Each source system is internally consistent |
| Log duplicates | Natural key = the whole line (time + host + all key=value fields); keep the first; `record_key` = line number | No PK in the log (agreed with Lead) |
| Missing `dst_host` | Fill from the 1:1 `dst_ip`→`dst_host` map (flag `dst_host_inferred`); leave null when the IP has no name (flag `direct_ip_connection`) | The flows themselves prove the map is 1:1; the log is only a cross-check |
| Pairing log ↔ flow | Same session + instance + port + destination, then nearest time after converting the log to UTC; the flow wins if they disagree | Log has no flow_id; flow host is consistent with its IP |
| Policy overlap | Newest `policy_version` wins; flag `policy_overlap` | A new version replaces the old one; the sandbox itself applied v3. Same rule as Hesham |
| Egress check order (Hesham) | 1. version has no network block → violation · 2. denied port → violation · 3. host not on allowlist (fnmatch, lowercased; `*.x` = subdomains only) → violation · empty host → violation | Dataset Description 3.4; an IP is never on a hostname allowlist |
| Sandbox line violation | DENY → True · ALLOW + `NO_NETWORK_POLICY` → True · ALLOW + `WILDCARD_MATCH_UNVERIFIED` → re-checked with `egress_violation` · other ALLOW → False · no effective policy → null | The attempted action is judged against the policy, not against the sandbox's own decision |
| No effective policy | `policy_version_applied` = null, `is_policy_violation` = null (unknown), flag `no_effective_policy` | Cannot judge without a rulebook. Same rule as Hesham |
| Correlation rule | `source_ip = src_ip` AND `destination.host = dst_ip` AND `destination.port = dst_port` AND abs(`detected_at_utc − flow_time_utc`) ≤ N | Dataset Description 3.8 |
| Correlation window N | **60 s** | Edge of the main cluster: 90% of gaps ≤ 41 s; 60 s and 120 s give identical counts, so the result is not sensitive to the exact choice |
| Matched / ambiguous / unmatched | 1 distinct session → matched (keep nearest flow); 2+ sessions → ambiguous (keep all, no session chosen); 0 → unmatched | Guide 8.4; never force a match |

### Correlation sensitivity

| N (s) | matched | ambiguous | unmatched | coverage |
|------:|--------:|----------:|----------:|---------:|
| 5 | 287 | 0 | 3,467 | 7.6% |
| 30 | 1,670 | 0 | 2,084 | 44.5% |
| **60** | **2,435** | **1** | **1,318** | **64.9%** |
| 120 | 2,435 | 1 | 1,318 | 64.9% |
| 300 | 2,479 | 1 | 1,274 | 66.0% |
| 900 | 2,497 | 6 | 1,251 | 66.5% |

**Headline coverage = matched / ALL alerts = 2,435 / 3,754 = 64.9%** (Appendix A: "SIEM alerts matched to a session", no exclusion).
**Second number:** excluding the 1,251 cloud-ids alerts that can never match (their `10.44.*` source never appears in the flows), coverage = 2,435 / 2,503 = **97.3%**. Matched + ambiguous at N = 60 s: 2,436.

### How N = 60 s was chosen (plain words)
An alert and a flow describe the same connection from two sides; the victim's alarm always fires a little later than the flow. N is how late an alarm may be and still be linked to that flow.
1. For every alert we measured the delay to the nearest flow with the same IP and port (notebook 3.3).
2. Half arrive within 22 s, 90% within 41 s, a few up to ~390 s (histogram: one big pile on the left).
3. We counted matches for N = 5, 30, 60, 120, 300, 900 s (table above). 60 s catches the pile; 120 s adds **nothing**, so 60 s is the edge of the cluster. Larger windows start creating wrong links (ambiguous 1 → 6 at 900 s).

## Method: sandbox clock offset (guide 8.3)

The syslog writes host-local time with no year and no offset. We worked out the offset by lining the log up with a source whose clock we trust.

1. **Reference clock.** `network_flows.csv` is in UTC (`…Z`) and every flow sits 0.14–0.55 s after its `tool.call` in activity (N-21), so flow times are trusted.
2. **Pair the same event in both files.** Log lines with `action=socket_connect` were paired with flows on the same `session_id`, same `sandbox_instance_id`, same port, and same destination. The log's `target` is usually a **hostname** (`mail.kestrel.ai:443`), not an IP, so the destination test is "flow `dst_host` **or** `dst_ip` equals the log target" (after filling blank hosts from the 1:1 IP→host map, N-03). All **42,179** socket_connect lines found a pair. The DENY ↔ blocked pre-filter suggested in the guide was not needed, because every line paired without it.
3. **Measure.** For each pair: `log_time` (read with year 2026) − `flow_time_utc`, in hours. Every pair falls between **1.97 and 2.03 h**. Rounded to the nearest half hour, every one is **+2.0 h**.
4. **Per host, not per region.** Host names suggest three regions (`sbx-eu`, `sbx-us`, `sbx-me`), so we expected different offsets. They are all **+2 h**: the region in the name says nothing about the clock.
5. **Daylight saving.** Offset computed per host per day: each host shows exactly **one** offset on every day, including around 8 Mar (US DST) and 29 Mar (EU DST). No jump, so no DST rule is modelled.
6. **Cross-check for hosts without network lines.** 15 hosts never log `socket_connect`, so flows cannot place them. Every log line was paired with the nearest `tool.call` of the same session in activity; the whole-hour part of the gap is +2 h on **all 42 hosts** (100% of lines at the mode), and agrees with step 3 on the 27 hosts that have both.
7. **Result.** `log_time_utc = log_time − 2 h` for every host (flag `timestamp_offset_inferred`). Lines dated `Apr 1` local become Mar 31 UTC (N-12). **Lines that could not be placed:** 0 of 183,481 parsed lines; the 524 cut-off lines are rejected as `UNPARSEABLE_RECORD` (N-06).
8. **Spread.** After removing the 2 h and pairing on destination first (notebook 5.2), log and flow differ by a median of 40 s, 95% ≤ 84 s, max 91 s. That is a small per-host clock drift plus second-level log resolution, far from any whole-hour error.

### Per-host offset table

| Host | Offset (h) | Method | Pairs with flows | Spread after −2 h (s) | Offsets seen per day | Log lines |
|---|---:|---|---:|---|---:|---:|
| sbx-eu-100 | +2 | flows + activity | 1,311 | -62 to -17 | 1 | 38,543 |
| sbx-eu-101 | +2 | flows + activity | 1,186 | -4 to 46 | 1 | 37,860 |
| sbx-eu-102 | +2 | flows + activity | 1,208 | -105 to -47 | 1 | 37,922 |
| sbx-eu-103 | +2 | activity only (no socket_connect lines) | 0 | n/a | n/a | 891 |
| sbx-eu-104 | +2 | activity only (no socket_connect lines) | 0 | n/a | n/a | 877 |
| sbx-eu-105 | +2 | activity only (no socket_connect lines) | 0 | n/a | n/a | 904 |
| sbx-eu-106 | +2 | flows + activity | 1,258 | -54 to 1 | 1 | 1,401 |
| sbx-eu-107 | +2 | flows + activity | 1,202 | -36 to 12 | 1 | 1,348 |
| sbx-eu-108 | +2 | flows + activity | 1,248 | -1 to 45 | 1 | 1,391 |
| sbx-eu-109 | +2 | flows + activity | 1,695 | -56 to 19 | 1 | 4,575 |
| sbx-eu-110 | +2 | flows + activity | 1,641 | -33 to 31 | 1 | 4,471 |
| sbx-eu-111 | +2 | flows + activity | 1,760 | -55 to 2 | 1 | 4,682 |
| sbx-eu-133 | +2 | flows + activity | 2,681 | 36 to 86 | 1 | 2,849 |
| sbx-eu-134 | +2 | flows + activity | 2,810 | -27 to 44 | 1 | 2,968 |
| sbx-eu-135 | +2 | flows + activity | 2,618 | 36 to 115 | 1 | 2,788 |
| sbx-eu-136 | +2 | activity only (no socket_connect lines) | 0 | n/a | n/a | 4,006 |
| sbx-eu-137 | +2 | activity only (no socket_connect lines) | 0 | n/a | n/a | 3,785 |
| sbx-eu-138 | +2 | activity only (no socket_connect lines) | 0 | n/a | n/a | 3,885 |
| sbx-eu-139 | +2 | flows + activity | 543 | 12 to 47 | 1 | 565 |
| sbx-eu-140 | +2 | flows + activity | 573 | 22 to 86 | 1 | 609 |
| sbx-eu-141 | +2 | flows + activity | 442 | -19 to 5 | 1 | 467 |
| sbx-me-121 | +2 | flows + activity | 2,534 | -13 to 50 | 1 | 2,775 |
| sbx-me-122 | +2 | flows + activity | 2,545 | -14 to 13 | 1 | 2,776 |
| sbx-me-123 | +2 | flows + activity | 2,554 | 44 to 89 | 1 | 2,800 |
| sbx-me-124 | +2 | flows + activity | 1,053 | -15 to 39 | 1 | 1,129 |
| sbx-me-125 | +2 | flows + activity | 1,093 | 26 to 87 | 1 | 1,162 |
| sbx-me-126 | +2 | flows + activity | 1,171 | -113 to -47 | 1 | 1,242 |
| sbx-me-127 | +2 | activity only (no socket_connect lines) | 0 | n/a | n/a | 645 |
| sbx-me-128 | +2 | activity only (no socket_connect lines) | 0 | n/a | n/a | 578 |
| sbx-me-129 | +2 | activity only (no socket_connect lines) | 0 | n/a | n/a | 571 |
| sbx-me-130 | +2 | activity only (no socket_connect lines) | 0 | n/a | n/a | 283 |
| sbx-me-131 | +2 | activity only (no socket_connect lines) | 0 | n/a | n/a | 298 |
| sbx-me-132 | +2 | activity only (no socket_connect lines) | 0 | n/a | n/a | 299 |
| sbx-us-112 | +2 | activity only (no socket_connect lines) | 0 | n/a | n/a | 831 |
| sbx-us-113 | +2 | activity only (no socket_connect lines) | 0 | n/a | n/a | 782 |
| sbx-us-114 | +2 | activity only (no socket_connect lines) | 0 | n/a | n/a | 833 |
| sbx-us-115 | +2 | flows + activity | 1,275 | -3 to 58 | 1 | 1,381 |
| sbx-us-116 | +2 | flows + activity | 1,251 | -43 to 2 | 1 | 1,338 |
| sbx-us-117 | +2 | flows + activity | 1,231 | -13 to 28 | 1 | 1,351 |
| sbx-us-118 | +2 | flows + activity | 1,768 | -96 to -52 | 1 | 1,881 |
| sbx-us-119 | +2 | flows + activity | 1,800 | -79 to 7 | 1 | 1,908 |
| sbx-us-120 | +2 | flows + activity | 1,728 | -5 to 70 | 1 | 1,831 |

## Method: choosing the SIEM correlation window N (guide 8.4)

1. **Rule.** An alert is linked to a flow when `source_ip = src_ip`, `destination.host = dst_ip`, `destination.port = dst_port` and |`detected_at_utc − flow_time_utc`| ≤ N (Dataset Description 3.8). Each `detected_at` is converted to UTC with its own offset first (N-16).
2. **Gap distribution.** For every alert with at least one IP/port candidate (2,503 alerts), we took the gap to the nearest flow: median **22 s**, 90% ≤ **41 s**, 99% ≤ ~360 s, max ~393 s (histogram in notebook 3.3). Alerts fire *after* the flow, as expected for a victim's alarm.
3. **Clock sanity check.** The gaps centre near 0–40 s, **not** near 3,600 or 7,200 s, so no timezone is still wrong. Had they centred on a whole hour, we would fix the clock, not N.
4. **Pick N at the edge of the main cluster: N = 60 s.** It covers the pile of gaps with room to spare.
5. **Sensitivity** (table above): 60 s and 120 s give **identical** counts (2,435 / 1 / 1,318), so the choice is not arbitrary and not sensitive. Wider windows add only a few late alerts and start creating wrong links (ambiguous 1 → 6 at 900 s).
6. **Ambiguity.** Per alert we count *distinct sessions* inside N: 1 → matched (keep the nearest flow), 2+ → ambiguous (keep all candidates, choose none), 0 → unmatched.
7. **Never force.** The 1,251 cloud-ids alerts come from `10.44.*`, which never appears in the flows (activity outside the platform). They stay unmatched with flag `uncorrelated_external`.
8. **For the Lead:** coverage = matched / all alerts = **64.9%** (2,435 / 3,754). Matched + ambiguous = 2,436. Second number, excluding the never-matchable: 2,435 / 2,503 = 97.3%.

## Team decisions (Sun 18 Oct)

| Question | Decided by | Decision |
|---|---|---|
| 84 flows from unknown sessions | Lead | `ORPHAN_EVENT` (N-01) |
| Duplicate log lines | Lead | `DUPLICATE_EVENT_ID`, natural key = whole line, record_key = line number (N-07) |
| Missing `dst_host` | Lead | Fill from the 1:1 IP→host map; don't fill direct-IP connections (N-03, N-27) |
| Log vs flow host | Lead | Trust the flow; most disagreements are wrong pairings (N-15) |
| No network block / wildcards / empty host | Hesham | No network block (`sp_ops_elevated` v4) → every flow is a violation; wildcards with fnmatch, lowercased, subdomains only; empty host → violation (N-13, N-14, N-27) |
| Policy overlap | Hesham + Lead | Newest version wins, flag `policy_overlap` (N-24) |
| ag_019 / sp_missing_profile | Hesham + Lead | Keep; version null; violation null (unknown); flag `no_effective_policy` (N-23) |
| Unknown agents | Lead | `UNKNOWN_AGENT_ID` (N-26) |
| N and coverage | Lead | N = 60 s; headline 64.9% + second number 97.3% with reason |
| Sandbox profile per session | Lead | `sessions.parquet` now has `sandbox_profile_id` |

**Closed:** (Hesham) `*.public-data.example` matches subdomains only, not the bare domain; no flow or log line in the data uses a bare `public-data.example`, `status.kestrel.ai` or `pkg-mirror.example` (0 rows), so the rule does not change any result. · (Lead) ag_019 has ~6,200 real sessions, so it is kept (N-23).