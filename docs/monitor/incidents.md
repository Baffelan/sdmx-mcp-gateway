# Monitor Incidents

Written by the `monitor-triage` routine. Newest entry first.
Each scheduled run commits to its own branch and merges into `main`, so this
file is the canonical record and the routine's memory across runs.

## 2026-12-03T18:43Z - cycle 1579

**Changed:** ESTAT `healthy` -> `gateway_issue`, new occurrence of the
chronic `list_dataflows` 60s call-deadline timeout. First seen at cycle 1578
(2026-12-03T16:01:22Z), still present at cycle 1579 (2026-12-03T18:01:22Z,
the newest cycle). All other 11 endpoints read `healthy`. `stale: false`,
`gateway_up: true`. No contract assertion is `broken` or
`capability_appeared`; `/api/contracts` `changes` only shows the ECB
contract-only 503 episode from cycle 1575 finishing its recovery (already
reported last run) and a cosmetic ILO `encoding:structure_xml`
charset/version header-order flip (known cosmetic noise, verdict stays `ok`).

### ESTAT: list_dataflows 60s timeout recurs, still open at latest cycle

**Cycle saw:** at both cycle 1578 and 1579, ESTAT's only failing check is
`gateway metadata: tool call list_dataflows timed out after 60.0s`. Gateway
data and both direct checks (metadata, data) are not in `failing`; direct
json stays `skipped` by design. This is the distinct call-deadline-timeout
signature ("gateway metadata: tool call ... timed out"), not the empty-
`Error:` bug reported last run (that one already recovered by cycle 1576
and has not recurred).

**Live recheck:** direct `GET
.../eurostat/api/dissemination/sdmx/2.1/dataflow/ESTAT/all/latest`
(the bulk listing `list_dataflows` has to fetch and parse) answered `200` in
31.7s for 38.5MB, just the download, before any gateway-side XML parsing.
This is consistent with the provider being slow/large rather than down, and
with every prior recheck of this pattern. Could not recheck the gateway's
own `list_dataflows` tool call directly: `sdmx-mcp-gateway-production.up.
railway.app` is not on this routine's network allowlist.

**Classification:** `gateway_issue` -> ours, not ESTAT's. The 60s deadline in
our own tool call is firing against a bulk listing that, on the evidence
above, can take over 30s just to download before parsing, leaving little
margin under variable provider latency.

**History:** recurring chronic pattern, distinct from the empty-error bug.
Prior occurrences: cycles 54-55, 1524-1525, 1536-1537, 1540-1542, 1568-1569.
This occurrence (1578, still open at 1579) is new since the last one closed
at 1569; two cycles (4h) so far, within the usual 1-3 cycle range for this
pattern.

**Recommended action:** unchanged from the standing open item: either raise
the call deadline for `list_dataflows` on ESTAT specifically, or make the
bulk listing fetch/parse faster (e.g. streaming parse instead of buffering
the full 38MB response). Not a new bug to file; the existing one is already
tracked.

**Could not determine:** whether this occurrence resolves within the usual
1-3 cycle window, since cycle 1579 is the newest cycle available at run time
and the failure was still present when checked.

## 2026-12-03T12:45Z - cycle 1576

**Changed:** two independent flaps between runs, both already resolved by
the newest cycle. (1) ESTAT `healthy` -> `gateway_issue` -> `healthy` at
cycle 1575, the chronic empty-`Error:` message bug. (2) ECB contract-only
503 episode at cycle 1575 -> clean at cycle 1576, a flap visible only in
`/api/contracts`, not in `/api/history` (the standing monitor bug already in
`open_items`). All 12 endpoints read `healthy` at the newest cycle (1576),
`stale: false`, `gateway_up: true`.

### ESTAT: empty-error-message bug recurs, recovered by next cycle

**Cycle saw:** at cycle 1575 (2026-12-03T10:01:22Z), ESTAT's single failing
check was `gateway metadata: Error:` (empty message). Gateway data and both
direct checks (metadata, data) were not listed as failing; direct json stays
`skipped` by design (Eurostat returns 406 for SDMx-JSON). By cycle 1576
(2026-12-03T12:01:22Z, the newest cycle), ESTAT shows `healthy` with
`failing: []`, and `/api/status` confirms all checks `ok: true`.

**Live recheck:** ESTAT's small single-flow metadata call
(`/dataflow/ESTAT/nama_10_gdp/latest?references=none`) answered `200` in
0.7s. The bulk listing (`/dataflow/ESTAT/all/latest?references=none`, what
`list_dataflows` has to fetch) answered `200` in 41.5s for 38.5MB, the same
"large, slow bulk listing" shape seen in every prior recheck of this
endpoint, not an outage. Could not recheck the gateway's own metadata tool
call directly: `sdmx-mcp-gateway-production.up.railway.app` is not on this
routine's network allowlist.

**Classification:** `gateway_issue` -> ours, not ESTAT's. The empty message
matches the known bug in `tools/sdmx_tools.py`, where a bare `except
Exception` returns `str(e)`, which is empty for some exception types.

**History:** recurrence of the chronic empty-error pattern, last seen at
cycle 1563 (12 cycles / 24h earlier) and cycle 1551 before that (also a
12-cycle gap). This is now a near-24h-periodic recurrence rather than a
random one; worth watching whether the interval holds. Distinct from the
`list_dataflows` 60s-timeout pattern (different failing signature: "gateway
metadata", not "gateway data", and this one ran a single cycle as usual).

**Recommended action:** unchanged from prior runs: log `repr(e)` or
`type(e).__name__` instead of bare `str(e)` in the ESTAT metadata exception
handler so a future occurrence says something. Given the now-regular ~24h
interval, worth prioritizing over "someday."

**Could not determine:** what the underlying exception actually was, since
the gateway only recorded an empty string; also whether this occurrence and
the same-cycle ECB contract blip below share a common cause (e.g. a brief
network hiccup on the monitor's own egress at cycle 1575) or are unrelated
coincidences at the same cycle.

### ECB: contract-only 503 episode, invisible in /api/history, recovered

**Cycle saw:** `/api/contracts` `changes` (current cycle 1576 vs the
immediately preceding cycle, 1575) shows ten ECB assertions moving `was:
"503"` -> `now:` healthy values (`200`, `404`, or the normal content-type
string), all `verdict: ok`: `auth:listing`, `constraint:availableconstraint`,
`dialect:sdmx3`, `encoding:structure_xml`, `errors:missing_artefact`,
`references:all`, `references:contentconstraint`, `references:descendants`,
`references:parents`, `references:parentsandsiblings`. ECB's core-check
status in `/api/history` reads `healthy` at both 1575 and 1576, with
`failing: []` throughout, confirming this was a contract-level-only episode:
exactly the standing monitor bug already in `open_items` ("`/api/history`
computes status without contracts, so a contract-only degraded state never
shows up in `/api/history`"), now observed in practice for ECB the way it
previously was for ILO (cycle 1558).

**Live recheck:** direct `GET
.../dataflow/ECB/EXR/latest` answered `200` in 1.1s just now, consistent
with the current matrix (all 12 ECB assertions read `ok` at cycle 1576).

**Classification:** provider-side transient (`503` is a provider response,
not a gateway code path), already resolved. Not a repeat of the longer ECB
`provider_down` episode at cycle 1552 (that one also hit the direct path per
`/api/history`; this one left `/api/history` clean throughout).

**History:** first observed contract-only episode for ECB specifically;
the same shape (contract-only, invisible in `/api/history`) was previously
seen on ILO at cycle 1558-1561.

**Recommended action:** none for ECB itself (resolved, single cycle). The
underlying gap -- `/api/history` not reflecting contract-only degraded
states -- is still worth fixing in the monitor so these episodes show up
without relying on this routine's manual contracts-diff reading.

**Could not determine:** how long the ECB 503s lasted within cycle 1575
(single request snapshot vs sustained), or whether this correlates with the
ESTAT flap above.

## 2026-12-03T06:43Z - cycle 1573

**Changed:** ILO `gateway_issue` -> `healthy` (recovered; this closes out the
occurrence opened at cycle 1570 and reported above).

### ILO: gateway data path recovered by the next cycle

**Cycle saw:** at cycle 1570 ILO's gateway data check read `probe status:
error; HTTP 403 from provider.`, the occurrence reported in the previous run.
History (`/api/history?hours=48`) shows ILO back to `healthy`, no failing
checks, at cycle 1571 (2026-12-03T02:01:22Z) and has stayed `healthy` through
cycles 1572 and 1573 (latest, 2026-12-03T06:01:22Z). The current `/api/status`
cycle shows all 12 endpoints `healthy`, `stale: false`, `gateway_up: true`.

**Live recheck:** none needed; the monitor's own cycle 1573 finished minutes
before this run and already shows ILO clean on every check.

**Classification:** confirms the previous entry's read: `gateway_issue` by
the monitor's rule, but this exact one-cycle-and-gone shape matches the
chronic intermittent provider-edge block already tracked in `open_items`,
not a code defect. Resolved after a single cycle, consistent with every
prior occurrence of this signature.

**History:** new at cycle 1570, recovered by cycle 1571, held healthy through
1573. Closing the open item from the previous run; re-open only if this exact
gateway-only 403 shape recurs.

**Recommended action:** none. Continue treating a fresh occurrence of this
shape as routine unless it starts running longer than one or two cycles.

**Could not determine:** nothing outstanding; this entry only confirms
recovery of an already-reported occurrence.

### Also checked, no change

Contract matrix at cycle 1573 shows one `changes` entry (ILO
`encoding:structure_xml` `was: 403` -> `now:` normal content-type, `verdict:
ok`), the same recovery reflected above, not a new assumption break. The
`STATSNZ auth:listing` `capability_appeared` entry is present in the matrix
but is the long-standing one first seen at cycle 60 (not in the `changes`
array this cycle); no new contract break or capability appeared.

## 2026-12-03T00:43Z - cycle 1570

**Changed:** (1) ILO `healthy` -> `gateway_issue`, still showing that way as
of this run's newest cycle (not yet resolved). (2) ESTAT `healthy` ->
`gateway_issue` -> `healthy` (flap between runs, already resolved).

### ILO: gateway data path failing, direct path clean

**Cycle saw:** at cycle 1570 (2026-12-03T00:01:22Z, the newest cycle as of
this run), ILO's single failing check is `gateway data: probe status: error;
HTTP 403 from provider.` Gateway metadata and all three direct checks
(metadata, data, json) read `ok: true` the same cycle, with direct data
returning a real observation (`8.973`, period `2011`). All 12 contract
assertions for ILO read `ok` or `ignored`; the only `changes` entry is the
long-standing cosmetic `encoding:structure_xml` charset/version attribute
flip, verdict still `ok`. History shows ILO healthy at cycles 1568 and 1569,
so this is a fresh, single-cycle-old occurrence, not a continuation of the
`degraded` episode already closed and reported at cycle 1565.

**Live recheck:** `GET https://sdmx.ilo.org/rest/dataflow/ILO/all/latest`
returned `200` just now, and `GET .../data/ILO,DF_GED_XLU1_SEX_HHT_CHL_RT/ITA.....?firstNObservations=1`
also returned `200`. The provider answers directly right now, consistent
with what this same cycle's direct checks already showed. All 11 other
endpoints were healthy at cycle 1570 (`gateway_up: true`, `stale: false`),
which rules out a network-wide problem on the monitor's or this routine's
side.

**Classification:** `gateway_issue` by the monitor's rule (gateway path
failed, direct path did not), which nominally means ours. In practice this
exact signature, `gateway data: probe status: error; HTTP 403 from
provider.` on ILO with everything else clean, has recurred dozens of times
across this log (most recently reflected in the ILO 403 pattern tracked in
`open_items`) and every prior investigation has traced it to an intermittent
provider-edge block (Cloudflare/WAF-shaped) on the gateway's specific
outbound request pattern, not a defect in our code. Nothing in `config.py`'s
ILO entry or `tools/sdmx_tools.py` changed recently that would explain a new
code-side cause.

**History:** this is a distinct shape from the `degraded` (direct-path-only)
403 episode already closed at cycle 1565/1566. The previously tracked ILO
403 open item was specifically "direct path only, gateway path unaffected";
this occurrence is the mirror image (gateway path only, direct path
unaffected). Both shapes belong to the same chronic provider-edge-block
family seen repeatedly throughout this log, but logging them as distinct
occurrences rather than merging them, since the standing guidance is to
treat each fresh occurrence as news.

**Recommended action:** no code action; continue watching whether this
specific gateway-only shape starts recurring with its own frequency the way
the direct-only shape already does. Could still fix the ESTAT-style empty
error messages so any future gateway-side 403 carries more diagnostic detail
than "HTTP 403 from provider," but that is unrelated to the fact of this
403 itself.

**Could not determine:** whether this occurrence has already cleared by the
time this is read, since the monitor produces its next cycle on its own
120-minute cadence and this run only has cycle 1570's data.

### ESTAT: list_dataflows timeout flap, already resolved

**Cycle saw:** at cycle 1568 (2026-12-02T20:01:22Z), ESTAT's single failing
check was `gateway metadata: tool call list_dataflows timed out after
60.0s`. Gateway data and both direct checks (metadata, data) passed the same
cycle; direct json stays `skipped` by design (Eurostat returns 406 for
SDMx-JSON). By cycle 1569 (2026-12-02T22:01:22Z) all checks read `ok: true`
again, and the newest cycle (1570) shows ESTAT `healthy` with no broken or
informational contract entries.

**Live recheck:** not run separately; the monitor's own next two cycles
(1569 and 1570, both already read by this run) already re-checked and passed
cleanly, which is the same evidence a manual recheck would produce.

**Classification:** `gateway_issue`, ours by the monitor's rule, but this is
the documented 60-second call-deadline pattern firing under provider load,
working as designed, not a code defect. Distinct from the separate chronic
empty-`Error:` message bug on ESTAT (last seen cycle 1563, not seen again
here).

**History:** this is the fifth tracked occurrence of this exact timeout
signature (prior: cycles 54-55, 1524-1525, 1536-1537, 1540-1542), and like
all four before it, it cleared within a single cycle rather than running
three or more. The standing open item says to escalate if a fifth occurrence
runs three-plus cycles; this one did not, so no escalation.

**Recommended action:** no action; continue tracking occurrence count and
duration against the existing escalation threshold.

**Could not determine:** nothing outstanding; both the failure and recovery
are fully captured in the history series.

## 2026-12-02T18:43Z - cycle 1567

**Changed:** ILO `healthy` -> `degraded` -> `healthy` (flap between runs,
already resolved).

**Cycle saw:** at cycle 1565 (2026-12-02T14:01:22Z), ILO's three direct-path
checks (metadata, data, json) all failed with `HTTP 403`. Gateway-path checks
were not listed as failing, so the gateway itself kept working throughout. By
cycle 1566 (2026-12-02T16:01:22Z) all checks read `ok: true` again, and the
newest cycle as of this run (1567, 2026-12-02T18:01:22Z) shows ILO `healthy`
with no broken or informational contract entries beyond the long-standing
`references:contentconstraint` (`ignored`, architectural, not an incident).

**Live recheck:** `GET https://sdmx.ilo.org/rest/dataflow/ILO/all/latest`
returned `HTTP 200` just now, confirming the direct path is clear, consistent
with what cycles 1566-1567 already showed. All other endpoints were healthy
in the same cycle, so this was not a network-wide problem on the monitor's
side.

**Classification:** provider-side. This is the chronic Cloudflare/WAF-shaped
403 pattern on ILO's direct path noted in prior runs (`config.py`'s ILO entry
notes nothing about this; it is purely the provider edge blocking direct
requests intermittently). Gateway path was unaffected, so this is not a
`gateway_issue` and nothing in our code needs fixing.

**History:** recurrence of a known chronic pattern, not new. Prior core-check
403 occurrences: cycles 1486, 1510, 1522, 1532, 1534, 1535-1537, 1546, each
recovering within one to two cycles. This occurrence (1565) follows the same
shape, recovering in a single cycle (healthy again by 1566), after a gap of
19 cycles (roughly 38 hours) since the last occurrence at 1546.

**Recommended action:** no action; this continues to behave as an
intermittent provider-edge block, not a capacity or code problem. Keep
treating each fresh occurrence as news per standing guidance, since the
pattern's frequency or duration could still change.

**Could not determine:** why ILO's edge intermittently 403s the direct path
only (no error body or rate-limit header was captured by the monitor to
distinguish WAF throttling from a deliberate block).

## 2026-12-02T12:42Z - cycle 1564

**Changed:** ESTAT `healthy` -> `gateway_issue` -> `healthy` (flap between runs,
already resolved).

**Cycle saw:** at cycle 1563 (2026-12-02T10:01:22Z), ESTAT's gateway metadata
check failed with `Error:` (empty message). Direct path checks were not
listed as failing, so this was gateway-side only. By cycle 1564
(2026-12-02T12:01:22Z, the newest cycle as of this run), all five of ESTAT's
checks (gateway metadata, gateway data, direct metadata, direct data, direct
json) read `ok: true` again, and `/api/status` shows ESTAT `healthy` with no
broken or informational contract entries.

**Live recheck:** not run separately; the monitor's own next cycle (1564,
~41 minutes old at the time of this run) already re-checked and passed
cleanly, which is the same evidence a manual recheck would produce.

**Classification:** `gateway_issue` -> this is ours, not ESTAT's. The empty
`Error:` message matches the known bug in `tools/sdmx_tools.py`, where a bare
`except Exception` returns `str(e)` and produces no useful detail when the
underlying exception message is empty.

**History:** this is a recurrence of a chronic pattern, not a new bug. Prior
occurrences of this exact empty-message shape: cycle 1551 (recovered by
1552). Before that, a separate but related chronic pattern is ESTAT's
`list_dataflows` 60s call-deadline timeout (cycles 54-55, 1524-1525,
1536-1537, 1540-1542), which is a different failure shape (timeout, not an
empty error) but the same endpoint. This occurrence (1563) ran a single
cycle before clearing.

**Recommended action:** no immediate action; this is the same single-cycle,
self-recovering shape seen before. Worth fixing eventually: log
`repr(e)` or `type(e).__name__` instead of `str(e)` in the ESTAT metadata
error path so a future occurrence actually says something.

**Could not determine:** what the underlying exception actually was, since
the gateway only recorded an empty string. The monitor does not expose
enough detail to tell whether this was a timeout, a connection reset, or
something else on Eurostat's side.

**Also noted, not an incident:** `ABS` and `ILO` both flipped their
`encoding:structure_xml` attribute order (`version` then `charset` -> `charset`
then `version`) between cycle 1561 and 1564. Verdict stayed `ok` for both;
this is the known cosmetic flip already tracked as non-actionable.

## 2026-12-02T06:43Z - cycle 1561

**Changed:** ILO `degraded` -> `healthy` (closed recovery).

**Cycle saw:** at cycle 1561 (2026-12-02T06:01:22Z), all twelve of ILO's
contract assertions read `ok` or `ignored` at their normal expected values.
The five that broke at cycle 1558 (`auth:listing`, `constraint:availableconstraint`,
`errors:missing_artefact`, `references:all`, `references:contentconstraint`)
are all back: `auth:listing` 200, `constraint:availableconstraint` 500 (the
expected architectural value), `errors:missing_artefact` 404,
`references:all` 200, `references:contentconstraint` 200 (verdict `ignored`,
the expected standing behavior). The core checks (gateway metadata, gateway
data, direct metadata, direct data, direct json) stayed `ok: true` the whole
way through, as they had at 1558 too.

**Live recheck:** the monitor's own direct-path checks at cycle 1561 are
~41 minutes old and already show 200s across the board. An independent
`curl` against `sdmx.ilo.org` without the monitor's exact headers got `403`
(and `406` with a plain `Accept`/User-Agent added), consistent with ILO's
known header-fingerprinting WAF rather than a fresh outage; not treated as a
live-recheck failure since the monitor's own same-cycle direct checks
already succeeded cleanly with real headers.

**Classification:** provider-side, closing out the contract-only 403 episode
opened at cycle 1558. This is exactly the outcome anticipated in that
entry's open item.

**History:** this exact episode ran a single cycle (1558 only) before
clearing; no recurrence through cycle 1561.

**Recommended action:** none. No gateway code change needed. Continue
treating any future ILO 403 -- core-check-level or contract-only -- as news
to report, per the existing chronic-pattern tracking.

**Could not determine:** nothing outstanding for this episode; it closed
clean.

## 2026-12-02T00:43Z - cycle 1558

**Changed:** ILO `healthy` -> `degraded` (contract probes only; core checks
stayed passing).

**Cycle saw:** at cycle 1558 (2026-12-02T00:01:22Z), five of ILO's twelve
contract assertions flipped to HTTP 403: `auth:listing` (expected open/200,
observed 403, "provider now demands credentials"), `constraint:availableconstraint`
(expected 500, observed 403), `errors:missing_artefact` (expected 404,
observed 403), `references:all` (expected 200, observed 403), and
`references:contentconstraint` (expected 200, observed 403). The other seven
assertions (`references:children`, `references:descendants`, `references:none`,
`references:parents`, `references:parentsandsiblings`, `constraint:type`,
`dialect:sdmx3`) stayed at their normal values. The core checks the gateway
tools actually use -- gateway metadata, gateway data, direct metadata, direct
data, direct json -- all passed (`ok: true`) this same cycle, with real
observation data returned. `/api/history` still shows cycle 1558 as `healthy`
for ILO with no failing checks; this is the known standing monitor bug
(status computed without contracts) actually showing up this run, not a new
problem.

**Live recheck (2026-12-02T00:43Z, ~40 minutes after the cycle):** all five
URLs re-tested directly against `sdmx.ilo.org`, unauthenticated where the
probe is unauthenticated:
- `GET /rest/dataflow/ILO/DF_GED_XLU1_SEX_HHT_CHL_RT/latest` -> `200`
- `GET /rest/availableconstraint/ILO,DF_GED_XLU1_SEX_HHT_CHL_RT,latest/ITA.....` -> `500`
- `GET /rest/dataflow/ILO/NONEXISTENT_XYZ_2026/latest` -> `404`
- `GET /rest/dataflow/ILO/DF_GED_XLU1_SEX_HHT_CHL_RT/latest?references=all` -> `200`
- `GET /rest/dataflow/ILO/DF_GED_XLU1_SEX_HHT_CHL_RT/latest?references=contentconstraint` -> `200`

All five are back to their normal pre-break codes. The episode had already
cleared by the time of this live recheck; other providers (ABS, ECB, IMF)
all answered normally in the same window, so this was not a network problem
on the routine's side.

**Classification:** provider-side, matching ILO's known chronic
Cloudflare/WAF-shaped 403 pattern (prior occurrences: 1486, 1510, 1522, 1532,
1534, 1535-1537, 1546). This occurrence has a different shape than the prior
ones: earlier episodes hit the core direct metadata/data/json checks
themselves; this one left those checks untouched and instead blocked five of
the twelve contract probes, which use less common query shapes
(`references=all`, `references=contentconstraint`, the unauthenticated
listing request, the deliberately-missing-artefact lookup, and
`/availableconstraint/`). The gateway's own tool-facing traffic was
unaffected throughout.

**History:** new as of cycle 1558 as a contract-only event; this exact shape
(checks clean, contract probes blocked) has not been seen in prior ILO
episodes. The core-check-level 403 pattern was last seen at cycle 1546,
closed by 1547, and stayed clean through 1557.

**Recommended action:** no gateway code change needed; this reads as the
same provider-side WAF behavior as before, just triggered by a different
subset of request shapes this time. Worth watching whether future ILO
episodes keep hitting only the contract probes (WAF differentiating by query
shape) rather than the core checks (WAF blocking the whole origin); if that
pattern holds, it means the gateway's real traffic is lower-risk from this
WAF than the monitor's own diagnostic probes are.

**Could not determine:** why this subset of query shapes specifically
triggered the WAF this time (rate, IP reputation, or something about the
query parameters themselves is not visible from here), or whether it
correlates with ILO-side load. Also could not determine, since
`/api/history` does not carry contract data, whether this exact contract-only
shape has occurred before cycle 1535 (history only reaches back 48 hours from
each run, and contract-level detail is only visible in `/api/status` and
`/api/contracts`, not retained anywhere the routine can see further back).

## 2026-12-01T18:43Z - cycle 1555

**Changed:** ECB `provider_down` -> `healthy`.

**Cycle saw:** ECB recovered already at cycle 1553 (2026-12-01T14:01:22Z),
two hours after the outage first appeared at cycle 1552. It stayed healthy
through cycles 1554 and 1555 (current), so the recovery is not a single-cycle
blip that might still be flapping; it has held for three consecutive cycles
(6 hours).

**Live recheck (2026-12-01T18:43Z):** `GET
https://data-api.ecb.europa.eu/service/dataflow/ECB/all/latest` -> `200`.
Confirms the monitor's current reading; no disagreement between cycle and
live state this time.

**Classification:** `healthy` per the monitor, both gateway and direct paths
passing. The prior outage was `provider_down` (both paths failing the same
way), so this closes as a provider-side blip with no gateway code involved.

**History:** single-cycle outage (cycle 1552 only), resolved by 1553, no
recurrence since. Closing the open item from the previous entry.

**Recommended action:** none. Treat as closed; re-open only if ECB fails
again.

**Could not determine:** the root cause on ECB's side (no status page
checked); not needed since the outage already cleared before this run
started.

No other endpoint changed status in the cycles since the last run (1553-1555
all healthy except the ECB row above). `/api/contracts` showed only the known
cosmetic `encoding:structure_xml` charset/version attribute order flip, this
time for ABS and ILO, verdict unchanged at `ok` -> not an incident.

## 2026-12-01T12:44Z - cycle 1552

**Changed:** three things since the last recorded state (cycle 1549, all twelve
endpoints healthy), found by scanning `/api/history?hours=48` across cycles
1550-1552.

1. ECB: `healthy` -> `provider_down`, first seen at cycle 1552 (the current
   cycle), still failing at the moment of this run. This is explicitly called
   out in this skill as no longer a known failure pattern (the old
   `HTTP 406 from provider` issue was fixed and ECB has been healthy since
   cycle 43), so this is news, not a repeat.
2. IMF: `healthy` -> `degraded` at cycle 1551, recovered by 1552. Both-path
   401, matching the chronic single-cycle 401 episode already tracked in
   `open_items` (prior occurrences: cycle 1458, cycle 1542).
3. ESTAT: `healthy` -> `gateway_issue` at cycle 1551, recovered by 1552.
   `failing: ['gateway metadata: Error:']`, the chronic empty-error-message
   bug (`tools/sdmx_tools.py`, `except Exception as e: return {"error": str(e), ...}`
   around lines 208-210), last traced on ESTAT at cycle 1467.

**ECB - cycle saw:** `failing: ["gateway metadata: Error: Server error '503
Service Temporarily Unavailable' for url 'https://data-api.ecb.europa.eu/service/dataflow/ECB/a...",
"direct metadata: HTTP 503", "direct data: HTTP 503"]`. Both gateway and
direct paths failed with the same 503.

**ECB - live recheck (2026-12-01T12:44Z):** `GET
https://data-api.ecb.europa.eu/service/dataflow/ECB/all/latest?references=none`
-> `503`. `GET https://data-api.ecb.europa.eu/service/data/EXR/D.USD.EUR.SP00.A`
-> `503`. Even the bare service root (`https://data-api.ecb.europa.eu/service/`)
returned `503`. In the same window, OECD's direct dataflow listing answered
`200` normally, ruling out a network problem on this routine's side. ECB is
genuinely down right now, not a transient blip that already cleared.

**ECB - classification:** `provider_down` per the monitor (both gateway and
direct paths fail the same way) -> provider-side, theirs to fix, nothing
indicated in our code.

**ECB - history:** brand new. No ECB failure anywhere in the 48-hour history
window before cycle 1552, and no prior ECB entry in this report since the
fixed `406` issue closed before cycle 43.

**ECB - recommended action:** watch the next cycle. If ECB is still down then,
treat it as a genuine multi-cycle outage on their side rather than a one-off
503, since 503 from a provider's edge during a deploy or maintenance window is
plausible but unconfirmed.

**IMF - cycle saw:** `failing: ['gateway data: probe status: error; HTTP 401
from provider.', 'direct metadata: HTTP 401', 'direct data: HTTP 401']` at
cycle 1551, cleared by 1552 (confirmed healthy in both the history series and
a live recheck of IMF's dataflow listing, which returned `200`).

**IMF - classification:** `degraded` at the time, both paths affected ->
provider-side, same shape as the two prior episodes.

**IMF - history:** third occurrence of this pattern (cycle 1458, cycle 1542,
now cycle 1551). The gap from 1542 to 1551 is about 18 hours, closer together
than the roughly 7-day gap between the first two occurrences.

**IMF - recommended action:** no code change yet, but the shrinking gap
between occurrences is worth tracking. If a fourth occurrence lands within
days rather than weeks, that would support looking at IMF's rate-limit or
auth-token refresh behavior rather than continuing to treat each one as an
isolated blip.

**ESTAT - cycle saw:** `failing: ['gateway metadata: Error:']` at cycle 1551,
cleared by 1552 (confirmed healthy in history and a live recheck of ESTAT's
dataflow listing, `200` in 34.3s).

**ESTAT - classification:** `gateway_issue` -> ours. The empty message after
`Error:` is the known bug where `tools/sdmx_tools.py` catches a bare
`Exception` and returns `str(e)`, which is empty for some exception types.
This is not the `list_dataflows` 60s timeout pattern (different failing
signature, "gateway metadata" not "gateway data", and it only ran one cycle
here instead of the usual two or more).

**ESTAT - history:** recurrence of the chronic empty-error bug, last traced at
cycle 1467 (about 84 cycles / a week ago). Still unfixed.

**ESTAT - recommended action:** unchanged recommendation from prior runs: log
`repr(e)` or `type(e).__name__` instead of bare `str(e)` in the exception
handler so a future occurrence actually says what failed.

**Contracts:** no `broken` or new `capability_appeared` verdicts. The
`/api/contracts` `changes` array (computed against the immediately preceding
cycle, not against cycle 1549) shows the IMF 401->200 recovery reflected
across its assertions, and ILO's `encoding:structure_xml` charset/version
attribute order flipped again (cosmetic, verdict stays `ok`, same pattern
noted in prior runs). STATSNZ `auth:listing` is still `capability_appeared`,
unchanged, not re-reported as new.

**Could not determine:** whether ECB's 503 is a deploy/maintenance window or
the start of a longer outage; only one cycle of data exists at the time of
this run.

## 2026-12-01T00:44Z - cycle 1546

**Changed:** ILO `healthy` -> `degraded` (cycle 1546, compared against the last recorded state at cycle 1543). Cycles 1544 and 1545 in between both show `healthy`, so this is a fresh single-cycle occurrence, not something that was already building.

**Cycle saw:** `failing: ['direct metadata: HTTP 403', 'direct data: HTTP 403', 'direct json: HTTP 403']`. Gateway metadata and gateway data both passed (`ok: true`, 9013ms and 8735ms respectively, 120 observations, no errors). Direct metadata, direct data, and direct json all returned `HTTP 403` in under 900ms each. The contract check cascaded from the same block: `constraint:availableconstraint` and all seven `references:*` assertions flipped to `verdict: broken` because their direct-path probes also got 403 instead of the expected 200/500 -> this is the same root cause surfacing eight times in the contract matrix, not eight independent contract regressions.

**Live recheck (2026-12-01T00:44Z):** direct metadata (`GET /dataflow/ILO/DF_GED_XLU1_SEX_HHT_CHL_RT/latest`), direct data (`GET /data/ILO,DF_GED_XLU1_SEX_HHT_CHL_RT/ITA.....?firstNObservations=1`), and the same URL with the SDMx-JSON `Accept` header all returned `200`, including on three repeated metadata requests a second apart. Other providers (ECB, OECD, Stats NZ) answered normally in the same window, ruling out a network-wide problem on this routine's side. So the 403 had already cleared by recheck time, same as every prior occurrence of this signature.

**Classification:** `degraded` per the monitor (gateway path healthy, direct path failing) -> provider-side, matches the long-standing ILO Cloudflare/WAF-shaped 403 pattern, not a gateway bug. Nothing here points at `tools/sdmx_tools.py` or any gateway code path; the gateway's own request to ILO succeeded throughout.

**History:** this is the same chronic pattern tracked in prior runs' `open_items`, with earlier occurrences at cycles 1486, 1510, 1522, 1532, 1534, and 1534-1537 (closed clean at 1535-1537), each recovering within one to two cycles. This is now the next occurrence in that series; it recovered within the same cycle the live recheck ran.

**Recommended action:** none. This fits the established recovery window exactly (single cycle, already clear by recheck) and the previous run explicitly flagged "continue treating a fresh 403 as news," which this entry does. No code or config change indicated.

**Could not determine:** what triggers ILO's WAF to block the direct path intermittently while leaving the gateway path untouched; the routine has no visibility into ILO's edge/WAF logs, only the pattern of when it fires and clears.

## 2026-11-30T18:43Z - cycle 1543

**Changed:** two things since the last run (cycle 1540, compared via `/api/history?hours=48` across cycles 1540-1543).

1. ESTAT: `gateway_issue` -> `healthy`, but the episode ran three consecutive cycles (1540, 1541, 1542) before clearing at 1543 -> this is the escalation condition the previous entry flagged in advance ("if this starts running three or more consecutive cycles, that would be new and worth escalating").
2. IMF: `healthy` -> `gateway_issue` (single cycle, 1542) -> `healthy` (1543). Both-path 401, a recurrence of the pattern already seen once at cycle 1458.

**ESTAT:**

**Cycle saw:** `failing` at 1540-1542 was the same single check each time: `gateway metadata: tool call list_dataflows timed out after 60.0s`. Direct metadata, direct data, and gateway data all passed throughout; direct json is skipped by design. Cycle 1543 shows `failing: []`, all checks passing. No contract assertion broke or appeared across any of these cycles.

**Live recheck (2026-11-30T18:43Z):** direct `GET .../dataflow/ESTAT/all/latest` returned `200` in 34.6s for 38.5MB -> essentially the same shape as the 32.3s and 31.4s transfers measured during the 1536-1537 and 1524-1525 rechecks, so the live provider still looks like "large, slow bulk listing," not "ESTAT down." Could not recheck the gateway's own `list_dataflows` call: `sdmx-mcp-gateway-production.up.railway.app` is not on this routine's network allowlist.

**Classification:** `gateway_issue` per the monitor. Still fits the known "call-deadline fires under load, then recovers" shape rather than a new defect, but the duration is new: every prior occurrence on record (54-55, 1524-1525, 1536-1537) cleared within exactly two cycles, and this one took three. That is the first time this specific pattern has run longer than two cycles.

**History:** fourth occurrence of this signature (54-55, 1524-1525, 1536-1537, now 1540-1542), and the first to run a third consecutive cycle before clearing.

**Recommended action:** no code change yet -> one extra cycle with the live transfer time unchanged (34.6s, in line with prior rechecks) still points at load-dependent slowness rather than a regression. But treat the next occurrence as a trend check: if a fifth occurrence also runs three-plus cycles, this has moved from "occasional two-cycle blip" to "duration is creeping up," which would justify raising the call deadline or asking the gateway to paginate the bulk listing instead of fetching it whole.

**Could not determine:** whether the extra cycle this time reflects heavier load on Eurostat's side at that specific window, or just variance in an inherently slow, un-paginated 38MB transfer: the routine has no visibility into ESTAT's own operational calendar and only three prior data points to compare against.

**IMF:**

**Cycle saw:** cycle 1542 failing: `gateway metadata: Error: Client error '401 Unauthorized' for url 'https://api.imf.org/external/sdmx/2.1/dataflow/IMF.STA/all/latest'` and `gateway data: probe status: error; HTTP 401 from provider.` Both gateway-path checks failed with 401; cycles 1540, 1541, and 1543 all show `failing: []`. The contract diff for this run (`/api/contracts` `changes`) independently shows the same episode: six IMF assertions (`encoding:structure_xml`, `references:all/children/descendants/parents/parentsandsiblings`) moved `was: "401"` -> `now: "200"`, all `verdict: ok` at the current cycle.

**Live recheck (2026-11-30T18:43Z):** direct `GET .../dataflow/IMF.STA/all/latest` returned `200` in 0.67s. Clean now, consistent with the monitor's own 1543 reading.

**Classification:** `gateway_issue` per the monitor (both gateway-path checks failed; nothing here says the direct/provider path was down at 1542, since no direct check failed and the live recheck now is clean). This matches the one prior episode on record (cycle 1458, resolved by 1459): a transient 401 against IMF's API, self-resolving within one cycle, not a sustained outage.

**History:** second occurrence of this exact shape (both-path 401, one cycle, clean recovery), the first since cycle 1458-1459.

**Recommended action:** none. One-cycle 401 episodes against IMF have now happened twice and resolved both times without intervention; continue treating a fresh one as news rather than filing on every occurrence, but a third occurrence closer in time to this one (rather than ~1080 cycles apart) would be worth a closer look at whatever credential or rate limit IMF's API is enforcing.

**Could not determine:** whether the 401 at 1542 was IMF-side (a transient auth/rate-limit bounce) or some other gateway-side credential issue, since the routine cannot see IMF's provider-side logs and the direct path checks at 1542 did not probe the same dataflow in a way that would isolate it.

## 2026-11-30T12:45Z - cycle 1540

**Changed:** ESTAT flapped: `gateway_issue` (cycles 1536-1537, reported in the previous entry) -> `healthy` (cycles 1538-1539, closed clean as predicted) -> `gateway_issue` again (cycle 1540, new occurrence, first cycle). Net status at this run matches net status at the last run (both `gateway_issue`), so the previous entry's open item is being updated rather than closed.

**Cycle saw:** `/api/history?hours=48` shows ESTAT healthy at 1538 and 1539, then `gateway_issue` at 1540 with the same single failing check as before: `gateway metadata: tool call list_dataflows timed out after 60.0s`. Direct metadata, direct data, and gateway data all passed at 1540; direct json is skipped by design. No contract assertions broke or appeared; `/api/contracts` `changes` is empty and the matrix shows no `broken` or new `capability_appeared` rows this cycle.

**Live recheck (2026-11-30T12:44Z):** direct `GET .../dataflow/ESTAT/all/latest` (the bulk dataflow listing that `list_dataflows` has to fetch and parse) returned `200` in 32.3s for 38.5MB, essentially identical to the 31.4s/38.5MB seen during the 1536-1537 episode. Same shape: a large, slow bulk listing that outruns the gateway's 60s call deadline under load, not ESTAT being down. Could not recheck the gateway's own `list_dataflows` tool call directly: `sdmx-mcp-gateway-production.up.railway.app` is not on this routine's network allowlist.

**Classification:** `gateway_issue` per the monitor, matching the already-known "ESTAT `list_dataflows` times out at 60s under load, then recovers" pattern (our own call-deadline firing, working as designed), not a new defect. This is the third time this exact shape has recurred in the last ~16 cycles (1524-1525, 1536-1537, now 1540), each closing clean within one to two cycles.

**History:** cycle 1 of a fresh occurrence as of 1540; the prior occurrence (1536-1537) closed clean exactly as predicted in the previous entry's open item.

**Recommended action:** watch cycle 1541 (due ~14:01Z); re-close if clean. No code change recommended; the pattern continues to match "working as designed" rather than a capacity ceiling. If this starts running three or more consecutive cycles, that would be new and worth escalating as a possible regression in call-deadline sizing or provider-side slowdown.

**Could not determine:** whether this specific recurrence has any relation to Eurostat-side load at the time (e.g. a scheduled bulk publication), since the routine has no visibility into ESTAT's own operational calendar.

## 2026-11-30T06:43Z - cycle 1537

**Changed:** two endpoints moved off `healthy` state since the last run (cycle 1534): ESTAT `healthy` -> `gateway_issue` (new, not yet recovered as of this cycle), and ILO `degraded` -> `healthy` (recovered, closing out the open item from the previous entry).

**ESTAT:**

**Cycle saw:** `/api/history?hours=48` shows ESTAT `healthy` through cycle 1535, then `gateway_issue` at both 1536 and 1537, each with the same single failing check: `gateway metadata: tool call list_dataflows timed out after 60.0s`. Direct metadata, direct data, and gateway data all passed in both cycles; direct json is skipped by design (Eurostat returns 406 for SDMx-JSON). No contract assertions broke.

**Live recheck (2026-11-30T06:43Z):** direct `GET .../dataflow/ESTAT/all/latest` (the bulk dataflow listing `list_dataflows` has to fetch and parse) returned `200` but took 31.4s and 38.5MB just for the HTTP transfer, before any gateway-side parsing. This is consistent with the call-deadline firing under load rather than ESTAT being down: direct metadata/data checks (small, single-dataflow requests) answered quickly and cleanly in both failing cycles, and the gateway path's own data check also passed. Could not recheck the gateway's `list_dataflows` tool call directly: `sdmx-mcp-gateway-production.up.railway.app` (the deployed gateway's MCP endpoint, per `monitor/main.py`) is not on this routine's network allowlist.

**Classification:** `gateway_issue` per the monitor, but matches the already-known pattern of "ESTAT `list_dataflows` times out at 60s under load, then recovers... our own call deadline firing, working as designed" rather than a new defect. Nothing here points at gateway code being wrong; the bulk listing is just large and slow against this provider.

**History:** this is a fresh occurrence of the same signature seen at cycles 1524-1525 (closed clean by 1526) and, further back, at cycles 54-55. That prior occurrence also ran exactly two cycles before clearing, so two cycles so far here (1536, 1537) is the same shape, not an escalation. Not yet recovered as of 1537; next cycle (due ~08:01Z) will show whether it clears on the same timeline.

**Recommended action:** none yet. Watch cycle 1538; if it clears, re-close as another instance of the known pattern. If it runs a third consecutive cycle (something the history has not shown before), escalate from "known timeout pattern" to "ESTAT's bulk listing may need a longer budget or server-side pagination."

**Could not determine:** whether the gateway's own `list_dataflows` call is adding meaningful overhead on top of the ~31s raw transfer observed directly, since the gateway's MCP endpoint is unreachable from this routine's network.

**ILO:**

**Changed:** `degraded` -> `healthy`. The previous entry (cycle 1534) left this open, watching for whether the 403 pattern recurred within one more cycle as it had just done. `/api/history` shows cycles 1535, 1536, and 1537 all clean (`failing: []`).

**Classification:** resolved. Same chronic Cloudflare/WAF-shaped 403 pattern on ILO's direct endpoint as cycles 1486, 1510, 1522, and 1532/1534 (each recovering within one to two cycles). Three consecutive clean cycles since 1534 is in line with every prior occurrence; no sign yet of the frequency increase the previous entry flagged as the thing to watch for.

**Recommended action:** close this occurrence. Continue treating a fresh 403 as news rather than assuming the pattern is now permanent.

**Could not determine:** nothing new; the previous entry's open question about root cause (WAF/rate-shaping specifics) remains unanswered and unaffected by this recovery.

**Open items carried forward (unchanged, not re-reported as new):** ILO bulk-listing 500 at cycle 1528 (closed); OECD direct-JSON 500 pattern (closed, no recurrence through 1537); SBS DNS-resolution failure (still only the one cycle-1462 occurrence); chronic empty `Error: ` exception-swallowing bug in `tools/sdmx_tools.py` (no new occurrence this run; still unfixed); STATSNZ `auth:listing` `capability_appeared` since cycle 60 (still present); IMF single-cycle 401 episode at cycle 1458 (no recurrence); `/api/history` not reflecting contract-only degraded states (unfixed, not exercised this run); the cosmetic `encoding:structure_xml` charset/version order flip on ABS and OECD this cycle (verdict stays `ok`, not an incident); architectural facts for ILO/ECB/ESTAT/IMF/STATSNZ/BIS as previously documented. `claude/` triage branches on origin: not re-counted this run; not actioned by this read-only routine.

## 2026-11-30T00:43Z - cycle 1534

**Changed:** ILO `healthy` -> `degraded`, with an intermediate recovery. Last run's state file recorded cycle 1531 with ILO `healthy` and all others `healthy`. `/api/history?hours=48` shows ILO went `degraded` at cycle 1532, recovered to `healthy` at cycle 1533, then went `degraded` again at the newest cycle, 1534. No other endpoint moved off `healthy` anywhere in the 1532-1534 window.

**Cycle saw:** cycle 1532 failing `["direct metadata: HTTP 403", "direct data: HTTP 403", "direct json: HTTP 403"]` (gateway path healthy throughout). Cycle 1534 failing `["direct metadata: HTTP 403", "direct data: HTTP 403"]` (direct json and both gateway checks passed this time). `/api/status` at cycle 1534 also lists eight contract assertions as `broken` for ILO (`auth:listing`, `constraint:availableconstraint`, `errors:missing_artefact`, `references:all`, `references:contentconstraint`, `references:descendants`, `references:parents`, `references:parentsandsiblings`) and `/api/contracts` `changes` shows each as a `was` 200/404/500/400 -> `now` 403 pair. All eight are the same root cause: every contract check that hits the direct path got the same 403 the plain metadata/data checks got, not eight independent breakages.

**Live recheck (2026-11-30T00:43Z, ~42 minutes after cycle 1534 started):** `GET https://sdmx.ilo.org/rest/dataflow/ILO/DF_GED_XLU1_SEX_HHT_CHL_RT/latest` (the exact direct-metadata check URL from `monitor/endpoints_config.py`) -> `200` in 0.8s. `GET https://sdmx.ilo.org/rest/data/ILO,DF_GED_XLU1_SEX_HHT_CHL_RT/ITA.....?firstNObservations=1` (the exact direct-data check URL) -> `200` in 1.8s. Three repeated calls to `/rest/dataflow/ILO` all returned `200`. ECB answered `200` on an unrelated spot check in the same window, ruling out a problem on this routine's own network path. The 403 is already gone again by the time of this recheck.

**Classification:** `degraded` per the monitor (mixed: direct path failing, gateway path healthy). This is the known chronic Cloudflare/WAF-shaped 403 pattern on ILO's direct endpoint (prior occurrences: cycles 1486, 1510, 1522, each recovered within one to two cycles, and closed in the cycle-1531 entry as "no recurrence through 1531; treat a fresh occurrence as news"). It is provider-side: ILO's edge is intermittently blocking direct requests from the monitor, not a gateway defect, since the gateway path kept working in both degraded cycles.

**History:** fresh occurrence of a known pattern, new as of cycle 1532, not seen in the preceding 1486-1531 history at all. It recovered once already (cycle 1533) and recurred within one cycle (1534), which is a tighter flap than the prior three occurrences (each of which recovered and then stayed clean for dozens of cycles). Worth watching for whether this becomes a higher-frequency pattern rather than an isolated blip, but one recurrence within six hours is not yet enough to call that a trend.

**Recommended action:** none yet. Re-close if cycle 1535 (due ~02:01Z) comes back clean, as the prior three occurrences did. If a fourth clean-then-403-again cycle appears within the next day, escalate from "known flapping pattern" to "frequency has increased" and consider whether the gateway's own ILO direct calls need the same retry/backoff treatment `tools/sdmx_tools.py` already applies elsewhere.

**Could not determine:** why ILO's edge/WAF intermittently 403s the monitor's direct requests specifically (user-agent, IP reputation, or rate shaping are all plausible; nothing in the response bodies the monitor logs distinguishes between them).

**Open items carried forward (unchanged, not re-reported as new):** ILO bulk-listing 500 at cycle 1528 (closed, no recurrence through 1534); ESTAT `list_dataflows` timeout streak at 1524-1525 (closed, no recurrence); OECD direct-JSON 500 pattern (closed, no recurrence); SBS DNS-resolution failure (still only the one cycle-1462 occurrence); chronic empty `Error: ` exception-swallowing bug in `tools/sdmx_tools.py` (no new occurrence this run; still unfixed); STATSNZ `auth:listing` `capability_appeared` since cycle 60 (still present, confirmed via `/api/contracts` this run); IMF single-cycle 401 episode at cycle 1458 (no recurrence); `/api/history` not reflecting contract-only degraded states (unfixed, not exercised this run - ILO's degraded state this run shows in both `/api/status` and `/api/history` since it has real check failures, not a contract-only signal); architectural facts for ILO/ECB/ESTAT/IMF/STATSNZ/BIS as previously documented. `claude/` triage branches on origin: not re-counted this run (last known count 162, well above the 20 the skill flags for pruning); not actioned by this read-only routine.

## 2026-11-29T18:42Z - cycle 1531

**Changed:** ILO `gateway_issue` -> `healthy` (recovered). Last run's state file recorded cycle 1528 with ILO `gateway_issue` and all others `healthy`. `/api/history?hours=48` for cycles 1529-1531 confirms no other endpoint moved off `healthy` in that window; OECD's 1521/1523 degraded cycles and ESTAT's 1524/1525 streak are both from before cycle 1528 and were already closed in the previous entry.

**Cycle saw:** ILO read `failing: []` at cycles 1529, 1530, and 1531 - three clean cycles immediately after the single `gateway metadata: Error: Server error '500 Internal Server Error' for url 'https://sdmx.ilo.org/rest/dataflow/ILO/all/latest'` at cycle 1528. The previous entry's watch cycle (due ~14:01Z, i.e. cycle 1529) came back clean on the first try, and it has stayed clean for two more cycles since.

**Live recheck (2026-11-29T18:42Z):** `GET https://sdmx.ilo.org/rest/dataflow/ILO/all/latest` -> `200` in 3.3s. The bulk dataflow listing that threw the 500 at cycle 1528 now answers normally.

**Classification:** resolved. The previous entry classified this as `gateway_issue` by the monitor's own label but flagged it as more likely a provider-side limit on the bulk listing than a defect in our code, since the heavier `/dataflow/ILO/all/latest` call and the direct check's single-dataflow call are not the same request. The one-cycle-only lifespan confirms the "transient provider hiccup" reading over "standing capacity ceiling": a ceiling would have kept failing at the same request shape, not cleared on the very next cycle.

**History:** new at cycle 1528, resolved by cycle 1529, confirmed still clear at 1530 and 1531. No recurrence of this specific bulk-listing-500 signature. The chronic ILO Cloudflare/WAF-shaped 403 pattern (cycles 1486, 1510, 1522) is a separate, already-closed signature and has not recurred either.

**Recommended action:** none. Close this item; no code change indicated. If `/dataflow/ILO/all/latest` throws 500 again, treat it as a fresh occurrence of a now-known transient pattern rather than escalating immediately to a code investigation.

**Could not determine:** nothing outstanding on this item. The previous entry's open question (one-off hiccup vs. capacity ceiling) is answered: one-off.

**Contract changes:** none in `/api/contracts` `changes`. The only non-`ok` contract row in the full matrix is STATSNZ `auth:listing` (`capability_appeared`, open since cycle 60, unchanged). No `broken` rows.

**Open items carried forward (unchanged, not re-reported as new):** chronic empty `Error: ` exception-swallowing bug in `tools/sdmx_tools.py` (no new occurrence this run; last traced on ESTAT at cycle 1467, still unfixed); SBS DNS-resolution failure (still only the one cycle-1462 occurrence); IMF single-cycle 401 episode at cycle 1458 (no recurrence through 1531); STATSNZ `auth:listing` `capability_appeared` since cycle 60 (still present); BIS/ILO/IMF `references:contentconstraint` reads `ignored` when otherwise healthy (architectural, unchanged); `/api/history` not reflecting contract-only degraded states (unfixed, not exercised this run); architectural facts for ILO/ECB/ESTAT/IMF/STATSNZ/BIS as previously documented. `claude/` triage branches on origin: not re-counted this run (last known count 162, well above the 20 the skill flags for pruning); not actioned by this read-only routine.

## 2026-11-29T12:43Z - cycle 1528

**Changed:** ESTAT `gateway_issue` -> `healthy` (recovered, confirmed across three consecutive cycles); ILO `healthy` -> `gateway_issue` (new). Last run's state file recorded cycle 1525 with ESTAT `gateway_issue` and all others `healthy`. `/api/history?hours=48` for cycles 1526-1528 confirms no other endpoint moved off `healthy` in that window.

**Cycle saw (ESTAT, recovery):** cycles 1526, 1527, and 1528 all show `failing: []` for ESTAT - three clean cycles after the two-cycle timeout streak (1524, 1525) the previous entry flagged for escalation. It did not escalate; `list_dataflows` is back under budget.

**Cycle saw (ILO, new):** cycle 1528 `failing: ["gateway metadata: Error: Server error '500 Internal Server Error' for url 'https://sdmx.ilo.org/rest/dataflow/ILO/all/latest'"]`. Gateway data, direct metadata, direct data, and direct json all passed in the same cycle; direct metadata specifically queries a single dataflow (`/dataflow/ILO/DF_GED_XLU1_SEX_HHT_CHL_RT/latest` per `monitor/endpoints_config.py`), while the gateway metadata check deliberately bypasses cache and asks for every ILO dataflow at once (`/dataflow/ILO/all/latest`) - a different, heavier request, not the same operation re-run on two paths.

**Live recheck (2026-11-29T12:43Z, same cycle):** `GET https://sdmx.ilo.org/rest/dataflow/ILO/all/latest` -> `500` in 1.8s, same shape as the cycle recorded. `GET https://sdmx.ilo.org/rest/dataflow/ILO/DF_GED_XLU1_SEX_HHT_CHL_RT/latest` (the direct check's actual URL) -> `200` in 1.0s, confirming the split is real right now, not a stale cycle. All other 11 endpoints read `healthy` in this same cycle, which rules out a problem on this routine's own network path.

**Classification:** `gateway_issue` per the monitor (direct path OK, gateway path failing). Taken at face value this reads as "ours," but the two checks are not asking the provider the same question: the gateway path's `list_dataflows` call fetches ILO's entire dataflow catalog in one request, something the direct check never attempts. This looks more like a provider-side limit on bulk listing than a defect in gateway code, but there is nothing in `tools/sdmx_tools.py` to point at either way from here.

**History:** this is a new failure signature for ILO, distinct from the chronic Cloudflare/WAF-shaped 403 pattern (last occurrences: cycles 1486, 1510, 1522, each recovered within one to two cycles). No prior `/dataflow/ILO/all/latest` 500 appears in the 48-hour window.

**Recommended action:** watch the next cycle (due ~14:01Z). If the bulk-listing 500 persists or recurs, it is worth checking whether ILO's catalog has grown past whatever the provider can serve in one response, and whether `list_dataflows` should paginate or fall back for ILO specifically.

**Could not determine:** whether this is a one-off provider hiccup on the bulk endpoint or the start of a standing limitation; one cycle plus one live recheck is not enough to tell apart a transient 500 from a capacity ceiling that will keep recurring.

**Contract changes:** none in `/api/contracts` `changes`. The only non-`ok` contract rows in the full matrix are STATSNZ `auth:listing` (`capability_appeared`, open since cycle 60, unchanged), and BIS/ILO/IMF `references:contentconstraint` (`ignored`, architectural, unchanged). No `broken` rows.

**Open items carried forward (unchanged otherwise, not re-reported as new):** chronic empty `Error: ` exception-swallowing bug in `tools/sdmx_tools.py` (no new occurrence this run; last traced on ESTAT at cycle 1467, still unfixed); SBS DNS-resolution failure (still only the one cycle-1462 occurrence); IMF single-cycle 401 episode at cycle 1458 (no recurrence through 1528); STATSNZ `auth:listing` `capability_appeared` since cycle 60 (still present); BIS/ILO/IMF `references:contentconstraint` reads `ignored` when otherwise healthy (architectural, unchanged); `/api/history` not reflecting contract-only degraded states (unfixed, not exercised this run); architectural facts for ILO/ECB/ESTAT/IMF/STATSNZ/BIS as previously documented; ESTAT's two-cycle timeout streak from the previous entry closed clean, no escalation needed. `claude/` triage branches on origin: not re-counted this run (last known count 162, well above the 20 the skill flags for pruning); not actioned by this read-only routine.

## 2026-11-29T06:45Z - cycle 1525

**Changed:** ESTAT `healthy` -> `gateway_issue`, now two consecutive cycles (1524, 1525); OECD `healthy` -> `degraded` -> `healthy` (flapped between runs, cycle 1523 only); ILO `degraded` -> `healthy` (recovered, as anticipated in the previous entry). Last run's state file recorded cycle 1522 with ILO `degraded` and all others `healthy`. `/api/history?hours=48` for cycles 1523-1525 shows these three changes; no other endpoint moved off `healthy` in that window.

**Cycle saw (ESTAT, 1524 and 1525):** `failing: ["gateway metadata: tool call list_dataflows timed out after 60.0s"]` at both cycles, 4 hours apart. Gateway data, direct metadata, and direct data all passed both times; direct json stays `skipped` by design (Eurostat returns 406 for SDMx-JSON).

**Cycle saw (OECD, 1523):** `failing: ["direct json: HTTP 500"]`. Recovered by 1524 and still healthy at 1525. All other OECD checks passed throughout.

**Cycle saw (ILO, resolved):** cycle 1522 (last run's newest cycle) was `degraded` on `gateway data: probe status: error; HTTP 403` and `direct metadata: HTTP 403`. History shows it already clear at cycle 1523 and healthy through 1524 and 1525 - exactly the recovery the previous entry's live recheck predicted.

**Live recheck (2026-11-29T06:44Z, ~40 min after cycle 1525 finished):** direct ESTAT (`GET https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/dataflow/ESTAT`) -> `200`, but took 33.0s, well above its own cycle-1525 recorded latency of 719ms and close to half the gateway's 60s budget for a tool that needs more than one round trip. This agrees with the cycle's classification (direct path still succeeds) but adds live evidence that ESTAT itself is genuinely slow right now, not just that our deadline is tight. Direct OECD json and direct ILO metadata both answered normally and quickly (under 3s each) in the same window, which rules out a problem on this routine's own network path - the slowness is specific to ESTAT. No gateway-side recheck tool is available in this environment, so the gateway path itself (the one actually timing out) could not be re-probed directly; see "Could not determine" below.

**Classification:** ESTAT is `gateway_issue` (direct path OK, gateway path failing - ours by definition), and matches the long-documented 60s call-deadline timeout on `list_dataflows` under provider load, previously treated as working-as-designed. OECD was `degraded` at cycle 1523 (direct-path-only HTTP 500, provider-side), matching its own previously-closed pattern; the skill's own open item said to treat a fresh occurrence as news, so it is recorded as such even though it already self-resolved. ILO's recovery confirms `degraded` was transient WAF-shaped 403, as classified last run.

**History:** ESTAT's chronic timeout has previously always cleared within one cycle (1510->1511, 1515->1516). This is the first time in the window covered by this log that it has failed for two consecutive sampled cycles in a row (1524 and 1525), meaning at least 4 hours of elevated load/timeouts on the gateway's `list_dataflows` path for ESTAT, not a single blip. OECD's direct-json HTTP 500 recurred after being closed out in the cycle-1516 entry (closed through 1522); this is exactly the "fresh occurrence" that entry said to treat as news, though it was a single cycle this time. ILO's 403 pattern continues its established chronic cadence (prior: 1486, 1510, 1522), each recovering within one to two cycles, including this one.

**Recommended action:** watch ESTAT specifically at the next cycle (due ~08:01Z). If `list_dataflows` is still timing out then, this becomes a three-consecutive-cycle streak, which would be new territory for this chronic pattern and worth treating as a possible real provider-side degradation (or a gateway deadline that is now too tight) rather than routine load. No action needed for OECD or ILO; both are closed single/already-resolved episodes consistent with prior history.

**Could not determine:** whether ESTAT's `list_dataflows` gateway call is failing because of provider-side slowness alone (the live recheck's 33s direct listing is consistent with this) or because the gateway's own call sequence adds enough overhead to tip a slow-but-successful provider response over the 60s budget; this routine has no gateway-side recheck tool, only the direct-provider URL, so the two cannot be distinguished from here.

**Contract changes:** one entry in `/api/contracts` `changes`, OECD `encoding:structure_xml` charset/version order flip (verdict `ok`) - the known cosmetic flip, not an incident. The only non-`ok` contract rows in the full matrix are STATSNZ `auth:listing` (`capability_appeared`, open since cycle 60, not new) and BIS/ILO/IMF `references:contentconstraint` (`ignored`, architectural, unchanged). No `broken` rows.

**Open items carried forward (unchanged otherwise, not re-reported as new):** chronic empty `Error: ` exception-swallowing bug in `tools/sdmx_tools.py` (no new occurrence this run; last traced on ESTAT at cycle 1467, still unfixed); SBS DNS-resolution failure (still only the one cycle-1462 occurrence); IMF single-cycle 401 episode at cycle 1458 (no recurrence through 1525); STATSNZ `auth:listing` `capability_appeared` since cycle 60 (still present); BIS/ILO/IMF `references:contentconstraint` reads `ignored` when otherwise healthy (architectural, unchanged); `/api/history` not reflecting contract-only degraded states (unfixed, not exercised this run); architectural facts for ILO/ECB/ESTAT/IMF/STATSNZ/BIS as previously documented; **escalation watch, new this run:** ESTAT `list_dataflows` timeout now two consecutive cycles (1524, 1525) instead of its usual single-cycle blip - escalate if cycle 1526 (due ~08:01Z) is still non-healthy. `claude/` triage branches on origin: not re-counted this run (last known count 162, well above the 20 the skill flags for pruning); not actioned by this read-only routine.

## 2026-11-29T00:43Z - cycle 1522

**Changed:** ILO `healthy` -> `degraded`. Last run (cycle 1519) had all 12 endpoints `healthy`. `/api/history?hours=48` shows ILO clean at every cycle from 1511 through 1521, with the only other occurrence in the 48-hour window being the already-closed cycle 1510 flap. The degraded reading lands at cycle 1522, the newest cycle, which is also the newest cycle in this run's own `/api/status`.

**Cycle saw:** `failing: ["gateway data: probe status: error; HTTP 403 from provider.", "direct metadata: HTTP 403"]`. Gateway metadata, direct data (119 obs returned), and direct json all passed in the same cycle. `/api/contracts` shows 10 of 12 ILO assertions moved to `broken` this cycle (`auth:listing`, `constraint:availableconstraint`, `errors:missing_artefact`, and all seven `references:*` variants), all with `observed: 403` where they previously read `200`/`404`/`500`; `encoding:structure_xml` reads `skipped` ("HTTP 403; encoding not judged"); `dialect:sdmx3` stays `ok` since 403 still satisfies its "not 200" expectation.

**Live recheck:** `GET https://sdmx.ilo.org/rest/dataflow/ILO/all/latest` (the exact direct-metadata URL the cycle recorded as 403) -> `200` at 2026-11-29T00:43Z, about 40 minutes after the cycle finished. This disagrees with the cycle's reading and agrees with cycle 1522's own gateway-metadata check, which passed. ECB and OECD direct checks both answered normally in the same window, ruling out a problem on this routine's own network path.

**Classification:** `degraded` per the monitor (provider-side; mixed failures). This matches the long-documented chronic Cloudflare/WAF-shaped 403 pattern on ILO (last occurrence cycle 1486, recovered by 1487; a narrower gateway-path-only recurrence at cycle 1510, recovered by 1511), but this occurrence is wider than either prior one: it hit the direct path (`direct metadata: HTTP 403`) in addition to the gateway data path, which is the "both-paths-at-once" shape earlier entries flagged as worth escalating if it recurred. The live recheck shows it already cleared on the direct path, consistent with a transient WAF block rather than a sustained provider outage or a gateway code defect.

**History:** ILO has now flapped on this 403 pattern three times in the 48-hour window covered by `/api/history` (cycle 1486 per prior entries, cycle 1510, cycle 1522), each recovering within one to two cycles. The gap from 1510 to 1522 is 12 cycles (~24 hours), tighter than the ~48-hour gap from 1486 to 1510. Worth watching for further tightening.

**Recommended action:** none beyond watching, since the live recheck already shows recovery on the direct path. Escalate only if the next scheduled cycle (due ~02:01Z) still shows ILO non-healthy, or if this both-paths shape recurs again within the next few cycles.

**Could not determine:** whether the gateway's data path (reported as `HTTP 403 from provider`, i.e. provider-side via the gateway's own probe) had already cleared at the same moment as the direct path; this routine has no gateway-side recheck tool, only the direct-provider URL.

**Contract changes:** 14 entries in `/api/contracts` `changes` this cycle. Twelve are the ILO breaks described above. The other two are the known cosmetic `encoding:structure_xml` charset/version order flip on ABS and OECD (`was`/`now` just reorder `charset=utf-8` and `version=2.1`), verdict stays `ok` both times, not an incident.

**Open items carried forward (unchanged otherwise, not re-reported as new):** chronic empty `Error: ` exception-swallowing bug in `tools/sdmx_tools.py` (no new occurrence this run; last traced on ESTAT at cycle 1467, still unfixed); OECD direct SDMx-JSON HTTP 500 episode from cycle 1516's live recheck (closed, no recurrence through 1522); ESTAT `list_dataflows` 60s timeout pattern (no new occurrence through 1522); SBS DNS-resolution failure (still only the one cycle-1462 occurrence); IMF single-cycle 401 episode at cycle 1458 (no recurrence through 1522); STATSNZ `auth:listing` `capability_appeared` since cycle 60 (still present, confirmed by `/api/contracts` this run); BIS/IMF/ILO `references:contentconstraint` reads `ignored` when the endpoint is otherwise healthy (architectural, unchanged); `/api/history` not reflecting contract-only degraded states (unfixed, not exercised this run - this cycle's ILO case shows in both `/api/status` and `/api/history` since the checks themselves also failed); architectural facts for ILO/ECB/ESTAT/IMF/STATSNZ/BIS as previously documented. `claude/` triage branches on origin: 162 as of last run, not re-counted this run, still well above the 20 the skill flags for pruning, not actioned by this read-only routine.

## 2026-11-28T12:44Z - cycle 1516

**Changed:** ESTAT `healthy` -> `gateway_issue` -> `healthy` (flapped between runs); OECD `healthy` -> `degraded` -> `healthy` (flapped between runs). Last run (cycle 1513) had all 12 endpoints `healthy`. `/api/history?hours=48` shows both flaps landing at cycle 1515 (2026-11-28T10:01:22Z) and both clear again by this run's own newest cycle, 1516 (2026-11-28T12:01:22Z). No other endpoint changed status in the window 1513-1516.

**Cycle saw (ESTAT, 1515):** `failing: ["gateway metadata: tool call list_dataflows timed out after 60.0s"]`. Gateway data and both direct checks (metadata, data) passed; direct json remains skipped by design (Eurostat returns 406 for SDMx-JSON).

**Cycle saw (OECD, 1515):** `failing: ["direct json: HTTP 500"]`. Gateway metadata, gateway data, direct metadata, and direct data all passed in the same cycle, so only the direct SDMx-JSON channel was affected.

**Live recheck (2026-11-28T12:44Z, ~43 min after cycle 1516 finished):** direct ESTAT listing (`https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/dataflow/ESTAT/all/latest?references=none`) -> `200` in ~31s, well under the 60s deadline but slow, consistent with provider load. Direct OECD json (`https://sdmx.oecd.org/public/rest/data/OECD.SDD.TPS,DSD_PRICES@DF_PRICES_HICP/FRA.M......?firstNObservations=1` with `Accept: application/vnd.sdmx.data+json;version=2.0.0`) -> `HTTP 500` with body `Internal server error`, on four separate attempts just now, spread over about a minute. The same URL with the default CSV Accept returned `200` immediately, and direct OECD metadata also returned `200`. So this disagrees with the monitor's own cycle 1516 reading of OECD as healthy: the monitor saw the json channel pass at 12:01:22Z, but it is failing again, consistently, by 12:44Z, roughly 43 minutes later. Network sanity: ECB and ILO direct checks both returned `200` in the same window, ruling out a problem on this routine's own network path.

**Classification:** ESTAT was `gateway_issue` at cycle 1515 (direct path OK, gateway path failing - ours by definition), but matches the long-documented 60s call-deadline timeout on `list_dataflows` under provider load; working as designed, not a gateway code defect. OECD was `degraded` at cycle 1515 (direct-path-only failure, provider-side); the live recheck shows the same SDMx-JSON-specific failure recurring right now, after a one-cycle gap where the monitor saw it pass, so this looks like the provider's JSON endpoint being intermittently unstable rather than a single clean blip.

**History:** ESTAT's chronic timeout pattern last occurred at cycle 1510 (recovered by 1511), so this is 5 cycles (~10 hours) later, in line with its usual multi-day-to-day cadence, not clustering tighter. OECD has flapped on its direct data/json channel before (cycle 735: direct data+json HTTP 500; cycle 566: direct data ReadTimeout) but always resolved within one to two cycles; this occurrence's shape (json-only HTTP 500) is closest to the cycle 735 episode. The live recheck showing it still failing after the monitor's cycle 1516 called it healthy is new: no prior entry in this log records the live recheck disagreeing with a just-recovered cycle in this direction (recheck worse than the cycle, rather than better).

**Recommended action:** watch OECD specifically at the next scheduled cycle (due around 14:01Z). If the json channel is still failing then, this stops being a one-cycle blip and should be escalated as a persistent provider-side SDMx-JSON regression on OECD, separate from its historical data-channel flakiness. No action needed for ESTAT beyond the standing chronic-pattern tracking.

**Could not determine:** whether OECD's json endpoint will still be down at the monitor's next cycle, or whether it clears before then; this live recheck is a single snapshot 43 minutes after the monitor's last clean read.

**Contract changes:** one entry in `/api/contracts` `changes`, ILO `encoding:structure_xml` charset/version order flip (verdict `ok`) - the known cosmetic flip, not an incident. The only non-`ok` contract row is STATSNZ `auth:listing` `capability_appeared`, the same standing item open since cycle 60, not new. No `broken` contract rows this cycle, and OECD's own contract matrix at cycle 1516 (its `references:*`, `constraint:*`, etc.) is all `ok` - the json failure above is outside the contract checks, which use the CSV/XML channel.

**Open items carried forward (unchanged otherwise, not re-reported as new):** chronic empty `Error: ` exception-swallowing bug in `tools/sdmx_tools.py` (no new occurrence this run; last traced on ESTAT at cycle 1467, still unfixed); ILO chronic Cloudflare/WAF-shaped 403 pattern (no occurrence since cycle 1486); SPC cycle-1486 all-paths 502 outage (closed, no recurrence through 1516); SBS DNS-resolution failure (still only the one cycle-1462 occurrence); IMF single-cycle 401 episode at cycle 1458 (no recurrence); STATSNZ `auth:listing` `capability_appeared` since cycle 60 (still present, confirmed by `/api/contracts` this run); BIS/IMF/ILO `references:contentconstraint` reads `ignored` (architectural, unchanged); `/api/history` not reflecting contract-only degraded states (unfixed, not exercised this run); architectural facts for ILO/ECB/ESTAT/IMF/STATSNZ/BIS as previously documented; **new this run:** OECD direct SDMx-JSON channel (`Accept: application/vnd.sdmx.data+json;version=2.0.0` on the pinned data probe) failing with HTTP 500 as of this run's own live recheck (2026-11-28T12:44Z), one cycle after the monitor itself last saw it pass - watch the next cycle (1517, due ~14:01Z) to see whether it clears or persists. `claude/` triage branches on origin: 162, unchanged from last run, still well above the 20 the skill flags for pruning; not actioned by this read-only routine.

## 2026-11-28T06:43Z - cycle 1513

**Changed:** ESTAT `gateway_issue` -> `healthy` (recovered); ILO `gateway_issue` -> `healthy` (recovered). Last run (cycle 1510) recorded both as non-healthy and flagged, from its own live recheck, that both looked likely to clear. `/api/history?hours=48` shows both already `healthy` at cycle 1511, two cycles before this run's own cycle 1513, and holding healthy through 1512 and 1513 (3 consecutive clean cycles each). No other endpoint changed status in that window.

**Cycle saw:** `/api/status` at this run (cycle 1513) shows all 12 endpoints `healthy`, `stale: false`, `gateway_up: true`, `drift: []`. `/api/history?hours=48` for cycles 1505-1513 confirms ESTAT and ILO are each clean on every cycle except 1505 and 1510 respectively (ESTAT) and only 1510 (ILO), with no further occurrence through 1513.

**Live recheck:** direct ESTAT (`https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/dataflow/ESTAT/all/latest?references=none`) -> `200` in ~32s at 2026-11-28T06:43Z, well under the 60s deadline. Direct ILO (`https://sdmx.ilo.org/rest/dataflow/ILO/all/latest`) -> `200` in ~3s. Both agree with the monitor's own cycle 1513 reading.

**Classification:** both were `gateway_issue` at cycle 1510 (direct path OK, gateway path failing - ours by definition), but both matched previously documented chronic patterns rather than new defects: ESTAT's 60s call-deadline timeout on `list_dataflows` under provider load (working as designed), and ILO's chronic Cloudflare/WAF-shaped 403 pattern on the gateway path. This entry closes out that episode for both; nothing to fix in gateway code.

**History:** neither recurred or worsened across the two intervening cycles (1511, 1512). ESTAT's gap between its last two occurrences (cycle 1505 -> 1510, 5 cycles) was tighter than its usual multi-day cadence, as flagged last run; it did not cluster further - no occurrence in 1511-1513 (3 clean cycles since recovery). ILO's recovery matches its own established chronic cadence (prior occurrence cycle 1486, recovered by 1487).

**Recommended action:** none. Continue treating both as the known chronic patterns unless ESTAT's timeout starts recurring on a sub-day cadence again, or ILO's 403 starts hitting the direct path too (the both-paths-at-once shape last seen cycle 1486).

**Could not determine:** nothing outstanding; cycles 1511-1513 plus this run's live recheck all confirm ESTAT and ILO are healthy now.

**Contract changes:** `/api/contracts` `changes` for this cycle is empty. The only non-`ok` contract row is STATSNZ `auth:listing` `capability_appeared`, the same standing item open since cycle 60, not new.

**Open items carried forward (unchanged otherwise, not re-reported as new):** chronic empty `Error: ` exception-swallowing bug in `tools/sdmx_tools.py` (no new occurrence this run; last traced on ESTAT at cycle 1467, still unfixed); SPC cycle-1486 all-paths 502 outage (closed, no recurrence through 1513); SBS DNS-resolution failure (still only the one cycle-1462 occurrence); IMF single-cycle 401 episode at cycle 1458 (no recurrence through 1513); STATSNZ `auth:listing` `capability_appeared` since cycle 60 (still present, confirmed by `/api/contracts` this run); BIS/IMF/ILO `references:contentconstraint` reads `ignored` (architectural, unchanged); `/api/history` not reflecting contract-only degraded states (unfixed, not exercised this run); architectural facts for ILO/ECB/ESTAT/IMF/STATSNZ/BIS as previously documented. `claude/` triage branches on origin: 162, unchanged from last run, still well above the 20 the skill flags for pruning, not actioned by this read-only routine.

## 2026-11-28T00:44Z - cycle 1510

**Changed:** ESTAT `healthy` -> `gateway_issue`; ILO `healthy` -> `gateway_issue`. Last run (cycle 1507) had all 12 endpoints `healthy`. `/api/history?hours=48` shows cycles 1508 and 1509 both clean for both endpoints, so the failures land for the first time at cycle 1510, the newest cycle at this run; neither has recovered yet by a later cycle, since there isn't one.

**Cycle saw (ESTAT):** `failing: ["gateway metadata: tool call list_dataflows timed out after 60.0s"]`. Gateway data and both live direct checks (metadata, data) passed; direct json remains skipped by design (Eurostat returns 406 for SDMx-JSON). Contracts: 0 broken, 0 informational for ESTAT this cycle.

**Cycle saw (ILO):** `failing: ["gateway metadata: Error: Client error '403 Forbidden' for url 'https://sdmx.ilo.org/rest/dataflow/ILO/all/latest'..."]`. Gateway data and all three direct checks (metadata, data, json) passed. Contracts: 0 broken, 0 informational for ILO this cycle.

**Live recheck:** `GET https://sdmx.ilo.org/rest/dataflow/ILO/all/latest` (the exact URL the gateway's `list_dataflows` call hit) -> `200` in ~4.7s at 2026-11-28T00:44Z, disagreeing with the cycle's gateway-side 403 and agreeing with the monitor's own direct-path reading. `GET https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/dataflow/ESTAT/all/latest?detail=allstubs` (the bulk listing `list_dataflows` hits) -> `200` in ~7.3s, well under the 60s deadline, consistent with the endpoint being slow under load rather than down. Both ECB and 9 other endpoints were healthy this same cycle, ruling out a network-wide problem on this run's side.

**Classification:** both `gateway_issue` per the monitor (direct path OK, gateway path failing - ours by definition), but both match previously documented chronic patterns rather than new defects. ESTAT: the documented 60s call-deadline timeout on `list_dataflows` under provider load, working as designed. ILO: the chronic Cloudflare/WAF-shaped 403 pattern on the gateway path, last seen cycle 1486 (recovered by 1487); the live recheck's clean 200 on the identical URL supports this being transient/WAF-side rather than a persistent provider or gateway defect.

**History:** both chronic and recurring every few days to weeks. ESTAT last flapped at cycle 1505 (recovered by 1506), so this is 5 cycles (~10 hours) later, tighter than the typical multi-day gap - worth watching if it starts clustering further. ILO last flapped at cycle 1486 (recovered by 1487), 24 cycles (~48 hours) ago, in line with its historical cadence.

**Recommended action:** none beyond watching. Flag as a real escalation only if either endpoint is still non-healthy at the next run, or if ESTAT's timeout starts recurring on a sub-day cadence, or if ILO's 403 starts hitting the direct path too (the both-paths-at-once shape last seen cycle 1486).

**Could not determine:** whether the next scheduled cycle (not yet run as of this check) already shows both endpoints recovered; the live recheck strongly suggests both will clear, but that is not yet confirmed by the monitor's own next cycle.

**Contract changes:** one entry in `/api/contracts` `changes`, OECD `encoding:structure_xml` charset/version order flip (verdict `ok`) - the known cosmetic flip, not an incident. The only non-`ok` contract row is STATSNZ `auth:listing` `capability_appeared`, the same standing item open since cycle 60, not new.

**Open items carried forward (unchanged otherwise, not re-reported as new):** chronic empty `Error: ` exception-swallowing bug in `tools/sdmx_tools.py` (no new occurrence this run; last traced on ESTAT at cycle 1467, still unfixed); SPC cycle-1486 all-paths 502 outage (closed, no recurrence through 1510); SBS DNS-resolution failure (still only the one cycle-1462 occurrence); IMF single-cycle 401 episode at cycle 1458 (no recurrence through 1510); STATSNZ `auth:listing` `capability_appeared` since cycle 60 (still present, confirmed by `/api/contracts` this run); BIS/IMF/ILO `references:contentconstraint` reads `ignored` (architectural, unchanged); `/api/history` not reflecting contract-only degraded states (unfixed, not exercised this run); architectural facts for ILO/ECB/ESTAT/IMF/STATSNZ/BIS as previously documented. `claude/` triage branches on origin: 162, unchanged from last run, still well above the 20 the skill flags for pruning, not actioned by this read-only routine.

## 2026-11-27T18:44Z - cycle 1507

**Changed:** ESTAT `healthy` -> `gateway_issue` -> `healthy` (recovered). Last run (cycle 1504) had all 12 endpoints `healthy`. `/api/history?hours=48` shows the flap landed at cycle 1505 and was already clean again by cycle 1506, so the boundary comparison against this run's cycle 1507 shows no net change, but the flap fell inside the gap between runs.

**Cycle saw:** cycle 1505 `failing: ["gateway metadata: tool call list_dataflows timed out after 60.0s"]`. Cycles 1506 and 1507 both `failing: []`. `/api/status` at this run (cycle 1507) shows all 12 endpoints `healthy`, `stale: false`, `gateway_up: true`, `drift: []`. All 11 other endpoints stayed healthy through cycle 1505, which rules out a network-wide problem for that window.

**Live recheck:** `GET https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/dataflow/ESTAT/all/latest?references=none` at 2026-11-27T18:43Z -> `200` in ~37s, well under the 60s deadline but slow, consistent with the endpoint being under load rather than broken.

**Classification:** `gateway_issue` per the monitor, but this is the documented 60s call-deadline timeout on `list_dataflows` under provider load (same shape as cycles 1463, 1464, 1467, 1469, 1471, 1484, 1486) - working as designed, not a gateway code defect.

**History:** chronic, recurring every few days. Last tracked occurrence was cycle 1486; no occurrence in cycles 1487-1504 (18 clean cycles) before this one.

**Recommended action:** none. Continue treating this as the known chronic pattern unless it starts clustering tightly or persisting past a single cycle.

**Could not determine:** nothing outstanding; cycles 1506 and 1507 plus this run's live recheck all confirm ESTAT is healthy now.

**Contract changes:** `/api/contracts` `changes` for this cycle has one entry, ILO `encoding:structure_xml` charset/version order flip (verdict `ok`) - the known cosmetic flip, not an incident. The only non-`ok` contract row is STATSNZ `auth:listing` `capability_appeared`, the same standing item open since cycle 60, not new.

**Open items carried forward (unchanged otherwise, not re-reported as new):** chronic empty `Error: ` exception-swallowing bug in `tools/sdmx_tools.py` (no new occurrence this run; last traced on ESTAT at cycle 1467); ILO chronic Cloudflare/WAF-shaped 403 pattern (no occurrence since cycle 1486); SPC cycle-1486 all-paths 502 outage (closed, no recurrence through 1507); SBS DNS-resolution failure (still only the one cycle-1462 occurrence); IMF single-cycle 401 episode at cycle 1458 (no recurrence); STATSNZ `auth:listing` `capability_appeared` since cycle 60 (still present, confirmed by `/api/contracts` this run); BIS/IMF/ILO `references:contentconstraint` reads `ignored` (architectural, unchanged); `/api/history` not reflecting contract-only degraded states (unfixed, not exercised this run); architectural facts for ILO/ECB/ESTAT/IMF/STATSNZ/BIS as previously documented. `claude/` triage branches on origin: 162, unchanged from last run, still above the 20 the skill flags for pruning, not actioned by this read-only routine.

## 2026-11-26T06:43Z - cycle 1489

**Changed:** SPC `provider_down` -> `healthy` (recovered); ILO `gateway_issue` -> `healthy` (recovered); ESTAT `gateway_issue` -> `healthy` (recovered). Last run (cycle 1486) recorded all three as non-healthy and already flagged, from its own live recheck, that all three looked recovered. `/api/history?hours=48` shows all three already `healthy` at cycle 1487, two cycles before this run's own cycle 1489, and holding healthy through 1488 and 1489 (3 consecutive clean cycles each).

**Cycle saw:** cycle 1489 `/api/status` shows all 12 endpoints `healthy`, `stale: false`, `gateway_up: true`, `drift: []`. `/api/contracts` `changes` for this cycle has one entry, OECD `encoding:structure_xml` charset/version order flip (verdict `ok`) - the known cosmetic flip, not an incident. The only non-`ok` contract row is STATSNZ `auth:listing` `capability_appeared`, the same standing item open since cycle 60, not new.

**Live recheck:** direct SPC (`.../dataflow/SPC/all/latest?detail=allstubs`), direct ESTAT (`.../dataflow/ESTAT/all/latest?references=none`) and direct ILO (`.../dataflow/ILO/all/latest`) all returned `200` at this run, agreeing with the monitor's own cycle 1489 reading for all three.

**Classification:** all three were provider-side or working-as-designed at cycle 1486 (SPC `provider_down` on a transient 502 window; ILO `gateway_issue` matching the chronic Cloudflare/WAF-shaped 403 pattern; ESTAT `gateway_issue` matching the documented 60s call-deadline timeout under load). This entry just closes out that episode for all three; nothing to fix in gateway code.

**History:** none of the three recurred or worsened across the two intervening cycles (1487, 1488). SPC's cycle-1486 502 shape (all paths + 11 contract assertions at once) has not recurred, consistent with it being a one-off outage window rather than a new chronic pattern. ILO's and ESTAT's recoveries match their own established chronic patterns, already tracked in open items.

**Recommended action:** none. Keep SPC's cycle-1486 shape in open items for one more run in case it resurfaces, since it was a new shape not seen elsewhere in the last 48h; ILO and ESTAT recoveries need no further watching beyond the standing chronic-pattern tracking already in place.

**Could not determine:** nothing outstanding; all three are confirmed healthy now by both the monitor's own last three cycles and this run's live recheck.

**Open items carried forward (unchanged otherwise, not re-reported as new):** chronic empty `Error: ` exception-swallowing bug in `tools/sdmx_tools.py` (no new occurrence this run; last traced on ESTAT at cycle 1467); STATSNZ `auth:listing` `capability_appeared` since cycle 60 (still present, confirmed by `/api/contracts` this run); SBS DNS-resolution failure (still only the one cycle-1462 occurrence); IMF single-cycle 401 episode at cycle 1458 (no recurrence); BIS/IMF/ILO `references:contentconstraint` reads `ignored` (architectural, unchanged); `/api/history` not reflecting contract-only degraded states (unfixed, not re-confirmed this run, not needed this run since all changes also showed in `/api/history`); architectural facts for ILO/ECB/ESTAT/IMF/STATSNZ/BIS as previously documented. `claude/` triage branches on origin: 162, unchanged from last run, still above the 20 the skill flags for pruning, not actioned by this read-only routine.

## 2026-11-26T00:45Z - cycle 1486

**Changed:** SPC `healthy` -> `provider_down`; ILO `healthy` -> `gateway_issue`; ESTAT `healthy` -> `gateway_issue`. Last run (cycle 1483) had all 12 endpoints `healthy`. All three changes land in this single cycle (started 2026-11-26T00:01:22Z).

**SPC**
- Cycle saw: HTTP 502 on every path - gateway metadata, gateway data, direct metadata, direct data, direct json - against `https://stats-sdmx-disseminate.pacificdata.org/rest/dataflow/SPC/all/latest?detail=allstubs` and the `/data/SPC,DF_ADBKI/all?firstNObservations=1` probe. `/api/contracts` `changes` shows 11 of SPC's 12 assertions moving to `broken` (`500`/`502`) in the same cycle, plus `auth:listing` and `dialect:sdmx3` moving to `500` with verdict still `ok` (those only check for a non-crash response).
- Live recheck (2026-11-26T00:45Z, ~44 min after cycle start): both exact URLs above now return HTTP 200.
- Classification: `provider_down` at cycle time (both gateway and direct paths failing) -> provider-side, nothing to fix in gateway code.
- History: new as of cycle 1486. This all-paths-and-contracts-at-once shape has not appeared anywhere in the last 48h of `/api/history`. SPC's only prior flap (HTTP 500, direct path only, cycle 26) is old and unrelated.
- Recommended action: none needed on our side. Watch the next cycle to confirm this does not recur.
- Could not determine: the exact start time or cause of the 502 window; only that it covered the cycle-1486 probe (00:01-00:03Z) and had cleared by the time of this live recheck.

**ILO**
- Cycle saw: only the `gateway data` check failed, with "probe status: error; HTTP 403 from provider" against `/data/ILO,DF_GED_XLU1_SEX_HHT_CHL_RT/ITA.....?firstNObservations=1`. Gateway metadata and all three direct checks (metadata, data, json) passed this same cycle.
- Live recheck: both the exact metadata URL and the exact data-probe URL return HTTP 200 now.
- Classification: `gateway_issue` per the monitor, but this is the single-check, gateway-path-only shape of the chronic Cloudflare/WAF-shaped 403 pattern already open in state (last seen cycle 1474, which was the more severe both-paths-at-once variant). This occurrence does not escalate that pattern.
- History: matches prior occurrences at cycles 1462, 1470, 1474. No multi-cycle persistence this time.
- Recommended action: none; self-resolved, consistent with the standing open item.
- Could not determine: nothing outstanding.

**ESTAT**
- Cycle saw: `gateway metadata` hit "tool call list_dataflows timed out after 60.0s". Gateway data and both live direct checks passed; direct json remains skipped by design (Eurostat returns 406 for SDMx-JSON).
- Live recheck: a direct Eurostat dataflow-listing call took ~31s and returned 200, under the 60s deadline but slow.
- Classification: `gateway_issue` per the monitor, matching the documented 60s call-deadline timeout under provider load (same shape as cycles 1463, 1464, 1467, 1469, 1484) - working as designed, not a gateway bug.
- History: recurring; most recently also seen at cycle 1484, two cycles before this run's baseline.
- Recommended action: none.
- Could not determine: nothing outstanding.

**Contract changes:** all 13 entries in `/api/contracts` `changes` are on SPC and attributable to the same 502 outage window above. No contract changes on any other endpoint. STATSNZ's `auth:listing` `capability_appeared` assertion is still present, unchanged from baseline, and not re-reported.

**Housekeeping:** `claude/` triage branches on origin: 162, still above the 20 the skill flags for pruning; not actioned by this read-only routine.

## 2026-11-25T06:43Z - cycle 1477

**Changed:** ILO `provider_down` -> `healthy` (recovered). Last run (cycle 1474) recorded ILO `provider_down` with both the gateway and direct paths returning 403. `/api/history?hours=48` shows ILO back to `healthy` with `failing: []` already at cycle 1475, and still `healthy` through cycles 1476 and 1477 (the newest cycle at this run). This confirms the recovery that last run's entry flagged as "not yet confirmed by the monitor's own next cycle."

**Cycle saw:** cycle 1477 `/api/status` shows all 12 endpoints `healthy`, `stale: false`, `gateway_up: true`, `drift: []`. ILO's contract rows show only the standing informational `references:contentconstraint` (`ignored`, architectural, unchanged). `/api/contracts` `changes` is empty: none of the twelve ILO contract assertions that went `broken` at cycle 1474 are reported as changed this cycle, consistent with them having already reverted to `ok` by the time the failure cleared.

**Live recheck:** `GET https://sdmx.ilo.org/rest/dataflow/ILO/all/latest` at 2026-11-25T06:43Z -> `200`, agreeing with the monitor's own cycle 1477 reading.

**Classification:** provider-side recovery, no gateway code involved. Same chronic Cloudflare/WAF-shaped 403 signature as the cycle 1474 (and 1462, 1470) occurrences; this entry just closes out that episode.

**History:** fourth tracked occurrence of this chronic ILO 403 pattern overall (cycles 1462, 1470, 1474), and the third time it has self-resolved within one to a few cycles (previously: cycle 1453, cycle 1465). The cycle 1474 occurrence was notable for hitting both paths at once, which had not happened before; it did not turn out to persist past a single cycle, so the "first time this lasts past one cycle" escalation flagged last run did not materialize.

**Recommended action:** none. Continue treating this as the known chronic ILO pattern unless it starts persisting across multiple cycles or the both-paths-at-once shape repeats.

**Could not determine:** nothing outstanding on this item; the recovery is confirmed by three consecutive healthy cycles (1475-1477) and a live recheck.

**Open items carried forward (unchanged otherwise, not re-reported as new):** chronic empty `Error: ` exception-swallowing bug in `tools/sdmx_tools.py` (no new occurrence this run); ESTAT `list_dataflows` 60s call-deadline timeout pattern (no new occurrence this run); SBS DNS-resolution failure (still only the one cycle-1462 occurrence); IMF single-cycle 401 episode at cycle 1458 (no recurrence); STATSNZ `auth:listing` `capability_appeared` (still open, unchanged, not re-reported as new); BIS/IMF/ILO `references:contentconstraint` reads `ignored` (architectural, unchanged); `/api/history` not reflecting contract-only degraded states (unfixed, not re-confirmed this run); architectural facts for ILO/ECB/ESTAT/IMF/STATSNZ/BIS as previously documented. `claude/` triage branches on origin were not recounted this run (not relevant to this entry); still well above the 20-branch pruning threshold per prior runs, not actioned by this read-only routine.

## 2026-11-25T00:44Z - cycle 1474

**Changed:** ILO `healthy` -> `provider_down`. Last run (cycle 1471) and the intervening cycles 1472-1473 in `/api/history` were all clean; the failure appears for the first time at cycle 1474, the newest cycle at this run.

**Cycle saw:** `failing: ["gateway metadata: Error: Client error '403 Forbidden' for url 'https://sdmx.ilo.org/rest/dataflow/ILO/all/latest'...", "gateway data: probe status: error; HTTP 403 from provider.", "direct metadata: HTTP 403", "direct json: HTTP 403"]`. Both the gateway path and the direct path failed in the same cycle, which is new: the two prior occurrences of this chronic pattern (cycle 1462, direct-path only, `degraded`; cycle 1470, gateway-path only, `gateway_issue`) each hit only one path. This is the first occurrence tracked in `open_items` to hit both at once, which is why it classified `provider_down` rather than `degraded` or `gateway_issue`.

`/api/contracts` `changes` has twelve entries, all ILO, all stemming from the same 403: `auth:listing`, `constraint:availableconstraint`, `errors:missing_artefact`, `references:all/children/contentconstraint/descendants/none/parents/parentsandsiblings` all went `broken` (expected 200/404/500, observed 403), plus `dialect:sdmx3` and `encoding:structure_xml` which read `403` too but kept verdicts `ok`/`skipped` since 403 is outside what those two assertions score against. No non-ILO contract changed. The standing `capability_appeared` (STATSNZ `auth:listing`) is unchanged, not re-reported.

**Live recheck:** `GET https://sdmx.ilo.org/rest/dataflow/ILO/all/latest` at 2026-11-25T00:43Z and again two retries later -> `200` every time, consistently, about 42 minutes after the cycle 1474 timestamp (00:01:22Z). This disagrees with the cycle's `direct metadata: HTTP 403` reading: the provider is answering normally again by the time of this live check. Checked ECB and OECD in the same window to rule out a network-side problem on this session; both answered `200` immediately, so the 403 was specific to ILO, not this run's network path.

**Classification:** `provider_down` per the monitor's own rule (both gateway and direct paths failing in-cycle). Provider-side: the live recheck confirms it is the same Cloudflare/WAF-shaped 403 signature tracked since early in the project, not a new gateway code defect. Nothing to fix in gateway code.

**History:** chronic pattern, third tracked occurrence (cycles 1462, 1470, 1474), each roughly an hour to a few hours apart in wall-clock terms but separated by multiple healthy cycles in between (1463-1469 all healthy, 1471-1473 all healthy). No clustering that would suggest a worsening trend yet, but this occurrence is the first to take out both paths simultaneously, worth watching for whether that becomes the new normal shape or stays a one-off.

**Recommended action:** none beyond watching. If the next run or the next scheduled cycle still shows ILO non-healthy, that would be a real escalation (first time this pattern has lasted past a single cycle) and should be called out explicitly rather than filed as "same chronic thing."

**Could not determine:** whether cycle 1475 (not yet run as of this check, next due ~02:01Z) already shows ILO recovered; the live recheck strongly suggests it will, but that is not confirmed by the monitor's own next cycle yet.

**Open items carried forward (unchanged otherwise, not re-reported as new):** chronic empty `Error: ` exception-swallowing bug in `tools/sdmx_tools.py` (no new occurrence this run); ESTAT `list_dataflows` 60s call-deadline timeout pattern (no new occurrence this run); SBS DNS-resolution failure (still only the one cycle-1462 occurrence); IMF single-cycle 401 episode at cycle 1458 (no recurrence); BIS/IMF/ILO `references:contentconstraint` reads `ignored` (architectural, unchanged); `/api/history` not reflecting contract-only degraded states (unfixed, not re-confirmed this run); architectural facts for ILO/ECB/ESTAT/IMF/STATSNZ/BIS as previously documented. 162 `claude/` triage branches on origin (unchanged from last run), still above the 20-branch pruning threshold, not actioned by this read-only routine.

## 2026-11-24T18:46Z - cycle 1471

**Changed:** ESTAT `healthy` -> `gateway_issue` -> `healthy` (recovered, cycle 1469). ILO `healthy` -> `gateway_issue` -> `healthy` (recovered, cycle 1470). Both are single-cycle flaps already clean again by cycle 1471, the newest cycle at this run; the boundary comparison against last run's cycle 1468 (all 12 endpoints healthy) shows no net change, but both flaps fell inside the gap and are reported per the routine's own rule not to let intermediate flapping hide.

**Cycle saw (ESTAT):** cycle 1469 `failing: ["gateway metadata: tool call list_dataflows timed out after 60.0s"]`. Cycles 1470 and 1471 both `failing: []`. This is the documented 60-second call-deadline pattern, not the empty-`Error:` variant reported at cycle 1467/1468.

**Cycle saw (ILO):** cycle 1470 `failing: ["gateway metadata: Error: Client error '403 Forbidden' for url 'https://sdmx.ilo.org/rest/dataflow/ILO/all/latest'...", "gateway data: probe status: error; HTTP 403 from provider."]`. Cycles 1469 and 1471 both `failing: []`. No `direct` failures listed for this cycle, so this occurrence hit the gateway path only (classified `gateway_issue`), unlike the cycle 1462 occurrence which hit the direct path only (`degraded`). Same chronic Cloudflare/WAF-shaped 403 signature either way.

`/api/status` at this run (cycle 1471) shows all 12 endpoints `healthy`, `stale: false`, `gateway_up: true`. `/api/contracts` `changes` for this cycle has one entry, ILO `encoding:structure_xml` charset/version order flip (`ok` verdict) - the known cosmetic flip, not an incident. The one `capability_appeared` present (STATSNZ `auth:listing`) is the same standing item open since cycle 60, not new.

**Live recheck:** `GET https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/dataflow/ESTAT/all/latest?references=none` -> `200` (took the full ~30s, consistent with the endpoint being slow under load rather than actually broken). `GET https://sdmx.ilo.org/rest/dataflow/ILO/all/latest` -> `200` in ~2.8s. Both agree with the monitor's own cycle 1471 reading; neither is failing now.

**Classification:** ESTAT - `gateway_issue`, ours by the monitor's rule, but this specific signature (`list_dataflows timed out after 60.0s`) is the gateway's own call deadline firing under provider load, working as designed, not a code defect. ILO - `gateway_issue`, same chronic Cloudflare/WAF-shaped 403 pattern tracked in `open_items` since early in the project; provider-side, nothing to fix in gateway code.

**History:** both chronic, not new. Full 240-hour scan (`/api/history?hours=240`) shows 18 non-healthy ESTAT cycles (list_dataflows timeout and the empty-`Error:` bug, mixed) and 15 non-healthy ILO cycles (403 in various shapes: `gateway_issue`, `degraded`, `provider_down`) in the last 10 days. Both patterns recur every few days and have always self-resolved within one to two cycles, as they did again here.

**Recommended action:** none for either. Continue watching for a shape change (e.g. ILO 403 persisting past 2-3 cycles, or ESTAT timeouts clustering tightly enough to suggest the deadline itself needs raising) rather than any single-cycle recurrence of either known pattern.

**Could not determine:** nothing outstanding; both endpoints are confirmed healthy right now by live recheck, matching the monitor's own cycle 1471 reading.

**Open items carried forward (unchanged otherwise, not re-reported as new):** chronic empty `Error: ` exception-swallowing bug in `tools/sdmx_tools.py` (no new occurrence this run; last seen cycle 1467); STATSNZ `auth:listing` `capability_appeared` since cycle 60 (still present, confirmed by `/api/contracts` this run); SBS DNS-resolution failure (still only the one cycle-1462 occurrence, no second); IMF single-cycle 401 episode at cycle 1458 (no recurrence through 1471); BIS/IMF/ILO `references:contentconstraint` reads `ignored` (architectural, unchanged); `/api/history` not reflecting contract-only degraded states (no contract-only case to re-confirm this run); architectural facts for ILO/ECB/ESTAT/IMF/STATSNZ/BIS as previously documented. 162 `claude/` triage branches on origin (161 last run, effectively unchanged), still above the 20-branch pruning threshold, not actioned by this read-only routine.

## 2026-11-24T12:43Z - cycle 1468

**Changed:** ESTAT `healthy` -> `gateway_issue` -> `healthy` (recovered). Single-cycle flap at cycle 1467, already clean again by cycle 1468. Not a new incident class: this is a recurrence of the chronic empty `Error: ` exception-swallowing bug already tracked in `open_items`, so it is reported here as a tracked recurrence rather than a fresh finding.

**Cycle saw:** cycle 1467 `failing: ["gateway metadata: Error:"]` for ESTAT, identical signature to the prior occurrences (cycle 1449 and earlier). Cycles 1465, 1466 and 1468 all show `failing: []` for ESTAT. `/api/status` at this run (cycle 1468) shows all 12 endpoints `healthy`, `stale: false`, `gateway_up: true`. `/api/contracts` `changes` for this cycle has one entry, ILO `encoding:structure_xml` charset/version order flip (`ok` verdict) - the known cosmetic flip, not an incident. The one `capability_appeared` present (STATSNZ `auth:listing`) is the same standing item open since cycle 60, not new.

**Live recheck:** `GET https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/dataflow/ESTAT/all/latest?references=none` -> `200` at 2026-11-24T12:43:48Z. ESTAT's direct path is healthy now, consistent with the monitor's own cycle 1468 reading and with the failure being gateway-side rather than provider-side (the empty-message bug only ever fires on the gateway metadata check, never on the direct path).

**Classification:** `gateway_issue` by the monitor's own rule, direct path unaffected. This is **ours**: the known `tools/sdmx_tools.py` bug around lines 208-210, which catches `Exception` and returns bare `str(e)`, producing an empty message for whichever exception type ESTAT's gateway metadata call raised this cycle. Nothing to fix provider-side.

**History:** chronic, not new. This is the same bug previously traced on ESTAT at cycles 1143, 1335, 1365, 1371, 1395, 1407 and 1449, and on ABS (1403), ECB (1337, ~1339, 1345, 1357, 1385-1386, 1388) and IMF (1368). Cycle 1467 is simply the next occurrence; it recovered on the very next cycle as it always has.

**Recommended action:** still unfixed and still recommended: log `repr(e)` or `type(e).__name__` in the gateway's exception handler instead of bare `str(e)`, so the next occurrence carries enough information to diagnose instead of just confirming the pattern again.

**Could not determine:** which exception type fired this time, because the gateway still only logs the empty string. That is itself the open defect, not a gap in this run's investigation.

**Open items carried forward (unchanged otherwise, not re-reported as new):** STATSNZ `auth:listing` `capability_appeared` since cycle 60 (still present, confirmed by `/api/contracts` this run); ILO chronic Cloudflare/WAF-shaped 403 pattern (no new occurrence since cycle 1462, still healthy through 1468); SBS DNS-resolution failure (still only the one cycle-1462 occurrence, no second); IMF single-cycle 401 episode at cycle 1458 (no recurrence); BIS/IMF/ILO `references:contentconstraint` reads `ignored` (architectural, unchanged); `/api/history` not reflecting contract-only degraded states (no contract-only case to re-confirm this run); architectural facts for ILO/ECB/ESTAT/IMF/STATSNZ/BIS as previously documented. 161 `claude/` triage branches on origin (161 vs 162 last run, effectively unchanged), still above the 20-branch pruning threshold, not actioned by this read-only routine.

## 2026-11-24T06:42Z - cycle 1465

**Changed:** ILO `degraded` -> `healthy` (recovered); SBS `gateway_issue` -> `healthy` (recovered). Both were reported as new incidents in the cycle 1462 entry; `/api/history?hours=48` shows both already clean at cycle 1463 (02:01:22Z) and holding healthy through cycles 1464 and 1465, 3 consecutive clean cycles (4 hours) for each.

**Cycle saw:** cycle 1465 `failing: []` for both endpoints, same as 1463 and 1464. `/api/contracts` `changes` for this cycle has one entry, ILO `encoding:structure_xml` charset/version order flip (`ok` verdict) - the known cosmetic flip, not an incident. No `broken` verdicts anywhere this cycle. The one `capability_appeared` present (STATSNZ `auth:listing`) is the same standing item open since cycle 60, not new.

**Live recheck:** `GET https://sdmx.ilo.org/rest/dataflow/ILO` -> `200` in 4.9s. `GET https://data-sdmx-disseminate.sbs.gov.ws/rest/dataflow/SBS` -> `200` in 2.5s. Both agree with the monitor's own 3-cycle clean run.

**Classification:** both provider-side recoveries, consistent with the classification given at cycle 1462 (ILO: chronic Cloudflare/WAF-shaped 403, provider-side; SBS: DNS-resolution hiccup on the gateway path, infrastructure-side, same class as FBOS cycle 50). Nothing in gateway code was implicated then and nothing changed since to revise that.

**History:** ILO - continuation of the long-running chronic pattern; this was already its shortest-ever excursion (one cycle). SBS - still the only SBS incident in the last 240 hours; no second occurrence yet, so still too early to call it a recurring, endpoint-specific issue rather than a one-off resolver hiccup.

**Recommended action:** none for either. Continue watching for recurrence as before; SBS specifically needs a second occurrence before it would be worth treating as more than a one-off.

**Could not determine:** nothing outstanding for this item; all 12 endpoints are healthy at cycle 1465 and no other investigation was needed this run.

**Open items carried forward (unchanged, not re-reported as new):** chronic empty `Error: ` exception-swallowing bug in `tools/sdmx_tools.py` (no new occurrence this run); STATSNZ `auth:listing` `capability_appeared` since cycle 60 (still present, confirmed by `/api/contracts` this run); BIS/IMF/ILO `references:contentconstraint` reads `ignored` (architectural, unchanged); `/api/history` not reflecting contract-only degraded states (no contract-only case to re-confirm this run); architectural facts for ILO/ECB/ESTAT/IMF/STATSNZ/BIS as previously documented. 162 `claude/` triage branches still on origin, unchanged from last run, still above the 20-branch pruning threshold, not actioned by this read-only routine.

## 2026-11-24T00:45Z - cycle 1462

**Changed:** ILO `healthy` -> `degraded` (direct path only); SBS `healthy` -> `gateway_issue`. Both new as of this cycle; cycles 1460-1461 were clean for both, matching last run's all-healthy baseline (cycle 1459).

**Cycle saw (ILO):** direct metadata and direct data both `HTTP 403`; gateway metadata and gateway data both `ok: true` (slow: 8.2s and 18.1s respectively, but succeeded). `/api/contracts` `changes` for this cycle: `auth:listing` `200 -> 403` (verdict `broken`), `constraint:availableconstraint` `500 -> 403` (verdict `broken`), `errors:missing_artefact` `404 -> 403` (verdict `broken`), `dialect:sdmx3` `400 -> 403` (verdict stayed `ok`, expected value already allowed for 403), `encoding:structure_xml` skipped (403 blocked the judge). All five changes are the same single root cause: ILO's direct edge started answering 403 to everything this cycle.

**Cycle saw (SBS):** gateway metadata failed with `Error: [Errno -3] Temporary failure in name resolution`; gateway data failed with `probe status: error; Network or transport error - provider unreachable`. Direct metadata, direct data (636 obs) and direct json all `200`/ok. No contract changes for SBS (`broken: []`, no entries in `changes` array for SBS this cycle). `gateway_up` for the cycle as a whole was `true`, and every other endpoint's gateway check succeeded this same cycle (ABS, ILO, etc.), so this was not a gateway-wide outage - the DNS failure was isolated to resolving SBS's own hostname.

**Live recheck:** `GET https://sdmx.ilo.org/rest/dataflow/ILO` -> `200`, twice in a row, ~40 minutes after the cycle. ILO's direct 403 had already cleared. `GET https://data-sdmx-disseminate.sbs.gov.ws/rest/dataflow/SBS` -> `200` on the second attempt (first attempt hit a transport-level reset in this session's own egress path, not an SBS or provider response - see agent-proxy diagnostics; retried once per the proxy README's guidance and got a clean `200`). Both endpoints are clean now; both disagree with what their respective failing check saw in-cycle, consistent with transient faults rather than ongoing ones.

**Classification:** ILO - provider-side. Direct path alone failed (gateway path succeeded), so this is not a `gateway_issue`; it is the provider's own edge/WAF answering 403, same shape as every prior ILO occurrence. SBS - `gateway_issue` by the monitor's own rule (direct ok, gateway failed), but the specific error signature (`Temporary failure in name resolution`) is a DNS lookup failure, the same infrastructure-side error class already documented for FBOS (cycle 50) rather than a code defect in `tools/sdmx_tools.py`. Nothing in the gateway's own retry/exception-handling code is implicated; this looks like a transient DNS hiccup on whatever host resolves outbound names for the gateway.

**History:** ILO - chronic, not new. This is a continuation of the long-running Cloudflare/WAF-shaped 403 pattern recorded in `open_items` (prior occurrences through cycle 1450); it had simply not recurred since then. SBS - new. No non-healthy SBS cycle appears anywhere in the last 240 hours (119 cycles) before this one; this is the first recorded SBS incident of any kind.

**Recommended action:** no code change for either. ILO needs none, as always for this pattern. SBS: if the DNS-resolution failure recurs on the gateway path for SBS or any other endpoint, treat it the same way as FBOS's precedent (infrastructure, not a provider or gateway-code problem) unless a pattern of repeated DNS failures for the *same* endpoint starts to emerge, which would point at something endpoint-specific (e.g. a provider that recently changed DNS/CDN setup).

**Could not determine:** whether SBS's DNS failure originated on the gateway's container/network or from a transient resolver issue upstream of it; the error message gives no further detail and the condition had already cleared by the time of the live recheck.

**Open items carried forward (unchanged, not re-reported as new):** chronic empty `Error: ` exception-swallowing bug in `tools/sdmx_tools.py` (no new occurrence this run); STATSNZ `auth:listing` `capability_appeared` since cycle 60 (still present, confirmed by `/api/contracts` this run); BIS/IMF `references:contentconstraint` reads `ignored` (architectural, unchanged); `/api/history` not reflecting contract-only degraded states (no contract-only case to re-confirm this run); architectural facts for ILO/ECB/ESTAT/IMF/STATSNZ/BIS as previously documented. 162 `claude/` triage branches still on origin, unchanged from last run, still above the 20-branch pruning threshold, not actioned by this read-only routine.

## 2026-11-23T18:45Z - cycle 1459

**Changed:** IMF `healthy` -> `provider_down` -> `healthy`; ECB `healthy` -> `degraded` -> `healthy`. Both flapped and recovered between runs. Last run's recorded state (cycle 1456, this branch) had all 12 endpoints healthy.

**Cycle saw (IMF):** `/api/history?hours=48` shows IMF healthy through cycle 1457, then `provider_down` at cycle 1458 (2026-11-23T16:01:22Z): gateway metadata `Error: Client error '401 Unauthorized' for url 'https://api.imf.org/external/sdmx/2.1/dataflow/IMF.STA/all/latest'`, gateway data `probe status: error; HTTP 401 from provider.`, direct metadata `HTTP 401`, direct data `HTTP 401` - all four basic checks on both paths. Cycle 1459 (current, 18:01:22Z) is clean, `failing: []`. `/api/contracts`' `changes` array for cycle 1459 shows the same episode on the contract layer: `references:descendants` and `references:parents` both flipped `401 -> 200`, verdict `ok`, spec_verdict `conforms`.

**Cycle saw (ECB):** healthy through 1457, `degraded` at 1458 with only `direct metadata: ReadTimeout:` failing (gateway metadata, gateway data, direct data, direct json all stayed ok that cycle). Healthy again at 1459.

**Live recheck:** `GET https://api.imf.org/external/sdmx/2.1/dataflow/IMF.STA/all/latest` -> 200. `GET https://api.imf.org/external/sdmx/2.1/data/IMF.STA,CPI/all?startPeriod=2023&endPeriod=2023` -> 200. `GET https://data-api.ecb.europa.eu/service/dataflow/ECB/all/latest` -> 200 in 1.2s. All three clean, matching the cycle-1459 recovery, no disagreement. A control hit against ECB while checking IMF, and vice versa, both answered normally at the time of each other's failure window, so this routine's own network is not implicated and the two episodes look independent rather than one shared network blip.

**Classification:** both provider-side. IMF: `provider_down` (metadata and data failed identically on gateway and direct paths - a clean HTTP 401 on both, not a timeout, so this reads as something IMF's edge/auth layer did, not our code). ECB: `degraded`/timeout on a single check (direct metadata `ReadTimeout`), the same "host briefly slow or unresponsive" shape as ECB's prior intermittent timeouts; gateway path was unaffected this time, so no gateway-side empty-exception bug rode along on this occurrence.

**History:** IMF - new shape. IMF has flapped twice before: a `references:*`-only contract-probe 401 that never touched the basic checks (first seen cycle 161), and separate `503 no healthy upstream` provider outages (e.g. cycle 1096). This is the first recorded case of IMF's basic gateway/direct metadata and data checks failing with a clean 401 together; one cycle wide (1458), already resolved by 1459. ECB - chronic. Matches the intermittent direct-metadata `ReadTimeout` pattern logged repeatedly before (e.g. cycles 1357, 1382); still only ever a single cycle each time, never escalating to the gateway path this run.

**Recommended action:** no code change for either. Watch for a second IMF 401 occurrence - if it recurs, treat it like the other providers' transient auth/rate-limit blips (ILO 403) rather than a gateway bug, since this episode's both-path 401 shape with the other 11 endpoints unaffected points at IMF's side. ECB's single-check timeout needs no action; it has self-resolved every time so far.

**Could not determine:** whether IMF's 401 came from a real auth/rate-limit system or a different transient fault on IMF's edge; the response carries no extra detail and the episode had already cleared by the time of the live recheck.

**Open items carried forward (unchanged, not re-reported as new):** ILO chronic Cloudflare/WAF-shaped 403 pattern (healthy through this run, no new occurrence); chronic empty `Error: ` exception-swallowing bug in `tools/sdmx_tools.py` (no new occurrence this run); STATSNZ `auth:listing` `capability_appeared` since cycle 60 (still present, confirmed by `/api/contracts` this run); `/api/history` not reflecting contract-only degraded states (no contract-only case to re-confirm this run); architectural facts for ILO/ECB/ESTAT/IMF/STATSNZ/BIS as previously documented. 162 `claude/` triage branches still on origin, unchanged from last run, still above the 20-branch pruning threshold, not actioned by this read-only routine.

## 2026-11-23T06:43Z - cycle 1453

**Changed:** ILO provider_down -> healthy (recovered)

**Cycle saw:** ILO was `provider_down` at cycle 1450 (reported last run as an
ALERT). `/api/history?hours=12` shows it back to `healthy` at cycle 1451 and
holding healthy through cycles 1452 and 1453 (3 clean cycles).
**Live recheck:** `curl https://sdmx.ilo.org/rest/dataflow/ILO` returns `200`
directly, confirming the recovery live, ~41 minutes after cycle 1453 finished.
`/api/contracts` shows no `broken` assertions for ILO this cycle; the one
`changes` entry for ILO is the known cosmetic `encoding:structure_xml`
charset/version order flip, verdict `ok`, not an incident.
**Classification:** provider-side recovery; matches the prior occurrences of
this chronic Cloudflare/WAF-shaped 403 pattern, which has always self-resolved
within a few cycles.
**History:** this is the same chronic pattern tracked in the prior entry
(occurrences through cycle 1450 listed there); add 1450 to that list. No new
pattern.
**Recommended action:** none; continue watching for recurrence as before.
**Could not determine:** nothing outstanding for this item; ESTAT and the
other endpoints were all healthy at cycle 1450 and remain healthy through
1453, so no other investigation was needed this run.

## 2026-11-23T00:43Z - cycle 1450

**Changed:** ILO healthy -> provider_down (cycle 1450); ESTAT flapped gateway_issue (cycle 1449) -> healthy (cycle 1450), already resolved

**Cycle saw (ILO):** cycle 1450 shows gateway metadata, gateway data, direct
metadata, direct data, and direct json all failing with HTTP 403. `/api/contracts`
`changes` array lists 9 ILO assertions moving to `403` in this same cycle
(`auth:listing`, `constraint:availableconstraint`, `dialect:sdmx3`,
`encoding:structure_xml` now `skipped`, `errors:missing_artefact`, and five
`references:*` checks), all with verdict `broken` or `skipped`. This is one
underlying block surfacing across every check, not nine separate contract
breaks.

**Live recheck (ILO):** `curl` against `https://sdmx.ilo.org/rest/dataflow/ILO/all/latest`
just now still returns HTTP 403, `server: cloudflare`, with a `__cf_bm` cookie
in the response -- the same Cloudflare/WAF-shaped block this routine has seen
before. A simultaneous request to ECB (`data-api.ecb.europa.eu`) returned 200,
so this is not a network problem on the monitor's or this session's side; ILO
specifically is blocking.

**Classification (ILO):** `provider_down` -- metadata fails on both the
gateway and direct paths identically, so this is ILO's edge/WAF, not a gateway
bug. Nothing to fix in our code.

**History (ILO):** matches the long-running chronic Cloudflare 403 pattern
(prior occurrences through cycle 1438: 1320, 1323, 1327-1328, 1330, 1333,
1342-1345, 1354-1355, 1363, 1366, 1378, 1382, 1385, 1389-1390, 1392, 1414,
1438). ILO was healthy continuously from cycle 1439 through 1449 (11 clean
cycles), so this is a fresh occurrence after the longest clean streak in the
tracked history, not a continuation. Recommended action: none, this is
provider-side and self-resolving historically; keep watching for recovery.

**Cycle saw (ESTAT):** the cycle 1447 `gateway_issue` reported last run (the
`list_dataflows` 60s timeout) cleared at cycle 1448 as expected. It then
recurred at cycle 1449 with a different symptom: `gateway metadata: Error:`
with an empty message body, and recovered again by cycle 1450 (current,
healthy).

**Live recheck (ESTAT):** not applicable; both the 1447 timeout and the 1449
empty-error flap had already resolved by the time this run started (cycle
1450 is healthy now).

**Classification (ESTAT):** the cycle 1449 empty `Error:` message is the
chronic gateway bug already tracked in `open_items`: `tools/sdmx_tools.py`
around lines 208-210 catches `Exception` and returns `str(e)`, which is empty
for some exception types. Previously traced on ABS, ESTAT, ECB, and IMF; this
is a new occurrence on ESTAT, not a new bug. This one is `ours` in the sense
that the exception handler is swallowing the real error, but the underlying
transient itself self-resolved one cycle later.

**History (ESTAT):** flapped twice in three cycles (1447, 1449) after 6 clean
cycles before that (1440-1445), bracketing one genuine provider 500 at 1446.
Currently healthy.

**Could not determine:** what exception actually fired at cycle 1449 (the
monitor's own log only shows the empty-string result, not the underlying
exception type or traceback) -- that detail is lost unless the gateway's own
logs are checked at the time, which this routine does not have access to.

**Recommended action:** fix the exception handler at `tools/sdmx_tools.py:208-210`
to log and surface `repr(e)` or `type(e).__name__` instead of bare `str(e)`,
so the next occurrence of this chronic bug is diagnosable instead of just
"Error:". Not urgent since the underlying transient keeps self-resolving
within one cycle.

## 2026-11-22T18:44Z - cycle 1447

**Changed:** ESTAT healthy -> provider_down (cycle 1446) -> gateway_issue (cycle 1447)

**Cycle saw:** cycle 1446: gateway metadata, gateway data, direct metadata, and
direct data all failed with HTTP 500 from Eurostat (`Server error '500
Internal Server Error'` on `dataflow/ESTAT/...`). `/api/contracts` shows the
same cycle: all 7 ESTAT assertions read `500` for `was`. Cycle 1447: direct
metadata, direct data, and gateway data all recovered to `ok`; all 7 contract
assertions recovered to normal values (`now`), verdict `ok` throughout. Only
gateway metadata still fails, now with a different symptom: `tool call
list_dataflows timed out after 60.0s`.

**Live recheck:** direct fetch of the single pinned dataflow
(`dataflow/ESTAT/nama_10_gdp`) returned HTTP 200 in 0.46s just now, confirming
the provider-side 500 from cycle 1446 is over. A live fetch of the full,
unfiltered ESTAT dataflow catalog (`dataflow/ESTAT`, what the gateway's
`list_dataflows` tool fetches, not the monitor's own pinned single-dataflow
check) took 30.8s to download 38MB with no other load. That leaves little
margin under a 60s deadline once gateway-side XML parsing and any contention
are added, so the cycle 1447 timeout is consistent with the gateway hitting
its own call deadline on a large catalog rather than a new bug.

**Classification:** cycle 1446 was provider-side (`provider_down`, both
gateway and direct paths failed identically with the same HTTP 500, so
Eurostat's server was erroring, not our code). Cycle 1447 is `gateway_issue`
on paper (direct path OK, gateway path failing) but matches the already-known
architectural pattern: `monitor/endpoints_config.py` documents ESTAT's full
dataflow catalog as large enough to hang, and the skill's own history
("ESTAT: list_dataflows times out at 60s under load, then recovers", cycles
54/55) already covers this exact symptom. Nothing to fix in gateway code
based on this occurrence alone.

**History:** ESTAT was healthy for cycles 1440 through 1445 (6 clean cycles)
before this. The HTTP-500 provider outage at cycle 1446 is a new shape not
seen in the previously catalogued ESTAT flap list; the cycle 1447 timeout
matches the previously catalogued `list_dataflows` timeout pattern.

**Recommended action:** watch the next cycle. If gateway metadata recovers to
`ok` on its own (as the documented pattern predicts), no action needed. If it
stays down for more than one more cycle, escalate as a real gateway-side
problem rather than a load-induced timeout.

**Could not determine:** whether the cycle 1446 HTTP 500 was a one-off
Eurostat blip or a deploy/maintenance window on their side; Eurostat gives no
status page checked here. Also could not confirm from outside whether the
gateway process itself was under unusual load at cycle 1447 versus the
catalog size alone explaining the timeout.

## 2026-11-22T00:43Z - cycle 1438

**Changed:** ILO healthy -> degraded

**Cycle saw:** `/api/status` for cycle 1438 shows ILO `degraded`, reason
"failing: gateway data, direct metadata, direct data". Per-check detail:
gateway metadata ok (slow, 24.4s), gateway data failed after 2 attempts
("probe status: error; Network or transport error - provider unreachable",
38.7s), direct metadata HTTP 403 (847ms), direct data HTTP 403 (832ms),
direct json ok but slow (200, 29.5s). All ILO contract assertions this
cycle read `ok` or the expected `ignored` (`references:contentconstraint`),
nothing `broken`.

**Live recheck:** ~40 minutes after the cycle, direct metadata
(`GET /dataflow/ILO/DF_GED_XLU1_SEX_HHT_CHL_RT/latest`) returned 200 in
0.8s and direct data (`GET /data/ILO,DF_GED_XLU1_SEX_HHT_CHL_RT/ITA.....`)
returned 200 in 8.9s against `https://sdmx.ilo.org/rest`. Already recovered.
Could not independently recheck the gateway-path probe itself from this
session (no gateway client available here); only the direct-path symptoms
were reverified live. Controls against ECB and IMF direct endpoints both
returned 200 in the same window, so this is not a network problem on the
session's side.

**Classification:** `degraded` (mixed: gateway metadata ok, gateway data
and both direct checks failing). Re-derived from `/api/history?hours=240`:
this is the same recurring Cloudflare/WAF-shaped 403 fingerprint against
ILO's direct path seen repeatedly over the last 10 days (22 bad cycles out
of 119 in that window), not a new failure mode. The exact mix of which
checks fail varies cycle to cycle (sometimes gateway metadata also 403s,
sometimes direct json also 403s); this cycle it was direct metadata+data
only, with gateway data erroring on transport rather than a clean 403.

**History:** last prior occurrence of this fingerprint was cycle 1414
(2026-11-20T00:01Z), 24 clean cycles ago (~2 days). Full occurrence list
in the last 240h, re-derived this run: 1320, 1323, 1327-1328, 1330, 1333,
1342-1345, 1354-1355, 1363, 1366, 1378, 1382, 1385, 1389-1390, 1392, 1414,
1438. Chronic, intermittent, provider-side; nothing to fix in gateway code.

**Recommended action:** none beyond continuing to watch. Consistent with
prior guidance on this fingerprint.

**Could not determine:** whether cycle 1438's specific "Network or
transport error" wording on the gateway-data check (rather than the usual
"HTTP 403 from provider") reflects a slightly different failure on ILO's
or Railway's side, since the live recheck could only reach ILO directly,
not through the deployed gateway.

## 2026-11-21T06:43Z - cycle 1429

**Changed:** ESTAT healthy -> gateway_issue -> healthy, single-cycle flap (already resolved)

**Cycle saw:** `/api/history?hours=48` shows ESTAT `healthy` at cycle 1426
(last run's observed cycle), `gateway_issue` at cycle 1427 (failing check:
`gateway metadata: tool call list_dataflows timed out after 60.0s`), then
`healthy` again at cycles 1428 and 1429 (current). `/api/status` for cycle
1429 confirms all five ESTAT checks `ok: true` and both ESTAT contract
assertions read `ok`.

**Live recheck:** `GET /dataflow/ESTAT/all/latest?detail=allstubs` direct
against `https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1` returns
`200` in 7.0s with a 7.1MB body right now, well under the gateway's 60s
`list_dataflows` deadline. A control request to OECD's dataflow listing
returned in 0.4s, so this run's network is not the cause.

**Classification:** resolved `gateway_issue`. Same already-documented
pattern as cycles 1369, 1383-1384, 1408, and 1421-1423: `list_dataflows`
racing the gateway's own 60s deadline against ESTAT's large catalog, not a
provider outage and not new gateway code behavior.

**History:** single-cycle blip, shorter than the 3-cycle (6h) streak seen
at cycles 1421-1423 which was the longest to date. Cleared at the very next
cycle and stayed clear through 1429 (2 clean cycles since).

**Recommended action:** none. Consistent with prior guidance: only worth
profiling `list_dataflows` if a streak longer than the 1421-1423 one
recurs.

**Could not determine:** whether cycle 1427's timeout reflects momentary
load on ESTAT's side or gateway-side processing cost at that exact moment,
same limitation as every prior occurrence of this symptom.

## 2026-11-21T00:44Z - cycle 1426

**Changed:** ESTAT gateway_issue -> healthy (recovered)

**Cycle saw:** `/api/history?hours=12` shows ESTAT `gateway_issue` through
cycle 1423 (last run's last observed cycle) and `healthy` at cycles 1424,
1425, and 1426 (current). `/api/status` for cycle 1426 confirms all five
ESTAT checks `ok: true` and the `constraint:availableconstraint` and
`dialect:sdmx3` contract assertions both read their expected `405`/`405`
with verdict `ok`.

**Live recheck:** `GET /dataflow/ESTAT` direct against
`https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1` returns `200`
in 30-33s right now (two attempts), well under the gateway's 60s
`list_dataflows` deadline. A control request to OECD's dataflow listing
returned in under a second, so this is not this session's network; ESTAT's
full catalog listing is just slow by nature, consistent with the known
architectural note.

**Classification:** resolved `gateway_issue`. The underlying cause matches
the already-documented pattern (`list_dataflows` racing the gateway's own
60s deadline against ESTAT's large catalog, not a provider outage).

**History:** the previous run (cycle 1423) recorded this as the longest
streak yet of this symptom - 3 consecutive cycles (6h), versus prior
single/two-cycle blips at cycles 1369 and 1383-1384. It cleared at the very
next cycle (1424) and has stayed clear for 3 cycles since. No profiling
action taken, per the previous run's recommendation to watch a few more
cycles before escalating; the streak did not extend further.

**Recommended action:** none for now. If a streak of this length or longer
recurs, revisit the recommendation to profile `list_dataflows` for a
processing bottleneck against ESTAT's catalog size.

**Could not determine:** whether the 6h streak reflected elevated load on
ESTAT's side at the time or gateway-side resource pressure, since neither
side logs enough detail for this routine to distinguish them after the
fact.

## 2026-11-20T18:44Z - cycle 1423

**Changed:** two findings this run.

### 1. ESTAT healthy -> gateway_issue (ongoing, 3 cycles)

**Cycle saw:** `/api/status` and `/api/history?hours=48` both show ESTAT
`gateway_issue` starting at cycle 1421 (14:01) and still present at 1422
(16:01) and 1423 (18:01, current). Failing check each time: `gateway
metadata: tool call list_dataflows timed out after 60.0s` (2 attempts,
60001ms). Direct metadata and data checks pass; direct json is skipped by
design (Eurostat returns 406 for SDMx-JSON).

**Live recheck:** `GET /dataflow/ESTAT/all/latest?detail=allstubs` direct
against `https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1` returns
`200` in 7.2s with a 7.1MB body right now. The provider itself is not slow;
the gateway's `list_dataflows` call is timing out at its own 60s deadline
for some other reason (likely parsing/processing the full ESTAT catalog
under load, consistent with the known architectural note that this is our
own call deadline firing).

**Classification:** `gateway_issue` - direct path OK, gateway path
failing. This is ours to look at, not Eurostat's.

**History:** `list_dataflows` timeouts against ESTAT have happened before
(cycles 1369, 1383-1384) but as single or two-cycle blips that recovered.
Three consecutive cycles (6h) is the longest streak of this specific
symptom seen so far. A separate, already-known chronic symptom (empty
`Error:` gateway messages, most recently cycle 1407) is unrelated and did
not recur this run.

**Recommended action:** watch whether this clears at the next cycle; if it
persists past 3-4 more cycles, worth profiling `list_dataflows` against
ESTAT's ~tens-of-thousands-dataflow catalog for a processing bottleneck
rather than a network one.

**Could not determine:** whether the 60s gateway deadline is being hit due
to provider-side load at the exact check moment (which a 7s direct probe
minutes later would not show) or a gateway-side processing cost that scales
with catalog size.

### 2. ILO contract `references:parentsandsiblings` broken -> ok (already resolved)

**Cycle saw:** `/api/contracts` `changes` for cycle 1423 lists
`references:parentsandsiblings` going from `200` (`ok`) to `500`
(`broken`, spec_verdict `deviates`). This made `/api/status` report ILO as
`degraded` for this cycle (all five health checks still `ok: true`; the
degraded status came entirely from this one contract assertion). Note
`/api/history` still shows ILO `healthy` for cycle 1423, which matches the
standing monitor bug that `/api/history` computes status without
contracts.

**Live recheck:** `GET /dataflow/ILO/DF_GED_XLU1_SEX_HHT_CHL_RT/latest?references=parentsandsiblings&detail=allstubs`
direct against `https://sdmx.ilo.org/rest` returns `200` right now, a few
minutes after the cycle ran.

**Classification:** transient provider-side blip, already resolved by the
time of the live recheck. Not the chronic ILO Cloudflare/WAF 403 pattern
(that one hits the gateway path with 403s; this one was a 500 on the
direct path for one specific reference-expansion value).

**History:** first time this specific assertion has shown up as `broken`;
not in any previously recorded open item. The cosmetic
`encoding:structure_xml` charset/version order flip also appeared in the
same `changes` list, which is the known harmless reordering, not reported
further.

**Recommended action:** none; treat as a one-off provider hiccup unless it
recurs.

**Could not determine:** whether ILO's backend had a brief internal error
at the exact moment of cycle 1423's check, since it was not reproducible
minutes later.

## 2026-11-20T06:43Z - cycle 1417

**Changed:** ILO `gateway_issue` -> healthy. Resolved.

**Previous state:** cycle 1414, read from this same branch's state file
(`claude/sleepy-dijkstra-0gparv`, the newest across origin).

**Cycle saw:** `/api/history?hours=24` shows ILO at `gateway_issue` for cycle
1414 only, then healthy at 1415, 1416 and 1417 (current), three consecutive
clean cycles. `/api/status` at cycle 1417 shows ILO `healthy, all checks
passing`. No new failing checks for ILO appeared in between.

**Live recheck:** direct `GET /dataflow/ILO/all/latest` on
`https://sdmx.ilo.org/rest` returns `200` right now, consistent with the
monitor's own healthy reading.

**Classification:** was `gateway_issue` (direct path OK, gateway path
blocked), matching the chronic Cloudflare/WAF 403 pattern against ILO's
gateway path noted in the previous run's open items (non-healthy at cycles
1295, 1301, 1305-1306, 1309, 1312, 1316, 1318, 1320, 1323, 1327-1328, 1330,
1333, 1342-1345, 1354-1355, 1363, 1366, 1378, 1382, 1385, 1389-1390, 1392,
1414). Single-cycle occurrence this time, shortest yet seen for this
pattern. Nothing to fix in our code; this is the provider's edge WAF being
intermittently unhappy with the gateway's requests specifically.

**History:** gap since the previous occurrence (cycle 1392) was ~44h before
this one hit at 1414; now healthy again after a single bad cycle. No other
endpoint changed status between cycle 1414 and 1417.

**Contracts:** `/api/contracts` `changes` is empty this cycle. The only
non-`ok` verdict in the matrix is the standing `STATSNZ auth:listing`
`capability_appeared`, first seen cycle 60, unchanged, not re-reported as a
new finding.

**Could not determine:** whether this ILO occurrence was caused by the same
root cause as the earlier ones in the list (no visibility into ILO's edge
WAF decisioning from here); only that the symptom and shape match.

**Other open items, unchanged:** `claude/` triage branches on origin: 161
(161 last run). Monitor bug (standing): `/api/history` computes status
without contracts, so a contract-only degraded state would not show up
there. Chronic empty `Error: ` exception-message bug in
`tools/sdmx_tools.py` (~lines 207-209): no new occurrence this run (cycles
1415-1417 clean for ABS, ESTAT, ECB, IMF).

## 2026-11-20T00:44Z - cycle 1414

**Changed:** two items. (1) ABS healthy -> `provider_down` (cycle 1413) -> healthy
(cycle 1414, current). Already resolved; reported once per the flap rule. (2) ILO
healthy -> `gateway_issue` (cycle 1414, current, new). Not yet resolved as of this
run.

**Previous state:** cycle 1411, read from this same branch's state file (the
state-discovery scan returned this branch, `claude/sleepy-dijkstra-hwahcp`, as
the newest; `main` carries the same commit).

**Cycle saw:**

- ABS: `/api/history` shows ABS healthy at cycles 1411-1412, then
  `provider_down` at 1413 with every single check failing the same way --
  `gateway metadata: Error: Server error '504 Gateway Time-out'`, `gateway
  data: probe status: error; HTTP 504 from provider.`, `direct metadata: HTTP
  504`, `direct data: HTTP 504`, `direct json: HTTP 504`. Both paths blocked
  identically, so this is a blanket provider-side timeout, not a gateway
  code issue. Healthy again by 1414 with an empty `failing` list. `/api/contracts`
  `changes` for this cycle is entirely the ABS recovery: thirteen assertions
  moving from `504` (or `absent`) back to their expected `200`/`404`/content-type
  values, all `verdict: ok`. This specific full-outage 504 shape has not
  appeared for ABS before in this file; prior ABS blips (cycles 1364, 1371,
  1403) were `gateway_issue` only (direct path staying healthy while the
  gateway path failed), not a blanket 504 across both paths.
- ILO: `/api/history` shows ILO healthy through cycle 1413, then
  `gateway_issue` at 1414 (current): gateway metadata failed with `Error:
  Client error '403 Forbidden' for url
  'https://sdmx.ilo.org/rest/dataflow/ILO/all/latest'`, gateway data failed
  with `probe status: error; HTTP 403 from provider.`, both after 2 attempts.
  All three direct checks passed (metadata 200, data 200 with 119
  observations, sample `8.973`/`2011`, json 200). `/api/contracts` shows all
  twelve ILO assertions `ok` (`references:contentconstraint` stays `ignored`,
  the known architectural fact), and `/api/contracts` `changes` has no ILO
  entries, so no contract flipped this cycle -- the block is isolated to the
  listing-style gateway request. No other endpoint changed status across
  cycles 1411-1414.

**Live recheck:** `https://sdmx.ilo.org/rest/dataflow/ILO/all/latest` direct,
twice, just now -- `200` both times. Re-querying `/api/status` a few minutes
after the first read still shows ILO `gateway_issue`, "direct path OK;
gateway path failing" -- not yet cleared. ABS was not live-rechecked since it
had already recovered by the time this run started; the monitor's own two
clean cycles (1413 recovered by 1414, plus `/api/status` at read time) are
sufficient confirmation.

**Classification:**
- ABS `provider_down`: theirs. Blanket 504 on gateway and direct, metadata
  and data alike. Nothing to fix in our code.
- ILO `gateway_issue` per the monitor (direct path OK, gateway path failing)
  -> nominally "ours," but this is the long-catalogued recurring
  Cloudflare/WAF 403 pattern against ILO's gateway path specifically (most
  recently documented at cycles 1390-1392, cleared by 1393), not a new bug.
  The direct path, hitting the same URL with the same request shape,
  succeeds both in the monitor's own check and in this routine's live
  recheck, so no gateway code change is implicated.

**New or chronic:**
- ABS: new shape (first full blanket-504 `provider_down`), but a single
  isolated cycle that cleared on its own, consistent with a transient
  provider timeout rather than a new standing pattern.
- ILO: chronic. Re-derived from `/api/history?hours=240` (119 cycles, ~10
  days): non-healthy ILO cycles at 1295, 1301, 1305-1306, 1309, 1312,
  1316, 1318, 1320, 1323, 1327-1328, 1330, 1333, 1342-1345, 1354-1355,
  1363, 1366, 1378, 1382, 1385, 1389-1390, 1392, and now 1414. The gap
  from the previous occurrence (cycle 1392, 2026-11-18T04:01Z) to this one
  (cycle 1414, 2026-11-20T00:01Z) is about 44 hours -- the longest clean
  stretch in the whole 10-day catalogue, where prior gaps ran from a few
  hours up to about a day. Not an acceleration; if anything the pattern has
  been recurring less often lately.

**Recommended action:** none from this routine for either. ABS: watch for a
repeat of the blanket-504 shape; if it recurs, that would be new information
worth escalating since all three prior ABS incidents were gateway-only. ILO:
continue watching recurrence frequency and shape; the block sits on the
provider's edge, not in the gateway, so no code fix indicated.

**Could not determine:** whether ABS's 504 was a one-off provider blip or the
start of a less-reliable period for that endpoint (one cycle is not enough to
tell); whether ILO's unusually long 44h quiet stretch before this occurrence
reflects a real change in the provider's blocking cadence or is coincidental
timing.

## 2026-11-19T18:42Z - cycle 1411

**Changed:** UNICEF recovered, `degraded` -> `healthy`.

**Previous state:** cycle 1408, read from this branch's own state file (the
state-discovery scan returned this same branch as the newest; `main` carries
the same commit).

**Cycle saw:**
- UNICEF: all checks passing at cycle 1411 (started 2026-11-19T18:01Z). The
  three checks that had been failing (`gateway data`, `direct data`, `direct
  json`, all HTTP 404) now return clean, and `constraint:availableconstraint`
  flipped back from `broken` (expected `200`, observed `404`) to `ok`
  (`/api/contracts` `changes` array: `was: "404", now: "200"`). This ends a
  continuous failure that ran from cycle 1395 through cycle 1410 -- 16 cycles,
  roughly 32 hours.
- No other endpoint changed status between cycles 1408 and 1411 (checked
  1409 and 1410 too). ESTAT, which flapped once at cycle 1407, has stayed
  healthy since cycle 1408; nothing new there.
- `/api/contracts` reports one other change this cycle: the known cosmetic
  charset/version-order flip on `encoding:structure_xml` for ILO, verdict
  `ok` -- not an incident, consistent with prior runs.
- `stale: false`, `gateway_up: true`, `drift: []` at cycle 1411. No
  monitor-health concerns.

**Live recheck:** confirmed live against the provider directly (not just the
monitor's own cycle). `GET` against UNICEF's direct data path
(`/data/UNICEF,GLOBAL_DATAFLOW/ALB.CME_MRY0T4._T?firstNObservations=1`)
returned HTTP 200 with a structure-specific data payload; the same URL with
an SDMx-JSON `Accept` header returned HTTP 200; and
`/availableconstraint/UNICEF,GLOBAL_DATAFLOW/ALB.CME_MRY0T4._T` returned HTTP
200. All three agree with the monitor's cycle-1411 observation -- this is a
genuine provider-side recovery, not a monitor artifact.

**Classification:** provider-side recovery. The prior failure was `degraded`
(direct and gateway paths both failing with HTTP 404), which per the skill's
vocabulary was never "ours" to fix; its disappearance is UNICEF's metadata
server coming back, not a gateway change.

**History:** new as of cycle 1411, ending a run that had been continuous
since cycle 1395 (first seen in the baseline run's open items).

**Recommended action:** none. Close the open item tracking this failure.
Resume normal monitoring; re-open only if it recurs.

**Could not determine:** whether UNICEF's server-side issue was a deploy, a
dataset retirement that got reverted, or an unrelated infrastructure fix --
the provider gives no changelog signal visible from these checks.

## 2026-11-19T12:42Z - cycle 1408

**Changed:** one event since cycle 1405 (last recorded state), already resolved by the time of this run.
1. ESTAT healthy (cycle 1406) -> `gateway_issue` (cycle 1407) -> healthy (cycle 1408, current). Resolved.

**Previous state:** cycle 1405, read from this branch's own file (the state-discovery scan returned this same branch as the newest; `main` carries the same commit).

**Cycle saw:**
- ESTAT: single failing check at cycle 1407 (2026-11-19T10:01Z), `gateway metadata: Error:` -- the same chronic empty-exception message traced to `tools/sdmx_tools.py` (~lines 207-209), previously seen on ABS, ESTAT, ECB and IMF. Cleared by cycle 1408 (2026-11-19T12:01Z), no further sign.
- UNICEF: unchanged. Still `degraded`, same three failing checks (`gateway data`, `direct data`, `direct json`, all HTTP 404), same `constraint:availableconstraint` contract `broken` (expected `200`, observed `404`). Metadata/structure still `200`. Continuously failing from cycle 1395 through 1408 (14 cycles, ~28h).
- No other endpoint changed status across cycles 1405-1408. `/api/contracts` reports two `changes` this cycle, both the known cosmetic charset/version-order flip on `encoding:structure_xml` (ILO and OECD), verdict `ok` both times -- not an incident. The matrix shows only the two already-known standing items (STATSNZ `auth:listing` capability_appeared, open since cycle 60; UNICEF `constraint:availableconstraint` broken, as above).
- `stale: false`, `gateway_up: true`, `drift: []` at cycle 1408. No monitor-health concerns.

**Live recheck:** ESTAT already resolved by the time of this run (`/api/status` for cycle 1408 shows ESTAT `all checks passing`, cycle finished 2026-11-19T12:02Z, read at 2026-11-19T12:42Z); no separate direct recheck needed since the monitor's own later cycle (1408) already shows recovery. UNICEF not re-rechecked live this run since its shape has not changed from the last run's own live-verified state.

**Classification:** ESTAT `gateway_issue` while it lasted -- **ours**, not the provider's; same standing empty-exception bug, not newly introduced. UNICEF `degraded`, provider-side -- gateway and direct data paths fail identically (HTTP 404), nothing to fix in our code.

**New or chronic:** ESTAT -- another occurrence of the long-running empty-"Error:" exception bug, previously seen on ABS (many times, most recently cycle 1403), ESTAT itself (cycles 1143, 1335, 1365, 1371, 1395), ECB (cycles 1337, 1339-adjacent, 1345, 1357, 1385-1386, 1388) and IMF (cycle 1368). Self-clears within one cycle each time; the underlying bug has never been fixed. UNICEF -- chronic, unchanged, now 14 cycles (~28h) since onset at cycle 1395.

**Recommended action:** ESTAT needs no per-occurrence action; the standing recommendation to fix the empty-exception-message bug in `tools/sdmx_tools.py` still stands, now with a fifth occurrence on a fourth distinct provider since it was first traced. UNICEF: still watching; approaching 30 hours with no change in shape.

**Could not determine:** whether this ESTAT occurrence and the prior occurrences (on ESTAT itself and on the other three providers) share one root cause in the exception handler, or are coincidentally-timed separate faults producing the same empty message.

## 2026-11-19T06:43Z - cycle 1405

**Changed:** one event since cycle 1402 (last recorded state), already resolved by the time of this run.
1. ABS healthy (cycle 1402) -> `gateway_issue` (cycle 1403) -> healthy (cycle 1404, cycle 1405, current). Resolved.

**Previous state:** cycle 1402, read from this branch's own file (the state-discovery scan returned this same branch as the newest; `main` carries the same commit).

**Cycle saw:**
- ABS: single failing check at cycle 1403 (2026-11-19T02:01Z), `gateway metadata: Error:` -- the chronic empty-exception message traced to `tools/sdmx_tools.py` (~lines 207-209), the same bug previously traced on ABS, ESTAT, ECB and IMF in prior entries. Cleared by cycle 1404 (2026-11-19T04:01Z) with no further sign through 1405.
- UNICEF: unchanged. Still `degraded`, same three failing checks (`gateway data`, `direct data`, `direct json`, all HTTP 404), same `constraint:availableconstraint` contract `broken` (expected `200`, observed `404`). Metadata/structure still `200`. Continuously failing from cycle 1395 through 1405 (11 cycles, ~22h).
- No other endpoint changed status across cycles 1402-1405. `/api/contracts` reports zero `changes` this cycle; the matrix shows only the two already-known standing items (STATSNZ `auth:listing` capability_appeared, open since cycle 60; UNICEF `constraint:availableconstraint` broken, as above).
- `stale: false`, `gateway_up: true`, `drift: []` at cycle 1405. No monitor-health concerns.

**Live recheck:**
- ABS: already resolved by the time of this run (current `/api/status` for cycle 1405 shows ABS gateway metadata `ok: true`); no separate direct recheck needed since the monitor's own later cycles (1404, 1405) already show recovery.
- UNICEF: re-ran the wildcard probes live, since it has now persisted past the point the previous entry flagged for a re-check. `GET /data/UNICEF,GLOBAL_DATAFLOW,1.0/all` -> `404`. `GET /availableconstraint/UNICEF,GLOBAL_DATAFLOW,1.0/all` -> `404`. `GET /datastructure/UNICEF,GLOBAL_DATAFLOW` -> `200`. Matches the cycle exactly; still no data by any key, structure still intact.

**Classification:** ABS `gateway_issue` while it lasted -- **ours**, not the provider's; same standing empty-exception bug, not newly introduced. UNICEF `degraded`, provider-side -- gateway and direct data paths fail identically (HTTP 404), so nothing to fix in our code.

**New or chronic:** ABS -- another occurrence of the long-running empty-"Error:" exception bug, previously seen on ABS (many times), ESTAT (cycles 1143, 1335, 1365, 1371, 1395), ECB (cycles 1337, 1339-adjacent, 1345, 1357, 1385-1386, 1388) and IMF (cycle 1368). Each occurrence self-clears within one or two cycles; the underlying bug itself has never been fixed. UNICEF -- chronic, unchanged, now 11 cycles (~22h) since onset at cycle 1395.

**Recommended action:** ABS needs no per-occurrence action; the standing recommendation to actually fix the empty-exception-message bug in `tools/sdmx_tools.py` still stands and grows stronger with each recurrence (now traced on four providers). UNICEF: still watching; the wildcard-data outage has not resolved and has not changed shape in 22+ hours, so this now looks less like a transient flap and more like either a sustained provider-side incident or a quiet retirement of the dataflow's data (structure/metadata still intact, so not a full withdrawal).

**Could not determine:** whether ABS's cycle-1403 failure and the prior occurrences on other providers share a single root cause in the exception handler, or are coincidentally-timed separate faults that happen to produce the same empty message. Also could not determine, for UNICEF, whether the data layer is mid-outage, mid-maintenance, or has quietly dropped this dataflow's observations server-side; 22+ hours with no change in shape does not by itself distinguish those.

## 2026-11-18T12:43Z - cycle 1396

**Changed:** two events since cycle 1393 (last recorded state).
1. UNICEF healthy (cycles 1393-1394) -> `degraded` (cycle 1395) -> `degraded` (cycle 1396, current). **Not yet resolved**, sustained across two consecutive cycles (at least 4h).
2. ESTAT healthy (cycle 1394) -> `gateway_issue` (cycle 1395) -> healthy (cycle 1396, current). Already resolved.

**Previous state:** cycle 1393, read from this branch's own file (the state-discovery scan returned this same branch as the newest; `main` carries the same commit).

**Cycle saw:**
- UNICEF: failing checks are `gateway data`, `direct data`, `direct json`, all `probe status: empty; HTTP 404 -- no data found for this query` / `HTTP 404`, plus the `constraint:availableconstraint` contract assertion gone `broken` (expected `200`, observed `404`). Metadata (gateway and direct) still returns `200`. First seen at cycle 1395 (2026-11-18T10:01Z), still present at 1396 (2026-11-18T12:01Z).
- ESTAT: single failing check `gateway metadata: Error:` at cycle 1395 only -- the chronic empty-exception message traced to `tools/sdmx_tools.py` (~lines 207-209), same bug noted recurring on ABS/ESTAT/ECB/IMF in prior entries. Cleared by cycle 1396 with no further sign.
- No other endpoint changed status across cycles 1394-1396. `/api/contracts` `changes` for this cycle are the known cosmetic charset/version param-order flip on ABS and OECD `encoding:structure_xml` (`verdict: ok`), not incidents.
- `stale: false`, `gateway_up: true`, `drift: []` at cycle 1396. No monitor-health concerns.

**Live recheck (UNICEF only, ESTAT already resolved by the time of this run):**
- Direct data probe `GET /data/UNICEF,GLOBAL_DATAFLOW/ALB.CME_MRY0T4._T?firstNObservations=1` -- `404`, body `No data for data query against the dataflow: urn:...Dataflow=UNICEF:GLOBAL_DATAFLOW(1.0)`. Matches the cycle.
- Widened the probe to rule out a single retired series: `GET /data/UNICEF,GLOBAL_DATAFLOW/.CME_MRY0T4._T` (any country) and `GET /data/UNICEF,GLOBAL_DATAFLOW/all` (fully wildcard, any series) both also `404`, body `No Data for Query`. So this is not one series going stale -- no data at all currently comes back from this dataflow, by any key.
- Structure still answers: `GET /dataflow/UNICEF/GLOBAL_DATAFLOW/latest` -- `200`, dataflow is present, final, version 1.0, unchanged ("Cross-sector indicators"). `GET /datastructure/UNICEF/GLOBAL_DATAFLOW?references=all` -- `404 No Results Found`, consistent with the data-side outage rather than the dataflow being withdrawn.
- Network sanity: ABS, BIS, ECB, OECD all answered normally (`200`) in the same window, so this is not a network problem on our end.

**Classification:** UNICEF `degraded`, provider-side -- gateway and direct data paths fail identically (`404`), so this is not `gateway_issue`; nothing to fix in our code. ESTAT `gateway_issue` while it lasted, same standing bug, not newly introduced.

**New or chronic:** UNICEF -- new shape of a previously-seen pattern. The skill's known flap list records UNICEF HTTP 503 at cycle 2 (ancient, different error) and this same probe query failed once before at cycle 1386, recovering by the next cycle. This time it has held for two consecutive cycles and widened on live recheck to "no data by any key," which the single-cycle 1386 flap did not show. Treat as escalated, not yet confirmed as the same self-clearing flap. ESTAT -- chronic, the same empty-"Error:" exception bug reported recurring across ABS/ESTAT/ECB/IMF in prior entries; last run's state noted it "did not recur that run," so this is simply its next occurrence.

**Recommended action:** watch UNICEF for one more cycle before escalating further; if cycle 1397 is still `404` on the wildcard probe this stops looking like a flap and starts looking like a provider-side outage or a dataflow being quietly rebuilt. No action needed for ESTAT beyond the existing standing note about the exception-handling bug.

**Could not determine:** whether UNICEF's data layer is mid-outage, mid-maintenance, or rebuilding the dataflow's contents server-side; the structure/metadata endpoints giving no hint either way. Also could not determine whether this is related to the single-cycle flap at 1386, or a separate event.

## 2026-11-18T06:43Z - cycle 1393

**Changed:** one event since cycle 1390 (last recorded state), already resolved by the time of this run.
1. ILO `provider_down` (cycle 1390, current) -> healthy (cycle 1391) -> `degraded` (cycle 1392) -> healthy (cycle 1393, current). Resolved, but flapped again on the way back.

**Previous state:** cycle 1390, read from this branch's own file (the state-discovery scan returned this same branch as the newest; `main` carries the same commit).

**Cycle saw:**
- ILO: `/api/history` shows the `provider_down` from cycle 1390 cleared by cycle 1391 (healthy, matching every prior occurrence of this pattern clearing within one cycle). It then degraded again at cycle 1392 with the standard direct-only shape (`direct metadata/data/json: HTTP 403`, gateway path clean), and was healthy again at cycle 1393. `/api/contracts` `changes` for this cycle are entirely ILO assertions moving from `403` back to their expected values (`200`, `404`, the structure XML content-type, etc.), all `verdict: ok` -- confirms the recovery rather than adding a new finding.
- No other endpoint changed status across cycles 1391-1393: all eleven others stayed healthy throughout.
- `stale: false`, `gateway_up: true`, `drift: []` at cycle 1393. No monitor-health concerns.

**Live recheck:**
- ILO: `https://sdmx.ilo.org/rest/dataflow/ILO/all/latest` direct, just now -- `200`. Matches cycle 1393's healthy status.
- Network sanity: ECB (`200`) and OECD (`200`) direct both answered normally at the same time.

**Classification:** `provider_down` / `degraded`, theirs both times -- blanket or direct-only 403, no gateway-side code involvement at either flap. Nothing to fix in our code.

**New or chronic:** chronic. This is the same standing ILO direct-path-403 pattern reported in every run back through cycle 1345 (see prior entries). The gap from provider_down (1390) to the next flap (degraded at 1392) is 4 hours, within the previously observed 4-8h range. Not an acceleration, and the gateway path was not involved in either flap this time, unlike cycle 1390's escalation.

**Recommended action:** none beyond continued watching. The pattern remains self-clearing within one to two cycles every time observed so far.

**Could not determine:** whether this pattern will keep recurring at this cadence indefinitely, or whether it reflects an ILO-side rate limit or maintenance window that could someday stop clearing on its own.

## 2026-11-18T00:43Z - cycle 1390

**Changed:** two events since cycle 1387 (last recorded state).
1. ECB healthy (cycle 1387) -> `gateway_issue` (cycle 1388) -> healthy (cycles 1389-1390, current). Already resolved.
2. ILO healthy (cycles 1387-1388) -> `degraded` (cycle 1389) -> `provider_down` (cycle 1390, current). **Not yet resolved** as of this run.

**Previous state:** cycle 1387, read from this same branch's own file (current branch was already at the tip the state-discovery scan returned; `main` carries the same commit).

**Cycle saw:**
- ECB: `/api/history` shows cycle 1388 `gateway_issue`, failing check `gateway metadata: Error:` -- the chronic empty-exception message, same bug previously traced to `tools/sdmx_tools.py`. Direct path and gateway data/json were unaffected. By cycle 1389 ECB was back to healthy, and stayed healthy through 1390.
- ILO: cycle 1389 `degraded`, failing `direct metadata/data/json: HTTP 403` only, gateway path clean -- the standard chronic shape. Cycle 1390 escalated to `provider_down`: gateway metadata now also fails (`Error: Client error '403 Forbidden' for url 'https://sdmx.ilo.org/rest/dataflow/ILO/all/latest'`), gateway data fails (`probe status: error; HTTP 403 from provider.`), and all three direct checks still 403. All ten of ILO's contract assertions read `broken` as a side effect (standard for this pattern, not a separate finding).
- `/api/contracts` `changes` array has one entry: ABS `encoding:structure_xml` content-type parameter order flipped (`version=2.1; charset=utf-8` -> `charset=utf-8; version=2.1`), verdict stays `ok` throughout -- the known cosmetic flip, not reportable.
- `stale: false`, `gateway_up: true`, `drift: []` at cycle 1390. No monitor-health concerns.

**Live recheck:**
- ILO: `https://sdmx.ilo.org/rest/dataflow/ILO/all/latest` direct, just now -- still `403`. Matches cycle 1390; not yet recovered.
- Network sanity: ECB (`200`) and OECD (`200`) direct both answered normally at the same time, so the ILO 403 is provider-side, not this routine's network.

**Classification:**
- ECB: `gateway_issue`, ours -- the chronic empty `str(e)` exception-swallowing bug in `tools/sdmx_tools.py` (around lines 207-209), not a provider outage; direct path never failed.
- ILO: `provider_down`, theirs -- blanket 403 on gateway and direct, metadata and data alike. Nothing to fix in our code.

**New or chronic:**
- ECB: this is the **second** ECB gateway-side incident in close succession -- the previous run (cycle 1385-1386, recorded cycle 1387) flagged ECB's first incident since cycle 43 and said "a second incident this soon would be the real news." This happened only two hours after that one fully resolved. Both incidents show the same chronic empty-error gateway bug, not a provider-side ECB problem; worth a maintainer's eye on `tools/sdmx_tools.py`'s generic exception handling now that it has hit ECB twice in one day after months of quiet.
- ILO: chronic, latest occurrence of the standing direct-path-403 pattern (now escalated to also block the gateway path). Gap from the previous recovery (cycle 1386, 1387 healthy) to this failure's onset (cycle 1389) is about 4 hours, within the previously observed 4-8h range -- not an acceleration.

**Recommended action:** watch next run for whether ILO has recovered (if `provider_down` persists past one more cycle, that would be new for this pattern, which has not previously held past a single `provider_down` cycle). The ECB empty-error bug is the one open code question: it has now recurred often enough (ABS, ESTAT, ECB x2 in one day, IMF) that fixing the exception message in `tools/sdmx_tools.py` would make future entries in this file far more informative, though this routine only reports and does not fix.

**Could not determine:** whether ILO's current `provider_down` cycle will clear on its own as every prior occurrence has, or whether the gateway-path involvement this time (versus direct-only in most past occurrences) signals something different upstream.

## 2026-11-17T18:45Z - cycle 1387

**Changed:** three events since cycle 1384 (last recorded state), all already resolved by the time of this run.
1. ECB healthy (cycle 1384) -> `gateway_issue` (cycle 1385) -> `provider_down` (cycle 1386) -> healthy (cycle 1387, current). This is the first ECB failure recorded since the ECB-406-retry fix (healthy since cycle 43 per the skill doc); worth flagging as news even though resolved.
2. UNICEF healthy (cycles 1384-1385) -> `degraded` (cycle 1386) -> healthy (cycle 1387, current). New failure shape for UNICEF, not previously seen in this file.
3. ILO healthy (cycles 1383-1384) -> `degraded` (cycle 1385) -> healthy (cycles 1386-1387, current). Same chronic direct-path 403 pattern, one more occurrence.

Also resolved: the ESTAT `list_dataflows` gateway-timeout open item from the previous run (cycles 1383-1384) did not reach a third consecutive cycle; it recovered at 1385 and stayed healthy through 1387.

**Previous state:** cycle 1384, read from this same branch's own file (current branch was already at the tip the state-discovery scan returned).

**Cycle saw:**
- ECB: `/api/status` at cycle 1387 is healthy with normal latencies (1.7-6.2s across all five checks). `/api/cycle/1385` showed `gateway_issue`, reason "direct path OK; gateway path failing" -- `gateway metadata` failed with the chronic empty `Error:` message (31.6s latency, same generic empty-exception bug previously traced to `tools/sdmx_tools.py` and seen before on ABS/ESTAT/ECB/IMF) while direct metadata still returned 200, just slow (27.4s). `/api/cycle/1386` escalated to `provider_down`, reason "metadata failing on both the gateway and the direct path" -- gateway metadata still the same empty `Error:` (31.8s), and now direct metadata also failed with `ReadTimeout:` (30.5s, i.e. hit our own 30s client timeout). Gateway data, direct data and direct json stayed `ok= true` throughout on both cycles; only the metadata check was affected. `gateway_up` stayed `true` at normal latency (109-208ms) through all three cycles, so the gateway process itself was never down -- this was ECB's own metadata endpoint being slow/unresponsive.
- UNICEF: `/api/cycle/1386` shows `degraded`, failing checks `gateway data: probe status: empty; HTTP 404 -- no data found for this query.`, `direct data: HTTP 404`, `direct json: HTTP 404`. Both gateway metadata and direct metadata stayed `ok= true` (200). The matching `/api/contracts` row for cycle 1386 (fetched via `/api/cycle/1386`) shows `constraint:availableconstraint` verdict `broken`, `spec_verdict: deviates`, expected `200` observed `404`. By cycle 1387 all of this is back to `ok`/`200`, and the live `/api/contracts` `changes` array for cycle 1387 shows exactly this: `UNICEF constraint:availableconstraint was 404 now 200, verdict ok` -- the recovery, not a new regression. `contracts_config.py` already sets `availableconstraint_status=200` for UNICEF, so 200 is the correct, expected value; cycle 1386 was the deviation, not cycle 1387.
- ILO: `/api/cycle/1385` shows the same chronic shape as the open item from the previous run -- `direct metadata/data/json: HTTP 403`, gateway path clean, plus the same contract assertions (`auth:listing`, `constraint:availableconstraint`, `errors:missing_artefact`, all seven `references:*` checks) reading `broken` as a side effect of the direct-path block. Recovered to healthy with empty `failing` and no contract breaks by 1386 and 1387.
- `/api/contracts` live `changes` array otherwise empty aside from the UNICEF recovery already covered above. Matrix shows only known architectural facts: STATSNZ `auth:listing` `capability_appeared` still present unchanged since cycle 60; BIS/IMF/ILO `references:contentconstraint` `ignored` as always. ECB's `references:parents` read, flagged as a 30s `ReadTimeout` watch item last run, is now `ok` at 2312ms -- that open item is resolved, not recurring.
- `stale: false`, `gateway_up: true`, `drift: []` at cycle 1387. No monitor-health concerns.

**Live recheck:**
- ECB: `https://data-api.ecb.europa.eu/service/dataflow/ECB` direct just now -- `200` in 1.17s. Fully recovered, matches cycle 1387.
- Network sanity: IMF (`200`, 0.81s) and OECD (`200`, 0.28s) direct dataflow listings both answered normally at the same time, so the ECB slowness at cycles 1385-1386 was not this routine's network being degraded.

**Classification:**
- ECB: `gateway_issue` then `provider_down` -- direct path degraded too by cycle 1386 (ReadTimeout, not just the gateway's own empty-error), so this is provider-side: ECB's metadata endpoint was genuinely slow or unresponsive for about 4 hours, not a gateway bug. The empty `Error:` message on the gateway side is the separate, already-chronic exception-swallowing bug (`tools/sdmx_tools.py`, generic `except Exception` with empty `str(e)`), recurring here rather than appearing fresh.
- UNICEF: `degraded`, provider-side -- both gateway and direct data/json calls got `HTTP 404` from the provider itself for the specific probed series, with metadata unaffected on either path. Reads as a transient upstream data-availability blip for that one series, not a gateway bug and not a broad outage (metadata, the constraint check infrastructure itself, stayed reachable).
- ILO: `degraded`, provider-side (direct 403 only, gateway stayed healthy) -- unchanged classification from every prior occurrence of this pattern.

**New or chronic:**
- ECB: new. The skill doc explicitly says ECB has been clean since cycle 43 after the SDMx-CSV 406 retry fix; this is the first ECB incident recorded in this file since then.
- UNICEF: new failure shape. No prior UNICEF entry in this file or in the skill's known-flap list resembles a 404 "no data found" on the data/json checks.
- ILO: chronic, tenth-plus occurrence of the standing direct-path-403 pattern. Gap from the previous recovery (cycle 1383, 10:01Z) to this failure's onset (cycle 1385, 14:01Z) is 4 hours, the same recurrence spacing noted in the last two runs -- not an acceleration.

**Recommended action:** none from this routine for any of the three; all resolved on their own within one to two cycles and none point at a gateway code bug (UNICEF and the ILO/ECB direct-path symptoms are provider-side). Worth a maintainer's eye only if ECB's metadata slowness or UNICEF's 404 pattern recurs -- a second ECB incident this soon after four clean months would break the "ECB is fine now" assumption for real, and a repeat UNICEF 404 would turn this from a one-off blip into a pattern worth adding to the chronic list.

**Could not determine:** whether ECB's metadata slowness and UNICEF's data 404 at roughly the same time window (1385-1386) share a common cause (e.g. a shared upstream SDMx registry or network segment) or are coincidental; this routine has no visibility into either provider's own infrastructure. Also could not determine why ECB's direct path degraded a full cycle after the gateway path did (1385 gateway-only -> 1386 both) rather than simultaneously.

**Other notes:** 161 `claude/` branches remain on origin (161 last run, unchanged), still well above the 20 the skill flags for pruning; not actioned by this read-only routine.

## 2026-11-17T12:44Z - cycle 1384

**Changed:** two separate events since cycle 1381 (last recorded state).
1. ESTAT healthy (cycles 1381-1382) -> `gateway_issue` (cycles 1383-1384, current, still ongoing).
2. ILO healthy (cycle 1381) -> `degraded` (cycle 1382) -> healthy (cycles 1383-1384, current). Already resolved by the time of this run.

**Previous state:** cycle 1381, read from this same branch's own file (current branch was already at `main`'s tip for this state).

**Cycle saw:**
- ESTAT: `/api/status` at cycle 1384 reads `gateway_issue`, reason "direct path OK; gateway path failing". The one failing check is `gateway metadata: tool call list_dataflows timed out after 60.0s`. Direct metadata, direct data and gateway data all passed clean; direct json is skipped by design (Eurostat returns 406 for SDMx-JSON, architectural fact). `/api/history?hours=48` shows the same failure at both cycle 1383 and 1384 -- two consecutive cycles (4 hours), whereas the prior occurrences of this pattern (cycles 1365, 1369, 1371) were each isolated single cycles that recovered on the next read.
- ILO: `/api/history?hours=48` shows cycle 1382 as `degraded` with only `direct metadata: HTTP 403`, `direct data: HTTP 403`, `direct json: HTTP 403` failing -- the gateway path was not in the `failing` list, so the gateway stayed healthy through this occurrence while only the monitor's direct-path probe was blocked. Already back to `healthy` with empty `failing` at 1383 and 1384. `/api/contracts` `changes` this cycle is empty (`[]`). Contract matrix otherwise shows only known architectural facts: BIS/ILO/IMF `references:contentconstraint` reads `ignored` as always, STATSNZ `auth:listing` `capability_appeared` still present unchanged since cycle 60, and ECB `references:parents` read `skipped` this cycle on a 30.0s `ReadTimeout` (expected 200) -- not flagged as a `changes` entry by the monitor itself and `references:descendants` on the same endpoint took 28.7s in the same cycle, so this looks like a slow-query timing edge rather than a new capability regression; watching, not reporting as an incident. No other endpoint changed status across cycles 1381-1384.

**Live recheck:**
- ESTAT: hit `https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/dataflow/ESTAT/all/latest` directly just now -- `200` in 47.0s, 38.2 MB response body. Confirms the provider's full dataflow listing for this agency is genuinely large and slow; a 60s gateway-side deadline on top of that response plus parsing has little margin, consistent with the chronic pattern description ("our own call deadline firing, working as designed"). Still failing live at the time of this check.
- ILO: hit `https://sdmx.ilo.org/rest/dataflow/ILO/all/latest` directly -- `200` in 3.1s. Confirms the recovery the monitor already reported; no relapse.

**Classification:**
- ESTAT: `gateway_issue` -- direct path (apart from the slow listing itself) and gateway data both fine, only the gateway's `list_dataflows` tool call blew its own deadline. This is the chronic, known-benign timeout pattern, not a new bug and not provider-side; no code site to point at beyond the existing 60s deadline already called out in prior runs.
- ILO: `degraded`, and notably only the direct path failed this time -- gateway stayed clean. This is a new variant shape of the chronic ILO periodic-403 pattern (prior occurrences were `provider_down`, `gateway_issue`, or contract-only; this is the first direct-path-only `degraded` shape recorded in this file). Resolved by the time of this run.

**New or chronic:** both chronic.
- ESTAT: same pattern tracked since cycle 54/55 (skill doc) and seen again at 1365, 1369, 1371; this is the first time it has held for two consecutive cycles instead of one. Worth watching for a third consecutive cycle, which would suggest something beyond normal load variance.
- ILO: ninth-plus occurrence of the standing chronic pattern (eighth-plus as of cycle 1381, now one more). Gap from the previous failure's recovery (cycle 1380, 04:01Z) to this one (cycle 1382, 08:01Z) was 4 hours -- within the range already seen, not a new acceleration. Still watching frequency per the standing open item.

**Recommended action:** none from this routine for either. If ESTAT's `list_dataflows` timeout holds for a third consecutive cycle, that would be worth a maintainer's eye (possible provider-side payload growth, not just load). ILO: continue watching recurrence frequency and shape variants; no code fix indicated since the gateway itself stayed healthy through this occurrence.

**Could not determine:** whether ESTAT's two-cycle persistence reflects a genuinely larger payload right now versus coincidental timing; this routine cannot compare response sizes across cycles since the monitor does not record them. Also could not determine why ILO's direct path alone was blocked this cycle while the gateway path succeeded (provider edge rule change vs. coincidental timing of a partial block).

**Other notes:** 161 `claude/` branches remain on origin (161 last run), still well above the 20 the skill flags for pruning; not actioned by this read-only routine. Cycle 1379 gap noted last run has not recurred (1382 and 1383 are both present and 2 hours apart as expected).

## 2026-11-17T06:44Z - cycle 1381

**Changed:** ILO `provider_down` (cycle 1378, last recorded state) -> healthy (cycles 1380-1381, current).

**Previous state:** cycle 1378, read from this same branch's own file.

**Cycle saw:** `/api/status` at cycle 1381 reads ILO `healthy`, all checks passing. `/api/history?hours=48` shows ILO clean (`healthy`, empty `failing`) at both 1380 and 1381, confirming two consecutive clean cycles since the 1378 403. Note: cycle 1379 (expected ~02:01Z, given the 2h `check_interval_min`) is absent from `/api/history` for every one of the twelve endpoints, not just ILO; the gap from 1378 (00:01Z) to 1380 (04:01Z) is 4 hours instead of 2. `stale` reads `false` and `gateway_up` reads `true` right now, so this looks like one cycle id that was never produced or recorded rather than an ongoing staleness problem; flagging it since a missing cycle is adjacent to the wedged-cycle failure mode this routine exists to catch, even though nothing currently indicates the watchdog itself is stuck. All eleven other endpoints stayed healthy throughout cycles 1378-1381, so this is an ILO-only event, not a wider outage. `/api/contracts` `changes` this cycle shows only the long-catalogued cosmetic ABS `encoding:structure_xml` charset/version parameter-order flip (verdict `ok`, not an incident). STATSNZ `auth:listing` `capability_appeared` is still present in the matrix, unchanged since cycle 60, not re-reported.
**Live recheck:** direct hit on `https://sdmx.ilo.org/rest/dataflow/ILO/all/latest` just now returned `200` in 3.9s. Also hit OECD and ECB directly as a network sanity check (both `200`, both clean), so this routine's own network path is fine and the ILO recovery is real, not an artifact of this routine being unable to reach providers.
**Classification:** resolved. This is the same chronic ILO periodic-403 pattern (`provider_down` at cycle 1378 was already fully reported and confirmed recovered on live recheck in that same run); this run's cycle data for 1380 and 1381 simply confirms the recovery held across two further cycles with no relapse.
**New or chronic:** chronic, same recurring pattern tracked since cycle 1342 (now an eighth-plus occurrence). No change to the standing open item; still watching whether frequency keeps climbing rather than treating any single recovery as a close.
**Recommended action:** none from this routine. Continue watching ILO recurrence frequency; separately worth a maintainer's eye on the missing cycle 1379 id if it recurs, though a single isolated gap with `stale: false` now is not itself alarming.
**Could not determine:** why cycle 1379 never appears in `/api/history` (skipped entirely vs. recorded and then evicted); the API exposes no way to distinguish those from here.

**Other notes:** 161 `claude/` branches remain on origin (161 last run), still well above the 20 the skill flags for pruning; not actioned by this read-only routine.

## 2026-11-17T00:43Z - cycle 1378

**Changed:** ILO healthy (cycles 1375-1377) -> `provider_down` (cycle 1378, current).

**Previous state:** cycle 1375, read from this same branch's own file.

**Cycle saw:** `/api/status` reads ILO `provider_down`, reason "metadata failing on both the gateway and the direct path". Checks: gateway metadata failed with `Error: Client error '403 Forbidden'` on `dataflow/ILO/all/latest`; gateway data failed with "probe status: error; HTTP 403 from provider"; direct metadata failed with plain `HTTP 403`. Direct data and direct json both passed clean (200, real observations). `/api/contracts`' `changes` array shows one ILO entry this cycle: `encoding:structure_xml` went from a clean XML content-type to `403` / verdict `skipped` -- consistent with the metadata block. No other ILO contract assertion appears in `changes`, so the rest of the contract matrix was presumably still blocked or already recovered within the same cycle; `references:contentconstraint` reads `ignored` as always (architectural fact, not new). `/api/history` confirms ILO was clean (`healthy`, empty `failing`) at 1375, 1376 and 1377, and only cycle 1378 shows the failure -- a one-cycle event, not a multi-cycle drift. No other endpoint changed status in this window (checked all twelve against cycles 1375-1378).
**Live recheck:** hit `https://sdmx.ilo.org/rest/dataflow/ILO/all/latest` directly just after reading the cycle -- 200 OK, full structure XML returned. Already recovered by the time of this run, same as every prior occurrence. Checked OECD directly too (200 OK) to confirm this routine's own network path is fine, so the 403 is ILO-side, not ours.
**Classification:** `provider_down` -- metadata failed on both the gateway and the direct path this time, so this is squarely provider-side (the sdmx.ilo.org Cloudflare/WAF 403 pattern already catalogued for this endpoint), not a gateway bug. Worth noting: the most recent prior occurrence (cycle 1366) was `gateway_issue` -- direct path clean, only the gateway path blocked -- while this one hit the direct path too. The shape of this chronic pattern varies cycle to cycle (sometimes gateway-only, sometimes provider-wide, sometimes contract-only as at cycle 1372); it is not always the same failure mode under one name.
**New or chronic:** chronic. This is the same recurring ILO periodic-403 pattern documented in this file for cycles 1268, 1270, 1272, 1282, 1292-1293, 1295, 1301, 1305-1306, 1309, 1312, 1316, 1318, 1320, 1323, 1327-1328, 1330, 1333, 1342-1345, 1354-1355, 1363, 1366 and 1372 (re-derived from `/api/history?hours=240`, 29 non-healthy ILO cycles in the last 10 days). It recurs roughly every 1-3 days and has self-cleared every single time within one to a few cycles.
**Recommended action:** none from this routine. The pattern is well-tracked and self-resolving; no code site to point at since the block sits on the provider's edge, not in the gateway. If this frequency keeps climbing it may eventually be worth a standing note in `config.py` next to the other ILO architectural facts, but that is a maintainer decision, not something this read-only routine should do.
**Could not determine:** whether the direct-path failure this cycle means the provider's block widened this time, or whether it is coincidental timing with an already-recovering gateway-side block; `/api/contracts`'s single-cycle `changes` view cannot resolve sub-cycle timing.

## 2026-11-16T18:43Z - cycle 1375

**Changed:** ILO contract-only `degraded` (cycle 1372) -> healthy (cycle 1375). Closes the open item from the previous run.

**Previous state:** cycle 1372, read from this same branch's own file.

**Cycle saw:** `/api/contracts` at cycle 1375 shows all twelve ILO assertions `ok` except `references:contentconstraint`, which reads `ignored` (200/200, accepted and silently dropped -- the long-standing architectural fact, not new). `auth:listing`, `constraint:availableconstraint` (500, expected), `errors:missing_artefact`, `references:all` and `references:descendants` -- the five assertions that were `broken` with `observed: "403"` at cycle 1372 -- are all `ok` now. `/api/contracts`' own `changes` array is empty at 1375, so the monitor did not even register this as a delta; the recovery must have happened at some unobserved cycle between 1372 and 1375 (history has no per-cycle contracts snapshot to pin it down more precisely). `/api/status` and `/api/history` show all twelve endpoints `healthy` throughout cycles 1372-1375, `stale: false`, `gateway_up: true`.
**Live recheck:** hit the same ILO URLs checked last run directly: `dataflow/ILO/all` (200), `availableconstraint/ILO` (500, expected architectural status), `dataflow/ILO/all/all?references=contentconstraint` (200). All clean, agrees with the cycle-1375 read.
**Classification:** provider-side block clearing on its own, as every prior occurrence of this pattern has. No application bug, no code site.
**New or chronic:** chronic pattern (ILO periodic 403, tracked since cycle 1342) resolving exactly as predicted in the previous run's open item ("watch cycle 1373 to confirm it clears"). This confirms the contract-only shape from cycle 1372 was transient like its predecessors.
**Recommended action:** none. Continue treating future ILO contract-only blocks as the known chronic pattern unless one persists past a couple of cycles or widens into the main health checks.
**Could not determine:** the exact cycle (1373 or 1374) at which the block actually cleared, since `/api/contracts` only exposes the current cycle and `/api/history` does not track contract state at all.

## 2026-11-16T12:46Z - cycle 1372

**Changed:** ILO healthy -> `degraded` (cycle 1372, current, contract-only). ESTAT `gateway_issue` (1369, last recorded state) -> healthy (1370) -> `gateway_issue` again (1371) -> healthy (1372), flapped between runs. ABS healthy -> `gateway_issue` (1371) -> healthy (1372), flapped between runs. IMF healthy -> `degraded` (1370) -> healthy (1371-1372), flapped between runs.

**Previous state:** cycle 1369, read from this same branch's own file.

**ILO (new this cycle, contract-only degraded, `/api/history` does not show it)**
**Cycle saw:** `/api/status` reads ILO `degraded`, reason "API contract broken: auth:listing, constraint:availableconstraint, errors:missing_artefact, references:all, references:contentconstraint, references:descendants" -- six of twelve ILO contract assertions `broken`, all `observed: "403"`. The five main health checks (gateway metadata/data, direct metadata/data/json) all passed clean at `200` with real observations, and `/api/history` shows ILO `healthy` with an empty `failing` list at cycles 1370, 1371 and 1372 -- this is the previously-noted monitor bug where `/api/history` computes status from the main checks only and misses a contract-only degraded state. `encoding:structure_xml` also flipped this cycle specifically (`was` a clean XML content-type, `now` "403", verdict `skipped`) -- the one entry that shows up in `/api/contracts`' own `changes` array; the other six broken assertions did not appear in `changes`, so they were already broken as of some earlier, unobserved cycle between 1369 and 1372, not newly broken at 1372 itself. Four `references:*` variants (`children`, `none`, `parents`, `parentsandsiblings`) stayed `ok`.
**Live recheck:** at 12:46Z, hit every blocked URL directly: `dataflow/ILO/all/latest` (200), `dataflow/ILO/DF_GED_XLU1_SEX_HHT_CHL_RT/latest?references=all` (200), `?references=descendants` (200), `?references=contentconstraint` (200), `?references=children` (200), `?references=none` (200), and `/availableconstraint/ILO/DF_GED_XLU1_SEX_HHT_CHL_RT/latest` (500, the expected architectural status). Every one of them is clean now -- the block has already cleared, consistent with every prior occurrence of this pattern.
**Classification:** the `broken`/`skipped` verdicts are symptom of a provider-side block (shape matches the long-catalogued Cloudflare/WAF 403 pattern on `sdmx.ilo.org`), not an application bug -- no code site to point at.
**New or chronic:** chronic. This is the same recurring ILO periodic-403 pattern tracked since cycle 1342 (sixth-plus occurrence), but this is the first time it has shown up as a contract-only block (main health checks fully clean throughout) rather than widening into the gateway or direct health checks the way cycles 1330, 1342-1345, 1354-1355 and 1363 did. The specific assertion set (`auth:listing`, `constraint:availableconstraint`, `errors:missing_artefact`, `references:contentconstraint`) matches the narrower partial-block shape seen at cycle 1354, with two more (`references:all`, `references:descendants`) added this time.
**Recommended action:** no code action. Watch cycle 1373 to confirm this clears like every prior occurrence; if contract-only degraded states keep recurring without ever touching the main health checks, it may be worth asking whether `/api/history`'s blind spot for contract-only degradation should be fixed on the monitor side so this stops relying on `/api/status` to catch it.
**Could not determine:** exactly which cycle between 1369 and 1372 these six assertions first broke, since `/api/contracts` only exposes the current cycle's matrix and `changes` only shows deltas against the immediately preceding cycle.

**ESTAT and ABS (both flapped at cycle 1371, same bug, same cycle, already resolved)**
**Cycle saw:** cycle 1371 shows both ESTAT and ABS failing with `gateway metadata: Error:` (the chronic empty-error bug, `tools/sdmx_tools.py`'s bare `except Exception` paths) in the identical cycle. Both are healthy again at cycle 1372. ESTAT separately flapped once already between cycles 1369 and 1370 (reported last run as the catalogued `list_dataflows` 60s-timeout shape); this 1371 occurrence is the empty-`Error:` bug instead, a different failure on the same endpoint within three cycles.
**Live recheck:** not needed; both endpoints already show healthy, clean checks at the newest cycle (1372), and this report's own live rechecks of ILO and OECD endpoints in the same window succeeded, confirming this routine's network is fine.
**Classification:** `gateway_issue`, self-resolved before this run looked at it. Not fixed by this routine.
**New or chronic:** the underlying empty-`Error:` bug is chronic and cross-endpoint (previously seen on ABS, ESTAT, ECB, IMF); seeing it hit two endpoints in the exact same cycle is new and worth flagging as a data point, since it is consistent with a shared transient condition on the gateway's side at that moment rather than twelve independent per-endpoint bugs.
**Recommended action:** no action from this routine.
**Could not determine:** whether the ESTAT and ABS failures at cycle 1371 shared a root cause (e.g. a gateway-side resource hiccup affecting multiple outbound calls at once) or were coincidental.

**IMF (flapped at cycle 1370, new failure shape, already resolved)**
**Cycle saw:** cycle 1370 shows IMF `degraded` with `direct data: ReadTimeout:`. Healthy again at 1371 and 1372. This is a different shape from the IMF flap reported last run (cycle 1368's empty gateway `Error:` plus a transport error) -- this time only the direct path timed out, not the gateway path.
**Live recheck:** not needed; cycle 1372 already shows IMF healthy, consistent with the general pattern of these single-cycle blips self-clearing.
**Classification:** `degraded`, self-resolved before this run looked at it. Shape (a bare timeout) does not match the empty-`Error:` bug signature; likely transient network variance on the direct path.
**New or chronic:** new failure shape on IMF, but single-cycle and self-resolved, consistent with how every other endpoint occasionally blips.
**Recommended action:** none.
**Could not determine:** whether the direct-path timeout was IMF-side slowness or network variance between the gateway's host and IMF.

**Other notes:** `stale` is false, `gateway_up` is true at cycle 1372. `/api/contracts` `changes` for this cycle also lists the long-catalogued cosmetic ABS `encoding:structure_xml` charset/version parameter-order flip, verdict `ok`, not an incident. STATSNZ `auth:listing` `capability_appeared` remains open, unchanged since cycle 60, not re-reported. A direct live check of ECB's own endpoint from this routine's network timed out twice (TLS handshake completed, then no response for 20-30s) while the monitor's own cycle 1372 result and a same-window OECD/ILO check both succeeded -- matches a previously catalogued pattern of this routine's own network occasionally hanging on ECB specifically; the monitor itself reports ECB healthy, so not treated as an ECB incident. 161 `claude/` branches remain on origin (161 last run), still well above the 20 the skill flags for pruning; not actioned by this read-only routine.

## 2026-11-16T06:44Z - cycle 1369

**Changed:** ILO `gateway_issue` (cycle 1366, last recorded state) -> healthy at cycles 1367-1369 (3 consecutive clean cycles, the recovery of last run's open item). ESTAT healthy -> `gateway_issue` at cycle 1369 (the newest cycle). IMF flapped healthy -> `gateway_issue` -> healthy entirely between runs: cycle 1368 failed, cycle 1369 (this run's newest) is already healthy again.

**Previous state:** cycle 1366, read from this same branch's own file.

**ILO (recovery, carried-forward pattern)**
**Cycle saw:** cycles 1367, 1368, 1369 all show every ILO check passing, no `403` anywhere in `/api/history`.
**Live recheck:** at 06:44Z, a direct hit on `https://sdmx.ilo.org/rest/dataflow/ILO/all/latest` returned a clean `200` in 3.2s, consistent with the cycle data.
**Classification:** resolved; no action needed now.
**New or chronic:** this is the fifth clearing of the same recurring periodic-403 pattern tracked since cycle 1342. The gap since the last 403 (cycle 1366, 00:01Z) to now (06:44Z) is about 6.5 hours with no recurrence yet, longer than the 6-hour gap that preceded cycle 1366 itself. The shrinking-interval trend flagged last run has not continued; treat that concern as open but not worsening.
**Recommended action:** keep watching recurrence timing. Still no code site to point at -- the failure shape (clean provider-side 403, not the empty-`Error:` bug) continues to look like ILO periodically blocking or rate-limiting the gateway's outbound IP rather than an application bug.
**Could not determine:** whether the longer gap this time means the pattern is settling down, or is coincidence given only one data point.

**ESTAT (new this cycle, matches a known benign shape)**
**Cycle saw:** cycle 1369 shows `gateway metadata: tool call list_dataflows timed out after 60.0s`. Direct path and contracts both read clean (`ok`).
**Live recheck:** at 06:44Z I pulled ESTAT's full dataflow listing directly (`https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/dataflow/ESTAT/all/latest`): HTTP 200, 31.7s, ~38MB. The provider is up and answering, just slow -- well within the gateway's 60s deadline on this one request, but the gateway's own `list_dataflows` call (fetch + parse) going over 60s at cycle 1369 is consistent with slower-than-usual conditions at the moment that cycle ran.
**Classification:** `gateway_issue` per the monitor's mechanical rule, but this is the catalogued ESTAT behavior: "list_dataflows times out at 60s under load, then recovers. This is our own call deadline firing, working as designed." Not a new bug.
**New or chronic:** chronic, matches the pattern seen before at cycles 54-55 and again at cycle 1143-adjacent runs; this is simply the next occurrence.
**Recommended action:** none. Confirm cycle 1370 is healthy; if ESTAT stays in `gateway_issue` for more than one cycle, that would be new and worth a closer look.
**Could not determine:** whether this specific timeout was caused by ESTAT-side load or network variance on the gateway's host; both produce the same symptom.

**IMF (flapped and already resolved between runs)**
**Cycle saw:** cycle 1368 failed with `gateway metadata: Error:` (the known empty-error gateway bug, previously traced only on ABS, ESTAT and ECB) and `gateway data: probe status: error; Network or transport error — provider unreachable`. Cycle 1369 (the newest, already captured above) is healthy again.
**Live recheck:** at 06:44Z, `https://api.imf.org/external/sdmx/2.1/dataflow` answered HTTP 200 in under a second. IMF is clearly up now.
**Classification:** `gateway_issue`, self-resolved before this run looked at it. Noting it because the empty-`Error:` bug (`tools/sdmx_tools.py`, the bare `except Exception as e` paths) has now been observed on a fourth endpoint (IMF), in addition to ABS, ESTAT and ECB. Still not fixed by this read-only routine.
**New or chronic:** first time this exact bug-on-IMF combination has been seen; the underlying empty-error bug itself is chronic and cross-endpoint.
**Recommended action:** no action from this routine. Worth noting for whoever eventually fixes the empty-error bug that it is not endpoint-specific -- it is generic exception-handling code and has now hit 4 of 12 endpoints.
**Could not determine:** whether the "Network or transport error" on the data check was a separate transient blip or a symptom of the same underlying request failure that produced the empty metadata error.

## 2026-11-16T00:44Z - cycle 1366

**Changed:** ILO `provider_down` (cycle 1363, last recorded state) -> healthy at cycles 1364-1365 -> `gateway_issue` again at cycle 1366 (the newest cycle). Also two unrelated single-cycle blips that already self-resolved: ABS went healthy -> `gateway_issue` -> healthy at cycle 1364, and ESTAT went healthy -> `gateway_issue` -> healthy at cycle 1365.

**ILO**
**Cycle saw:** cycle 1366 shows gateway metadata and gateway data both failing with `403 Forbidden` from `https://sdmx.ilo.org/rest/dataflow/ILO/all/latest`, while all three direct checks (metadata, data, json) succeed with HTTP 200. `/api/contracts` shows every ILO assertion at `ok` (direct-path based), so this is specifically a gateway-path-only failure this time, not the blanket 403 seen at cycle 1363.
**Live recheck:** at 00:44Z, I hit `https://sdmx.ilo.org/rest/dataflow/ILO/all/latest` directly twice in a row and got a clean 200 both times. The monitor's own gateway_up flag reads true. This confirms the split the cycle saw: ILO answers this routine's network fine; the 403 is specific to the gateway's own outbound path.
**Classification:** `gateway_issue` per the monitor (direct path OK, gateway path failing) -> nominally "ours," but the shape (a clean 403 from ILO's server, not a timeout or malformed-request error) looks like ILO periodically blocking or rate-limiting the gateway's outbound IP rather than a bug in gateway code. No code site to point at; `tools/sdmx_tools.py`'s request path is unchanged and the error carries an explicit HTTP status, not the empty-`Error:` shape that marks the known code-level bug.
**New or chronic:** chronic, but the recurrence interval just got much shorter. This is the fourth occurrence of ILO's periodic-403 pattern: cycles 1343-1345 and 1354-1355 (both 2026-11-14/15, gaps of roughly 34-46 hours apart), then cycle 1363 (2026-11-15 18:01Z), and now cycle 1366 (2026-11-16 00:01Z) -- only 6 hours after cycle 1363, with two clean cycles (1364, 1365) in between. The previous run's open item asked to watch for exactly this: whether the pattern keeps recurring. It did, and faster than before.
**Recommended action:** no code action. Keep tracking recurrence timing; if the interval keeps shrinking it may be worth asking ILO directly about rate limits or IP allowlisting for the gateway's outbound address, since a direct client from a different network is never affected.
**Could not determine:** whether this clears again on its own by the next cycle, or whether the shortened interval is the start of a worse trend. Also could not determine from outside whether the gateway's outbound IP is shared with other Railway tenants, which would explain IP-based blocking unrelated to this project's own traffic.

**ABS and ESTAT (informational, already resolved)**
Both are single-cycle recurrences of the already-documented chronic bug: an empty `Error:` string from the gateway's own exception handling (`tools/sdmx_tools.py`, the `except Exception as e` paths around the metadata fetch, previously traced on ABS, ESTAT and ECB). ABS hit it at cycle 1364 and was healthy again by 1365; ESTAT hit it at cycle 1365 and was healthy again by 1366. Both self-resolved before this run looked at them. No new classification, no code action beyond what is already an open item; recorded here only because each is a status change since the last recorded state, not because either is news on its own.

**STATSNZ (carried forward, unchanged)**
`auth:listing` still reads `capability_appeared` at cycle 1366, same as every run since it first appeared at cycle 60. No new information this run.

## 2026-11-15T18:43Z - cycle 1363

**Changed:** ILO healthy (cycles 1361-1362) -> `provider_down` (cycle 1363). ECB `provider_down` live-only finding from the previous run's open item is resolved: cycle 1361 (14:01Z) came back healthy and stayed healthy through 1362 and this cycle, so the 503-maintenance-page blip reported last run never showed up in a completed cycle and needs no further tracking.

**Previous state:** cycle 1360, read from this same branch's own file.

**ILO**
**Cycle saw:** `/api/status` and `/api/history` both show cycle 1363 as `provider_down`: gateway metadata failing with `403 Forbidden` from `https://sdmx.ilo.org/rest/dataflow/ILO/all/latest`, gateway data failing the same way, and all three direct checks (metadata, data, json) returning HTTP 403. `/api/contracts` shows every ILO assertion reading `now: "403"` against whatever it `was` before, so this is one blanket 403 across the whole site, not independent contract breaks.
**Live recheck:** at 18:43Z, about 27 minutes after cycle 1363 finished (18:02:16Z), I hit `https://sdmx.ilo.org/rest/dataflow/ILO/all/latest` directly and got a clean `200`. ECB and OECD direct checks in the same window both answered `200`, so this routine's own network is fine and the recheck disagrees specifically with ILO's cycle snapshot -> the block had already cleared by the time I looked.
**Classification:** `provider_down` per the monitor (metadata failing on both the gateway and the direct path) -> provider-side, nothing to fix in our code.
**New or chronic:** chronic/flapping, not novel. The same blanket-403 shape hit ILO at cycles 1342-1345 (2026-11-14, 00:01-06:01Z) and again at cycles 1354-1355 (2026-11-15, 00:01-02:01Z), each time recovering within one to two cycles. This is now a third occurrence in roughly 36 hours. The skill's catalogued ILO flap (cycle 32, direct-only 403) was a single past instance; this is a recurring pattern that is starting to look like it deserves its own tracking rather than being treated as a one-off each time.
**Recommended action:** no code action; watch cycle 1364 to confirm it clears like the prior two episodes. If blanket 403 keeps recurring every day or so, it may be worth asking whether ILO is rate-limiting or IP-blocking this monitor periodically.
**Could not determine:** how long the 403 window lasted before cycle 1363's checks ran into it, or whether it will recur again within the next day as it has twice before.

## 2026-11-15T12:44Z - cycle 1360

**Changed:** ECB `provider_down` (cycle 1357, read from this same branch's own prior state) -> healthy at cycles 1358-1360 (3 consecutive clean cycles). This is the formal recovery of the cycle 1357 incident, which the previous run's live recheck had already found cleared. That part is routine and would not alone justify an alert.

**Live recheck disagrees with the cycle snapshot, which is the actual news:** at 12:43Z, roughly 41 minutes after cycle 1360 finished (12:02:15Z), I hit ECB's own endpoints directly:
- `https://data-api.ecb.europa.eu/service/dataflow/ECB` -> HTTP 503
- `https://data-api.ecb.europa.eu/service/data/EXR/D.USD.EUR.SP00.A` -> HTTP 503

Both returned ECB's own branded HTML page: "ECB Data Portal... We are experiencing some problems at the moment. Please try again in few minutes." This is not the chronic empty-`Error:` gateway bug and not a `ReadTimeout` -- it is ECB's own maintenance/outage page, served directly, no gateway involved.

**Network check:** OECD, IMF, and ABS all answered 200 in the same window, so this is specific to ECB, not a problem with the environment this routine runs in.

**Classification:** provider-side outage, confirmed live right now. Distinct pattern from the cycle 1357 incident (empty-error / ReadTimeout) and from the old catalogued 406-on-text/csv pattern. The monitor's own next cycle (expected ~14:01Z) has not run yet, so this outage is not yet reflected in `/api/status` or `/api/history`; as of this run's read, every endpoint including ECB shows healthy.

**History:** ECB has now shown three different failure shapes within about a week of operation: 406 on `text/csv` Accept (fixed by gateway retry), empty-`Error:`/ReadTimeout (cycle 1357), and now a direct 503 maintenance page (this run, live-only, not yet in a completed cycle).

**Recommended action:** watch cycle 1361 closely. If it also shows ECB failing, this is a real, possibly multi-hour ECB-side outage worth tracking as its own pattern rather than folding into the empty-error bug. If cycle 1361 is healthy, this was a brief live-only blip between cycles.

**Could not determine:** how long the 503 had been running before 12:43Z, whether it started right after cycle 1360 finished or earlier and simply missed the 12:01Z check by luck, and whether it will still be failing by the next scheduled cycle.

## 2026-11-15T06:43Z - cycle 1357

**Changed:** ECB healthy (1356) -> `provider_down` (1357), a fresh occurrence, not a continuation of anything catalogued. ILO `gateway_issue` (1354) -> `degraded` (1355) -> healthy (1356-1357), now fully resolved; reported once here per the "report flaps once, already resolved" rule.

**Previous state:** cycle 1354, read from this same branch's own file.

**ECB**
**Cycle saw:** `/api/history` shows ECB healthy through cycle 1356, `provider_down` at 1357 (current): gateway metadata failing with the chronic empty `Error: ` message (previously traced to `tools/sdmx_tools.py` catching `Exception` with an empty `str(e)`, seen before on ABS and ESTAT, not previously on ECB this recently), direct metadata failing with `ReadTimeout: ` (no body). Direct data (200, 1 observation) and direct json (200) both passed. `/api/contracts` shows no ECB assertion `broken`; `references:children`, `references:none`, and `references:parents` read `skipped` with the same `ReadTimeout` text, and the rest read `ok`, including the known-expected `availableconstraint` 404.
**Live recheck:** hit the exact pinned metadata URL (`https://data-api.ecb.europa.eu/service/dataflow/ECB/all/latest?detail=allstubs`) myself right after reading the cycle and got a clean `200` in 1.6s. Also re-hit the pinned data URL and got `200` in 5.3s. Both disagree with the cycle's `ReadTimeout`, so whatever slowed ECB's host has already cleared. ABS direct answered `200` in the same window, so this routine's own network is fine; the timeout was specific to ECB at that moment.
**Classification:** `provider_down` per the monitor (metadata failing on both gateway and direct path). The direct-path `ReadTimeout` points at ECB's host being slow or briefly unresponsive rather than a code defect on our side; the gateway's empty-error failure is the separate, already-catalogued `str(e)` bug riding along on top of that slowness, not new. Nothing in this entry suggests a change in the gateway's own logic.
**New or chronic:** new as of this cycle. ECB has been healthy continuously since the 406-on-`text/csv` fix that closed out its last known failure mode; this routine's own instructions say a fresh ECB failure is news, not an assumed-known pattern, so it is reported in full here even though the live recheck already found it cleared.
**Recommended action:** none beyond recording it; the live recheck already shows ECB responding normally again. Watch the next cycle only to confirm it does not recur, which would turn this from a one-off timeout into a pattern worth tracking like ILO's.
**Could not determine:** whether the `ReadTimeout` was ECB's host being genuinely overloaded for a few minutes or a one-off network hiccup between the monitor and ECB specifically; no second independent read from the monitor's own vantage point was available, only this routine's live recheck afterward.

**ILO**
**Cycle saw:** `/api/history` shows ILO `gateway_issue` at 1354 (gateway metadata/data 403, direct path OK, matching the catalogued Cloudflare/WAF pattern on `sdmx.ilo.org`), widening to `degraded` at 1355 (direct metadata, data, and json all 403 too), then healthy at 1356 and 1357 (current), with all eleven contract assertions reading `ok` or the expected-architectural `ignored`/`deviates` verdicts at 1357.
**Live recheck:** not performed; the failure already cleared two cycles ago by the time of this read, and the monitor's own history across 1356-1357 is sufficient to call it resolved.
**Classification:** closes the prior run's open item as the normal self-clearing outcome. It did widen to the direct path at 1355, which the prior run's escalation note flagged as a trigger to escalate, but it cleared on its own by the very next cycle, well inside the historical envelope (prior occurrences have run 1-4 cycles), so no escalation beyond this record.
**New or chronic:** chronic pattern, now resolved. Duration (2 cycles including the widened one) is within the normal range.
**Recommended action:** none. Drop from `open_items`.
**Could not determine:** nothing outstanding; the pattern is well catalogued and this occurrence behaved exactly as expected.

**Other notes:** `stale` is false, `gateway_up` is true at cycle 1357. ABS `encoding:structure_xml` shows the long-catalogued cosmetic charset/version parameter order flip again (verdict `ok`), not an incident. ILO `encoding:structure_xml` shows the same cosmetic flip in the `/api/contracts` `changes` array, also `ok`, not an incident. STATSNZ `auth:listing` `capability_appeared` remains open, unchanged since cycle 60, not re-reported. All other nine endpoints (ABS, BIS, ESTAT, FBOS, IMF, OECD, SBS, SPC, UNICEF) stayed healthy across cycles 1354-1357, no status changes. 160 `claude/` branches remain on origin (161 last run), still well above the 20 the skill flags for pruning; not actioned by this read-only routine.

## 2026-11-15T00:43Z - cycle 1354

**Changed:** ILO healthy (1351) -> gateway_issue (1354)

**Previous state:** cycle 1351, read from branch `claude/sleepy-dijkstra-dxuz8w` (newest state found across every `claude/*` branch and `main`).

**ILO**
**Cycle saw:** `/api/history` shows ILO healthy through cycle 1353, `gateway_issue` at 1354: gateway metadata failing with `Client error '403 Forbidden' for url 'https://sdmx.ilo.org/rest/dataflow/ILO/all/latest'`, gateway data failing with `probe status: error; HTTP 403 from provider.`. Direct metadata (1068ms), direct data (119 observations, sample `8.973`/`2011`, 15991ms) and direct json (18480ms) all passed at 200. `/api/contracts` at 1354 shows four ILO assertions `broken`: `auth:listing` (200 -> 403, "provider now demands credentials"), `constraint:availableconstraint` (500 -> 403, "expected HTTP 500"), `errors:missing_artefact` (404 -> 403, "error semantics changed from HTTP 404"), `references:contentconstraint` (200 -> 403, "expected 200"); `encoding:structure_xml` reads `skipped` (403, "encoding not judged"); `dialect:sdmx3` reads `ok` despite observing 403 (expected was already an error code, 400). Six other ILO contract checks (`references:all`, `references:children`, `references:descendants`, `references:none`, `references:parents`, `references:parentsandsiblings`) all passed at 200, so this is not a blanket block of the endpoint, only of the listing-style request (`dataflow/ILO/all/latest`) and the checks that reuse it.
**Live recheck:** hit the exact blocked URL (`https://sdmx.ilo.org/rest/dataflow/ILO/all/latest`) from this routine's own network and got 403, with a `cloudflare` server header and a `cf-ray` id -> the same WAF signature as every prior occurrence of this pattern. Also hit a `references=all` request against a specific ILO dataflow, which the cycle-1354 snapshot reported as `ok`/200, and got 403 too, disagreeing with the monitor's result for that one check. This routine's own egress is evidently blocked more broadly right now than the monitor's gateway is, so the recheck confirms the failing checks but cannot independently confirm which paths stayed open from the gateway's own vantage point. ECB and OECD direct both answered 200 from this routine in the same window, so this routine's network is otherwise fine; the block is specific to ILO.
**Classification:** `gateway_issue` per the monitor (direct path OK, gateway path failing) -> nominally "ours," but every detail matches the long-catalogued Cloudflare/WAF 403 pattern on `sdmx.ilo.org` rather than a code defect: prior occurrences (cycles 1333, 1342-1345) show the identical error string and self-cleared within 1-5 cycles with no code change in between. Treating this as the same provider-adjacent WAF flakiness, not a new gateway bug, pending confirmation at the next run.
**New or chronic:** chronic pattern, fresh occurrence. Five prior occurrences in the last 48 hours of history (1333, 1342, 1343, 1344, 1345) with the same signature, healthy for nine consecutive cycles (1346-1353) in between. This is a new episode, not a continuation of the one that closed at cycle 1346.
**Recommended action:** watch the next cycle. If ILO clears within 1-3 cycles this is the established pattern and needs no further action. If it widens to the direct path too (as it did 1344-1345) or persists past 4 cycles (the longest prior occurrence), escalate.
**Could not determine:** whether this occurrence will self-clear on the same timescale as before; whether the WAF is blocking by IP, ASN, or request shape, since neither the gateway's logs nor Cloudflare's own dashboard are reachable from this environment.

**Other notes:** `stale` is false, `gateway_up` is true at cycle 1354. ABS `encoding:structure_xml` shows the long-catalogued cosmetic charset/version parameter order flip (verdict `ok`), not an incident. STATSNZ `auth:listing` `capability_appeared` remains open, unchanged, not re-reported. All other ten endpoints (ABS, BIS, ECB, ESTAT, FBOS, IMF, OECD, SBS, SPC, STATSNZ, UNICEF) stayed healthy across cycles 1351-1354, no status changes. 161 `claude/` branches remain on origin (160 last run), still well above the 20 the skill flags for pruning; not actioned by this read-only routine.

## 2026-11-14T12:43Z - cycle 1348

**Changed:** ILO `degraded` (1345) -> healthy (1346-1348). ECB `gateway_issue` (1345) -> healthy (1346-1348). This closes the open item carried from the 1345 run, which asked this run to confirm whether ILO's then-4-cycle outage had become a durable block or was still the self-clearing pattern.

**Previous state:** cycle 1345, read from this same branch's own file (already carrying the merged history through PR #374).

**ILO**
**Cycle saw:** `/api/history` shows ILO `degraded` through 1345, healthy at 1346, 1347 and 1348 (current), empty `failing` list at all three. `/api/contracts` at cycle 1348 still shows one ILO assertion off nominal: `encoding:structure_xml` reads `verdict: skipped`, `observed: "403"` (`error: "HTTP 403; encoding not judged"`), a direct-path probe against a specific dataflow (`ILO/DF_GED_XLU1_SEX_HHT_CHL_RT`) that is separate from the main status checks. All ten other ILO assertions read `ok` (`references:contentconstraint` stays `ignored`, the known architectural fact).
**Live recheck:** hit the exact URL the `encoding:structure_xml` contract check uses (`https://sdmx.ilo.org/rest/dataflow/ILO/DF_GED_XLU1_SEX_HHT_CHL_RT/latest?detail=allstubs`) about 40 minutes after the cycle-1348 probe ran, and got a clean `200` with the expected `application/vnd.sdmx.structure+xml` content type -> the 403 the contracts snapshot captured has already cleared on its own, same as every prior occurrence of this pattern. Also re-hit the plain `ILO/all/latest` path used by the main status checks and got `200`.
**Classification:** closes the escalation watch from cycle 1345 as a resolved occurrence of the catalogued Cloudflare/WAF 403 pattern, not a durable block. It ran 4 consecutive cycles (1342-1345, 8 hours) before clearing at 1346, longer than any prior occurrence in this report's history, but it did clear rather than widen or persist further, and the brief 403 the contract check caught at 1348 is the same self-clearing flakiness, not a new episode.
**New or chronic:** chronic pattern, now resolved; duration was anomalous (8 hours vs the historical 1-3 cycles) but outcome was the normal one.
**Recommended action:** none. Drop the escalation watch from `open_items`; no further action needed from this routine. If a similarly long occurrence recurs, treat the duration itself (not just the status) as the signal worth escalating.
**Could not determine:** what caused this occurrence to run longer than every prior one; the gateway's and provider's own logs are not reachable from this environment.

**ECB**
**Cycle saw:** `/api/history` shows ECB `gateway_issue` at 1345 (single failing check, the chronic empty `Error: ` bug), healthy at 1346, 1347 and 1348 (current). The cycle-1348 snapshot shows all five main checks passing, including direct metadata (1828ms), direct data (4522ms, 1 observation, sample `1.1052` for `2026-11-13`) and direct json (2451ms), plus all twelve contract assertions reading `ok`.
**Live recheck:** tried ECB's direct endpoint (`https://data-api.ecb.europa.eu/service/dataflow/ECB/all/latest`) myself about 40 minutes after the cycle-1348 probe and got no response at all -- TLS handshake completed, request sent, then nothing for 25-60 seconds across three attempts (`curl: (28) Operation timed out`), not an HTTP error of any kind. In the same window, OECD and ILO direct both answered in under a second, so this routine's own network and the proxy are working; the hang is specific to ECB's host right now. This disagrees with the monitor's own cycle-1348 result, which saw ECB direct respond in under 5 seconds with real data 40 minutes earlier.
**Classification:** the monitor's own authoritative read for cycle 1348 is healthy with good data and is not overridden here. The live-recheck hang is additional information, not a correction: either ECB has become slow or unreachable in the time since the monitor's cycle ran, or this is a transient condition specific to this recheck's exact moment.
**New or chronic:** the `gateway_issue` flap itself is chronic (same empty-`str(e)` bug previously traced on ABS, ESTAT, and ECB at cycles 1337/1339). The live-recheck hang just now is new; there is no prior record of ECB simply not responding.
**Recommended action:** none from this routine beyond recording it. If the next cycle (due ~14:01 UTC) also shows ECB failing or stale, treat it as a fresh, different problem from the chronic empty-error bug.
**Could not determine:** whether ECB is actually slow or down right now, or whether the hang was specific to this routine's single recheck attempt; no second independent vantage point was available. This is explicitly not evidence that "ECB is fine" -- it is unresolved and open for the next run to check.

**Other notes:** `/api/contracts` `changes` for cycle 1348 also lists OECD `encoding:structure_xml`, Content-Type charset/version parameter order flip, `verdict: ok` -- the long-catalogued cosmetic flap, not an incident. `stale` is false, `gateway_up` is true at cycle 1348. STATSNZ `auth:listing` `capability_appeared` (first seen cycle 60) remains open, unchanged, not re-reported. All other nine endpoints (ABS, BIS, ESTAT, FBOS, IMF, OECD, SBS, SPC, STATSNZ, UNICEF) stayed healthy across cycles 1345-1348, no status changes. 160 `claude/` branches remain on origin (159 last run), still well above the 20 the skill flags for pruning; not actioned by this read-only routine.

## 2026-11-14T06:43Z - cycle 1345

**Changed:** ILO `gateway_issue` (1342) -> `gateway_issue` (1343) -> `provider_down` (1344) -> `degraded` (1345), continuously failing for 4 consecutive cycles (8 hours), the longest unbroken run in the catalogued history of this pattern. ECB healthy -> `gateway_issue` (1345).

**Previous state:** cycle 1342, read from this same branch's own file (already carrying the merged history through PR #373).

**ILO**
**Cycle saw:** `/api/history` shows ILO `gateway_issue` at 1342 and 1343 (gateway metadata/data `403 Forbidden`, direct path still OK), widening to `provider_down` at 1344 (direct metadata, data, and json all 403 too), and `degraded` at 1345 with direct metadata, direct data, and direct json still failing. `/api/contracts` at 1345 shows ten of ILO's eleven assertions `broken`, all with `observed: "403"`, including `auth:listing` (`expected: "open"`, `observed: "403"`, `error: "provider now demands credentials"`) and `constraint:availableconstraint` (`expected: "500"`, `observed: "403"`).
**Live recheck:** hit `https://sdmx.ilo.org/rest/dataflow/ILO/all/latest` directly from this routine's own network just now and got `HTTP 403`, confirming the monitor's cycle-1345 result rather than disagreeing with it. Response headers show `server: cloudflare` and a `cf-ray` id, the same signature as the long-catalogued WAF pattern, not a bespoke auth challenge -- the monitor's `auth:listing` message ("provider now demands credentials") is the check's own label for a blanket 403, not literal evidence ILO changed its access policy. Checked ECB direct (`200`) in the same window as a network sanity check, so this routine's own network is working and the 403 is specific to ILO.
**Classification:** direct path is now failing too, so this is provider-side (Cloudflare/WAF blocking at `sdmx.ilo.org`), not a gateway code bug. The `broken` contract verdicts are a symptom of the blanket 403, not independent provider-behavior changes -- expect them to read `ok` again once the block clears, the same as every prior occurrence of this pattern.
**New or chronic:** the failure mode itself is the long-catalogued recurring Cloudflare/WAF 403 pattern (most recently 1327-1333, cleared by 1334). What's new is the duration and severity: every prior occurrence in this report's history cleared within 1-3 cycles, and this one has now run 4 consecutive cycles and escalated from `gateway_issue` to `provider_down` to `degraded` rather than clearing. The previous run's own open item said to flag this if it persisted or widened to `provider_down`; it has done both.
**Recommended action:** keep watching; if ILO is still failing at the next cycle, treat this as a materially longer outage than the historical pattern and consider raising it beyond this routine's silent-triage channel.
**Could not determine:** whether this is still the same self-clearing WAF flakiness just running longer, or a more durable block on ILO's side; the gateway's own logs are not reachable from this environment, and there is no way from here to tell whether the block is specific to the monitor/gateway's egress IP or affects ILO broadly (this routine's own live recheck, from a different network, also got 403, which is some evidence it is not IP-specific to the gateway host).

**ECB**
**Cycle saw:** `/api/history` shows ECB healthy through cycle 1344, then `gateway_issue` at 1345 (started 2026-11-14T06:01:22+00:00): single failing check `gateway metadata: Error:`, the same empty-error-body shape as the chronic bug already catalogued in `tools/sdmx_tools.py`. Direct metadata/data/json unaffected.
**Live recheck:** hit ECB's direct endpoint (`https://data-api.ecb.europa.eu/service/dataflow/ECB/all/latest`) just now and got a clean `200`, consistent with the monitor's own direct-path result for this cycle.
**Classification:** `gateway_issue`, ours. Same chronic empty-`str(e)` bug in `tools/sdmx_tools.py` (around lines 207-209) previously traced on ABS, ESTAT, and ECB itself at cycle 1337 (self-healed by 1338) and again flagged at cycle 1339. Not fixed here; this routine only commits to `docs/monitor/`.
**New or chronic:** chronic recurrence of an already-catalogued bug, third time specifically on ECB (1337, 1339-adjacent note, now 1345). Not a new failure mode.
**Recommended action:** none beyond recording it; expect self-heal at the next cycle based on every prior occurrence. The underlying fix (give the caught exception a real message, or special-case an empty `str(e)`) belongs to a development session.
**Could not determine:** which exception type produced the empty `str(e)` this time; the gateway's own logs are not reachable from this environment.

**Other notes:** all other ten endpoints (ABS, BIS, ESTAT, FBOS, IMF, OECD, SBS, SPC, STATSNZ, UNICEF) stayed healthy across cycles 1342-1345, no status changes. `stale` is false, `gateway_up` is true at cycle 1345. `/api/contracts` `changes` for this cycle is empty (the ILO breakage already happened in an earlier cycle within this window, so the cycle-over-cycle delta shows nothing new); STATSNZ `auth:listing` `capability_appeared` (first seen cycle 60) remains open, unchanged, not re-reported. 159 `claude/` branches remain on origin, essentially unchanged from 160 last run, still well above the 20 the skill flags for pruning; not actioned by this read-only routine.

## 2026-11-14T00:43Z - cycle 1342

**Changed:** ILO healthy -> `gateway_issue` (1342).

**Previous state:** cycle 1339, read from this same branch's own file (`claude/sleepy-dijkstra-0j11xv`).

**ILO**
**Cycle saw:** `/api/history` shows ILO healthy through cycle 1341, then `gateway_issue` at cycle 1342 (started 2026-11-14T00:01:22+00:00): gateway metadata failed with `403 Forbidden` from `https://sdmx.ilo.org/rest/dataflow/ILO/all/latest`, gateway data failed with `HTTP 403 from provider`, both after 2 attempts. All three direct checks (metadata 200, data 200 with 119 observations, json 200) succeeded.
**Live recheck:** hit `https://sdmx.ilo.org/rest/dataflow/ILO/all/latest` directly from this routine's own network just now and got a clean `200`, matching the monitor's own direct-path result for this cycle. Could not re-hit the gateway's own call directly: the gateway host (`sdmx-mcp-gateway-production.up.railway.app`) is not on this environment's network allowlist, only the monitor and provider hosts are. Checked other providers (ECB direct, OECD root) in the same window as a network sanity check; this routine's own network is otherwise working, so the 403 is specific to requests reaching ILO through the gateway's host, not a general outage on this side.
**Classification:** `gateway_issue` per the monitor's vocabulary (direct succeeds, gateway path fails) -- but this matches the long-catalogued recurring Cloudflare/WAF 403 pattern against ILO's gateway path (most recently documented at cycles 1327-1333, cleared by 1334), not a new bug in the gateway code. The direct path, which hits the same provider with the same request shape, succeeds, so no gateway code change is implicated.
**New or chronic:** chronic pattern, new occurrence. Healthy for the 8 cycles between 1334 and 1341; this is the first recurrence since then.
**Recommended action:** none beyond watching the next cycle. Flag only if `gateway_issue` persists for several more cycles or widens to `provider_down` (both gateway and direct paths failing).
**Could not determine:** whether this cycle's gateway-side 403 has already cleared as of this write-up; only the direct path and `/api/status` snapshot at this cycle were checked, and the gateway's own logs are not reachable from this environment.

**Other notes:** all other eleven endpoints (ABS, BIS, ECB, ESTAT, FBOS, IMF, OECD, SBS, SPC, STATSNZ, UNICEF) stayed healthy across cycles 1340-1342, no status changes. `stale` is false, `gateway_up` is true at cycle 1342. `/api/contracts` `changes` for this cycle is empty; no assertion reached `broken` or `capability_appeared` this cycle beyond the already-open STATSNZ `auth:listing` `capability_appeared` (first seen cycle 60, remains open, unchanged, not re-reported). 160 `claude/` branches remain on origin, still well above the 20 the skill flags for pruning; not actioned by this read-only routine.

## 2026-11-13T18:43Z - cycle 1339

**Changed:** ECB healthy -> `gateway_issue` (1337) -> healthy (1338-1339), flapped between runs.

**Previous state:** cycle 1336, read from this same branch's own file (`claude/sleepy-dijkstra-r0x1us`, already carrying the merged history through PR #371).

**ECB**
**Cycle saw:** `/api/history` shows ECB healthy through 1336, then `gateway_issue` at cycle 1337 (started 2026-11-13T14:01:22+00:00): single failing check `gateway metadata: Error:`, an empty error body, direct metadata/data/json unaffected. Healthy again at 1338 and at 1339 (current).
**Live recheck:** `/api/status` right now confirms ECB healthy at cycle 1339, all checks passing. Also hit ECB's direct endpoint myself (`GET /dataflow/ECB?references=none` on `data-api.ecb.europa.eu`) and got a clean `200`. Could not re-hit the gateway's own metadata call directly: the gateway host (`sdmx-mcp-gateway-production.up.railway.app`) is not on this environment's network allowlist, only the monitor and provider hosts are, so the live recheck is necessarily via the monitor's own subsequent cycles rather than an independent gateway call.
**Classification:** `gateway_issue`, ours. Same empty-error-body shape as the chronic bug already catalogued in `tools/sdmx_tools.py` (around lines 207-209: `except Exception as e: ... return {"error": str(e), ...}`, which renders as exactly `"Error: "` when the caught exception's `str(e)` is empty, e.g. a bare `TimeoutError()`). This is the first time this specific recurring bug has been seen hitting ECB in this report's history; it was previously catalogued on ABS (many occurrences) and ESTAT (cycle 1143, and again at cycle 1335 in the prior run). Not fixed here; this routine only commits to `docs/monitor/`.
**New or chronic:** the failure shape is chronic (same bug, third endpoint now confirmed to trip it); ECB specifically flapping this way is new as of cycle 1337 and self-resolved within one cycle, same pattern as the ABS/ESTAT occurrences.
**Recommended action:** no action from this routine beyond recording it and widening the known-affected-endpoint list in `open_items`; the actual fix (give the caught exception a real message, or special-case an empty `str(e)`) belongs to a development session.
**Could not determine:** which exception type produced the empty `str(e)` this time, and whether it is request-specific to ECB or could recur on any endpoint; the gateway's own logs are not reachable from this environment.

**Other notes:** all other eleven endpoints (ABS, BIS, ESTAT, FBOS, ILO, IMF, OECD, SBS, SPC, STATSNZ, UNICEF) stayed healthy across cycles 1337-1339, no status changes. `stale` is false, `gateway_up` is true at cycle 1339. `/api/contracts` `changes` for this cycle lists only the known cosmetic `encoding:structure_xml` charset/version parameter-order flip on ABS, `verdict: ok`, not an incident. No assertion reached `broken`; STATSNZ `auth:listing` `capability_appeared` (first seen cycle 60) remains open, unchanged, not re-reported. 160 `claude/` branches remain on origin, still well above the 20 the skill flags for pruning; not actioned by this read-only routine.

## 2026-11-13T12:43Z - cycle 1336

**Changed:** ILO `gateway_issue` (1333) -> healthy (1334-1336). ESTAT healthy -> `gateway_issue` (1335) -> healthy (1336), flapped between runs.

**Previous state:** cycle 1333, read from this branch's own file (`claude/sleepy-dijkstra-hp3i2m`, already merged to `main` via PR #370).

**ILO**
**Cycle saw:** `/api/history` shows ILO `gateway_issue` at 1333 (gateway metadata `403 Forbidden` from `https://sdmx.ilo.org/rest/dataflow/ILO/all/latest`, gateway data probe `HTTP 403 from provider`), healthy at 1334, 1335 and 1336 (current), with an empty `failing` list at all three. `/api/contracts` `changes` for cycle 1336 carries no ILO entries; ILO's own contract rows all read `verdict: ok` (`references:contentconstraint` stays `ignored`, the known architectural fact).
**Live recheck:** `/api/status` at this run's time (2026-11-13T12:43Z) confirms ILO `healthy`, all checks passing, matching cycle 1336. Not rechecked against the provider directly since the monitor's own data already shows three consecutive healthy cycles.
**Classification:** closes out the open item carried from the 1333 run. Same recurring Cloudflare/WAF 403 pattern against ILO's gateway path already catalogued across dozens of prior cycles (most recently 1327-1330, 1333); cleared within one cycle as every prior occurrence has.
**New or chronic:** chronic, now resolved. No gateway code implicated.
**Recommended action:** none. Drop from `open_items`.
**Could not determine:** nothing outstanding for this occurrence.

**ESTAT**
**Cycle saw:** `/api/history` shows ESTAT healthy through 1334, then `gateway_issue` at 1335 (started 2026-11-13T10:01:22+00:00): single failing check `gateway metadata: Error:` with an empty error body, direct metadata/data/json all unaffected. Healthy again at 1336.
**Live recheck:** not performed; the flap had already self-resolved by the monitor's own next cycle, and `/api/status` right now confirms ESTAT healthy.
**Classification:** `gateway_issue`, ours. This is the same empty-error-body shape whose root cause was previously traced to `tools/sdmx_tools.py` (around line 208: `except Exception as e: ... return {"error": str(e), ...}`, which yields exactly `"Error: "` when a caught exception's `str(e)` is empty, e.g. a bare `TimeoutError()`). Checked the current file: the same pattern is still there (now lines ~207-209), unchanged since previously documented. Not a new bug, not fixed in this run; this routine only commits to `docs/monitor/`.
**New or chronic:** chronic recurrence of a long-catalogued gateway bug (previously seen on ABS repeatedly and once before on ESTAT at cycle 1143); not a new failure mode.
**Recommended action:** no action from this routine beyond recording it; the fix (giving the caught exception a real message, or special-casing empty `str(e)`) belongs to a real development session, not to this read-only triage.
**Could not determine:** which specific exception type produced the empty `str(e)` this time (the gateway's own logs are not reachable from this environment).

**Other notes:** all other ten endpoints (ABS, BIS, ECB, FBOS, IMF, OECD, SBS, SPC, STATSNZ, UNICEF) stayed healthy across cycles 1333-1336, no status changes. `stale` is false, `gateway_up` is true at cycle 1336. `/api/contracts` `changes` for this cycle lists only the known cosmetic `encoding:structure_xml` charset/version parameter-order flip on ILO and OECD, both `verdict: ok`. No assertion reached `broken`; STATSNZ `auth:listing` `capability_appeared` (first seen cycle 60) remains open, unchanged, not re-reported. 160 `claude/` branches remain on origin, still well above the 20 the skill flags for pruning; not actioned by this read-only routine.

## 2026-11-13T06:43Z - cycle 1333

**Changed:** ILO `provider_down` (1330) -> healthy (1331-1332) -> `gateway_issue` (1333).

**Previous state:** cycle 1330, read from this branch's own file (`claude/sleepy-dijkstra-j49djk`, not yet merged to `main`).

**ILO**
**Cycle saw:** `/api/history` shows ILO `provider_down` at 1330 (gateway and direct paths both 403), healthy at 1331 and 1332, then `gateway_issue` at 1333 (current): gateway metadata failed with `403 Forbidden` from `https://sdmx.ilo.org/rest/dataflow/ILO/all/latest`, gateway data failed with the same `403`, and all three direct checks (metadata, data, json) succeeded (`200`). `/api/contracts` `changes` for cycle 1333 is empty (0 entries); no ILO assertion flipped this cycle, and ILO's own contract rows all read `verdict: ok` (`references:contentconstraint` stays `ignored`, the known architectural fact).
**Live recheck:** `https://sdmx.ilo.org/rest/dataflow/ILO/all/latest` (direct metadata) -> `200` just now, matching the cycle. Re-querying `/api/status` a few minutes later still shows ILO `gateway_issue`, "direct path OK; gateway path failing" -- not yet cleared. Control checks against OECD and ECB direct endpoints during the same window got non-403 responses (OECD 403 was itself just a bare-path probe, not a real query), ruling out a general network problem on this routine's side.
**Classification:** `gateway_issue` per the monitor's vocabulary (direct succeeds, gateway path fails) -- but this is the same recurring Cloudflare/WAF 403 pattern against ILO's gateway path already catalogued across dozens of prior cycles (most recently 1327-1328, and the wider-blocking variant at 1330), not a new bug in the gateway code. No gateway change is implicated: the direct path, which uses the same underlying request shape the gateway forwards, succeeds.
**New or chronic:** chronic, recurring. Same signature as prior occurrences; all have cleared within one to a few cycles.
**Recommended action:** none beyond watching the next cycle. Flag it only if the `gateway_issue` persists for several more cycles or widens back to `provider_down`.
**Could not determine:** whether this cycle's gateway-side 403 has already cleared as of this write-up; only the direct path was rechecked live, and the status re-fetch minutes later still showed it active.

**Other notes:** all eleven other endpoints (ABS, BIS, ECB, ESTAT, FBOS, IMF, OECD, SBS, SPC, STATSNZ, UNICEF) stayed healthy across cycles 1328-1333, no status changes. `stale` is false, `gateway_up` is true. No contract assertion reached `broken` or `capability_appeared` this cycle (`changes` is empty). STATSNZ `auth:listing` `capability_appeared` (first seen cycle 60) remains open, unchanged, not re-reported. 160 `claude/` branches remain on origin, still well above the 20 the skill flags for pruning; not actioned by this read-only routine.

## 2026-11-13T00:43Z - cycle 1330

**Changed:** ECB `degraded` -> healthy (recovered). ILO `gateway_issue` -> healthy (1329) -> `provider_down` (1330).

**Previous state:** cycle 1327, read from this branch's own file (`claude/sleepy-dijkstra-7yaphh`).

**ECB**
**Cycle saw:** `/api/status` cycle 1330 reports ECB healthy, all checks passing. `/api/contracts` `changes` for this cycle carries no ECB entries at all, meaning no ECB assertion flipped this cycle.
**Live recheck:** not needed; nothing is reported broken.
**Classification:** fully recovered. The cycle 1327 contract-only `degraded` (three assertions misreading `503`) cleared by 1328 per `/api/history`, and stayed clear through 1330.
**New or chronic:** closes out the open item carried from the 1327 run. No third ECB blip has appeared.
**Recommended action:** none. Drop ECB from `open_items`.
**Could not determine:** nothing outstanding.

**ILO**
**Cycle saw:** `/api/history` shows ILO `gateway_issue` at 1327-1328 (gateway metadata/data `403 Forbidden` from `sdmx.ilo.org`, direct path `ok`), healthy at 1329, then `provider_down` at 1330 -- this time gateway metadata, gateway data, direct metadata, direct data and direct json all failed with `403`. `/api/contracts` `changes` for cycle 1330 lists twelve ILO assertions flipping to `403` (`auth:listing`, `constraint:availableconstraint`, `dialect:sdmx3`, `encoding:structure_xml`, `errors:missing_artefact`, and all seven `references:*` variants), eleven read `verdict: broken` and one (`encoding:structure_xml`) reads `skipped` because the probe itself got a 403 instead of a document to inspect.
**Live recheck:** `https://sdmx.ilo.org/rest/dataflow/ILO/all/latest` (direct metadata) -> `403` just now. `https://sdmx.ilo.org/rest/data/DF_YI_ALL_EMP_TEMP_SEX_AGE_RT/all` (direct data) -> `403` just now. Both match what the cycle saw; this is not a cycle-is-stale false alarm. Control checks against OECD (`200`) rule out a network problem on this routine's side.
**Classification:** `provider_down` per the monitor's vocabulary (both direct and gateway paths failing) -- whose problem this is sits with ILO/Cloudflare, not the gateway. This is a worse symptom than the 1327-1328 `gateway_issue` reading (direct path was still `200` then); the block has widened to cover the direct path too.
**New or chronic:** chronic pattern, recurring: same signature already catalogued at cycles 32, 1150, 1162, 1168, 1171, 1198, 1201, 1213, 1222, 1234, 1243, 1246, 1268, 1270, 1272, 1282, 1292-1293, 1295, 1301, 1305-1306, 1309, 1312, 1315-1318, 1320, 1327-1328. Every prior occurrence cleared within a cycle or two (it did again at 1329 before recurring at 1330), but this is the first occurrence on record where the direct path was also blocked at the same time as the gateway path, rather than the gateway-only shape most prior cycles showed.
**Recommended action:** none beyond watching the next cycle; no gateway code is implicated since the direct path fails identically. Worth keeping an eye on whether the "direct path also blocked" shape becomes the new normal for this WAF, which would mean ILO is less reliably reachable at all, not just through the gateway.
**Could not determine:** whether Cloudflare/WAF rate-limiting has tightened against this routine's own source IP (which would explain the direct path now failing too) versus against the wider internet.

## 2026-11-12T18:45Z - cycle 1327

**Changed:** ECB healthy -> `degraded` (contract-only). ILO healthy -> `gateway_issue`.

**Previous state:** cycle 1324, read from this branch's own file (`claude/sleepy-dijkstra-1j1utg`, already merged to `main` via PR #367). All twelve endpoints were healthy at 1324, 1325 and 1326 per `/api/history`.

**ECB**
**Cycle saw:** `/api/status` for cycle 1327 reports ECB `degraded`, reason "API contract broken: constraint:availableconstraint, errors:missing_artefact, references:descendants". The five basic checks (gateway metadata, gateway data, direct metadata, direct data, direct json) are all `ok` at cycle 1327 and `/api/history` shows ECB `healthy` with an empty `failing` list for cycles 1325-1327 -- this confirms the known monitor gap where `/api/history` never sees a contract-only `degraded`. `/api/contracts` `changes` shows three ECB assertions flipping `was: 404/404/200` -> `now: 503/503/503`, each `verdict: broken`.
**Live recheck:** `https://data-api.ecb.europa.eu/service/availableconstraint/all/all/all/all` -> `404` (expected, ECB has no `/availableconstraint/` support, architectural fact). `https://data-api.ecb.europa.eu/service/dataflow/ECB/NONEXISTENT_FLOW_XYZ/latest` -> `404`. `https://data-api.ecb.europa.eu/service/dataflow/ECB/all/latest?references=descendants` -> `200`. `https://data-api.ecb.europa.eu/service/dataflow/ECB/all/latest` -> `200`. All four match the expected values and none returned 503; the blip had already cleared.
**Classification:** provider-side, transient, already resolved (same shape as the cycle 1000 ECB contract blip, except that one's verdict stayed `ok` throughout and this one's verdict read `broken` while the 503 lasted). Not the old `HTTP 406` dialect issue; that fix still holds.
**New or chronic:** this is the second ECB contract-only blip on record (first was the cycle 1000 504), and the second ECB-wide 503 episode close behind cycle 1324's `provider_down`. Two ECB incidents roughly six hours apart is worth keeping an eye on even though each one cleared fast.
**Recommended action:** no gateway change needed. If a third ECB blip appears within the next day or two, treat ECB as having a new intermittent-503 pattern rather than isolated noise.
**Could not determine:** the exact cycle the 503 first hit these three contract assertions (`changes` only carries a was/now pair, not a timestamp), or whether it is related to cycle 1324's broader `provider_down` 503s six hours earlier.

**ILO**
**Cycle saw:** `/api/status` cycle 1327: ILO `gateway_issue`, "direct path OK; gateway path failing". Gateway metadata failed with `403 Forbidden` from `https://sdmx.ilo.org/rest/dataflow/ILO/all/latest`; gateway data failed the same way. Direct metadata, direct data and direct json all `ok` (`200`) in the same cycle.
**Live recheck:** `https://sdmx.ilo.org/rest/dataflow/ILO/all/latest` (direct) -> `200` just now. Could not recheck the gateway path itself from this routine (it has no access to invoke the gateway's own request), so whether the 403 has cleared on that path is unconfirmed.
**Classification:** `gateway_issue` per the monitor's vocabulary (direct succeeds, gateway path fails), but this matches the long-running recurring Cloudflare/WAF 403 pattern against ILO already catalogued across dozens of prior cycles (most recently 1315-1318, 1320), not a new bug in the gateway code.
**New or chronic:** chronic, recurring pattern; same signature as every prior occurrence, all of which cleared within one cycle.
**Recommended action:** none beyond watching cycle 1328; this has self-cleared every time before.
**Could not determine:** whether the gateway-side 403 has already cleared (only direct was rechecked live).



**Changed:** ECB healthy -> `provider_down`. ILO healthy -> `degraded` -> healthy (flapped between runs, same chronic pattern as before).

**Previous state:** cycle 1321, read from this branch's own history (`claude/sleepy-dijkstra-th5nli`, which `main` had already reached via PR #366). All twelve endpoints were healthy at 1321.

**ECB**
**Cycle saw (via `/api/status` and `/api/history`):** cycles 1321-1323 all healthy, no failing checks. Cycle 1324 (current) failed `provider_down`: gateway metadata errored (`Error: `, empty body), gateway data probe returned `HTTP 503 from provider`, and both direct metadata and direct data returned `HTTP 503`. Direct json still succeeded (`HTTP 200`), so the provider was not fully down, just the data/structure query paths.
**Live recheck:** `https://data-api.ecb.europa.eu/service/data/EXR/M.USD.EUR.SP00.A?lastNObservations=1` returned `200` (slow, ~20s) and `https://data-api.ecb.europa.eu/service/dataflow/ECB` returned `200` within a couple seconds. Both succeeded a few minutes after the cycle finished. Control checks against OECD, IMF and ILO direct endpoints all returned `200` during the same recheck, ruling out a network problem on this routine's side.
**Classification:** provider-side (`provider_down`, both gateway and direct metadata/data failing with `HTTP 503`), already clearing by the time of the live recheck. Not the old `HTTP 406` dialect issue (the skill's note that "ECB is no longer a known failure" refers to that 406/retry fix, which is unrelated and still holds); this is a fresh, transient 503 outage on the ECB side.
**New or chronic:** new as of cycle 1324. No prior ECB `provider_down` cycle appears in the last 48 hours of history. One cycle only so far.
**Recommended action:** no gateway change needed. Watch the next cycle; if `provider_down` persists past 1325 it stops being a brief blip and is worth a closer look at ECB's service status.
**Could not determine:** whether this 503 was a scheduled ECB maintenance window or an unplanned outage; the monitor does not capture that.

**ILO**
**Cycle saw:** cycle 1322 healthy. Cycle 1323 `degraded`: direct metadata, direct data, and direct json all `HTTP 403`, gateway paths unaffected. Cycle 1324 (current) healthy again, no failing checks. `/api/contracts` shows the matching `was: 403` -> `now: 200/400/404/500` flips for nine ILO assertions, all verdict `ok` except `references:contentconstraint` (`ignored`, the known architectural fact).
**Live recheck:** not needed separately; the ECB recheck above already hit `sdmx.ilo.org`-adjacent network paths and other providers answered normally, and cycle 1324 itself already shows ILO healthy.
**Classification:** resolved, no gateway bug. Same recurring Cloudflare/WAF 403 flakiness on ILO's direct path already logged across many prior cycles (32, 1150, 1162, 1168, 1171, 1198, 1201, 1213, 1222, 1234, 1243, 1246, 1268, 1270, 1272, 1282, 1292-1293, 1295, 1301, 1305-1306, 1309, 1312, 1315-1318, 1320, and now 1323).
**New or chronic:** chronic, not new. Recorded per the "report flapping once, as resolved" rule; no action needed.
**Could not determine:** nothing outstanding; cycle data is internally consistent.

**Other notes:** no contract assertion reached `broken` or `capability_appeared` this cycle; the 13 entries in `/api/contracts` `changes` are the ILO 403->recovered flips above plus one cosmetic ABS `encoding:structure_xml` charset/version parameter reordering, verdict `ok` as always. `main` is now at cycle 1321 (PR #366), one cycle behind this run's own observations; this run's merge attempt is reported separately below. 160 `claude/` branches remain on origin (up from 160 last noted), still well above the 20 the skill flags for pruning; not actioned by this read-only routine. STATSNZ `auth:listing` `capability_appeared` (first seen cycle 60) remains open, unchanged, not re-reported.

## 2026-11-12T06:42Z - cycle 1321

**Changed:** ILO `provider_down` -> healthy (with a `degraded` cycle in between).

**Previous state:** cycle 1318, read from branch
`claude/sleepy-dijkstra-ungil0` (the newest state found across branches;
`main` is still at cycle 1285's PR #355). At cycle 1318 ILO was
`provider_down`; all other eleven endpoints were healthy.

**ILO**
**Cycle saw (via `/api/history`):** cycle 1318 failed all five checks with
HTTP 403 from `sdmx.ilo.org` on both gateway and direct paths
(`provider_down`). Cycle 1319 showed healthy, no failing checks. Cycle 1320
regressed to `degraded`: gateway paths healthy, but all three direct checks
(metadata, data, json) back to HTTP 403. Cycle 1321 (current) is healthy
again, no failing checks. `/api/contracts` for cycle 1321 shows nine ILO
assertions flipping `was: 403` -> `now: 200/400/404/500` as expected, all
verdict `ok` except `references:contentconstraint` (`ignored`, the known
architectural fact for ILO/BIS/IMF).
**Live recheck:** direct call to
`https://sdmx.ilo.org/rest/dataflow/ILO/all/latest` just now returned `200`.
A parallel direct call to the ECB endpoint also returned `200`, ruling out a
network problem on this routine's side.
**Classification:** resolved, no gateway bug. This is the same recurring
Cloudflare/WAF 403 flakiness already logged for ILO across many prior cycles
(32, 1150, 1162, 1168, 1171, 1198, 1201, 1213, 1222, 1234, 1243, 1246, 1268,
1270, 1272, 1282, 1292-1293, 1295, 1301, 1305-1306, 1309, 1312, 1315-1318,
1320). The previous run predicted it would clear within one or two cycles,
and it did, though this time with an extra flap through `degraded` at 1320
before settling healthy.
**New or chronic:** chronic, not new. No action needed; recorded per the
"report flapping once, as resolved" rule.
**Could not determine:** nothing outstanding here; both the cycle data and
the live recheck agree.

**Other endpoints:** all eleven other endpoints (ABS, BIS, ECB, ESTAT, FBOS,
OECD, SBS, SPC, STATSNZ, UNICEF) stayed healthy across cycles 1317-1321, no
status changes. `stale` is false, `gateway_up` is true. STATSNZ
`auth:listing` `capability_appeared` is still present (first seen cycle 60,
unchanged), carried forward as an open item, not re-reported as news. No new
contract assertion reached `broken`.

## 2026-11-09T06:43Z - cycle 1285

**Changed:** ECB `gateway_issue` -> healthy; ILO `gateway_issue` -> healthy.

**Previous state:** cycle 1282, read from branch
`claude/sleepy-dijkstra-so4zgp` (the newest state found across branches;
`main` is still at cycle 1168's PR #320). At cycle 1282 both ECB and ILO were
`gateway_issue`; all other ten endpoints were healthy.

**ECB**
**Cycle saw:** cycle 1282 (started 2026-11-09T00:01:22Z) failed with
`gateway data: probe status: error; Network or transport error - provider
unreachable`. Cycles 1283, 1284 and 1285 (checked via `/api/history`) all show
healthy, no failing checks.
**Live recheck:** direct call to
`https://data-api.ecb.europa.eu/service/dataflow/ECB/all/latest` just now
returned `200` in 1.4s.
**Classification:** resolved by the very next cycle (1283), one cycle after
the prior run recorded it. The prior run's own live recheck at the time found
1-of-4 attempts timing out while other providers answered fine, consistent
with transient ECB-side flakiness rather than a gateway bug.
**New or chronic:** this exact occurrence (cycle 1282) was new as of that
cycle after 23 preceding healthy cycles; it did not recur or persist.

**ILO**
**Cycle saw:** cycle 1282 failed both gateway metadata (`403 Forbidden` from
`sdmx.ilo.org`) and gateway data (`probe status: error; HTTP 403 from
provider`), with both direct paths healthy. Cycles 1283-1285 all show healthy.
**Live recheck:** direct call to
`https://sdmx.ilo.org/rest/dataflow/ILO/all/latest` just now returned `200`
in 3.5s.
**Classification:** resolved by the next cycle. This is the same recurring
Cloudflare/403 pattern already logged for ILO (cycle 32, 1150, 1162, 1168,
1268, 1270, 1272, now 1282), each time clearing within one or two cycles.
**New or chronic:** chronic, recurring pattern; not new behaviour.

**Contract side effect:** `encoding:structure_xml` for ILO flipped Content-Type
parameter order again (`charset=utf-8; version=2.1` -> `version=2.1;
charset=utf-8`); verdict stayed `ok`. Same cosmetic flip seen repeatedly
before on ABS/ILO/FBOS/SBS/OECD, not an incident.
**Network check:** at the time of the cycle-1282 failures, other providers
(per that run's own live recheck) answered normally, so this was not a
network-side problem on the monitor's end for either provider.
**Recommended action:** none. Both are closed as self-resolving occurrences
of already-known patterns; no code or config change indicated.
**Could not determine:** the root cause on ECB's or ILO's side for these
specific blips, as in all prior occurrences of the same patterns.

**Other open items carried forward, unchanged this cycle:**
- STATSNZ `auth:listing` reads `capability_appeared`, first seen cycle 60,
  still present at cycle 1285. No new change; not re-reported in detail.
- `main` is still only through cycle 1168's PR #320, unchanged since the 1282
  run. This run's merge-to-main attempt is reported separately in session
  output; if it fails too, these findings stay on this branch for the next
  run's branch-scan to pick up.
- 149 `claude/` triage branches on origin as of this run (up from 148 at
  cycle 1282). Still well above the 20 the skill flags for pruning; not
  actioned by this read-only routine.

## 2026-10-30T12:43Z - cycle 1168

**Changed:** ILO healthy -> `degraded` (direct metadata only).

**Previous state:** cycle 1165, read from branch
`claude/sleepy-dijkstra-q2cevx` (the newest state found across branches; `main`
is still at cycle 1147's PR #314). All twelve endpoints were healthy at 1165.

**ILO**
**Cycle saw:** cycle 1168 (started 2026-10-30T12:01:22Z): direct metadata
`HTTP 403` after 2 attempts. Gateway metadata and gateway data both ok;
direct data and direct json both ok (HTTP 200).
**Live recheck:** two repeated direct calls to
`https://sdmx.ilo.org/rest/dataflow/ILO/all/latest` just now both returned
`200` immediately, no 403.
**Classification:** `degraded` per the monitor (direct metadata failing,
everything else on both paths passing) - provider-side, not a gateway bug,
since the gateway path itself was unaffected. Checked other providers (ECB,
OECD) at the same time; both answered `200` immediately, so this is not a
network problem on our end.
**New or chronic:** new as of cycle 1168, recovered live within the hour.
This is the same recurring pattern already logged for ILO 403s on the direct
path (cycle 32, cycle 1150 gateway+data, cycle 1162 all paths); this is the
fourth occurrence, this time narrower (metadata only).
**Contract side effect:** `encoding:structure_xml` was flagged in
`/api/contracts` `changes` for a Content-Type parameter-order flip
(`charset=utf-8; version=2.1` -> `version=2.1; charset=utf-8`); verdict stayed
`ok`. This is the same cosmetic flip already seen on ABS/ILO/OECD, not an
incident.
**Recommended action:** watch the next cycle; if it clears and stays clear,
close as another instance of the self-resolving ILO 403 flap.
**Could not determine:** the root cause on ILO's side of the 403, as in prior
occurrences.

**Other endpoints:** ABS, BIS, ECB, ESTAT, FBOS, IMF, OECD, SBS, SPC, STATSNZ,
UNICEF all healthy at cycle 1168, no change from 1165.

**Open items carried forward, unchanged this run:**
- STATSNZ `auth:listing` `capability_appeared` (first seen cycle 60) is still
  present at cycle 1168. Still open, not re-reported since no new change.
- 111 `claude/` triage branches on origin as of this run (up from 110 at
  cycle 1165). Still above the 20 the skill flags for pruning; not actioned
  by this read-only routine.
- `main` is still only through cycle 1147's PR (#314). This run's own
  merge-to-main attempt is reported separately in the session output.


## 2026-10-30T06:45Z - cycle 1165

**Changed:** ILO `provider_down` -> healthy (resolved). UNICEF `provider_down`
-> healthy (resolved). ABS healthy -> `gateway_issue` -> healthy (new flap,
cycle 1164).

**Previous state:** cycle 1162, read from branch
`claude/sleepy-dijkstra-j48tkg` (the newest state found across branches; it
had not yet merged into `main`, which is still at cycle 1147's PR #314 - this
run restores the missing cycle 1162 entry below so it is not lost). ILO and
UNICEF were recorded `provider_down`; the other ten endpoints healthy.

**ILO**
**Cycle saw:** resolved by cycle 1163 (started 2026-10-30T02:01:22Z) and has
stayed healthy through 1164 and the current cycle 1165 - three consecutive
healthy cycles since the 1162 403.
**Live recheck:** three repeated direct calls to
`https://sdmx.ilo.org/rest/dataflow/ILO/all/latest` just now all returned
`200`, no flapping this time.
**Classification:** resolved, confirming the previous entry's recommended
action ("watch the next cycle; if it clears, close as a self-resolving ILO 403
flap"). All ILO contract assertions read `ok` again (`references:*` back from
`broken`/`skipped`).
**Could not determine:** the root cause on ILO's side of the 403, as before.

**UNICEF**
**Cycle saw:** resolved by cycle 1163, healthy through 1164 and 1165.
**Live recheck:** three repeated direct calls to
`https://sdmx.data.unicef.org/ws/public/sdmxapi/rest/dataflow/UNICEF/all/latest`
just now all returned `200`.
**Classification:** resolved, confirming the previous entry's note. This was
the second 503 flap in roughly 26h (cycles 1149 and 1162); no third occurrence
has followed as of this run. All UNICEF contract assertions read `ok` again.
**Could not determine:** the root cause on UNICEF's side of either 503
episode.

**ABS**
**Cycle saw:** cycle 1164 (started 2026-10-30T04:01:22Z): `gateway metadata:
Error:` (empty body), gateway data / direct metadata / direct data / direct
json all ok (HTTP 200). Recovered by cycle 1165.
**Live recheck:** the direct listing call
(`https://data.api.abs.gov.au/rest/dataflow/ABS?references=none`, the same
call `list_dataflows` makes) timed out twice in a row at 30s with no response,
then on a third attempt returned `200` in 1.7s with a 3.2MB payload. The
pinned-dataflow metadata call (`.../dataflow/ABS/CPI/latest`) answered `200`
in 0.69s throughout. This reproduces exactly the kind of intermittent stall
that would raise a bare, message-less exception on the gateway's side.
**Classification:** `gateway_issue` per the monitor (direct path ok, gateway
path failing) - ours to fix, not ABS's, though the live recheck suggests the
proximate trigger is ABS's own listing endpoint being slow/flaky under this
3.2MB payload size.
**New or chronic:** not new. This is at least the sixth confirmed occurrence
of the same empty `gateway metadata: Error:` body (cycle 26, ~997, 1087, 1140,
1144, now 1164), already traced in a previous run to
`tools/sdmx_tools.py:208-210` feeding `main_server.py:477`: a caught exception
whose `str(e)` is empty produces exactly this text. Self-resolved within one
cycle, consistent with every prior occurrence. Not fixed in code; this routine
only commits to `docs/monitor/`.
**Recommended action:** no new action beyond the standing recommendation to
fix the empty-exception-message gap in `tools/sdmx_tools.py`. Not alerting
further on repeats of this exact shape unless the self-resolving pattern
breaks (an occurrence that does not clear by the next cycle).
**Could not determine:** whether this occurrence's bare exception was
specifically a timeout from the listing slowness just reproduced live, or a
different empty-`str()` exception; the gateway's own logs (where
`logger.exception` would carry the real traceback) remain unreachable from
this environment.

**Contracts:** one entry in `changes`: ABS `encoding:structure_xml` Content-Type
parameter order flipped (`charset=utf-8; version=2.1` -> `version=2.1;
charset=utf-8`), verdict stayed `ok` both times - the same cosmetic flip
previously documented for ILO/OECD, now also seen on ABS. Not an incident. No
assertion newly `broken` or `capability_appeared`; STATSNZ `auth:listing`
remains `capability_appeared`, unchanged since cycle 60, not re-reported.

**Network:** ruled out as the cause of the ABS recheck's own timeouts - ECB
and OECD both answered this run's direct live checks without issue, so the
stalls are isolated to ABS's listing endpoint rather than a network problem on
this routine's side.

**Could not determine (overall):** nothing else. The monitor answered
normally throughout this window (`healthz` 200, `stale: false`, `gateway_up:
true` at every cycle checked), so this run's conclusions cover the full
window.

**Open items carried forward:** 110 `claude/` triage branches remain on
origin (up from 109 last run), still above the 20 the skill flags for
pruning, not actioned by this read-only routine. `main` is still only through
cycle 1147's PR (#314); the cycle 1162 entry restored above had been stranded
on an unmerged branch and is folded into this file now so the record stays
complete regardless of whether this run's own PR merges.

## 2026-10-30T00:44Z - cycle 1162

**Changed:** ILO healthy -> `provider_down`. UNICEF healthy -> `provider_down`.
Both changed in the same cycle, 1162 (started 2026-10-30T00:01:22Z); the three
preceding cycles (1159, 1160, 1161) were healthy for both.

**Previous state:** cycle 1159, read from branch `claude/sleepy-dijkstra-oi1qw4`
(the newest state found across branches; this run's local working tree only
carried cycle 1147). All twelve endpoints were healthy at 1159.

**ILO**
**Cycle saw:** gateway metadata `403 Forbidden` from
`https://sdmx.ilo.org/rest/dataflow/ILO/all/latest`; gateway data probe `403`;
direct metadata, data, and json all `403`. Every contract assertion for ILO
flipped to `403` in the `changes` array (`auth:listing`, `references:*`,
`errors:missing_artefact`, etc.), verdict `broken` or `skipped`.
**Live recheck:** disagreement. Three repeated direct calls to
`https://sdmx.ilo.org/rest/dataflow/ILO/all/latest` at 00:43Z returned `200`,
`403`, `200` -> ILO is currently flapping between `200` and `403`, not
uniformly down.
**Classification:** `provider_down` (metadata failed on both gateway and
direct paths at cycle time) -> provider-side, nothing to fix in our code.
**History:** ILO flapped on 403 once before in this 48h window, at cycle 1150
(2026-10-29T00:01Z), but that time only the gateway path failed
(`gateway_issue`) and direct stayed up; it self-resolved by the next cycle
(1151). This is a harder flap: direct also failed this time, matching the
known flap pattern noted for ILO (403 on direct data/json, previously seen at
cycle 32) but more severe than cycle 1150's recurrence.
**Recommended action:** watch the next cycle; if it clears, treat as another
self-resolving ILO 403 flap and close without further action, consistent with
the documented pattern.
**Could not determine:** whether cycle 1162's 403 was ILO-side rate limiting,
a transient outage, or something tied to the specific dataflow path the
monitor probes; the live recheck's own flakiness (2 of 3 calls succeeded)
means a clean story isn't available from this vantage point either.

**UNICEF**
**Cycle saw:** gateway metadata `503 Service Unavailable` from
`https://sdmx.data.unicef.org/ws/public/sdmxapi/rest/dataflow/UNICEF/all/latest`;
gateway data probe `503`; direct metadata, data, and json all `503`. All
UNICEF contract assertions flipped to `503` in `changes`, verdict `broken` for
assertions that expect a real response.
**Live recheck:** disagreement. Three repeated direct calls at 00:43Z all
returned `200` -> UNICEF looks fully recovered already, well before the next
scheduled cycle.
**Classification:** `provider_down` at cycle time -> provider-side.
**History:** UNICEF had an earlier `provider_down` flap in this same 48h
window at cycle 1149 (2026-10-28T22:01Z), which also self-resolved by the very
next cycle (1150). This is the second occurrence of the same shape (full
`503` across every path) in roughly 26 hours, consistent with the
previously-noted UNICEF 503 flap pattern (seen at cycle 2) rather than a new
failure mode.
**Recommended action:** no action; the live recheck already shows recovery.
Note the recurrence frequency (twice in 26h) in case a third occurrence soon
would mean this is becoming more frequent rather than an isolated flap.
**Could not determine:** the root cause on UNICEF's side of either 503
episode; both look like transient outages from here, but the routine has no
visibility into UNICEF's infrastructure.

Both providers also stayed outside the network-connectivity concern:
ABS, BIS, ECB, ESTAT, FBOS, IMF, OECD, SBS, SPC, STATSNZ all read healthy in
the same cycle 1162, and this run's own direct calls to ECB and OECD
succeeded, so the failures are isolated to ILO and UNICEF rather than a
network problem on either the monitor's or this routine's side.


## 2026-10-28T18:45Z - cycle 1147

**Changed:** ABS `gateway_issue` -> healthy (resolved). ESTAT flapped
healthy -> `gateway_issue` -> healthy once more in this window.

**Previous state:** cycle 1144, read from this same branch
(`claude/sleepy-dijkstra-taqkb6`), which is also where `main` currently sits
(`d9bf3eb`, the previous run's PR #313 merged cleanly this time). ABS was
recorded `gateway_issue`; all other eleven endpoints healthy.

**ABS - cycle saw:** healthy again by cycle 1145 (started 14:01:22Z) and
has stayed healthy through 1146 and the current cycle 1147 (started
18:01:22Z) - three consecutive healthy cycles since the 1144 failure.

**ABS - live recheck:** `curl` to
`https://data.api.abs.gov.au/rest/dataflow/ABS?references=none` returns
HTTP 200 with a full dataflow listing just now, confirming the provider is
healthy. No `x-deny-reason` header, so this is a real response, not a
blocked host.

**ABS - classification:** resolved. This is the fourth confirmed
occurrence-and-recovery of the empty `gateway metadata: Error:` body
(cycle 26, ~997, 1087, 1140, now 1144) traced previously to
`tools/sdmx_tools.py:208-210` feeding `main_server.py:477`. Each occurrence
has self-resolved within one to two cycles; nothing suggests this one
behaved differently. Still not fixed in code; this routine only commits to
`docs/monitor/`.

**ESTAT - cycle saw:** healthy at 1144 and 1145, `gateway_issue` at cycle
1146 (`gateway metadata: tool call list_dataflows timed out after 60.0s`),
healthy again at 1147. This is the same chronic 60s `list_dataflows`
timeout-under-load pattern seen repeatedly before (cycles 1056, 1137, 1140,
1142) - self-resolving, working as designed, not a new failure mode. Not
alerting on this by itself; recorded here because this entry already exists
for ABS.

**Contracts:** no entries in `changes`; no assertion newly `broken` or
`capability_appeared`. STATSNZ `auth:listing` remains `capability_appeared`
(open since cycle 60, unchanged, not re-reported).

**Could not determine:** nothing. The monitor answered normally throughout
this window (`healthz` 200, `stale: false`, `gateway_up: true` at every
cycle checked), so this run's conclusions cover the full window.

**Open items carried forward:** merge-to-main backlog is still 44 open PRs
(#243-#312, unchanged in count from cycle 1144's note, though this run's
own prior PR #313 did merge). 105 `claude/` triage branches remain on
origin, still above the 20 the skill flags for pruning; neither is actioned
by this read-only routine.

## 2026-10-28T13:01Z - cycle 1144

**Changed:** ABS healthy -> `gateway_issue` again at cycle 1144 (currently
active), the same empty `gateway metadata: Error:` body reported at cycle
1140 and originally at cycle 26. ESTAT flapped healthy -> `gateway_issue` ->
healthy twice in this run's window: cycle 1142 (the known 60s timeout) and
cycle 1143 (the same empty-error-body shape as ABS - a new occurrence of
that shape on a second endpoint).

**Previous state:** cycle 1141, read from branch
`claude/sleepy-dijkstra-0d6lzh` (the newest state found across branches;
`main` is current through that run's commit `c15a80a`). All twelve
endpoints recorded healthy.

**ABS - cycle saw:** cycle 1144 (started 2026-10-28T12:01:22Z): `gateway
metadata: Error: ` (empty), `gateway data` ok, `direct metadata` / `direct
data` / `direct json` all ok (HTTP 200). Same single-check failure shape as
cycles 26 and 1140.

**ABS - live recheck:** `curl` to
`https://data.api.abs.gov.au/rest/dataflow/ABS/CPI/latest` (the exact
metadata URL `config.py` pins for ABS) returns HTTP 200 in 0.64s, confirming
the provider is healthy right now and this is gateway-side, not theirs. The
gateway's own MCP endpoint
(`sdmx-mcp-gateway-production.up.railway.app`) is not in this environment's
allowed host list, so the gateway's `list_dataflows` call itself could not
be re-run directly; the direct-path recheck is the corroboration available
from here.

**ABS - classification:** `gateway_issue` (direct path ok, gateway path
failing). Ours to fix, not theirs.

**ABS - new or chronic:** third confirmed occurrence of this exact failure
shape (cycle 26, cycle 1140, cycle 1144). The gap between the last two
(1140 -> 1144, 4 cycles / 8 hours) is far shorter than the gap before it
(26 -> 1140). Per the skill's own standing note, a recurrence of the empty
body is itself the bug; two recurrences inside one 8-hour window is no
longer a one-off.

**ABS - root cause found in code:** `tools/sdmx_tools.py:208-210`:

```
except Exception as e:
    logger.exception("Failed to discover dataflows")
    return {"error": str(e), "discovery_level": "overview", "dataflows": []}
```

`main_server.py:477` then builds `next_step=f"Error: {result['error']}"`.
When the caught exception's `str(e)` is empty, the gateway reports exactly
"Error: " with no detail. A bare `TimeoutError()` (whose `str()` is "")
raised somewhere inside `discover_dataflows` would produce exactly this
shape, and would explain why the same text just appeared on ESTAT too (see
below): nothing here looks ABS-specific. Not fixed in this run; this
routine only commits to `docs/monitor/`.

**ABS - could not determine:** whether the underlying exception really is a
bare `TimeoutError`, since the gateway's own log (where `logger.exception`
would carry the real traceback) is not reachable from this environment.

**ESTAT - cycle saw:** cycle 1142 (started 2026-10-28T08:01:22+00:00):
`gateway metadata: tool call list_dataflows timed out after 60.0s` (the
known monitor-side 60s deadline, same shape as cycles 1137 and 1140). Cycle
1143 (started 2026-10-28T10:01:22+00:00): `gateway metadata: Error:` - the
same empty-body shape previously seen only on ABS. Recovered by cycle 1144.

**ESTAT - live recheck:** not performed; both cycles had already
self-resolved by the next cycle, and the monitor's own cycle 1144 already
shows ESTAT healthy.

**ESTAT - classification:** `gateway_issue` both times. Cycle 1142 is the
known "under load" 60s-timeout flap (our own call deadline, working as
designed). Cycle 1143 is new: the first time the empty-error-body shape has
been seen on an endpoint other than ABS, which supports the hypothesis
above that this is a generic exception-formatting gap in
`tools/sdmx_tools.py`, not something peculiar to ABS's provider behaviour.

**ESTAT - new or chronic:** the 60s-timeout flap is chronic (cycles 1056,
1137, 1140, 1142) and still self-resolving. The empty-error-body occurrence
at cycle 1143 is new for this endpoint; combined with ABS's cycle 1144
occurrence, that is two different endpoints hitting the same empty-body
shape within three cycles of each other.

**ESTAT - could not determine:** whether cycle 1143's empty-body failure and
cycle 1142's 60s-timeout failure share one root cause (for example a slow
upstream response that sometimes trips the monitor's own 60s budget and
sometimes trips an internal timeout inside the gateway with no message) or
are unrelated.

**Other open items carried forward, unchanged:** SBS stable, healthy every
cycle through 1144. STATSNZ `auth:listing` `capability_appeared` still
present at cycle 1144, unchanged since cycle 60, not re-reported. The
cosmetic charset/version parameter-order flip in `encoding:structure_xml`
recurred on ABS and, newly, OECD this cycle; verdict stays `ok` both times,
not an incident. Open PR backlog against `main` is 44 (up from 43 at cycle
1141); `main` is current through commit `c15a80a` (cycle 1141), the older
unmerged PRs (#307-#310 and others) still have not landed. `origin/claude/*`
branch count is 105 (up from 104), still above the 20 the skill flags for
pruning, not actioned by this read-only routine.

## 2026-10-28T00:45Z - cycle 1138

**Changed:** ILO healthy -> `provider_down` (new at cycle 1138, intermittent
403s). ESTAT healthy -> `gateway_issue` -> healthy, a single-cycle flap at
cycle 1137, already resolved. Also recording, retroactively, that SBS
recovered `provider_down` -> healthy at cycle 1125 -> this was never carried
into `main` because of an unmerged-PR backlog (see open items).

**Previous state:** the newest state found across branches was cycle 1135
(2026-10-27T18:43Z, branch `claude/sleepy-dijkstra-icannh`, PR #310, open
and unmerged), recording all twelve endpoints healthy. That branch's own
`incidents.md` still tops out at a cycle-1111 entry; its cycle 1135 run
logged "no change" without writing forward the cycles it had actually
covered. `main` itself is still at cycle 1111. Rather than trust either
file alone, this run compared live `/api/history?hours=48` cycle-by-cycle
against the cycle 1135 state and cross-checked open PRs #307-#310 for
intervening findings.

**ILO - cycle saw:** cycle 1138 (started 2026-10-28T00:01:22Z):
`gateway metadata` 403, `gateway data` 403 ("probe status: error; HTTP 403
from provider"), `direct metadata` 403, `direct data` 403, `direct json` 200
(slow, 12959ms, succeeded). `/api/contracts` shows 6 of 12 ILO assertions
flipped to `broken` this cycle (`auth:listing` 200->403, `constraint:
availableconstraint` 500->403, `errors:missing_artefact` 404->403,
`references:all` / `references:contentconstraint` / `references:descendants`
200->403), while `references:none`, `references:children`,
`references:parents`, and `references:parentsandsiblings` all returned 200
in the same cycle. This is a partial, intermittent block, not the total
site block seen before.

**ILO - live recheck:** `curl` to
`https://sdmx.ilo.org/rest/dataflow/ILO/all/latest` about 45 minutes after
the cycle, returns HTTP 200 with a valid SDMX structure XML body. Already
recovered. A control request to ECB over the same proxy also returned 200,
ruling out a network problem on this session's side.

**ILO - classification:** `provider_down` per the monitor (metadata failed
on both gateway and direct paths this cycle). Theirs, not ours: this matches
the established pattern from cycle 1114 (PR #307), where the same endpoint
took a full Cloudflare edge block (`server: cloudflare`, `__cf_bm` cookie,
confirmed live at the time) that later cleared on its own. This cycle's
block was partial rather than total, but the shape (403 on multiple
unrelated check types, cleared within the hour) is the same class of event.

**ILO - new or chronic:** new as of this single cycle, but part of ILO's
long-running 403/Cloudflare flapping history (full block at cycle 1114;
partial 403 flaps also recorded in the branch history at cycles 32, 1030,
and others). Not treated as a new failure mode.

**ILO - recommended action:** none beyond watching. Matches a known,
self-resolving pattern and has already cleared on live recheck.

**ILO - could not determine:** whether this cycle's partial block and the
cycle 1114 full block share a trigger (a scheduled WAF rule, a rate window)
or are unrelated instances of the same class of edge block.

**ESTAT - cycle saw:** cycle 1137 (2026-10-27T22:01:22Z) `gateway_issue`,
`failing: ["gateway metadata: tool call list_dataflows timed out after
60.0s"]`. Recovered by cycle 1138 (current), `healthy`, gateway metadata
latency back down to 6299ms.

**ESTAT - classification:** the documented "`list_dataflows` under load"
flap, working as designed (our own call deadline firing, not a gateway
bug). Already resolved by the time this run looked; no live recheck needed.

**ESTAT - new or chronic:** single-cycle blip. The climbing-latency open
item from the cycle 1111 entry (48134ms -> 55119ms) appears to have been
heading toward exactly this outcome and has now reset; watch for a repeat
climb rather than treating this as closed for good.

**SBS - retroactive note:** `/api/history` shows SBS `provider_down`
continuously from cycle 1107 through cycle 1124 (18 cycles, 36 hours,
DNS failure then `ConnectTimeout`, per PR #307 and #308), then healthy from
cycle 1125 (2026-10-26T22:01Z) onward, unchanged through the current cycle
1138 (13 consecutive healthy cycles). PR #309 already wrote this recovery up
in detail at cycle 1126. It was never visible on `main` because #309, like
#307, #308, and #310, is still open. No new action: SBS has been stable for
over a day. Recorded here so the canonical record does not silently skip a
34-hour outage and its recovery.

**Other endpoints:** ABS, BIS, ECB, FBOS, IMF, OECD, SPC, STATSNZ, UNICEF
all healthy and unchanged across cycles 1135-1138.

**Open items:**

- STATSNZ `auth:listing` `capability_appeared`, unchanged since first seen
  at cycle 60. Still open, not re-reported.
- `claude/` triage branches on origin: 104, up from 103 at cycle 1135 and 96
  at cycle 1111. Still well above the 20 the skill flags for pruning; not
  actioned by this read-only routine.
- Merge-to-main backlog: at least 29 open PRs from this routine, going back
  to cycle 835 (2026-10-04), remain unmerged against `main`, including
  #307, #308, #309, and #310 covering cycles 1114-1135. `main`'s
  `docs/monitor/incidents.md` is stale (stuck at cycle 1111) even though
  the actual findings already exist on these branches. The one PR checked
  (#309) reports `mergeable_state: "clean"`, so the PRs themselves are not
  the blocker; this run will attempt its own Step 8 merge and report the
  result below. If that also fails, the merge step's credentials (the
  proxy-injected token used for `api.github.com`) are worth a human look.
- Architectural facts, unchanged: ILO `/availableconstraint/` returns 500
  (constraints come via `?references=all`); ESTAT has no practical
  constraint support; BIS/ILO/IMF `references:contentconstraint` reads
  `ignored` (accepted and silently dropped); ABS/ILO
  `encoding:structure_xml` Content-Type charset/version order flips
  cosmetically from time to time, verdict always stays `ok`.

## 2026-10-25T18:43Z - cycle 1111

**Changed:** nothing in status terms (SBS stays `provider_down`, ILO is back to
`healthy`), but SBS has now crossed the threshold the previous run set for
calling this a real outage rather than a transient DNS blip.

**Previous state:** last run (this branch, `claude/sleepy-dijkstra-oaqzpr`,
cycle 1108, 2026-10-25T12:44Z) recorded SBS `provider_down` and ILO
`degraded`, with all other ten endpoints healthy.

**SBS - cycle saw:** `/api/history?hours=48` shows SBS `provider_down`
continuously from cycle 1107 (10:01Z) through the current cycle 1111
(18:01Z) - five consecutive cycles, 8 hours. All five checks (gateway
metadata, gateway data, direct metadata, direct data, direct json) still
fail with `[Errno -5] No address associated with hostname` / `ConnectError`,
unchanged in shape from cycle 1107.

**SBS - live recheck:** could not perform, same as last run. A direct
`curl` to `https://data-sdmx-disseminate.sbs.gov.ws/` from this session
failed at the agent proxy's CONNECT step with `502` ("policy denial or
upstream failure"), while a control request to another provider (ECB)
succeeded over the same proxy. That rules out a network-wide problem on
this session's side, but says nothing about whether SBS itself is
reachable, since this session's own network policy excludes the SBS host
regardless of the provider's real state (see `.claude/skills/monitor-triage`
network access list). No independent confirmation of SBS's live state was
possible, same gap as the previous run.

**SBS - classification:** `provider_down` per the monitor's own
classification. The previous run explicitly flagged "if still
`provider_down` at cycle 1109+, treat as a real outage rather than transient
DNS." That threshold is now crossed: cycles 1109, 1110, and 1111 all show
the identical DNS failure, three cycles past the recovery point and far
beyond the one-cycle FBOS DNS precedent.

**SBS - history:** failing continuously since cycle 1107 (2026-10-25T10:01Z),
now 5 cycles / 8 hours with no recovery in between. Not flapping - a flat
continuous failure.

**SBS - recommended action:** stop treating this as a candidate transient
blip. Escalate to a real SBS-side outage (or an infrastructure DNS problem
specific to the monitor's resolver, per the FBOS precedent's category, but
now far outside that precedent's one-cycle duration). Worth a human check of
whether `data-sdmx-disseminate.sbs.gov.ws` resolves from outside the
Railway environment.

**SBS - could not determine:** whether the DNS failure sits with SBS's
authoritative nameserver, with a resolver specific to the monitor's Railway
environment, or elsewhere in between. This session still cannot test the
provider's DNS directly (its own network policy excludes the host), so the
question stays open.

**ILO - status:** back to `healthy` at cycles 1109, 1110, and 1111. This is
the same single-cycle blip (direct metadata HTTP 503 at cycle 1108) already
investigated, live-rechecked, and reported as resolved in the previous
entry below. Not re-reported as a new finding; no further action needed
unless it recurs.

**Other open items, unchanged:** ESTAT gateway metadata latency continues
climbing - 55119ms at cycle 1111, up from 52965ms at cycle 1108 and 48573ms
at cycle 1105, still under the 60s deadline but closer to it each cycle.
STATSNZ `auth:listing` stays `capability_appeared` (listing served without
credentials), unchanged since first seen at cycle 60. 96 `claude/` triage
branches on origin, same count as last run, still above the 20 the skill
flags for pruning; not actioned by this read-only routine.

## 2026-10-25T12:44Z - cycle 1108

**Changed:** SBS `healthy` -> `provider_down` (DNS resolution failure, both paths).
Also: ILO `healthy` -> `degraded` (direct metadata HTTP 503), already recovered.

**Previous state:** last run (branch `claude/sleepy-dijkstra-1upvuj`, cycle
1105, 2026-10-25T06:44Z) recorded all 12 endpoints healthy.

**SBS - cycle saw:** `/api/history?hours=48` shows SBS healthy through cycle
1106 (08:01Z), then `provider_down` at cycle 1107 (10:01Z) and still
`provider_down` at cycle 1108 (12:01Z, current). All five checks (gateway
metadata, gateway data, direct metadata, direct data, direct json) fail with
`[Errno -5] No address associated with hostname` / `ConnectError`. This has
now held for two consecutive cycles (4 hours), not a single-cycle blip.

**SBS - live recheck:** could not perform. This triage session's own outbound
network policy denied the CONNECT to `data-sdmx-disseminate.sbs.gov.ws`
(agent proxy returned `502`, "policy denial or upstream failure"), and a
local `getent hosts` lookup for the same name also failed. Neither result is
evidence about the provider's actual DNS, since this session's network
configuration is independent of the Railway monitor's. No independent
confirmation of SBS's live state was possible.

**SBS - classification:** `provider_down` per the monitor's own
classification (metadata fails on both gateway and direct paths). This is
new: SBS has no prior DNS-resolution failures in the known flapping list, and
the one documented DNS precedent (FBOS at cycle 50, recorded as
infrastructure rather than a provider outage) was a single cycle and already
recovered by the next check, unlike this one.

**SBS - history:** new as of cycle 1107; not previously seen for this
endpoint. Currently still failing at the most recent cycle.

**SBS - recommended action:** watch the next cycle. If `provider_down`
persists past cycle 1109, treat as a real SBS-side outage rather than a
transient DNS blip, since the FBOS precedent for "DNS error = infrastructure,
not provider down" was a one-cycle event and this has already exceeded that.

**SBS - could not determine:** whether the DNS failure is on SBS's
authoritative nameserver, on a resolver specific to the monitor's Railway
environment, or something in between. This session could not test the
provider's DNS directly, so the question stays open rather than being
resolved either way.

**ILO - cycle saw:** healthy through cycles 1103-1107, then `degraded` at
cycle 1108 (current) with `failing: ['direct metadata: HTTP 503']`. Gateway
metadata and gateway data both passed; direct data and direct json also
passed. Only direct metadata failed.

**ILO - live recheck:** `GET
https://sdmx.ilo.org/rest/dataflow/ILO/DF_GED_XLU1_SEX_HHT_CHL_RT/latest`
returns HTTP 200, confirmed on two separate requests. Already recovered by
the time of this recheck.

**ILO - classification:** provider-side (`degraded`; gateway metadata and
gateway data both passed, so not a `gateway_issue`). Matches the known
flapping shape for this endpoint (HTTP 403 on direct metadata/json at cycle
1102, HTTP 403 on direct data/json at cycle 32), this time a 503 on direct
metadata alone.

**ILO - history:** single-cycle blip, already resolved by live recheck. Not a
new failure mode for this endpoint (direct-path 4xx/5xx flapping is
established), but new as of cycle 1108 in this window.

**ILO - recommended action:** none. Treat as resolved; re-open only if ILO
direct metadata fails again on a later cycle.

**Other endpoints:** ABS, BIS, ECB, ESTAT, FBOS, IMF, OECD, SPC, STATSNZ,
UNICEF all healthy across cycles 1103-1108, no flapping observed in the
48h window.

**Contracts:** `/api/contracts` reports zero entries in `changes`. No
assertion moved to `broken` or `capability_appeared` this run.

**Carried-forward open items:** ESTAT gateway metadata latency continues
climbing (5414ms at cycle 1099 -> 48134ms at cycle 1102 -> 48573ms at cycle
1105 -> 52965ms at cycle 1108), still under the 60s deadline but worth
watching more closely now that it is within ~7s of the timeout. STATSNZ
`auth:listing` `capability_appeared` (first seen cycle 60) is still present,
unchanged, not re-reported as new. 96 `claude/` branches now exist on
origin (was 95 last run), still above the 20 the skill flags for pruning;
not actioned by this read-only routine.

## 2026-10-25T00:43Z - cycle 1102

**Changed:** ILO `healthy` -> `degraded` (failing: direct metadata, direct json).

**Previous state:** last run (this same branch, cycle 1099, 2026-10-24T18:43Z)
recorded all 12 endpoints healthy, ILO included.

**Cycle saw:** `/api/history?hours=48` shows ILO healthy with empty `failing`
through cycles 1099 (18:01Z), 1100 (20:01Z), and 1101 (22:01Z), then
`degraded` at cycle 1102 (00:01Z, current), with `failing: ['direct metadata:
HTTP 403', 'direct json: HTTP 403']`. Direct data and both gateway checks
(metadata, data) passed at cycle 1102. New as of this cycle; no prior cycles
in the 48h window show this pattern.

**Live recheck:** direct `GET
https://sdmx.ilo.org/rest/dataflow/ILO/DF_GED_XLU1_SEX_HHT_CHL_RT/latest` and
direct `GET
https://sdmx.ilo.org/rest/data/ILO,DF_GED_XLU1_SEX_HHT_CHL_RT/ITA.....?firstNObservations=1`
with `Accept: application/vnd.sdmx.data+json;version=2.0.0` both now return
HTTP 200 - already recovered by the time of this recheck, about 40 minutes
after the cycle ran. Direct data (plain SDMX-ML) also returns 200. A sanity
check against ECB direct also returned 200, ruling out a network-side problem
on this routine's side.

**Classification:** provider-side (`degraded`; gateway metadata and gateway
data both passed, so this is not a `gateway_issue` - nothing in our code is
implicated). Matches the known flapping shape documented for ILO ("HTTP 403
on direct data and json at cycle 32, recovered"), this time hitting metadata
and json instead of data and json.

**History:** single-cycle blip, already resolved. Not new as a failure mode
for this endpoint, but new as of cycle 1102 in this 48h window.

**Recommended action:** none. Treat as resolved; re-open only if ILO direct
403s recur in a later cycle.

**Could not determine:** what triggered the 403 on ILO's side (rate limiting,
bot protection, or a brief maintenance window) - ILO gives no error body to
distinguish these, and the live recheck came too late to catch it in the act.

Other changes checked and found to be known, chronic, non-incidents, not
re-reported: ABS `encoding:structure_xml` Content-Type parameter order
flipped cosmetically again (verdict stayed `ok`, same as every prior
occurrence); STATSNZ `auth:listing` remains `capability_appeared` (open since
cycle 60, no change from last run). ESTAT gateway metadata latency jumped to
48134ms this cycle (from 5414ms last run), still under the 60s deadline and
still `ok`, but worth continued watching since the margin narrowed sharply. 95
`claude/` triage branches still on origin, above the 20-branch pruning
threshold, not actioned by this read-only routine.

## 2026-10-24T18:43Z - cycle 1099

**Changed:** IMF `provider_down` -> `healthy` (recovered).

**Previous state:** last run (this same branch, cycle 1096, 2026-10-24T12:43Z)
recorded IMF `provider_down` since cycle 1094, open item to watch and escalate
if still failing past 24h from onset (by 2026-10-25T08:01Z).

**Cycle saw:** `/api/history?hours=48` shows IMF `provider_down` through cycle
1096 (12:01Z) and `healthy` with empty `failing` from cycle 1097 (14:01Z)
onward, including 1098 (16:01Z) and 1099 (18:01Z, current). Failure window was
1094-1096 (08:01Z-12:01Z), three consecutive cycles, about 6 hours.

**Live recheck:** direct `GET
https://api.imf.org/external/sdmx/2.1/dataflow/IMF.STA/all/latest` now returns
HTTP 200, confirming the recovery the monitor already reported.

**Classification:** provider-side throughout (both gateway and direct paths
failed identically with 503, and both now pass identically) - nothing in our
code caused or fixed this.

**History:** recovered well inside the 24h escalation window set last run (due
2026-10-25T08:01Z). The open item from cycle 1096 is closed; no escalation
needed.

**Recommended action:** none. Close the open item.

**Could not determine:** nothing outstanding on this item - the monitor's own
check and a live recheck agree IMF is healthy now.

Other changes checked and found to be known, chronic, non-incidents, not
re-reported: ABS `encoding:structure_xml` Content-Type parameter order flipped
cosmetically again (verdict stayed `ok`, same as every prior occurrence);
STATSNZ `auth:listing` remains `capability_appeared` (open since cycle 60, no
change from last run). 96 `claude/` triage branches still on origin, above the
20-branch pruning threshold, not actioned by this read-only routine.

## 2026-10-24T12:43Z - cycle 1096

**Changed:** IMF `healthy` -> `provider_down`.

**Previous state:** last run (branch `claude/sleepy-dijkstra-apzuj4`, cycle
1093, 2026-10-24T06:43Z) recorded all 12 endpoints healthy, IMF included.

**Cycle saw:** `/api/history?hours=48` shows IMF healthy with empty `failing`
through cycle 1093 (06:01Z), then `provider_down` starting at cycle 1094
(08:01Z) and continuing through 1095 (10:01Z) and 1096 (12:01Z, current) -
three consecutive cycles, 6 hours. All three cycles show the same failure
list: gateway metadata `Server error '503 Service Unavailable'` from
`https://api.imf.org/external/sdmx/2.1/dataflow/IMF.STA/all/latest`, gateway
data probe error with HTTP 503, direct metadata HTTP 503, direct data HTTP
503.

**Live recheck:** direct `GET
https://api.imf.org/external/sdmx/2.1/dataflow/IMF.STA/all/latest` returned
HTTP 503 with body `no healthy upstream`, matching the cycle exactly. A
simultaneous check against ECB (`data-api.ecb.europa.eu`) returned HTTP 200,
so this is not a network problem on our side - other providers answer fine.

**Classification:** `provider_down` - both the gateway path and the direct
path fail identically, so this is IMF's own infrastructure (the "no healthy
upstream" body suggests a backend/load-balancer problem on IMF's side), not
a gateway bug. Nothing to fix in our code.

**History:** new as of cycle 1094 (2026-10-24T08:01Z). No prior IMF failure
is recorded in this log or in the known-flapping list, so this is a fresh
failure, not a repeat. Not flapping so far - failing continuously since
onset, no recovery cycle in between.

**Recommended action:** watch the next cycle or two; if it clears on its own
this matches the shape of other transient provider outages already logged
(ILO, SPC, UNICEF). If it persists past 24 hours it is worth escalating as a
sustained IMF outage.

**Other checks this run:** `/healthz` 200, `stale: false`, `gateway_up:
true`, no drift. `/api/contracts` `changes` array empty; no assertion
carries `verdict: broken` or `capability_appeared`. All other 11 endpoints
(ABS, BIS, ECB, ESTAT, FBOS, ILO, OECD, SBS, SPC, STATSNZ, UNICEF) healthy
with no status change from the previous run.

**Could not determine:** whether IMF's 503 reflects a scheduled maintenance
window, a deploy, or an unannounced outage - IMF publishes no status page
this routine has access to.

## 2026-10-23T06:43Z - cycle 1081

**Changed:** ILO `gateway_issue` -> `healthy` (resolved).

**Previous state:** last run (branch `claude/sleepy-dijkstra-t7iz49`, cycle
1078, 2026-10-23T00:43Z) recorded ILO `gateway_issue` at cycle 1078: gateway
metadata and gateway data checks hit HTTP 403 from
`https://sdmx.ilo.org/rest/dataflow/ILO/all/latest`, with the direct path and
all 12 contract rows clean the same cycle, and a live recheck 5/5 clean right
after. That run judged it transient (same shape as cycle 32 and the cycle
1066 `references:*` 403 burst, both of which recovered) and recommended
watching the next cycle.

**Cycle saw (this run):** `/api/history?hours=48` for ILO shows
`gateway_issue` only at cycle 1078 (00:01Z); cycles 1079 (02:01Z), 1080
(04:01Z) and 1081 (06:01Z, current) are all `healthy` with an empty `failing`
list. No other endpoint in `series` showed a non-healthy status at any cycle
from 1078 through 1081.

**Live recheck:** `/api/status` at cycle 1081 shows ILO `healthy`, "all checks
passing", gateway metadata 639 ms-class latency, no errors. Confirms the
history series.

**Classification:** provider-side and transient, as predicted -- the 403
cleared on its own within one cycle (by 02:01Z) and has held clean for two
further cycles since. Nothing in our code needed to change.

**History:** new as of cycle 1078, resolved as of cycle 1079; no further
flapping through 1081. Same shape as the ILO entries already logged at cycle
32 and cycle 1066.

**Other checks this run:** `/healthz` 200, `stale: false`, `gateway_up:
true`. `/api/contracts` `changes` array empty; no assertion anywhere in the
matrix carries `verdict: broken`. STATSNZ `auth:listing` still shows
`capability_appeared` (listing succeeds without credentials), unchanged since
cycle 60 and already on record -- not re-alerting on it. ESTAT
`list_dataflows` gateway metadata latency 49993 ms at cycle 1081, in line
with the existing ~49-50s trend and still under the 60s deadline. All 12
`references:*`/`availableconstraint`/`dialect`/`encoding`/`errors` contract
rows across every endpoint matched their known architectural baseline (ILO
`availableconstraint` 500, BIS/ILO/IMF `references:contentconstraint`
`ignored`, etc).

**Recommended action:** none. Treat the cycle-1078 403 as closed.

**Could not determine:** the exact proximate cause of the 403 at ILO's end
(rate limiting vs. transient edge/WAF block); the monitor gives no body or
header detail beyond the error string, and ILO's side is opaque to us here.

## 2026-10-22T00:43Z - cycle 1066

**Changed:** ILO `references:all/children/contentconstraint/descendants/none/parents/parentsandsiblings` ok -> `broken` (all seven `references` contract assertions, 200 -> 403).

**Previous state:** last run (branch `claude/sleepy-dijkstra-0rczj7`, cycle
1063, 2026-10-21T18:43Z) recorded all 12 endpoints healthy with no open
contract breakage.

**Cycle saw:** `/api/contracts` `changes` for cycle 1066 shows every
`references:*` assertion against ILO flipping from `200` to `403`, including
`references:none` which is the baseline probe itself. Latencies were low
(290-410ms), consistent with a fast reject rather than a timeout. The
endpoint's own health checks (gateway metadata/data, direct metadata/data/json)
all stayed `ok: true` at cycle 1066 -- only the dedicated contract probe hit
403s, which is why `/api/history`'s endpoint-status series shows ILO
`healthy` throughout (that series tracks the health checks, not contract
assertions). `/api/status` marks ILO `degraded` for this cycle on the
contract breakage alone.

**Live recheck:** called ILO directly just now with the same shape the probe
uses (`GET
https://sdmx.ilo.org/rest/dataflow/ILO/DF_GED_XLU1_SEX_HHT_CHL_RT/latest?references=<value>&detail=allstubs`,
`Accept: application/vnd.sdmx.structure+xml;version=2.1`) for all seven
`references` values: every one came back `200`, including `references=none`.
The disagreement between the cycle's 403s and this recheck's clean 200s means
transient, not a standing break.

**Classification:** `broken` by the monitor's contract vocabulary for this
cycle, but functionally transient: a burst of seven rapid same-shape requests
against the same ILO dataflow in a few seconds (the `check_references` probe
loop) most plausibly tripped a short-lived Cloudflare rate-limit or bot
protection in front of ILO, rather than ILO withdrawing `references=all`
support. This matters because the gateway's own `get_content_constraints`
tool depends on `?references=all` for ILO (`config.py`'s `single_flow:
"references_all"`, since ILO's `/availableconstraint/` returns 500) -- if
this recurs and holds rather than clearing, it would be a `gateway_issue`-
grade problem for ILO constraint lookups, not just a monitor artifact.

**History:** new as of cycle 1066; no prior cycle in the last 48 hours shows
this. The skill's known-flap list records ILO HTTP 403 on direct data/json at
cycle 32 (recovered), a different check but the same symptom (ILO + 403 +
recovery) and the same plausible Cloudflare-adjacent cause.

**Recommended action:** no code change. Watch the next cycle; if
`references:*` is still `broken` against ILO then, escalate to `gateway_issue`
since that would start affecting `get_content_constraints` for real.

**Could not determine:** whether Cloudflare rate-limiting is in fact the
cause (no response body or `cf-ray` from the failing cycle was captured by
the monitor to compare against this recheck's headers); only inferred from
the request burst shape and the clean live recheck.

## 2026-10-21T06:45Z - cycle 1057

**Changed:** ESTAT healthy -> `gateway_issue` -> healthy (flapped between runs, already resolved).

**Previous state:** last run (branch `claude/sleepy-dijkstra-dagdkk`, cycle
1054, 2026-10-21T00:42Z) recorded all 12 endpoints healthy. Its open items
flagged ESTAT's gateway `list_dataflows` metadata latency climbing toward
the 60s call deadline: 48517ms at cycle 1054, 53824ms at 1051, 54599ms at
1048, 48820ms at 1045.

**Cycle saw:** `/api/history` shows ESTAT `healthy` at cycles 1054 and 1055,
then at cycle 1056 (04:01Z) status `gateway_issue` with the single failing
check `gateway metadata: tool call list_dataflows timed out after 60.0s`.
Cycle 1057 (06:01Z, the newest) is back to `healthy`, with the gateway
metadata check succeeding at 47571ms.

**Live recheck:** called the ESTAT provider directly (`GET
.../dataflow/ESTAT/all/latest?references=none`, the same request
`list_dataflows` makes) just now: HTTP 200 in 28.75s, ~37.7MB payload. The
provider answers fine; the latency is simply large and variable for this
full-catalog listing, consistent with the climbing trend already on watch.

**Classification:** `gateway_issue` by the monitor's vocabulary (direct path
within budget, gateway path exceeded its own deadline), but by cause this is
our own 60s call deadline firing under provider-side load, the same
mechanism already documented for ESTAT (cycles 54-55) as "working as
designed." Not a code bug; the deadline did its job.

**History:** first time this specific trend (climbing toward 60s since at
least cycle 1045) actually crossed the deadline and timed out, rather than
staying just under it. Recovered one cycle later with no further failures
through 1057.

**Recommended action:** keep watching the latency trend; this reporting
threshold exists so a pattern of frequent timeouts (not just one) would be
visible before deciding whether to raise the deadline or otherwise reduce
ESTAT's full-listing cost.

**Could not determine:** why this particular cycle's provider response was
slow enough to cross 60s when the live recheck moments later returned in
28.75s; ordinary provider-side load variance is the likely explanation but
nothing distinguishes it from a one-off blip in the data available here.

Other findings this cycle: none. `/api/contracts` reported zero `changes`.
The one `capability_appeared` row present in the matrix (STATSNZ
`auth:listing`) is the pre-existing one first seen at cycle 60, still open,
not a new change. No `broken` assertions. `stale` is false, `gateway_up` is
true. Branch count: 87 `claude/` branches on origin before this run's push
(will become 88 after), still above the 20 the skill flags for pruning; not
actioned by this read-only routine.

## 2026-10-19T06:44Z - cycle 1033

**Changed:** ILO `degraded` -> healthy (confirmed recovered).

**Previous state:** last run (branch `claude/sleepy-dijkstra-daytkc`, cycle
1030, 2026-10-19T00:44Z) recorded ILO `degraded`, from a one-cycle burst of
`HTTP 403` on the direct json check plus six contract assertions. That run's
live recheck already found the provider answering normally again ~40
minutes later and set a watch condition: if cycle 1031 (due ~02:01Z) read
healthy, treat it as resolved with no further action.

**Cycle saw:** `/api/history` shows ILO `healthy` with no failing checks at
cycles 1031, 1032 and 1033 (02:01Z, 04:01Z, 06:01Z). The `403` at cycle 1030
did not recur on any later cycle.

**Live recheck:** current `/api/contracts` matrix for ILO (cycle 1033) shows
all twelve assertions back to their long-standing baseline: `auth:listing`
`ok`/200, `constraint:availableconstraint` `ok`/500 (the documented
architectural fact, not a failure), `errors:missing_artefact` `ok`/404,
`references:all`/`descendants`/`children`/`none`/`parents`/`parentsandsiblings`
all `ok`/200, `references:contentconstraint` `ignored` (accepted and
silently dropped, as always), `dialect:sdmx3` `ok`/400,
`encoding:structure_xml` `ok`.

**Classification:** confirms the prior run's read -- a transient edge/WAF
block on the monitor's egress IP at ILO, not a provider policy change.
Nothing on our side to fix; no gateway code implicated.

**History:** resolved as of cycle 1031, two cycles ago; stable healthy
since, through cycle 1033. Closing the open item from cycle 1030.

**Recommended action:** none. The watch condition from the cycle 1030 entry
is satisfied; no escalation needed.

**Could not determine:** nothing outstanding on this item; the original
entry's open question (whether the `403` was IP-specific WAF behavior at
ILO or other edge infrastructure) remains unanswered but is now moot since
the condition cleared and has not recurred.

## 2026-10-19T00:44Z - cycle 1030

**Changed:** ILO healthy -> `degraded`.

**Previous state:** last run (branch `claude/sleepy-dijkstra-8z0kvf`, cycle
1027, 2026-10-18T18:42Z) recorded all twelve endpoints `healthy`, ILO
included. `/api/history` confirms ILO `healthy` at cycles 1027, 1028 and
1029 too, with no failing checks in between -> this is new as of cycle 1030,
not a continuation of anything already flagged for ILO.

**Cycle saw (cycle 1030, started 2026-10-19T00:01:22Z):** direct json check
failed with `HTTP 403` (2 attempts). Gateway metadata and gateway data both
`ok: true`; direct metadata and direct data both `ok: true, http_status: 200`.
Only the direct json channel failed on the check side. Separately,
`/api/contracts` recorded six assertions for ILO flipping from their expected
values to `403` and `verdict: broken` in the same cycle: `auth:listing` (was
`200`, now `403`, "provider now demands credentials"), `constraint:availableconstraint`
(was `500`, now `403`), `errors:missing_artefact` (was `404`, now `403`),
`references:all`, `references:contentconstraint`, and `references:descendants`
(all were `200`, now `403`). `dialect:sdmx3` also now reads `403` but keeps
verdict `ok` since `403` and the expected `400` are both non-2xx failure
codes for that check. `encoding:structure_xml` reads `verdict: skipped`
because the `403` pre-empted the encoding judgment. Three other ILO
assertions (`references:children`, `references:none`, `references:parents`,
`references:parentsandsiblings`) stayed `200`/`ok` in the same cycle.

**Live recheck (2026-10-19T00:44Z, roughly 40 minutes after the cycle):**
every one of the six URLs the monitor hit returned the pre-existing expected
result, not `403`: data query with the SDMx-JSON 2.0.0 Accept header -> `200`
with a valid SDMx-JSON payload; plain metadata query -> `200` XML; CSV data
query -> `200` CSV; `?references=all` -> `200`; `?references=contentconstraint`
-> `200`; `/availableconstraint/...` -> `500` ("The method or operation is
not implemented", the documented architectural fact, not a new failure);
missing-artefact lookup -> `404` as expected. Every check that was `403` at
cycle 1030 is back to its baseline value live. This disagreement is
informative: the failure did not persist.

**Classification:** `degraded` per `monitor/derive.py` (mixed: direct
metadata/data ok, direct json failing, gateway unaffected). Whose problem:
provider-side, not a gateway bug -- the gateway path for ILO (which does not
go through the same direct-JSON/contract-probe requests) answered cleanly in
the same cycle, and the live recheck shows the provider serving the normal
responses again minutes later. The shape (a one-cycle burst of `403` across
six unrelated direct-path requests, all clearing on the next check) looks
like a transient edge/WAF block on the monitor's egress IP at ILO, not a
genuine new auth requirement -- `auth:listing`'s own error string ("provider
now demands credentials") is the probe's generic message for any `403`, not
evidence ILO actually changed its auth policy.

**History:** new as of cycle 1030; ILO had been healthy for the preceding
~9 days of cycles checked here (1021-1029) and is not in the skill's known
flapping list for this failure shape.

**Recommended action:** watch the next cycle (due ~02:01Z). If ILO reads
`healthy` there, treat this as a one-off transient block and take no
further action. If `403` recurs on the same or a wider set of ILO checks,
escalate: that would point to ILO actually rolling out credential
requirements rather than a passing block.

**Could not determine:** whether the `403` came from an ILO-side WAF/rate
limit keyed on the monitor's Railway IP specifically, or from some other
edge infrastructure in front of `sdmx.ilo.org`; this session's recheck ran
from a different network than the monitor, so it cannot confirm what the
monitor's own IP would see right now, only that the provider itself is
serving normal responses to *some* clients.

## 2026-10-16T18:43Z - cycle 1003

**Changed:** FBOS healthy -> `provider_down`.

**Previous state:** last run (branch `claude/sleepy-dijkstra-scgpeq`, cycle
1000, 2026-10-16T12:45Z) recorded all twelve endpoints `healthy`, FBOS
included.

**Cycle saw (1001-1003, 2026-10-16T14:01Z through 18:01Z):** `/api/history`
shows FBOS `healthy` at cycle 1001, then `provider_down` at cycles 1002 and
1003, both with the identical failing set: gateway metadata `Error: [Errno -3]
Temporary failure in name resolution`, gateway data `probe status: error;
Network or transport error -- provider unreachable`, and all three direct
checks (metadata, data, json) `ConnectError: [Errno -3] Temporary failure in
name resolution`. All 14 FBOS contract assertions at cycle 1003 read
`verdict: skipped` with the same DNS error, not `broken` -- the probes never
got far enough to evaluate.

**Live recheck (2026-10-16T18:43Z):** `getent hosts
data-sdmx-disseminate.statsfiji.gov.fj` from this session fails to resolve.
A direct HTTPS request through this session's own egress proxy to the same
host returns a `502` on the CONNECT tunnel, which the proxy's own status
endpoint reports ambiguously as "policy denial or upstream failure" -- it
does not confirm a genuine DNS failure the way the monitor's own `Errno -3`
message does. Two other provider hosts (ECB, IMF) tunneled through the same
proxy without trouble in the same minute, so this session's network is not
generally broken; the FBOS host specifically would not connect from here
either way.

**Classification:** `provider_down` per `monitor/derive.py` (metadata failing
on both gateway and direct paths). The specific shape -- name resolution
failure on the monitor's own egress -- is the DNS-failure pattern the skill
already documents for FBOS at cycle 50, which was infrastructure-side there,
not the provider itself being down. This occurrence differs from that one in
duration: cycle 50 cleared within its own cycle, while this one has now held
for two consecutive cycles (4 hours).

**History:** new as of cycle 1002; FBOS was healthy for all 22 prior cycles
in the available 48-hour window (980-1001). No other FBOS DNS failure is on
record since cycle 50.

**Recommended action:** watch the next cycle. If cycle 1004 clears, this
matches the cycle-50 shape just running one cycle longer than usual. If it
is still failing at 1004, the DNS failure has outlasted every precedent on
record for this endpoint and stops being explainable as a transient blip.

**Could not determine:** whether the name resolution failure originates at
the monitor's DNS resolver, at statsfiji.gov.fj's own DNS hosting, or
somewhere between -- this session's own ambiguous proxy response to the same
host neither confirms nor rules out a genuine upstream DNS outage.

**Also in this cycle, not re-reported:** `/api/contracts` `changes` shows one
entry, ABS `encoding:structure_xml` Content-Type parameter order flipping
(charset before version, now version before charset), verdict stays `ok` --
this is the long-standing cosmetic flap already on record and not reported in
detail each time it recurs. STATSNZ `auth:listing` still reads
`capability_appeared`, unchanged since cycle 60 -- also not re-reporting.

## 2026-10-16T12:45Z - cycle 1000

**Changed:** ECB contract assertions `auth:listing` and `references:parents`,
`was: 504` -> `now: 200` in `/api/contracts` `changes`.

**Previous state:** last run (branch `claude/sleepy-dijkstra-w03pzi`, cycle
997, 2026-10-16T06:44Z) recorded all twelve endpoints `healthy`, ECB included,
with no open contract issues for ECB.

**Cycle saw (998-1000, 2026-10-16T08:01Z through 12:01Z):** `/api/history`
shows ECB `healthy` with an empty `failing` list across all three cycles --
the 504 never reached the level of an endpoint-status check, only a contract
probe. By cycle 1000 both assertions read `verdict: ok`, `http_status: 200`.
No endpoint in `/api/status` changed status over this window (all twelve
still `healthy`), and the contracts matrix shows nothing else `broken` or
newly `capability_appeared` (STATSNZ `auth:listing` `capability_appeared` is
the pre-existing, already-open item, unchanged).

**Live recheck (2026-10-16T12:51Z):** direct ECB dataflow listing
(`https://data-api.ecb.europa.eu/service/dataflow/ECB`) -> `200` in 1.0s;
`references=parents` on `EXR/latest` -> `200` in 0.9s. Both match the
monitor's current cycle, so the provider is answering normally right now.

**Classification:** transient, provider-side, already resolved. A single
`504` on two contract probes that cleared by the next cycle, with the
regular health checks never flagging it. This is the same shape as the
flapping already catalogued for other endpoints (SPC 500, UNICEF 503, ILO
403, all single-cycle and self-resolving); recording it here per the skill's
note that ECB flapping is worth tracking given its history (406 episode
through cycle 43).

**History:** first (and only) occurrence of this exact 504 on these two ECB
assertions in the window since cycle 997. No prior ECB contract failures on
record since the 406 era closed.

**Recommended action:** none. Watch for recurrence; a second ECB contract
failure within a few cycles would be news per the skill's own rule that ECB
is no longer a known failure.

**Could not determine:** the exact cycle the 504 first appeared in (998 or
999) -- the `changes` array only carries a was/now pair against the
immediately preceding check, not a timestamp.

## 2026-10-06T06:44Z - cycle 877

**Changed:** ILO `gateway_issue` -> `healthy` (recovery, confirmed clean).

**Previous state:** last run (this same branch, `claude/sleepy-dijkstra-4j1c5m`,
cycle 874, 2026-10-06T00:44Z) had ILO `gateway_issue`: the basic `gateway data`
check failed with `probe status: error; HTTP 403 from provider.`, while direct
metadata/data/json and all 12 contract assertions stayed clean. That entry
flagged cycle 875 to watch for recurrence or widening.

**Cycle saw (875-877, 2026-10-06T02:01Z through 06:01Z):** ILO shows `healthy`
with an empty `failing` list in `/api/history` for all three cycles since the
403 -- no recurrence, and nothing widened to the contract assertions. `/api/status`
at cycle 877 confirms `healthy`, all checks passing, and no `broken` or
`capability_appeared` entries in `/api/contracts` `changes` for this cycle.

**Live recheck (2026-10-06T06:44Z):** direct ILO dataflow listing
(`https://sdmx.ilo.org/rest/dataflow/ILO?detail=allstubs`) -> `200` in 1.9s,
confirming the provider itself is answering normally, consistent with the
monitor's own three clean cycles.

**Classification:** resolved. This matches the single-cycle, self-resolving
shape of every prior ILO 403 episode on record; the one notable difference
from the previous entry (that this 403 landed on the basic check rather than
only contract probes) did not recur or widen, so there is nothing left open
here.

**History:** gateway_issue for exactly one cycle (874), healthy for the three
cycles since (875-877).

**Recommended action:** none. Close the open item from the 874 entry; no
further watch needed unless a 403 recurs.

**Could not determine:** nothing outstanding; this closes the item that was
open after the previous entry.

**Also noted, not separately alerted:** `main` was reported stuck at cycle
850 in the triage-state open items carried into this run; `origin/main` is
now at cycle 874 (matches this branch's own history), so the merge-to-main
step has caught up and that concern is resolved. The count of accumulated
`claude/` triage branches on `origin` is unchanged at 39 (same as recorded at
cycle 874); still worth pruning, not actioned by this read-only routine.


## 2026-10-06T00:44Z - cycle 874

**Changed:** ILO `healthy` -> `gateway_issue` (direct path OK, gateway data
check failing).

**Previous state:** last run (branch `claude/sleepy-dijkstra-sf68us`, cycle
871, 2026-10-05T18:47Z) had ILO healthy. `/api/history` shows ILO healthy and
clean (no `failing` entries) through cycles 851-873, so the break is new
exactly at the latest cycle, 874.

**Cycle saw (874, 2026-10-06T00:01:22+00:00):** gateway metadata, direct
metadata, direct data, and direct json all healthy. Only `gateway data`
failed: `probe status: error; HTTP 403 from provider.` (2 attempts, both
failed). All 12 ILO contract assertions read `ok` this cycle except the
long-standing chronic `references:contentconstraint` (`ignored`, accepted
and silently dropped) -- no contract breakage and no `changes` entries at
all in `/api/contracts` this cycle.

This is notably the inverse of ILO's established failure shape. Every prior
ILO 403 episode on record (cycles 418, 703, 745, 826, 862, and others in this
file) hit the *contract probes* while all five basic checks, including
gateway data, stayed healthy. This is the first time the 403 has landed on
the basic `gateway data` check itself while every contract assertion stayed
clean -- the opposite split from the usual pattern.

**Live recheck (2026-10-06T00:44Z):** direct data
(`https://sdmx.ilo.org/rest/data/ILO,DF_GED_XLU1_SEX_HHT_CHL_RT/ITA.....?firstNObservations=1`)
-> `200` in 1.4s, 23290 bytes. Direct metadata
(`https://sdmx.ilo.org/rest/dataflow/ILO/DF_GED_XLU1_SEX_HHT_CHL_RT/latest`)
-> `200`. The gateway itself (`sdmx-mcp-gateway-production.up.railway.app`)
is outside this environment's allowed network, same as in prior entries, so
the gateway's actual outbound request/response to ILO could not be inspected
directly; only the provider side of the recheck could be confirmed, and it
is clean.

**Classification:** per `monitor/derive.py`, `gateway_issue` (direct path
succeeded, gateway path failed) is attributed to the gateway's own code.
Given ILO's long, well-documented history of intermittent provider-side 403
clusters (always previously scoped to contract probes, never to the basic
checks), and that the live recheck finds the provider itself answering
normally, this reads as the same family of ILO-side intermittent 403 rather
than a new gateway bug -- but it is reported plainly as `gateway_issue`
because that is what the monitor computed, and because this is the first
occurrence where it hit a basic check rather than only contracts, which is
new enough to be worth a cycle of watching rather than dismissing outright.

**History:** new as of cycle 874; healthy for the preceding 23 cycles (851
through 873). No second occurrence yet; this is a single cycle so far.

**Recommended action:** watch cycle 875 for recurrence. If the basic
`gateway data` check fails with 403 again, or if contract assertions start
breaking at the same time as a basic-check failure (a combination not seen
before), escalate: that would mean ILO's provider-side flakiness is
widening in scope, or there is a real gateway-side issue worth investigating
(e.g. a header or retry difference between the gateway's outbound client and
a plain direct GET).

**Could not determine:** whether the 403 the gateway received was genuinely
from ILO's edge/WAF (as all prior ILO 403 episodes have been) or something
specific to the gateway's outbound request for this one probe call, since
the gateway's own outbound traffic could not be inspected from this
environment.


## 2026-10-05T18:47Z - cycle 871

**Changed:** ECB `degraded` -> `healthy` (recovery, confirmed clean).

**Previous state:** last run (branch `claude/sleepy-dijkstra-u5f3go`, cycle
868, 2026-10-05T12:45Z) had ECB `degraded` (direct metadata and direct json
both `ReadTimeout`), with an open item watching for whether direct json kept
failing on its own for 3+ cycles.

**Cycle saw (871, 2026-10-05T18:01:22+00:00):** all five ECB basic checks
healthy, all 12 contract assertions `ok`. `/api/history` shows ECB already
back to healthy at cycle 869 (2026-10-05T14:01:22+00:00) and clean through
cycles 870 and 871, so the recovery happened one cycle after the degraded
reading, before this run even started.

**Live recheck (2026-10-05T18:47Z):** direct metadata
(`https://data-api.ecb.europa.eu/service/dataflow/ECB/all/latest?detail=allstubs`)
-> `200` in 1.18s. Direct json, using the same `application/vnd.sdmx.data+json;
version=1.0.0-wd` Accept header and data path the monitor uses
(`/data/EXR/D.USD.EUR.SP00.A?lastNObservations=1`) -> `200` in 0.89s. Both
channels are genuinely healthy now, not just timing out differently.

**Classification:** provider-side episode, now resolved. No gateway defect
was ever implicated (gateway metadata and gateway data stayed healthy
throughout cycle 868 and after).

**History:** part of ECB's long-running flapping pattern (cycles 669 through
868, see prior entries in this file). This closes out the cycle 868 open
item: direct json did not keep failing for 3+ cycles as that entry was
watching for; it recovered at the very next cycle and has stayed clean for
three cycles running (869, 870, 871).

**Recommended action:** none. Resolved on its own within one cycle, matching
the typical shape of prior ECB episodes.

**Could not determine:** nothing outstanding; both the cycle data and the
live recheck agree this is fully recovered.


## 2026-10-05T12:45Z - cycle 868

**Changed:** ECB `healthy` -> `degraded`.

**Previous state:** last run (branch `claude/sleepy-dijkstra-053b5o`, cycle
865, 2026-10-05T06:53Z) had ECB healthy, and `/api/history` shows it healthy
through cycles 866 and 867 as well.

**Cycle saw (868, 2026-10-05T12:01:22+00:00):** direct metadata and direct
json both failed with `ReadTimeout` after 30s (2 attempts each). Gateway
metadata, gateway data, and direct data (CSV) all passed, and all 12 ECB
contract assertions stayed `ok`.

**Live recheck (2026-10-05T12:45Z):** direct metadata recovered immediately
(`https://data-api.ecb.europa.eu/service/dataflow/ECB/all/latest?detail=allstubs`
-> `200` in 1.2s). Direct json did not recover: the same data query with the
SDMx-JSON `1.0.0-wd` Accept header returned ECB's own branded `504` error
page after ~31s, rather than hanging past our client timeout as it did in
the cycle. The CSV variant of the identical data query answered `200` in
1.2s, and a sanity check against OECD answered normally, which rules out a
network problem on this routine's side. So: metadata was transient, json is
still broken, just with a different symptom.

**Classification:** provider-side (`degraded`). Gateway's own metadata and
data checks were unaffected throughout, so this is not a gateway defect; it
is ECB's own backend being slow or erroring specifically on the SDMx-JSON
content-negotiation path for this data query.

**History:** ECB is one of the most frequently flapping endpoints this
routine has ever tracked (see the many entries in this file from cycle 669
through cycle 858), cycling between `gateway_issue` ("Network or transport
error - provider unreachable" on the gateway's outbound call) and `degraded`
(direct-path `ReadTimeout` on data or json). The most recent prior occurrence
was cycle 858 (`gateway_issue`), clean through cycles 859-867, including the
cycle 865 comparison point from the last run. Cycle 868 is a new occurrence
in that same long-running pattern, with `json` again the channel that stays
slow (also the sole failure at cycle 857).

**Recommended action:** no code change yet; this matches the shape of prior
ECB episodes, most of which resolved within 1-2 cycles without any gateway
change. Worth a closer look if direct json keeps failing for three cycles
running, since "metadata recovers on recheck but json does not" is a
slightly new wrinkle compared to earlier episodes.

**Could not determine:** whether this episode resolves by the next cycle
like most of its predecessors, or marks a step change in ECB's JSON endpoint
reliability. One cycle plus one live recheck is not enough to tell apart.

## 2026-10-04T00:43Z - cycle 850

**Changed:** UNICEF `healthy` -> `degraded`.

**Previous state:** last run (branch `claude/sleepy-dijkstra-4bb2p9`, cycle
847, 2026-10-03T18:44Z) had UNICEF healthy, and `/api/history` shows it
healthy through cycles 848 and 849 as well.

**Cycle saw (850, 2026-10-04T00:01:22+00:00):** gateway data, direct data,
and direct json all failed with `HTTP 429` (`probe status: error; HTTP 429
from provider.` on the gateway side). Gateway metadata and direct metadata
stayed healthy, as did all 14 UNICEF contract assertions. `obs_count` was 0
on the gateway data check and null elsewhere, consistent with the request
being rejected before returning data.

**Live recheck (2026-10-04T00:43Z):** the same direct data URL
(`https://sdmx.data.unicef.org/ws/public/sdmxapi/rest/data/UNICEF,GLOBAL_DATAFLOW/ALB.CME_MRY0T4._T?firstNObservations=1`)
returned `200` with a valid observation in 0.55s, and again in 0.36s three
seconds later. No sign of continued rate limiting at recheck time.

**Classification:** provider-side (`degraded`; both the gateway and direct
paths hit an identical `429` on the same request shape, so this reads as the
provider throttling, not a gateway-specific defect; metadata and all
contract checks were unaffected throughout).

**History:** new shape as of this cycle. UNICEF's prior flaps on record are
an `HTTP 503` whole-provider blip at cycle 2, a `HTTP 404` direct-path "no
data found" flap at cycle 197, and twelve `HTTP 429` episodes (most recently
cycle 766), but every one of those twelve hit a different combination of
checks (gateway data plus both direct checks together, or direct json
alone); none previously left gateway metadata and direct metadata untouched
while also taking gateway data as seen here, so the specific set of three
failing checks is new, though `429` itself is a repeat status for this
provider. Single cycle so far; cycle 851 is not out yet.

**Recommended action:** no action yet. If `429` recurs or persists across
multiple consecutive cycles, that would support the provider having lowered
its rate-limit threshold; this single-cycle blip plus the clean live recheck
is consistent with the same transient throttling UNICEF has shown before.

**Could not determine:** whether this cycle's failure has already cleared
(cycle 851 is not out yet at the time of this read); whether the gateway's
retry/backoff on `429` differs from the direct path's, since both failed
identically here.

## 2026-10-04T00:43Z - cycle 850

**Changed:** ECB `gateway_issue` -> `healthy` (recurrence, already resolved
by the time this run observed it).

**Previous state:** last run (branch `claude/sleepy-dijkstra-4bb2p9`, cycle
847, 2026-10-03T18:44Z) had ECB in `gateway_issue`, the third occurrence of
the "Network or transport error" shape, open as an item to watch for a
fourth occurrence.

**Cycle saw:** `/api/history` shows cycle 848 (2026-10-03T20:01:22Z) healthy,
then cycle 849 (2026-10-03T22:01:22Z) back in `gateway_issue` with the
identical failing check and text as all three prior occurrences: `gateway
data: probe status: error; Network or transport error — provider
unreachable`. Gateway metadata and all three direct checks stayed healthy at
cycle 849, same as every prior occurrence. Cycle 850 (current) is healthy
again.

**Live recheck:** not meaningful for cycle 849 itself since it had already
resolved by the time this run started. As a network sanity check, the
gateway host (`sdmx-mcp-gateway-production.up.railway.app`) is still outside
this environment's allowed network: the agent proxy's CONNECT tunnel returns
`403 Forbidden`, same as every prior ECB episode, so the gateway's outbound
call to ECB still cannot be inspected directly.

**Classification:** `gateway_issue` while active (direct path unaffected
throughout); ours to own, same as the three prior occurrences, though still
no code defect has been pinned down.

**History:** this is the fourth occurrence of this exact "Network or
transport error — provider unreachable" text on ECB's gateway data channel —
the recurrence the cycle 847 report entry was explicitly watching for.
First occurrence: cycles 842-843 (two consecutive cycles, resolved by 844).
Third occurrence: cycle 847 (one cycle, resolved by 848). This fourth
occurrence: cycle 849 only, resolved by 850. Every occurrence so far has
cleared within one to two cycles.

**Recommended action:** per the cycle 847 entry, a fourth occurrence was the
threshold for escalating. It has now recurred four times in about 36 hours,
always isolated to the gateway data check, always clearing within two
cycles at most. Worth investigating the gateway's outbound HTTP client
timeout/retry behavior for ECB's data endpoint specifically, as a
code-change-scope follow-up; not actioned by this read-only routine.

**Could not determine:** the root cause of the transport error, since the
gateway host itself is outside this environment's allowed network and
cannot be queried directly, same limitation as every prior occurrence.

## 2026-10-03T18:44Z - cycle 847

**Changed:** ECB `healthy` -> `gateway_issue`.

**Previous state:** last run (branch `claude/sleepy-dijkstra-pks45h`, cycle
844, 2026-10-03T12:45Z) had all twelve endpoints healthy, with cycles 845 and
846 also healthy per `/api/history`.

**Cycle saw (847, 2026-10-03T18:01:22+00:00):** gateway data check failed
with the same text as the cycle 842-843 episode: `probe status: error;
Network or transport error — provider unreachable`. Gateway metadata and all
three direct checks (metadata, data, json) stayed healthy, so only the
gateway data channel is affected. Only one cycle so far; not yet resolved as
of this read (847 is the latest cycle). `/api/contracts` `changes` is empty.
The only non-`ok` contract row across the matrix is the long-standing
STATSNZ `auth:listing` `capability_appeared` (unchanged, first seen cycle
60).

**Live recheck (2026-10-03T18:44Z):** direct ECB data query
(`https://data-api.ecb.europa.eu/service/data/EXR/D.USD.EUR.SP00.A`) returned
`200` in 1.47s, agreeing with the monitor's direct-path reading. The gateway
host (`sdmx-mcp-gateway-production.up.railway.app`) remains outside this
environment's allowed network (connection refused, exit 56), so the
gateway's outbound request to ECB cannot be inspected directly, same
limitation as every prior ECB episode.

**Classification:** `gateway_issue` (direct path succeeded, gateway path
failed on the data channel only) -> ours to own, though nothing points at a
specific code defect yet: the error text is a transport failure rather than
an HTTP status, and the live recheck of the direct path found no sign of a
broader outage.

**History:** this is the third occurrence of this exact "Network or
transport error — provider unreachable" text on ECB's gateway data channel,
and the recurrence the cycle 844 report entry was explicitly watching for.
First occurrence was cycles 842-843 (two consecutive cycles, resolved by
844). This occurrence is a single cycle so far. Not flapping in the sense of
alternating rapidly; closer to an intermittent recurring fault on the same
code path.

**Recommended action:** if this resolves within the next cycle or two as the
first episode did, no code change is indicated yet. If it spans two or more
consecutive cycles again, or recurs a fourth time, it is worth investigating
the gateway's outbound HTTP client configuration for ECB specifically
(timeout/retry behavior on the data channel), since direct access from
multiple vantage points has now been clean each time this has happened.

**Could not determine:** whether this cycle's failure has already resolved
(cycle 848 is not out yet at the time of this read) or whether it will
extend to a second consecutive cycle as the first episode did; whether the
transport failure originates on the gateway's network path or reflects
something ECB-specific that only the gateway's exact request triggers,
since the gateway host itself cannot be reached from this environment to
inspect the outbound call.

## 2026-10-03T12:45Z - cycle 844

**Changed:** ECB `healthy` -> `gateway_issue` -> `healthy`, flapped entirely
between runs, across two consecutive cycles.

**Previous state:** last run (branch `claude/sleepy-dijkstra-6ftd7k`, cycle
841, 2026-10-03T06:44Z) had all twelve endpoints healthy.

**Cycle saw (842, 2026-10-03T08:01:22+00:00 and 843, 2026-10-03T10:01:22+00:00):**
gateway data check failed both cycles with the same text: `probe status:
error; Network or transport error — provider unreachable`. Gateway metadata
and all three direct checks (metadata, data, json) stayed healthy throughout,
so only the gateway data channel was affected. Resolved by cycle 844
(2026-10-03T12:01:22+00:00): all ECB checks passing again. `/api/contracts`
`changes` is empty at cycle 844, and the only non-`ok` contract row across the
matrix is the long-standing STATSNZ `auth:listing` `capability_appeared`
(unchanged, first seen cycle 60).

**Live recheck (2026-10-03T12:45Z):** first attempt against
`https://data-api.ecb.europa.eu/service/dataflow/ECB` timed out after 30s
with no response (curl exit 28). A second attempt immediately after returned
`200` in 0.77s. In between, other providers (PacificData 200 in under 1s;
OECD and ABS responded, both with their usual 403 without gateway headers)
answered promptly, so this environment's own network was not broadly down;
the ECB timeout looks transient and endpoint-specific, consistent with the
disagreement between the cycle 842-843 readings and this recheck's second
attempt. The gateway host itself
(`sdmx-mcp-gateway-production.up.railway.app`) remains outside this
environment's allowed network, so the gateway's outbound request to ECB
cannot be inspected directly.

**Classification:** `gateway_issue` (direct path succeeded both cycles,
gateway path failed on the data channel only). The error text names a
network/transport failure rather than an HTTP status from the provider,
which is a new shape for this exact ECB flap pattern: distinct from the
cycle 535/539/542 cluster, the cycle 669-670 gateway_issue/degraded episode
(which read `HTTP 504`, not a transport error), the cycle 199 metadata-only
503, the cycle 839 empty-error-body flap, and the references:*/
availableconstraint 504 flaps at cycles 182-183 and 283-286.

**History:** new as of cycle 842; ECB had been healthy for the preceding
cycle (841) and for a long stretch before that (confirmed healthy through
cycle 841 per the prior run). This is only the second ECB episode on record
to span two consecutive cycles, after cycles 669-670; it did not reach a
third.

**Recommended action:** watch for a third cycle or a recurrence of this
exact "Network or transport error" text on ECB or elsewhere; no code change
indicated yet since the live recheck's own first attempt reproduced a
transient timeout against the same provider from this environment.

**Could not determine:** whether the two-cycle gateway data failure was
caused by something transient on the provider side, on the gateway's
outbound path, or shares a root cause with this environment's own transient
ECB timeout on the first recheck attempt; the gateway host's own logs are
not reachable from here to settle it.

## 2026-09-28T18:44Z - cycle 787

**Changed:** OECD `healthy` -> `gateway_issue` -> `healthy`, flapped entirely
between runs. Same shape as the cycle 783 flap reported last run, this time
only two cycles later.

**Previous state:** last run (branch `claude/sleepy-dijkstra-68e8n3`, cycle
784, 2026-09-28T12:44Z) had all twelve endpoints healthy after OECD's first
occurrence of this shape resolved.

**Cycle saw (785, 2026-09-28T14:01:22+00:00):** gateway data check failed:
`probe status: error; HTTP 500 from provider.` Direct metadata, direct data,
direct json, and gateway metadata all stayed healthy in the same cycle, so
only the gateway data channel was affected, identical to cycle 783. Resolved
by cycle 786 (2026-09-28T16:01:22+00:00): all OECD checks passing again, and
confirmed still healthy at cycle 787 (2026-09-28T18:01:22+00:00). No
`broken` or `capability_appeared` contract rows for OECD; `/api/contracts`
`changes` is empty across this window.

**Live recheck (2026-09-28T18:44Z):** direct data query
(`/data/OECD.SDD.TPS,DSD_PRICES@DF_PRICES_HICP/FRA.M......?firstNObservations=1`)
against `https://sdmx.oecd.org/public/rest` returned `200` in under a second,
agreeing with the monitor's cycle 786-787 recovery. Also hit ECB directly as
a network sanity check (200), so the resolved state is not an artifact of
this environment's own connectivity.

**Classification:** `gateway_issue` (direct path succeeded, gateway path
failed on the data channel), same as cycle 783. The gateway relayed a
provider-side 500 while the direct probe succeeded, so this reads as OECD
returning a transient 500 on the specific request the gateway sent, not a
gateway logic bug a recheck can confirm either way; the gateway host
(`sdmx-mcp-gateway-production.up.railway.app`) remains outside this
environment's allowed network.

**History:** second occurrence of this exact gateway-data-only `HTTP 500`
shape, and the first time it has recurred within a single run's window (783
and 785 are only two cycles / 4 hours apart, versus 783 being a brand-new
shape with no precedent). Every other OECD episode on record (cycles
290-292 `403`, cycle 566 direct-data-only `ReadTimeout`, cycle 735 direct
data+json `500`) is still distinct from this one. Both occurrences of this
shape self-resolved within one cycle.

**Recommended action:** none yet; still self-resolving within one cycle each
time. Escalate if a third occurrence appears, or if any future episode spans
more than one cycle, since two occurrences 4 hours apart is closer together
than any other OECD shape has repeated.

**Could not determine:** the provider-side cause of the `HTTP 500` (OECD
gives no detail in the response body); whether the gateway's own request to
OECD differs in any way from the direct probe's request, since the gateway
cannot be reached directly from this environment to inspect it.

## 2026-09-28T12:44Z - cycle 784

**Changed:** OECD `healthy` -> `gateway_issue` -> `healthy`, flapped entirely
between runs.

**Previous state:** the last state found (branch `claude/sleepy-dijkstra-57gjcf`,
cycle 781, 2026-09-28T06:01:22Z) had all twelve endpoints healthy. Note that
`main` itself only carries report entries through cycle 751 (PR #242); the
state file for cycle 781 was recovered from an unmerged run branch per the
state-discovery step, so cycles 752-781 have no report entries here even
though nothing in that range affected this comparison (all twelve endpoints
were healthy at 781, matching this run's baseline).

**Cycle saw (783, 2026-09-28T10:01:22+00:00):** gateway data check failed:
`probe status: error; HTTP 500 from provider.` Direct metadata, direct data,
direct json, and gateway metadata all stayed healthy in the same cycle, so
only the gateway data channel was affected. Resolved by cycle 784
(2026-09-28T12:01:22+00:00): all OECD checks passing again, no `broken` or
`informational` contract rows for OECD.

**Live recheck (2026-09-28T12:44Z):** direct data query
(`/data/OECD.SDD.TPS,DSD_PRICES@DF_PRICES_HICP/FRA.M......?firstNObservations=1`)
against `https://sdmx.oecd.org/public/rest` returned `200` with a normal
`GenericData` payload (26s, on the slow side but successful), agreeing with
the monitor's cycle 784 recovery.

**Classification:** `gateway_issue` at cycle 783 (direct path succeeded,
gateway path failed on the data channel). By the monitor's own vocabulary
this is ours to account for, but the failure text itself says "HTTP 500 from
provider", meaning the gateway relayed a provider-side 500 rather than
failing on its own logic; the concurrent direct-path success shows OECD was
not down wholesale at that moment, so this reads as OECD returning a
transient 500 specifically on the request the gateway happened to send, not
a bug in gateway code that a recheck can confirm either way, since the
gateway host (`sdmx-mcp-gateway-production.up.railway.app`) is outside this
environment's allowed network.

**History:** new shape for OECD. Distinct from the three prior OECD episodes
on record: the cycles 290-292 `gateway_issue` HTTP 403 episode (both gateway
checks, not just data), the cycle 566 direct-data-only `ReadTimeout` flap,
and the cycle 735 direct data+json `HTTP 500` flap (that one left both
gateway checks healthy; this one is the mirror image). First `gateway_issue`
recurrence since cycles 290-292, and the first time it has shown as `HTTP
500` rather than `403`. Self-resolved within one cycle, consistent with
every prior OECD episode.

**Recommended action:** none, already resolved. Add to the open-items watch
list as a fourth distinct OECD failure shape; escalate if this specific
gateway-data-only `HTTP 500` combination recurs or if a future episode spans
more than one cycle.

**Could not determine:** the provider-side cause of the `HTTP 500` (OECD
gives no detail in the response body); whether the gateway's own request
differed in any way from the direct probe's request, since the gateway
cannot be reached directly from this environment to inspect it.

## 2026-09-25T18:43Z - cycle 751

**Changed:** two things, both already resolved by the time of this run.

1. FBOS `gateway_issue` (flagged in the cycle 748 entry) -> `healthy`.
2. ESTAT healthy -> `gateway_issue` -> `healthy`, a new flap that started
   and resolved entirely between runs.

**Cycle saw:**
- Cycle 748 (2026-09-25T12:01:22Z): FBOS gateway metadata failed with the
  empty `Error: ` body (already reported last run).
- Cycle 749 (2026-09-25T14:01:22Z): FBOS fully healthy again (gateway
  metadata 6513ms, gateway data 4314ms, all three direct checks passing).
  Same cycle, ESTAT gateway metadata failed: `tool call list_dataflows
  timed out after 60.0s`, 2 attempts. ESTAT gateway data and all direct
  checks (metadata, data) stayed healthy; direct json is permanently
  skipped for ESTAT (Eurostat returns 406 for SDMx-JSON, not a failure).
- Cycles 750-751: all twelve endpoints healthy, ESTAT included. No other
  endpoint changed status across 749-751. `/api/contracts` `changes` is
  empty; the only non-`ok` verdict anywhere is the long-standing STATSNZ
  `auth:listing` `capability_appeared` (open since cycle 60, unchanged, not
  a new event). `stale` false, `gateway_up` true throughout.

**Live recheck:** re-hit `/healthz` and `/api/status` directly (200, cycle
751, all healthy) and tried the gateway host directly
(`sdmx-mcp-gateway-production.up.railway.app`); still not in this
environment's allowed network list, connection fails with no HTTP
response, same as the cycle 748 entry. No live recheck of the FBOS or
ESTAT gateway paths was possible from here, but both already show two and
one consecutive healthy cycles respectively in the monitor's own data.

**Classification:**
- FBOS: was `gateway_issue` (ours per `monitor/derive.py`), now resolved.
  Consistent with the ABS-style empty-error-body pattern, first time on
  FBOS, resolved within one cycle exactly as all fifteen ABS occurrences
  have.
- ESTAT: `gateway_issue` (direct path OK, gateway path failing) -> ours,
  but this specific shape (`list_dataflows` timing out at the monitor's
  own 60s deadline) is the long-documented, expected pattern: "our own
  call deadline firing, working as designed." This is the 36th recorded
  occurrence (35th was cycle 739, resolved by 740).

**History:** both new-since-last-run events, both already closed. FBOS
gateway_issue lasted exactly one cycle (748 only). ESTAT gateway_issue
lasted exactly one cycle (749 only).

**Recommended action:** none. Both match well-established, self-resolving
patterns; no code change needed from this read-only routine. Continue
watching for a FBOS empty-error recurrence (to tell whether it is the same
underlying bug as the ABS pattern) and for a 37th ESTAT timeout occurrence.

**Could not determine:** whether the FBOS empty-error-body flap shares a
root cause with the ABS pattern; the gateway was not reachable from this
session to inspect either failure directly.

## 2026-09-25T12:42Z - cycle 748

**Changed:** FBOS healthy -> `gateway_issue` (first occurrence for this
endpoint of this specific shape; FBOS's only prior incident was a DNS
resolution flap at cycle 50).

**Cycle saw (748, 2026-09-25T12:01:22Z):** gateway metadata check failed
with `Error: ` (empty message after the prefix), latency 32291ms, 2
attempts. Gateway data check on FBOS succeeded (2925ms, 5105 observations).
All three direct-path checks (metadata, data, json) succeeded (200,
1306ms/406ms/534ms). All 14 FBOS contract rows read `ok`. No other endpoint
changed status across cycles 746-748, and `/api/contracts` `changes` is
empty. `stale` false, `gateway_up` true.

**Live recheck:** could not independently probe the gateway path. The
gateway host (`sdmx-mcp-gateway-production.up.railway.app`) is not in this
environment's allowed network list, so a direct MCP call to `list_dataflows`
for FBOS was not possible from here (connection failed, no HTTP response).
Re-polled `/api/status` a few minutes later: still cycle 748, FBOS still
reads `gateway_issue`, so this is not a within-session flap that already
cleared.

**Classification:** `gateway_issue` (direct path OK, gateway path failing)
-> ours, per `monitor/derive.py`. The failing check is `gateway` / `metadata`,
i.e. the `list_dataflows` MCP tool call with `fresh=True` in
`monitor/checks_gateway.py:gateway_metadata_check`.

**History:** new as of cycle 748; FBOS was healthy for at least the
preceding 23 cycles (back to 725, the start of this 48h window).

**Recommended action:** watch one more cycle. The empty `Error: ` message
and ~32s latency closely resemble the long-running "ABS gateway metadata
empty-error-body flap" pattern already on record (fifteen occurrences, all
resolved within one cycle, root cause flagged as a code-change-scope fix to
`GatewayError`/`next_step` in `monitor/checks_gateway.py`), but this is the
first time that shape has been seen on FBOS rather than ABS.

**Could not determine:** whether this is the same underlying bug as the ABS
empty-error-body pattern reappearing on a different endpoint, or an
unrelated fresh failure that happens to produce the same empty-message
shape; the gateway itself was not reachable from this session to inspect
further.

## 2026-09-25T06:43Z - cycle 745

**Changed:** both endpoints flagged in the cycle 742 entry recovered: ABS
`gateway_issue` -> `healthy`, ILO `degraded` -> `healthy`. No new problem
this run.

**Cycle saw (745, 2026-09-25T06:01:22Z):** all twelve endpoints healthy, no
`broken` contract rows anywhere, `/api/contracts` `changes` array empty,
`stale` false, `gateway_up` true. Checked `/api/cycle/743` and
`/api/cycle/744` directly (not just the derived history series) to see when
the recovery actually happened: both ABS and ILO already read fully
healthy with no broken contract rows at cycle 743
(2026-09-25T02:01:22Z), the very next cycle after the flap, and stayed
clean through 744 and 745.

**Live recheck (2026-09-25T06:43Z), ILO:**
- `GET /availableconstraint/DF_GED_XLU1_SEX_HHT_CHL_RT/all/all/all` -> `500`,
  back to ILO's normal documented baseline for this assertion (expected
  `500`, not `200`; the cycle 742 flap was `403`).
- `GET /dataflow/ILO/NONEXISTENT_XYZ_2026/latest` -> `404`, expected
  baseline.
- `GET /structure/dataflow/ILO/DF_GED_XLU1_SEX_HHT_CHL_RT/latest` -> `400`,
  expected baseline.

All three confirm ILO's contract probes are fully back to normal. No
separate live recheck attempted for ABS's gateway metadata check: the
failing check runs through this repository's own MCP gateway, not a
plain HTTP endpoint this routine can curl directly, and three consecutive
clean cycles (743, 744, 745) from the monitor itself is the same strength
of evidence the fourteen prior ABS occurrences were closed on.

**Classification:** both closures confirm the cycle 742 entry's own
classification: ABS was `gateway_issue` (ours, empty-error-body flap,
fifteenth occurrence, no code fix in scope for this routine) and ILO was
`degraded` (theirs, contract-only 403 on two assertions, nothing to fix in
our code). Neither reopened.

**History:** ABS's empty-error-body flap has now resolved within one cycle
on all fifteen occurrences to date. ILO's `constraint:availableconstraint`
+ `errors:missing_artefact` paired-403 shape has one occurrence on record
(cycle 742, resolved by 743); no second occurrence yet, so the open item
stays open for a future recurrence.

**Recommended action:** none. Keep watching for a second occurrence of the
ILO paired-403 shape and a sixteenth ABS empty-error-body occurrence, per
the existing open items.

**Could not determine:** the provider-side cause of either the ABS empty
gateway-metadata error or ILO's transient `403` on `availableconstraint`,
consistent with every prior occurrence of both patterns.

## 2026-09-25T00:44Z - cycle 742

**Changed:** three endpoints moved since the last run (cycle 739):
ESTAT `gateway_issue` -> `healthy` (resolved), ABS `healthy` ->
`gateway_issue` (new), ILO `healthy` -> `degraded` (new, contract-only).

**Cycle saw (742, 2026-09-25T00:01:22Z):**
- ESTAT: all checks passing, no `broken`/`informational` contract rows.
  This closes out the cycle 739 entry (gateway metadata `list_dataflows`
  timeout), resolved by cycle 740 at the latest and confirmed healthy
  through 740, 741, and 742.
- ABS: gateway metadata failed with `Error: ` (empty body, 2 attempts,
  34.2s). Gateway data and all three direct checks (metadata, data, json)
  stayed healthy (`200`). No `broken` contract rows for ABS; the only
  `/api/contracts` `changes` entry for ABS this cycle is the known cosmetic
  `encoding:structure_xml` Content-Type parameter-order flap (verdict
  stayed `ok`, not re-reported per standing guidance).
- ILO: all five basic checks passing (gateway metadata/data, direct
  metadata/data/json). Two contract assertions flipped to `broken` in
  `/api/contracts` `changes`: `constraint:availableconstraint` (expected
  `500`, observed `403`) and `errors:missing_artefact` (expected `404`,
  observed `403`). A third assertion, `dialect:sdmx3`, also observed `403`
  instead of its usual `400`, but that assertion only ever grades
  `capability_appeared` (on `200`) or `ok` (anything else), so it stayed
  `ok`. All seven `references:*` assertions and `auth:listing` stayed
  `ok`/`ignored`, unaffected.

**Live recheck (2026-09-25T00:44Z), ILO:**
- `GET /availableconstraint/DF_GED_XLU1_SEX_HHT_CHL_RT/all/all/all` ->
  still `403`, unresolved.
- `GET /dataflow/ILO/NONEXISTENT_XYZ_2026/latest` -> `404`, already back to
  the expected baseline.
- `GET /structure/dataflow/ILO/DF_GED_XLU1_SEX_HHT_CHL_RT/latest` -> `400`,
  already back to the expected baseline.

So of the three URLs that read `403` in the cycle-742 snapshot, two had
already recovered by the time of this recheck roughly 40 minutes later;
only `availableconstraint` is still `403`. Disagreement between the cycle
snapshot and the live recheck on two of three URLs points to transient
flakiness, not a durable change.

**Network sanity:** ECB and OECD direct endpoints both answered `200`
promptly at recheck time. Only ILO's contract probes were affected; the
network this routine runs on is not implicated.

**Classification:**
- ESTAT: resolved instance of the long-documented `list_dataflows` timeout
  pattern (ours, working as designed). No action.
- ABS: `gateway_issue` (ours), matching the long-documented empty-error-body
  flap on ABS gateway metadata. The empty error message itself remains an
  open, code-change-scope fix in `monitor/checks_gateway.py`.
- ILO: `degraded` per `monitor/derive.py` (contract broken, all five basic
  checks passing) -> theirs, nothing to fix in our code. This is a new
  shape: the documented ILO "contract-only blanket 403" pattern (cycles 418
  and 490-493) hit the seven `references:*` assertions while
  `constraint:availableconstraint` and `errors:missing_artefact` stayed
  `ok`; this cycle is the mirror image, hitting exactly those two
  assertions (plus the always-`ok` `dialect:sdmx3`) while every
  `references:*` assertion stayed clean. Consistent with ILO's
  long-documented Cloudflare/WAF-style flakiness rather than a durable
  behavior change, especially given two of the three URLs already recovered
  on live recheck.

**History:**
- ESTAT: this closes the thirty-fifth occurrence of the `list_dataflows`
  timeout pattern opened at cycle 739, resolved within one to two cycles,
  consistent with all 34 prior occurrences.
- ABS: fifteenth occurrence of the empty-error-body flap (fourteenth was
  cycle 654, resolved by 655). Every occurrence to date has resolved within
  one cycle.
- ILO: first occurrence of this specific two-assertion combination
  (`constraint:availableconstraint` + `errors:missing_artefact` broken,
  `references:*` untouched). Distinct from the cycle 226 blanket-403 (eight
  assertions plus both gateway basic checks), the cycle 418/490-493
  contract-only blanket-403 (all seven `references:*` assertions, this pair
  unaffected), and the cycle 703 standalone `references:contentconstraint`
  403 flap (a different single assertion).

**Recommended action:** watch cycle 743 for all three. Expect ABS and ILO
to self-resolve within one to two cycles based on every prior occurrence of
their respective known failure families; escalate ILO for real only if this
exact two-assertion combination recurs or persists past one cycle, since it
is a new shape without precedent yet.

**Could not determine:** the provider-side cause of ILO's `403` on
`availableconstraint` (still open at recheck time), or why it selected
exactly these two assertions plus the always-`ok` `dialect:sdmx3` while
leaving `references:*` untouched; also could not determine the root cause
of ABS's empty gateway-metadata error body, as with all fourteen prior
occurrences.

## 2026-09-24T18:43Z - cycle 739

**Changed:** ESTAT `healthy` -> `gateway_issue`

**Cycle saw (739, 2026-09-24T18:01:22+00:00):** gateway metadata check
failed with `tool call list_dataflows timed out after 60.0s` (2 attempts).
Gateway data, direct metadata, and direct data all stayed healthy (`200`).
Direct json is permanently skipped for ESTAT (provider does not serve
SDMx-JSON). No `broken` or `capability_appeared` contract rows for ESTAT
this cycle.

**Live recheck (2026-09-24T18:43Z):** fetched
`GET /dataflow/ESTAT/all/latest` directly against
`https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1` (the same
listing `list_dataflows` retrieves). It returned `200` in 26.3s with a
37.5 MB body. Direct path works but is heavy and slow right now, which is
consistent with the gateway's `list_dataflows` call (download + parse)
occasionally exceeding its 60s deadline under load.

**Classification:** `gateway_issue` (direct path OK, gateway path
failing) — nominally ours, but this is the standing, already-diagnosed
`list_dataflows` timeout: our own call deadline firing against a very
large ESTAT dataflow listing, working as designed rather than a new bug.

**History:** thirty-fifth occurrence of this exact pattern. Endpoint was
healthy for the nine preceding cycles (730-738, since 2026-09-24T00:01Z).
Every prior occurrence (most recently the thirty-fourth, cycles 709-710,
and the thirty-third, cycle 702) self-resolved within one to two cycles;
the longest episode on record (the twenty-ninth) ran 5 cycles. This run
cannot confirm resolution yet since cycle 739 is the current cycle.

**Recommended action:** watch the next cycle (740, expected ~20:01Z) to
confirm self-resolution, consistent with all 34 prior occurrences. The
standing recommendation (raise the deadline, stream the listing, or cache
the parsed result in `monitor/checks_gateway.py`) remains open as a
code-change-scope fix, not actioned by this read-only routine.

**Could not determine:** whether cycle 740 resolves this occurrence
(not yet run at the time of this report).

**Other observations, not separately reported:** two Content-Type
parameter-order flaps in `/api/contracts` `changes` (ILO and SBS,
`encoding:structure_xml`, verdict stayed `ok`) — the known cosmetic
charset/version-ordering flap, not re-reported per standing guidance.
`STATSNZ auth:listing` remains `capability_appeared` (open since cycle 60,
unchanged this cycle).

## 2026-09-24T12:43Z - cycle 736

**Changed:** OECD `healthy` -> `degraded` -> `healthy` (flapped between runs)

**Cycle saw (735, 2026-09-24T10:01:22+00:00):** direct data and direct json
both failing with `HTTP 500`. Direct metadata and all gateway checks
(metadata, data) stayed healthy throughout, so this was a mixed/partial
failure, not a whole-provider outage. Resolved by cycle 736
(2026-09-24T12:01:22+00:00): all OECD checks passing again, no `broken` or
`informational` contract rows for OECD.

**Live recheck (2026-09-24T12:43Z):** direct data query
(`/data/OECD.SDD.TPS,DSD_PRICES@DF_PRICES_HICP/FRA.M......?firstNObservations=1`)
returned `200` with a normal `GenericData` payload, confirming the cycle
736 result. Live recheck agrees with the monitor: OECD is currently
healthy.

**Classification:** `degraded` at cycle 735 (some checks failing, mixed).
Direct data/json failing while direct metadata and both gateway checks
stayed healthy points at a transient provider-side HTTP 500 on OECD's data
endpoint specifically, not a gateway bug: the gateway's own data check
passed in the same cycle. Nothing to fix in our code.

**History:** new shape. Distinct from the two OECD episodes already on
record: the cycles 290-292 `gateway_issue` HTTP 403 episode, and the
cycle 566 direct-data-only `ReadTimeout` flap (resolved by 567, still
clean through cycle 703). This is the first time OECD has shown a direct
data+json `HTTP 500` combination, and the first OECD flap to hit `json` as
well as `data`. Self-resolved within one cycle, consistent with every
prior OECD episode.

**Recommended action:** none, already resolved. Add to the open-items
watch list as a fourth distinct OECD failure shape; escalate if this
specific combination (direct data+json HTTP 500) recurs or if a future
episode spans more than one cycle.

**Could not determine:** the provider-side cause of the HTTP 500 (OECD
gives no detail in the response body); this is expected, since checking
that would require asking OECD directly, which is outside what this
routine can observe.

## 2026-09-23T06:42Z - cycle 721

**Changed:** UNICEF `degraded` -> `healthy`

**Cycle saw (721, 2026-09-23T06:01:22+00:00):** all UNICEF checks passing,
no `broken` or `informational` contract rows. `stale: false`,
`gateway_up: true`, `drift: []`.

**History since last run (719, 720, 721):** cycle 719 (02:01Z) already came
back healthy, and cycles 719, 720, 721 are three consecutive clean cycles.
No other endpoint changed status across 719-721; all eleven other
endpoints stayed healthy throughout. Contracts `changes` array showed one
entry, ILO `encoding:structure_xml` Content-Type parameter-order swap,
verdict stayed `ok`; documented cosmetic flap, not re-reported. `STATSNZ
auth:listing` stayed `capability_appeared`, unchanged since cycle 60, not
re-reported.

**Classification:** confirms resolution of the eleventh UNICEF HTTP 429
occurrence reported in the previous entry (cycle 718). Matches every prior
occurrence of this shape: self-resolved within one cycle.

**Recommended action:** none. Close this open item; watch for a twelfth
occurrence.

**Could not determine:** nothing outstanding. This entry closes the
"confirm resolved once cycle 719 or 720 comes back healthy" question left
open in the previous entry.

## 2026-09-23T00:42Z - cycle 718

**Changed:** UNICEF `healthy` -> `degraded`

**Cycle saw (718, 2026-09-23T00:01:22+00:00):** gateway metadata and direct
metadata both healthy. Gateway data failed with `probe status: error; HTTP
429 from provider.`, direct data failed with `HTTP 429`, direct json failed
with `HTTP 429`. `stale: false`, `gateway_up: true`, `drift: []`.

**History since last run (716, 717, 718):** cycles 716 and 717 were healthy
on every endpoint. Only cycle 718 shows a change, and only UNICEF is
affected; all eleven other endpoints stayed healthy through 718. Contracts
`changes` array showed one entry, ILO `encoding:structure_xml`
Content-Type parameter-order swap, verdict stayed `ok`; this is the
documented cosmetic flap and is not re-reported. `STATSNZ auth:listing`
stayed `capability_appeared`, unchanged since cycle 60, not re-reported.

**Live recheck:** direct data path
(`/data/UNICEF,GLOBAL_DATAFLOW/ALB.CME_MRY0T4._T?firstNObservations=1`)
returned HTTP 200 with a normal `StructureSpecificData` payload just now.
Disagrees with the cycle's HTTP 429 reading, consistent with transient
provider-side rate limiting rather than a lasting outage.

**Classification:** provider-side. Metadata succeeded on both gateway and
direct paths in the same cycle, only the data checks hit 429 on both
paths, so this is not a gateway bug; matches the standing UNICEF HTTP 429
flap pattern (open_items: ten prior occurrences, cycles 126, 178, 262, 305,
346, 430, 514, 598, each resolved within one cycle). This is the eleventh
occurrence.

**Recommended action:** none. Every prior occurrence of this exact shape
self-resolved within one cycle, and the live recheck already shows 200.
Watch for a twelfth occurrence.

**Could not determine:** nothing outstanding; live recheck already shows
recovery, but the monitor's own next cycle (720, ~02:01Z) has not run yet
to confirm two consecutive healthy cycles.

## 2026-09-22T12:43Z - cycle 712

**Changed:** ESTAT `gateway_issue` -> `healthy`

**Cycle saw (712, 2026-09-22T12:01:22Z):** all ESTAT checks passing, no
`broken` or `informational` contract rows. `stale: false`, `gateway_up: true`,
`drift: []`.

**History since last run:** cycle 709 (2026-09-22T06:01:22Z) showed the
`gateway metadata: tool call list_dataflows timed out after 60.0s` failure
reported in the previous entry below. Cycle 710 (08:01Z) already came back
healthy, and cycles 710, 711, 712 are three consecutive clean cycles. No
other endpoint changed status across 709-712. Contract changes array showed
one entry, ABS `encoding:structure_xml` Content-Type parameter-order swap,
verdict stayed `ok`; this is the documented cosmetic flap and is not
re-reported.

**Classification:** provider-side, matches the standing ESTAT
`list_dataflows` timeout pattern (our own 60s call deadline firing, working
as designed). This is the thirty-fourth recorded occurrence, now confirmed
resolved after one cycle, in line with every occurrence except the
twenty-ninth (5 cycles).

**Live recheck:** not performed separately; three consecutive healthy cycles
from the monitor itself (710, 711, 712) are stronger evidence of recovery
than a single ad hoc recheck from here.

**Recommended action:** none beyond the standing, already-open
recommendation (raise the deadline, stream the listing, or cache the parsed
result in `monitor/checks_gateway.py`). Not actioned by this read-only
routine.

**Could not determine:** nothing outstanding; this occurrence is closed.

## 2026-09-22T06:43Z - cycle 709

**Changed:** ESTAT `healthy` -> `gateway_issue`

**Cycle saw (709, 2026-09-22T06:01:22Z):** gateway metadata failing with
`tool call list_dataflows timed out after 60.0s` (2 attempts). Gateway data
and all three direct checks (metadata, data; json skipped, Eurostat does not
serve SDMx-JSON) passed. Healthy at cycles 706, 707, 708. `stale: false`,
`gateway_up: true`, `drift: []`. No other endpoint changed status across
706-709, and a full row-by-row diff of every contract verdict between cycle
706 and cycle 709 across all 12 endpoints found no change (the one entry in
`/api/contracts` `changes`, ILO `encoding:structure_xml` Content-Type
parameter order, is the already-documented cosmetic flap and its verdict
stayed `ok`).

**Live recheck (06:43Z):** direct GET of
`https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/dataflow/ESTAT/all/latest`
took 26.3s for a 37.6 MB payload, HTTP 200. Same shape as every prior
occurrence: the raw fetch alone sits close to the gateway's 60s deadline
before the gateway's own parsing is added on top. A parallel check against
ECB responded in under 1s, so the network this routine runs on is not the
problem.

**Classification:** `gateway_issue`, i.e. ours, not the provider's. Matches
the long-documented ESTAT `list_dataflows` timeout pattern: the gateway's
own 60s call deadline firing under a large listing response.

**History:** thirty-fourth occurrence of this pattern. Thirty-third
occurrence started cycle 702, resolved by cycle 703. No cycle 710 exists yet
at the time of this run (next cycle expected ~08:01Z), so this occurrence is
not yet confirmed resolved.

**Recommended action:** none beyond watching for cycle 710 to confirm
recovery. The standing code-change-scope recommendation (raise the
deadline, stream the listing, or cache the parsed result in
`monitor/checks_gateway.py`) remains open and unactioned by this read-only
routine.

**Could not determine:** whether cycle 709's occurrence has already
recovered, since no later cycle exists yet.

## 2026-09-21T18:45Z - cycle 703

**Changed:** ILO `healthy` -> `degraded` (contract `references:contentconstraint`
`ok` -> `broken`, cycle 703). Also, between this run and the last: ESTAT
`healthy` -> `gateway_issue` at cycle 702, recovered by cycle 703.

**Cycle saw (703, 2026-09-21T18:01:22Z):** all five ILO basic checks passing
(gateway metadata/data, direct metadata/data/json all healthy). The
`references:contentconstraint` contract assertion, which read `ok` (the
byte-size-heuristic reclassification reported at cycle 700) at cycles
700-702, this time got `expected 200, observed 403` and was classified
`broken`. This is the sole entry in `/api/contracts` `changes` for this run;
a full diff of every contract row across all 12 endpoints between cycle 700
and cycle 703 (not just the `changes` array, which only diffs `observed`)
found no other assertion moved.

**Cycle saw (702, 2026-09-21T16:01:22Z):** ESTAT `gateway metadata: tool
call list_dataflows timed out after 60.0s`, the single failing check;
gateway data and all three direct checks passed. Recovered by cycle 703
(gateway metadata succeeded in 26.4s). `stale: false`, `gateway_up: true`,
`drift: []` at every cycle in this window.

**Live recheck (18:44Z-18:45Z):**
- ILO: a direct GET of
  `https://sdmx.ilo.org/rest/dataflow/ILO/DF_GED_XLU1_SEX_HHT_CHL_RT/latest?references=contentconstraint&detail=allstubs`
  returned HTTP 200, 1973 bytes, matching a same-window `references=none`
  fetch byte-for-byte apart from the volatile `message:ID`/`message:Prepared`
  fields. The 403 the monitor saw at cycle 703 is already gone; the response
  matches the documented `ignored` (accepted-but-dropped) baseline, not a
  durable change.
- ESTAT: two direct GETs of
  `https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/dataflow/ESTAT/all/latest`
  took over 65s (truncated by a 65s client timeout) and 26.6s respectively
  for a 25-38 MB payload. Same shape as every prior occurrence: near or over
  the gateway's 60s deadline on the raw fetch alone, before the gateway's own
  parsing is added on top.

**Classification:**
- ILO: `degraded` per `monitor/derive.py` (contract broken, basic checks all
  passing). The live recheck disagrees with the cycle-703 observation,
  pointing to transient flakiness on ILO's side (consistent with ILO's
  long-documented Cloudflare/WAF flakiness) rather than a durable behavior
  change.
- ESTAT: `gateway_issue`, i.e. ours, not the provider's. Matches the
  long-documented "ESTAT `list_dataflows` timeout pattern": our own 60s call
  deadline firing under a slow/large listing response, not a provider fault.

**History:**
- ILO: this assertion has read `broken` twice before: cycle 274 (`500`,
  resolved by cycle 275) and the blanket-403 episode at cycle 226 (`403` as
  part of an eight-assertion block, not a standalone flap). Cycle 703 is the
  first standalone `403`-only flap on this assertion since cycle 226, and the
  third overall `broken` reading on it. No recurrence yet as of this run (no
  cycle 704 available).
- ESTAT: thirty-third occurrence of the `list_dataflows` timeout pattern,
  started cycle 702, resolved by cycle 703 within one cycle. The prior
  longest episode (twenty-ninth, cycles 591-596) ran 5 consecutive cycles;
  the thirty-first and thirty-second occurrences (cycles 653, 655) were also
  one cycle each.

**Recommended action:** ILO: none beyond watching; treat a third standalone
`403` flap on this assertion, or a `broken` reading that persists past one
cycle, as the threshold for a real investigation. ESTAT: none; already
resolved, and the standing code-change-scope recommendation (raise the
deadline, stream the listing, or cache the parsed result in
`monitor/checks_gateway.py`) remains open and unactioned by this read-only
routine.

**Could not determine:** what specifically triggered ILO's single-cycle 403
on this one assertion while every other ILO check and contract row in the
same cycle passed cleanly; no provider status page or changelog was checked.

## 2026-09-21T12:43Z - cycle 700

**Changed:** ILO `references:contentconstraint` verdict `ignored` -> `ok` (observed status unchanged, 200 -> 200)

**Cycle saw:** all twelve endpoints `healthy`, `stale: false`, `gateway_up: true`,
`drift: []`. `/api/history?hours=48` shows no endpoint status change across
cycles 686-700. `/api/contracts` `changes` array is empty at this run, same as
the previous run.

Despite that empty `changes` array, a direct cycle-by-cycle comparison of
`/api/cycle/{id}` contract rows (this run does not rely on `changes` alone,
since it only diffs the `observed` field) found ILO's
`references:contentconstraint` assertion read `ignored` at cycles 697, 698,
and 699, then flipped to `ok` at cycle 700 (started 2026-09-21T12:01:22Z, the
newest cycle at this run). `observed` stayed `200` throughout; only `verdict`
and the accompanying `error` note (`accepted but ignored: same payload size
as references=none`) changed, which is why `/api/contracts`'s `changes` list,
which only diffs `observed`, never surfaced it, and why `/api/history` never
surfaced it either (contract-only rows do not feed that series, the same gap
recorded in the 2026-09-18T12:46Z entry for ABS). BIS and IMF, the other two
endpoints documented as reading `ignored` on this assertion, both still read
`ignored` at cycle 700, unchanged.

**Live recheck:** direct GETs of
`https://sdmx.ilo.org/rest/dataflow/ILO/DF_GED_XLU1_SEX_HHT_CHL_RT/latest`
with `references=none` and `references=contentconstraint` (`detail=allstubs`
on both, matching the monitor's own probe) at 12:43Z returned 1974 and 1973
bytes respectively, a 1-byte difference, which is why the monitor's exact
byte-size-match heuristic no longer classifies this as `ignored`. Diffing the
two responses with the volatile `message:ID` and `message:Prepared` fields
normalized out showed them otherwise byte-identical, and neither response
contains any `ContentConstraint` element. The provider is still not honoring
the `contentconstraint` reference; the byte counts only diverged because
ILO's `message:ID` and sub-second `message:Prepared` timestamp happened to
differ in length between the two requests.

**Classification:** not a provider capability change. This is a false
`ok` reading produced by the monitor's own ignored-detection heuristic
(`monitor/contracts.py check_references`), which compares exact response
byte-length against the `references=none` baseline fetched in the same
cycle. ILO's structure responses carry a random `message:ID` and a
sub-second `message:Prepared` timestamp, both of which vary per request, so
the two probes' byte lengths can differ by chance even when the substantive
content (no `ContentConstraint` elements either way) is unchanged. Whether
`gateway_issue`/`provider_down`/etc. apply is moot here: this is a
contract-detection artifact, not an endpoint health change, and no gateway
code path is implicated.

**History:** first time this specific assertion has read anything other than
`ignored` since it was first observed reading `ignored` (see the
2026-09-19-and-earlier baseline entries and the architectural-facts list in
the skill file). No prior occurrence of this exact ignored -> ok flip found
in this file.

**Recommended action:** none against the gateway or ILO; behavior is
unchanged. Worth a code-change-scope fix to the ignored-detection heuristic
itself (compare content with volatile per-response fields normalized out,
not raw byte length) and to `/api/contracts`'s `changes` computation (diff
`verdict` in addition to `observed`, matching the gap already flagged for
ABS on 2026-09-18), since both gaps let a real-looking verdict change pass
through every automated surface unnoticed. Neither actioned here; this
routine is read-only.

**Could not determine:** whether this exact 1-byte coincidence has happened
before and gone unnoticed at any earlier cycle, since the `changes` gap
means no automated surface would have caught it.

## 2026-09-20T06:42Z - cycle 685

**Changed:** ILO gateway_issue -> healthy (resolved)

**Cycle saw:** the previous run (cycle 682) recorded ILO in `gateway_issue`
after a gateway-metadata-only 403 on the dataflow listing. `/api/history?hours=48`
shows ILO back to `healthy` at cycle 683 and still `healthy` at cycles 684 and
685 (started 2026-09-20T06:01:22Z, the newest cycle at this run), three
consecutive clean cycles. `/api/status` at this run confirms all twelve
endpoints `healthy`, `stale: false`, `gateway_up: true`. `/api/contracts`
shows zero entries in `changes` this cycle. The only non-`ok` verdict in the
matrix is `STATSNZ auth:listing` still reading `capability_appeared`,
unchanged from every run since cycle 60, so not re-reported.

**Live recheck:** direct GET of
`https://sdmx.ilo.org/rest/dataflow/ILO/all/latest` at 06:42Z returned HTTP
200 twice in a row (~2.6-2.8s each), consistent with the history series.

**Classification:** resolved `gateway_issue`. Confirms the prediction in the
2026-09-20T00:43Z entry that this shape (gateway-metadata-only 403, direct
path always healthy) resolves within one cycle, matching both prior
occurrences (cycle 526 and cycle 586).

**History:** third occurrence of this exact shape, all three resolved within
a single cycle. No root cause has ever been confirmed for any occurrence.

**Recommended action:** none. Close out the open item from the previous
entry; no escalation needed since this stayed within the established
one-cycle pattern.

**Could not determine:** root cause of any of the three occurrences of this
403 shape.

## 2026-09-20T00:43Z - cycle 682

**Changed:** ILO healthy -> gateway_issue

**Cycle saw:** the previous run (cycle 679, all twelve endpoints healthy)
recorded no issue. `/api/history?hours=48` shows ILO `healthy` at cycles
680 and 681, then `gateway_issue` at cycle 682 (started
2026-09-20T00:01:22Z, the newest cycle at this run), with `failing`
showing `gateway metadata: Error: Client error '403 Forbidden' for url
'https://sdmx.ilo.org/rest/dataflow/ILO/all/latest'`. The full cycle 682
detail confirms: gateway metadata failed 403 (2 attempts), gateway data
passed, and direct metadata, direct data, and direct json all passed. No
contract rows broken; `references:contentconstraint` still reads
`ignored`, as expected. The only contract `changes` entry this cycle is
ABS `encoding:structure_xml` Content-Type parameter-order flip
(`charset` vs `version` ordering), the known cosmetic flap, verdict stayed
`ok`. `STATSNZ auth:listing` still reads `capability_appeared`, unchanged
from the last run, so not re-reported.

**Live recheck:** direct GET of
`https://sdmx.ilo.org/rest/dataflow/ILO/all/latest` at 00:43Z returned
HTTP 200 twice in a row (~2.7-3.0s each). Two other providers (OECD, ECB)
also answered (403 and 302 respectively, both expected responses to an
unparameterized root request, not failures), ruling out a network problem
on this routine's side. The gateway path itself (the deployed MCP gateway
service) is not reachable from this routine's network allowlist, so it
could not be re-probed directly; the direct-to-provider recheck is the
only independent confirmation available, and it already shows the 403 has
cleared.

**Classification:** `gateway_issue` (direct path OK, gateway path
failing). By the monitor's vocabulary this points at our own code, not
the provider, though no root cause has ever been confirmed for any past
occurrence of this exact shape.

**History:** third occurrence of the gateway-metadata-only 403 shape
(gateway data OK, direct fully healthy, no contract rows affected). Prior
occurrences: cycle 526 (resolved by cycle 527) and cycle 586 (resolved by
cycle 587, see the 2026-09-12T06:43Z entry), both resolving within a
single cycle. Distinct from the broader ILO blanket-403 (`provider_down`)
episodes and the standalone gateway-data-only 403 shape (most recently
cycle 622), which are separate patterns.

**Recommended action:** watch the next cycle before escalating further;
both prior occurrences of this exact shape resolved within one cycle and
the live recheck already shows it cleared. Escalate for real if this
stretches past two to three cycles.

**Could not determine:** root cause of any of the three occurrences of
this 403 shape.

## 2026-09-19T06:42Z - cycle 673

**Changed:** ECB degraded -> healthy (resolved by cycle 671, confirmed stable
through cycle 673); contract assertion `references:parentsandsiblings`
`broken (504) -> ok (200)`

**Cycle saw:** the previous run's state (cycle 670, this same branch)
recorded ECB `degraded`, with the cycle-670 report entry flagging cycle 669
as `gateway_issue` and cycle 670 as `degraded` (both `gateway data` and
`direct data` on HTTP 504), plus `references:parentsandsiblings` `broken`.
`/api/history?hours=48` now shows ECB `healthy` with an empty `failing` list
at cycles 671, 672, and 673. `/api/contracts` at cycle 673 lists no entries
in `changes` and no `broken` or `capability_appeared` verdicts anywhere
except the standing STATSNZ `auth:listing` `capability_appeared` item (open
since cycle 60, not re-reported). ECB's own contract rows at cycle 673 are
all `ok`, including `references:parentsandsiblings` (`200`, expected
`200`). No other endpoint changed status across cycles 671-673.

**Live recheck:** at 06:42Z, direct GETs against ECB all returned HTTP 200:
`dataflow/ECB/EXR/latest` (metadata control, ~1.5s),
`dataflow/ECB/EXR/latest?references=parentsandsiblings` (the previously
broken assertion's own probe URL, ~1.6s), and
`data/EXR/M.USD.EUR.SP00.A?lastNObservations=1` (the data check, ~1.6s). A
control GET against OECD in the same window also returned 200, ruling out
this routine's network.

**Classification:** provider-side, self-resolved. This closes the cycle
670 open item: the episode did not persist past cycle 671, so per that
entry's own criterion it does not escalate to a regression.

**History:** this remains the first (and so far only) ECB episode to span
two consecutive cycles (669-670); it resolved by the very next cycle
afterward and has now stayed clean for three cycles running. No fifth
distinct ECB failure shape has appeared since.

**Recommended action:** none. Close out the cycle-670 open item; keep the
general "watch ECB" posture at the same level as before this episode, no
elevated attention warranted since it resolved on schedule.

**Could not determine:** nothing outstanding on this item; the open
question left by the cycle-670 entry (whether it would still be broken at
cycle 671) is now answered - it was not.

## 2026-09-19T00:43Z - cycle 670

**Changed:** ECB healthy -> gateway_issue (cycle 669) -> degraded (cycle 670);
contract assertion `references:parentsandsiblings` `ok (200) -> broken (504)`

**Cycle saw:** previous state (cycle 667, this same branch) recorded ECB
`healthy`. `/api/history?hours=48` shows ECB healthy through cycle 668, then
cycle 669 `gateway_issue` (`gateway data: probe status: error; HTTP 504 from
provider`, direct path passing that cycle), then cycle 670 `degraded` with
both `gateway data` and `direct data` returning HTTP 504 (`last_success`
2026-09-18T20:01:22Z, i.e. cycle 668). `/api/contracts` at cycle 670 lists
eight ECB assertions in `changes`: seven recovered from `504` at cycle 669
back to their expected values this cycle (`auth:listing`,
`constraint:availableconstraint`, `dialect:sdmx3`, `errors:missing_artefact`,
`references:children`, `references:contentconstraint`, `references:parents`,
all `verdict: ok`), but `references:parentsandsiblings` went the other way,
`was: "200"`, `now: "504"`, `verdict: "broken"`. So cycle 669 looks like a
brief whole-provider 504 blip that mostly cleared by cycle 670, except this
one assertion and the data checks were still (or newly) hitting 504.

**Live recheck:** at 00:43Z, direct GETs against ECB all returned HTTP 200
within ~1.5s each: `dataflow/ECB/EXR/latest` (metadata control),
`dataflow/ECB/EXR/latest?references=parentsandsiblings` (the broken
assertion's own probe URL), and `data/EXR/M.USD.EUR.SP00.A?lastNObservations=1`
(the data check). A control GET against OECD in the same window also
returned 200, so the network this routine runs on is not implicated. ECB is
healthy right now; the cycle-670 failures did not persist to the live check
roughly 40 minutes later.

**Classification:** provider-side, self-resolving so far (`gateway_issue`
then `degraded`, direct path affected too, live recheck now clean).

**History:** ECB has no prior flap on record that spans two consecutive
cycles; the three flaps in the 2026-09-07/08 cluster and the earlier
2026-07-30-era ones each resolved within a single cycle. This is the fourth
distinct ECB failure shape since that cluster, and the first to still be
failing (on the `references:parentsandsiblings` contract, specifically) at
the next scheduled cycle after onset, even though the live recheck now shows
it clear. Worth watching for a cycle 671 recurrence; if ECB is still degraded
or `references:parentsandsiblings` still broken then, this stops being a
same-shape-as-before transient.

**Recommended action:** no code change; watch cycle 671. If
`references:parentsandsiblings` is still `broken` next cycle, treat it as a
real regression on that specific reference form rather than a shared-outage
symptom, since every other ECB check has already recovered.

**Could not determine:** whether cycles 669-670 were one continuous provider
outage or two separate transient blips that happened to land back to back;
the monitor's per-cycle probes do not retain enough detail to tell.

## 2026-09-18T12:46Z - cycle 664

**Changed:** ABS contract assertion `errors:missing_artefact` `500 -> 404`
(recovered; `verdict` reads `ok` now)

**Cycle saw:** the previous run's state (cycle 661, `docs/monitor/triage
-state.json` on this same branch) recorded all twelve endpoints `healthy`
with no open contract items for ABS. `/api/history?hours=48` shows ABS (and
every other endpoint) `healthy` across cycles 659-664 with an empty
`failing` list at every one of them, so this did not show up as an
endpoint-status change. `/api/contracts` at cycle 664 lists one entry in
`changes`: ABS `errors:missing_artefact` `was: "500"`, `now: "404"`,
`verdict: "ok"`, `spec_verdict: "conforms"`. The monitor computes `was` as
the most recent prior cycle with a non-null `observed` value for that
assertion (`storage.py: previous_contract_values`), so at some point after
cycle 661 this check returned HTTP 500 instead of ABS's expected 404, then
recovered by cycle 664. No other endpoint or contract changed; no `broken`
or `capability_appeared` verdicts elsewhere besides the standing STATSNZ
`auth:listing` `capability_appeared` item (open since cycle 60, not
re-reported).

**Live recheck:** direct GET of
`https://data.api.abs.gov.au/rest/dataflow/ABS/NONEXISTENT_XYZ_2026/latest`
at 12:45:59Z returned HTTP 404 in 0.83s, matching the expected value and the
current `now` reading. A sanity GET against ECB
(`data-api.ecb.europa.eu/service/dataflow/ECB/EXR/latest`) returned HTTP 200
in the same window, so the network this routine runs on is not implicated.

**Classification:** provider-side, self-resolved. `check_error_semantics`
(`monitor/contracts.py`) marks any observed status other than ABS's
configured `missing_artefact_status=404` as `broken`; a 500 there means ABS's
own dataflow-lookup path returned a server error for this probe on the cycle
it happened, not a gateway bug.

**Notable tooling gap found while investigating:** a contract going `broken`
should flip the endpoint to `degraded` per `monitor/derive.py` (`broken`
list -> `degraded` when otherwise healthy), and `/api/status` does pass
contract rows into that computation. But `/api/history`'s per-cycle status
(`monitor/main.py`, the `api_history` handler) calls
`derive_status(rows, cycle_row["gateway_up"])` **without** the contract rows,
so a contract-only failure never appears in `/api/history`'s `status` or
`failing` fields for the cycle it happened in, even though `/api/status`
would have shown ABS `degraded` live at the time. That is why this flap is
invisible in the history series above despite being real. This is a
code-change-scope observation, not something this read-only routine can or
should fix.

**History:** first occurrence found of a bare `errors:missing_artefact`
500/`broken` flap on ABS alone. The one prior ABS contract-only flap on
record (2026-08-13, cycle 234-235) hit `dialect:sdmx3` and
`errors:missing_artefact` together, both as HTTP 503, and did show up as an
endpoint-level `healthy -> degraded -> healthy` transition in that era's
history (predating, or not affected by, the `/api/history` gap identified
above). Distinct shape; treating as new rather than a recurrence.

**Recommended action:** none needed now; already resolved and confirmed by
live recheck. Separately, worth filing as a code fix: pass `contract_rows`
into the `derive_status` call inside `api_history` so contract-only
degradations are visible in `/api/history` and not just in the live
`/api/status` snapshot. Out of scope for this read-only routine.

**Could not determine:** the exact cycle the HTTP 500 occurred on. `/api/
contracts` only exposes the current value and the most recent prior
differing value, not a full per-cycle series for contract assertions, so it
could have been any single cycle (or, in principle, more than one) between
662 and 663. Also could not determine whether the 500 was scoped to this one
probe URL or affected other ABS dataflow-lookup traffic in the same window,
since the routine only has this one pinned probe to go on.

## 2026-09-18T00:42Z - cycle 658

**Changed:** ESTAT gateway_issue -> healthy (resolved)

**Cycle saw:** previous state (cycle 655) had ESTAT `gateway_issue`, single
failing check `gateway metadata: tool call list_dataflows timed out after
60.0s`, reported as "thirty-second occurrence, still open" in the prior run.
`/api/history?hours=48` for cycles 656-658: ESTAT `healthy` at 656, 657, and
658 (current), no failing checks. All other eleven endpoints stayed
`healthy` across 655-658. `/api/contracts` at cycle 658 shows one entry in
`changes` (ABS `encoding:structure_xml`, charset/version parameter order,
verdict stayed `ok`, matches the standing "Content-Type parameter order"
architectural fact, not re-reported) and one `capability_appeared` row
(STATSNZ `auth:listing`), which is the same standing open item first seen
cycle 60 and not a new change. No `broken` verdicts.

**Live recheck:** direct GET of
`https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/dataflow/ESTAT` at
00:42Z returned HTTP 200 in 28.2s downloading a 37.4 MB payload, same shape
as the prior recheck (28.9s at cycle 655) and consistent with the endpoint
being healthy now: well clear of a timeout on its own.

**Classification:** was `gateway_issue` (ours, not ESTAT's), now resolved.
Confirms the long-documented "ESTAT list_dataflows timeout pattern" self
-resolved within one cycle again.

**History:** thirty-second occurrence, started cycle 655, resolved by cycle
656, confirmed still healthy through cycle 658 (3 consecutive healthy
cycles). Same one-cycle resolution as the thirty-first occurrence (653-654)
immediately before it. Prior longest episode (twenty-ninth, cycles 591-596)
ran 5 consecutive cycles; recent occurrences continue to resolve fast.

**Recommended action:** none beyond the standing code-change-scope
recommendation (raise the deadline, stream the listing, or cache the parsed
result in `monitor/checks_gateway.py`), which remains open and unactioned by
this read-only routine.

**Could not determine:** nothing outstanding; both the cycle history and the
live recheck agree ESTAT is healthy now.

## 2026-09-17T18:42Z - cycle 655

**Changed:** ESTAT healthy -> gateway_issue (twice, with one recovery in
between); ABS healthy -> gateway_issue -> healthy (resolved)

**Cycle saw:** the previous run's state (cycle 652, all twelve endpoints
healthy) did not see either of these. `/api/history?hours=48` for the cycles
since then:

- cycle 653 (2026-09-17T14:01:22Z): ESTAT `gateway_issue`, single failing
  check `gateway metadata: tool call list_dataflows timed out after 60.0s`.
- cycle 654 (2026-09-17T16:01:22Z): ESTAT back to `healthy`. ABS
  `gateway_issue`, single failing check `gateway metadata: Error:` (empty
  error body).
- cycle 655 (2026-09-17T18:01:22Z, current): ESTAT `gateway_issue` again,
  same failing check as cycle 653. ABS back to `healthy`. No other endpoint
  changed status. `/api/contracts` shows no entries in `changes` and no
  `broken` or `capability_appeared` verdicts beyond the already-open STATSNZ
  `auth:listing` item; the only non-`ok` rows are the standing BIS/ILO/IMF
  `references:contentconstraint` `ignored` architectural facts.

**Live recheck:** direct GET of
`https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/dataflow/ESTAT/all/latest`
at 18:42Z returned HTTP 200 in 28.9s, downloading a 37.3 MB payload. Same
shape as every prior occurrence: well under the gateway's 60s deadline on its
own, but combined with the gateway's post-download parsing it is enough to
cross 60s under load. Did not separately recheck ABS live; the monitor's own
history already shows two cycles either side of the flap (654 failing, 655
healthy), and the failing message text matches the known empty-error-body
shape exactly.

**Classification:** both `gateway_issue`, i.e. ours, not the providers'.
ESTAT matches the long-documented "ESTAT list_dataflows timeout pattern" (our
own 60s call deadline firing under load, not a provider fault). ABS matches
the long-documented "ABS gateway metadata empty-error-body flap" (an empty
error message is itself the known bug to fix, not evidence of a new one).

**History:** ESTAT: thirty-first occurrence started cycle 653, resolved by
654; thirty-second occurrence started cycle 655 and is still open as of this
run (no cycle 656 yet). Prior longest episode (twenty-ninth, cycles 591-596)
ran 5 consecutive cycles; this pair is one cycle each so far. ABS: fourteenth
occurrence of the empty-error-body flap, started cycle 654, resolved by
cycle 655 within one cycle, consistent with all thirteen prior occurrences.

**Recommended action:** ESTAT: watch cycle 656 before treating the second
(655) occurrence as anything but the usual self-resolving pattern; the
standing code-change-scope recommendation (raise the deadline, stream the
listing, or cache the parsed result in `monitor/checks_gateway.py`) remains
open and unactioned by this read-only routine. ABS: none; already resolved,
and the empty-error-message bug itself remains open code-change-scope work
in `GatewayError`/`next_step` in `monitor/checks_gateway.py`.

**Could not determine:** whether cycle 656 (due ~20:01:22Z, after this run
ends) shows ESTAT healthy again, since that cycle has not run yet.

## 2026-09-16T00:43Z - cycle 634

**Changed:** ESTAT gateway_issue -> healthy (resolved)

**Cycle saw:** `/api/status` at cycle 634 (started 2026-09-16T00:01:22Z,
finished 00:02:37Z) shows all twelve endpoints healthy, ESTAT included.
`/api/history?hours=48` shows ESTAT back to `healthy` with no failing checks
starting at cycle 632 (started 2026-09-15T20:01:22Z) and still healthy through
cycles 633 and 634. The last recorded state (cycle 631, started 18:01:22Z) had
ESTAT in `gateway_issue` from a single failing check: `gateway metadata: tool
call list_dataflows timed out after 60.0s`.

**Live recheck:** not performed; the history series already shows two full
cycles of recovery (632, 633) before this run, and the prior run already
confirmed the direct dataflow listing completing in 28.0s on its own.

**Classification:** `gateway_issue` resolved back to `healthy`. Matches the
long-documented "ESTAT list_dataflows timeout pattern": our own 60s call
deadline firing under load on a large payload, not a provider-side fault.

**History:** this was the thirtieth occurrence (started cycle 631, reported
in the previous entry below). It resolved within one cycle (healthy again by
cycle 632), matching the typical resolution window for this pattern and much
shorter than the twenty-ninth occurrence, which ran 5 cycles (10 hours)
before resolving. No other endpoint changed status and no contract changed
between cycle 631 and cycle 634.

**Recommended action:** none beyond the standing, still-open code-change-scope
recommendation (raise the deadline, stream the listing, or cache the parsed
result in `monitor/checks_gateway.py`), which this read-only routine cannot
action itself.

**Could not determine:** nothing outstanding; the monitor answered normally
and the recovery is confirmed across two cycles of history.

## 2026-09-15T18:43Z - cycle 631

**Changed:** ESTAT healthy -> gateway_issue

**Cycle saw:** `/api/status` at cycle 631 (started 2026-09-15T18:01:22Z,
finished 18:03:32Z) shows ESTAT `gateway_issue` with a single failing check:
`gateway metadata: tool call list_dataflows timed out after 60.0s`. Direct
metadata, direct data, and gateway data all passed the same cycle. No
contract rows affected. `/api/history?hours=48` shows ESTAT healthy with no
failing checks across every prior cycle back to 620 (2026-09-14T20:01:22Z),
so this is new as of cycle 631, not a continuation of anything already open.

**Live recheck:** direct GET of
`https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/dataflow/ESTAT/all/latest`
just now returned HTTP 200 in 28.0s, downloading a 37.2 MB payload. That is
well under the gateway's 60s deadline on its own, but the gateway's
`list_dataflows` call also parses that payload after downloading it, which is
enough added latency to cross 60s under load. Other endpoints (ABS, ECB, and
the rest) were healthy in the same cycle, ruling out a network-wide problem
on this end.

**Classification:** `gateway_issue` per the monitor (gateway metadata timing
out, direct and gateway-data paths both fine). Matches the long-documented
"ESTAT list_dataflows timeout pattern": our own 60s call deadline firing
under load on a large payload, not a provider-side fault.

**History:** thirtieth occurrence of this pattern. The prior (twenty-ninth)
episode started cycle 591 and ran 5 consecutive cycles (10 hours) before
resolving by cycle 596, by far the longest of the 29 prior occurrences;
confirmed healthy through cycle 630 since then. This occurrence is one cycle
old as of this run.

**Recommended action:** watch the next cycle before treating this as
anything but the usual self-resolving pattern. The standing code-change-scope
recommendation (raise the deadline, stream the listing, or cache the parsed
result in `monitor/checks_gateway.py`) remains open and unactioned by this
read-only routine; worth prioritizing given how long the twenty-ninth episode
ran, even though most occurrences resolve within one to two cycles.

**Could not determine:** whether cycle 632 (due ~20:01:22Z, after this run
ends) shows ESTAT healthy again, since that cycle has not run yet.

## 2026-09-15T06:42Z - cycle 625

**Changed:** ILO gateway_issue -> healthy (resolved)

**Cycle saw:** `/api/status` at cycle 625 (started 2026-09-15T06:01:22Z) shows
all twelve endpoints healthy, ILO included. `/api/history?hours=48` shows ILO
back to `healthy` with no failing checks at cycle 623 (started
2026-09-15T02:01:22Z), and still healthy through cycles 624 and 625 as well.
The last recorded state (cycle 622) had ILO in `gateway_issue` from a single
failing check: `gateway data: probe status: error; HTTP 403 from provider.`
That resolved within one cycle, matching the established pattern for this
flap shape.

**Live recheck:** direct GET of `https://sdmx.ilo.org/rest/dataflow/ILO` and
`https://sdmx.ilo.org/rest/dataflow/ILO/all/latest` both returned HTTP 200
just now. Consistent with the monitor's own cycle 623-625 readings.

**Classification:** resolved. No code-side action needed; this was the
fourth occurrence of the known "ILO gateway-data-only 403 flap (standalone)"
shape, and it resolved within one cycle exactly as the prior three did
(cycles 322, 370, 562).

**History:** fourth occurrence overall, now confirmed resolved. Watch for a
fifth occurrence; escalate for real only if a future episode stretches past
two to three cycles, per the standing watch item.

**Recommended action:** none. Close out the cycle 622 open item as resolved.

**Could not determine:** nothing outstanding; both the monitor's own history
and a live recheck agree ILO is healthy.

## 2026-09-15T00:43Z - cycle 622

**Changed:** ILO healthy -> gateway_issue, direct path OK, gateway data failing

**Cycle saw:** the previous run (cycle 619, all twelve endpoints healthy) did
not see this. `/api/history?hours=48` shows cycles 620 and 621 both healthy
with no failing checks, then cycle 622 (started 2026-09-15T00:01:22Z, finished
00:02:37Z) shows ILO `gateway_issue` with a single failing check: `gateway
data: probe status: error; HTTP 403 from provider.` after 2 attempts. Gateway
metadata passed but slow (4125ms, 1 attempt); direct metadata, direct data
(119 observations), and direct json all passed the same cycle. No contract
rows affected (`ILO encoding:structure_xml` Content-Type parameter order also
flapped this cycle, but verdict stayed `ok`; that is the known cosmetic flap,
not re-reported here).

**Live recheck:** direct GET of both ILO URLs at 00:43Z returned HTTP 200:
metadata (`/dataflow/ILO/DF_GED_XLU1_SEX_HHT_CHL_RT/latest`) in 1.03s, data
(`/data/ILO,DF_GED_XLU1_SEX_HHT_CHL_RT/ITA.....?firstNObservations=1`) in
1.84s. The failing check is the gateway path only (MCP call through the
deployed gateway), which this routine cannot replicate directly; the direct
path recheck at least confirms ILO itself is answering normally right now.
Another provider (ECB) was also reachable from here, ruling out a
network-wide problem on this end.

**Classification:** `gateway_issue` per the monitor (direct path OK, gateway
path failing on data only). Matches the standing pattern, not a new gateway
bug on its own, but still notable as ours to watch, not ILO's.

**History:** fourth occurrence of the known "ILO gateway-data-only 403 flap
(standalone)" shape. Prior occurrences: cycle 322 (tail end of the cycle 321
blanket-403 episode), cycle 370 (resolved by 371), and cycle 562 (resolved by
563). All three resolved within one cycle. This occurrence is one cycle old
as of this run.

**Recommended action:** none yet. Consistent with the established
one-cycle self-resolving shape; confirm resolution on the next run rather
than acting now. Escalate for real if this stretches past two to three
cycles, per the standing watch item.

**Could not determine:** whether cycle 623 (due ~02:01:22Z, after this run
ends) shows ILO healthy again, since that cycle has not run yet.

## 2026-09-13T00:43Z - cycle 598

**Changed:** UNICEF healthy -> degraded, HTTP 429 on gateway data and direct data

**Cycle saw:** cycle 598 (started 2026-09-13T00:01:22Z) shows UNICEF `degraded`,
failing `gateway data: probe status: error; HTTP 429 from provider.` and
`direct data: HTTP 429`, both after 2 attempts. Gateway metadata, direct
metadata, and direct json all passed the same cycle. Cycles 590 through 597
were all healthy across every endpoint on UNICEF.

**Live recheck:** direct GET of
`https://sdmx.data.unicef.org/ws/public/sdmxapi/rest/data/UNICEF,GLOBAL_DATAFLOW/ALB.CME_MRY0T4._T?firstNObservations=1`
at 00:43Z returned HTTP 200 in 0.83s, and again HTTP 200 in 0.29s a few seconds
later. Already resolved by the time of this check, well within the same
2-hour cycle window.

**Classification:** `degraded`, provider-side rate limiting (HTTP 429 from
UNICEF), not a gateway bug. No contract rows affected.

**History:** tenth occurrence of the known UNICEF HTTP 429 flap pattern (prior
occurrences at cycles 126, 178, 262, 305, 346, 430, and the ninth at cycle
514, all resolved within one cycle). This one already reads as resolved on
live recheck, consistent with that pattern.

**Recommended action:** none. Matches the established one-cycle
self-resolving shape; no code or process action indicated. Watch for an
eleventh occurrence.

**Could not determine:** the exact rate-limit window UNICEF applies, or
whether this cycle's two failing checks (gateway data, direct data) landed in
the same burst of requests from this monitor or elsewhere.

## 2026-09-13T00:43Z - cycle 598 (ESTAT recovery)

**Changed:** ESTAT `gateway_issue` -> healthy, recovered by cycle 596

**Cycle saw:** the previous run (cycle 595) reported ESTAT `gateway_issue` for
a fourth consecutive cycle (591-595, 10 hours) and flagged it as a genuine
regression from the usual one-cycle pattern. `/api/history?hours=48` now shows
cycles 596, 597, and 598 (started 2026-09-12T20:01:22Z, 22:01:22Z,
2026-09-13T00:01:22Z) all `healthy`, with no failing checks. No live recheck
was needed beyond the monitor's own three consecutive healthy cycles.

**Classification:** recovered `gateway_issue` (was ours, not Eurostat's).

**History:** the episode ran cycles 591-595 (5 cycles, 10 hours), the longest
of the 29 documented occurrences of this `list_dataflows` timeout pattern by
a wide margin (previous longest was 2 cycles at cycle 592). It self-resolved
without any code change on our side, same as every prior occurrence, just
after a much longer duration.

**Recommended action:** the standing code-change-scope fix (raise the
`list_dataflows` deadline, stream the listing, or cache the parsed result in
`monitor/checks_gateway.py`) remains open and worth prioritizing given this
episode's duration, even though it self-resolved. This read-only routine
cannot action it.

**Could not determine:** why this occurrence ran roughly 5x longer than the
previous worst case, or what changed between cycle 595 and 596 that let the
gateway-side call complete within its 60s deadline again.

## 2026-09-12T18:43Z - cycle 595

**Changed:** ESTAT `gateway_issue` still not resolved, now 5 consecutive cycles

**Cycle saw:** the previous run (cycle 592) already reported ESTAT
`gateway_issue` and flagged it as an escalation to watch. `/api/history?hours=48`
now shows cycles 593, 594, and 595 (started 2026-09-12T14:01:22Z, 16:01:22Z,
18:01:22Z) all still `gateway_issue`, same shape every time: `gateway metadata:
tool call list_dataflows timed out after 60.0s`. Gateway data, direct metadata,
and direct data all keep passing; direct json stays skipped by design. No
endpoint other than ESTAT is non-healthy anywhere in the last 48 hours. Two
contract `changes` entries this cycle (ABS and OECD `encoding:structure_xml`
Content-Type parameter order), both the known cosmetic flap, verdict stayed
`ok`, not re-reported. `STATSNZ auth:listing` still reads `capability_appeared`,
unchanged.

**Live recheck:** direct GET of
`https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/dataflow/ESTAT/all/latest`
at 18:43Z returned HTTP 200 in 27.0s (37.3 MB payload), comfortably under the
gateway's 60s call deadline, same size and timing as the cycle-592 recheck.
The listing itself is not failing or growing unboundedly; something about the
gateway's own path (tool-call overhead, parsing the 37 MB body, or contention)
is what pushes it past 60s on the gateway side specifically.

**Classification:** `gateway_issue` (ours, not Eurostat's), same as cycle 592.
No contract impact.

**History:** now the first occurrence of this pattern to run for four full
cycles unbroken (591 through 595, 10 hours), against a documented history of
28 prior occurrences that all resolved within a single cycle, and the cycle
592 occurrence that had, at the time, already been the longest ever at two
cycles. This is a genuine regression from the established pattern, not a
repeat of an already-reported state: duration has more than doubled again
since the last report.

**Recommended action:** treat this as no longer a simple flap. The standing
code-change-scope fix (raise the `list_dataflows` deadline, stream the
listing, or cache the parsed result in `monitor/checks_gateway.py`) should be
prioritized rather than left open indefinitely; this read-only routine cannot
action it. Keep watching every subsequent cycle until it resolves or the
duration itself becomes the headline finding.

**Could not determine:** why the gateway-side call takes longer than 60s
while a direct fetch of the same payload consistently completes in ~27s;
whether this reflects gateway-side resource contention, a change in how the
tool call parses the response, or something else. The live recheck cannot see
what the gateway's own call actually experienced during any of cycles
591-595.

## 2026-09-12T12:43Z - cycle 592

**Changed:** ESTAT healthy -> gateway_issue, still failing (not yet resolved)

**Cycle saw:** the previous run (cycle 589, all twelve endpoints healthy)
did not see this. `/api/history?hours=48` shows ESTAT still `healthy` at
cycle 590 (2026-09-12T08:01:22Z), then `gateway_issue` at cycle 591
(2026-09-12T10:01:22Z) and again at cycle 592 (the newest, started
2026-09-12T12:01:22Z): `gateway metadata: tool call list_dataflows timed out
after 60.0s` (2 attempts) both times. Gateway data, direct metadata, direct
data all passed both cycles; direct json is skipped by design (Eurostat
returns 406 for SDMx-JSON). No contract rows broken. The one contract
`changes` entry this cycle is ABS `encoding:structure_xml`'s Content-Type
parameter order flipping back (charset before version), a known cosmetic
flap, verdict stayed `ok`. `STATSNZ auth:listing` still reads
`capability_appeared`, unchanged, so not re-reported.

**Live recheck:** direct GET of
`https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/dataflow/ESTAT`
at 12:44Z returned HTTP 200 in 26.8s (37 MB payload), comfortably under the
gateway's 60s call deadline. This does not contradict the cycle 591-592
readings; it shows the same listing call is simply slow and variable under
load, consistent with every prior occurrence of this pattern.

**Classification:** `gateway_issue` (ours, not Eurostat's). This is the
documented `list_dataflows` 60s deadline firing under a slow response, in
`monitor/checks_gateway.py`. No contract impact.

**History:** the 29th occurrence of this pattern (open_items records 28
prior occurrences through cycle 505, every one resolved within a single
cycle). This occurrence is different only in duration: it has now spanned
two consecutive cycles (591 and 592, 4 hours) without resolving, the first
time this pattern has not self-resolved within one cycle.

**Recommended action:** watch the next cycle. If ESTAT is still
`gateway_issue` there, that would break the established one-cycle
resolution pattern and warrants treating this as a genuine regression
rather than the usual transient flap. The standing code-change-scope fix
(raise the deadline, stream the listing, or cache the parsed result) remains
open and unactioned by this read-only routine.

**Could not determine:** whether the next cycle recovers, and why this
occurrence has run longer than all 28 prior ones; the live recheck happened
at a different moment than either failing cycle and cannot confirm what the
gateway's own call saw at 10:01Z or 12:01Z.

## 2026-09-12T06:43Z - cycle 589

**Changed:** ILO gateway_issue -> healthy (recovered by the next cycle)

**Cycle saw:** the previous run (cycle 586) saw ILO `gateway_issue`: gateway
metadata `403 Forbidden` on `https://sdmx.ilo.org/rest/dataflow/ILO/all/latest`.
`/api/history?hours=48` for cycles 585-589 shows ILO already back to `healthy`
by cycle 587 (2026-09-12T02:01:22Z), with an empty `failing` list, and it has
stayed healthy through cycles 588 and 589 (the newest, started
2026-09-12T06:01:22Z). Every other endpoint stayed `healthy` across 585-589.
No contract `changes` this cycle. `STATSNZ auth:listing` still reads
`capability_appeared`, unchanged from the last run, so not re-reported.

**Live recheck:** direct GET of
`https://sdmx.ilo.org/rest/dataflow/ILO/all/latest` at 06:42Z returned HTTP
200, consistent with the monitor's own cycle 587-589 readings.

**Classification:** resolved `gateway_issue`. Consistent with every prior
occurrence of ILO gateway-side 403 shapes, which have all self-resolved
within one to two cycles; no root cause has ever been confirmed.

**History:** the cycle 586 episode was the second occurrence of the
gateway-metadata-only 403 shape (first was cycle 526, resolved by cycle 527).
This second occurrence resolved by cycle 587, one cycle later, matching the
first occurrence's resolution time exactly.

**Recommended action:** none. Continue watching for a third occurrence of
this shape; escalate for real only if a future occurrence stretches past two
to three cycles.

**Could not determine:** root cause of either occurrence of this 403 shape,
same as before.

## 2026-09-12T00:43Z - cycle 586

**Changed:** ILO healthy -> gateway_issue

**Cycle saw:** the previous run (cycle 583, all twelve endpoints healthy,
confirmed clean through cycle 585 via `/api/history`) did not see this.
Cycle 586 (started 2026-09-12T00:01:22Z, the newest at this run) shows ILO
`gateway_issue`: gateway metadata failed with `403 Forbidden` on
`https://sdmx.ilo.org/rest/dataflow/ILO/all/latest` (2 attempts). Gateway
data, direct metadata, direct data, and direct json all passed the same
cycle. No contract rows broken; `references:contentconstraint` still reads
`ignored`, as expected.

**Live recheck:** direct GET of
`https://sdmx.ilo.org/rest/dataflow/ILO/all/latest` at 00:43Z returned HTTP
200. Two other providers (ECB, ABS) also answered normally, ruling out a
network problem on this routine's side. The gateway path itself (the
deployed MCP gateway service) is not reachable from this routine's network
allowlist, so it could not be re-probed directly; the direct-to-provider
recheck is the only independent confirmation available.

**Classification:** `gateway_issue` (direct path OK, gateway path failing).
By the monitor's vocabulary this points at our own code, not the provider,
though no root cause has ever been confirmed for any past occurrence of
this exact shape.

**History:** second occurrence of this specific shape (gateway-metadata-only
403, gateway data OK, direct fully healthy, no contract rows affected). The
only prior occurrence was cycle 526, resolved by cycle 527 (see the
2026-09-07T06:44Z entry below) and confirmed still healthy through cycle
571. This is distinct from the broader ILO blanket-403 (`provider_down`)
episodes and from the standalone gateway-data-only 403 shape (most recently
cycle 562), which are separate patterns.

**Recommended action:** watch the next cycle before escalating further; the
one prior occurrence of this exact shape resolved within a single cycle.
Escalate for real if this stretches past two to three cycles, matching the
threshold already applied to the related gateway-data-only shape.

**Could not determine:** whether cycle 587 has already recovered (this run
observed only cycle 586, the newest available); root cause of the 403
itself, consistent with every prior ILO gateway-side 403 episode.

## 2026-09-10T12:43Z - cycle 568

**Changed:** OECD healthy -> degraded -> healthy (flapped between runs, already resolved)

**Cycle saw:** the previous run (cycle 565, all twelve endpoints healthy) did
not see this. History for cycles 566-568 shows OECD went `degraded` at cycle
566 (2026-09-10T08:01:22Z) with a single failing check, `direct data:
ReadTimeout:`. No other check failed that cycle: gateway metadata, gateway
data, direct metadata, and direct json are all absent from the `failing`
list, so only OECD's own direct-data path timed out while the gateway path
succeeded. Cycle 567 (10:01:22Z) and the current cycle 568 (12:01:22Z) both
show OECD back to `healthy` with no failing checks.

**Live recheck:** not performed separately; the monitor's own two subsequent
cycles (567, 568) already confirm recovery, and the current `/api/status`
read (cycle 568, finished 12:02:38Z) shows OECD healthy with all five checks
passing.

**Classification:** `degraded` per the monitor at cycle 566 (mixed: one
check failing). Provider-side/network timeout on the direct path only; the
gateway path was unaffected in the same cycle, so this does not look like a
gateway bug.

**History:** new as of cycle 566; healthy for at least the preceding several
cycles (560-565 all healthy per `/api/history`), and healthy again since
cycle 567. Grep of this file's prior OECD entries turns up the cycles
290-292 `gateway_issue` 403 episode and the recurring cosmetic
`encoding:structure_xml` Content-Type parameter-order flap, but no prior
"direct data: ReadTimeout" shape for OECD. Treating this as a new flap
shape rather than a recurrence of a known one.

**Recommended action:** none beyond watching for a second occurrence of this
specific shape (direct-data-only ReadTimeout). One cycle, self-resolved, no
gateway-side check affected.

**Could not determine:** whether the timeout was OECD's server being slow
that one cycle or a transient network hiccup between the monitor and OECD;
the gateway path succeeding in the same cycle makes a monitor-wide network
problem unlikely, but this alone doesn't rule out a monitor-to-OECD-specific
routing blip.

Also seen this cycle, not reported as a change: the contract row
`ILO encoding:structure_xml` flapped its Content-Type parameter order
(`version` before vs after `charset`) between the last recorded value and
now, verdict stayed `ok` throughout. This is the known cosmetic flap already
on record (open item since earlier runs); not re-reported per the standing
instruction not to re-report it unless the verdict itself changes. Also
unchanged: STATSNZ `auth:listing` still reads `capability_appeared` (first
seen cycle 60, still open, no new change).

## 2026-09-10T06:42Z - cycle 565

**Changed:** ILO gateway_issue -> healthy (recovered)

**Cycle saw:** the previous run (cycle 562, this same branch) reported ILO
`gateway_issue` with `gateway data: probe status: error; HTTP 403 from
provider`, the third occurrence of the standalone gateway-data-only 403
shape. History for cycles 563, 564, 565 all show ILO back to `healthy`
with no failing checks, so the recovery landed within one cycle (by 563),
matching the one-to-two-cycle pattern of the two prior occurrences (cycle
370, cycle 322).

**Live recheck:** current `/api/status` (cycle 565, started
2026-09-10T06:01:22Z, finished 06:02:32Z) shows all twelve endpoints
`healthy`, `gateway_up: true`, `stale: false`, no drift. `/api/contracts`
shows zero entries in `changes` and no `broken` or new
`capability_appeared` verdicts; the only non-`ok` rows are the known
architectural `ignored` verdicts on BIS/ILO/IMF `references:contentconstraint`
and the long-standing STATSNZ `auth:listing` `capability_appeared` (open
since cycle 60, unchanged).

**Classification:** resolved `gateway_issue`, no code action needed.

**History:** third occurrence of this shape overall, resolved by the cycle
immediately after it appeared (562 -> 563), consistent with the first two
occurrences. No other endpoint changed status across cycles 561-565.

**Recommended action:** none. Continue watching for a fourth occurrence of
this specific shape per the standing open item.

**Could not determine:** nothing outstanding for this event; the recovery
is confirmed by three consecutive healthy cycles (563-565) and the live
status check.

## 2026-09-10T00:43Z - cycle 562

**Changed:** ILO healthy -> gateway_issue

**Cycle saw:** cycle 562 (started 2026-09-10T00:01:22Z) shows ILO
`gateway_issue`, failing `gateway data: probe status: error; HTTP 403 from
provider.`. Gateway metadata passed the same cycle but took 2 attempts and
4470ms (slow, not failing). Direct metadata, direct data (119 obs returned,
HTTP 200), and direct json all passed cleanly. Cycles 558-561 all read
healthy for ILO with no failing checks. No other endpoint changed status in
cycles 558-562, and `/api/contracts` shows only the known cosmetic
Content-Type parameter-order flap on ILO `encoding:structure_xml` (verdict
stayed `ok`), not a real change.

**Live recheck:** direct GET of `https://sdmx.ilo.org/rest/dataflow/ILO` at
00:43Z returned HTTP 200 in 2.8s, consistent with the cycle's direct-path
result. The gateway-side check could not be independently rechecked: the
deployed gateway host (`sdmx-mcp-gateway-production.up.railway.app`) is not
in this session's allowed hosts and returns HTTP 403 on connect, same as
prior runs. All other endpoints read healthy in the same cycle, ruling out
a network problem local to this routine.

**Classification:** `gateway_issue` (direct path OK, gateway data path
403). Per the monitor's vocabulary this is nominally ours, but the failing
check's own error text is `HTTP 403 from provider`, i.e. ILO itself
returned 403 to the gateway's request specifically while answering the
same kind of request directly without issue. This is not a new code
pattern: the standing open item "ILO gateway-data-only 403 flap
(standalone)" already tracks two prior occurrences (cycle 370, cycle 322),
both resolved within one to two cycles, both with metadata and direct
checks unaffected.

**History:** third occurrence of this specific standalone shape (gateway
data 403 alone, gateway metadata and all direct checks passing). Still
open as of this cycle (562 is the latest cycle; no later cycle exists yet
to confirm recovery).

**Recommended action:** watch the next cycle for recovery, consistent with
the one-to-two-cycle pattern of the prior two occurrences. No code change
indicated yet; if this stretches past two to three cycles or recurs a
fourth time, escalate for real investigation, since three occurrences of a
single shape starts to look like more than transient provider-side
rate-limiting or IP-based throttling.

**Could not determine:** whether ILO is throttling the gateway's IP
specifically (would explain direct-from-this-session and gateway-side
diverging), or something else on the gateway's request path. The gateway
host is unreachable from this session so the request it actually sent
cannot be inspected here.

## 2026-09-08T12:43Z - cycle 544

**Changed:** ECB healthy -> degraded -> healthy (flapped and recovered between runs)

**Cycle saw:** cycle 542 (started 2026-09-08T08:01:22Z) shows ECB `degraded`,
failing `gateway data: probe status: error; Network or transport error --
provider unreachable` and `direct metadata: ReadTimeout:`. Gateway metadata
and direct data/json checks passed the same cycle (not listed in `failing`).
Cycles 538, 540, 541, 543, and 544 all read healthy for ECB, and
`/api/contracts` shows no `changes` entries touching ECB assertions for
this window.

**Live recheck:** direct GET of
`https://data-api.ecb.europa.eu/service/dataflow/ECB` at 12:43Z returned
HTTP 200 in 1.2s. Other providers (ABS direct dataflow listing) answered
normally in the same window, ruling out a network problem local to this
routine. The gateway-side check could not be independently rechecked: no
directly reachable deployed gateway instance exists from this session.

**Classification:** single-cycle `degraded` (one gateway check and one
direct check failing, on different check kinds, others in the same cycle
passing), resolved by the next cycle.

**History:** third distinct ECB flap shape in under 24 hours: cycle 535 was
a whole-provider HTTP 503 outage (every check failing), cycle 539 was
gateway-data-504 plus direct-json-ReadTimeout, and this cycle 542 episode is
gateway-data-network-error plus direct-metadata-ReadTimeout. No two of the
three share the same failing-check combination. Each has self-resolved
within one cycle. No other endpoint moved in this cycle or the surrounding
window.

**Recommended action:** watch for a fourth occurrence. Three episodes in
under 24 hours after weeks of clean history is a change in rate worth
tracking even though each individual episode is short; if a fourth lands
within the next day or two, treat ECB stability as worth investigating for
real rather than logging another isolated flap.

**Could not determine:** whether the three distinct-shaped flaps share one
root cause on ECB's side (or on the network path to it) or are independent
transient events; the gateway-side check specifically could not be
rechecked live from this session.

## 2026-09-08T06:44Z - cycle 541

**Changed:** ECB healthy -> degraded -> healthy (flapped and recovered between runs)

**Cycle saw:** cycle 539 (started 2026-09-08T02:01:22Z) shows ECB `degraded`,
failing `gateway data: probe status: error; HTTP 504 from provider.` and
`direct json: ReadTimeout:`. Gateway metadata and direct metadata/data checks
passed the same cycle. Cycles 538, 540, and 541 all read healthy for ECB with
no failing entries, and `/api/contracts` shows no `changes` entries touching
ECB assertions for this window.

**Live recheck:** direct GET of
`https://data-api.ecb.europa.eu/service/dataflow/ECB` at 06:44Z: first
attempt timed out at 30s with zero bytes received, immediate retry returned
HTTP 200 in 1.1s. A direct data query
(`data/EXR/M.USD.EUR.SP00.A?lastNObservations=1`) succeeded on the first try.
ABS answered normally in the same window, so this reads as transient on
ECB's side or on the path to it, not a wider network problem here.

**Classification:** single-cycle `degraded` (one gateway check and one
direct check failing, others on the same cycle passing), resolved by the
next cycle.

**History:** new shape. Distinct from the cycle 535 whole-provider 503
outage (all checks, HTTP 503) and from the contract-only 504 flaps recorded
for cycles 182-183 and 283-286 (`references:*` and
`constraint:availableconstraint`/`references:none` assertions, not basic
checks). This is the first time a basic-check timeout/504 pair has been
seen for ECB alone, and it landed about 8 hours after the cycle 535 outage.
No other endpoint moved in the same cycle.

**Recommended action:** none yet; watch for a second occurrence, especially
another 504/timeout pairing, since ECB has now shown two distinct failure
shapes within a day.

**Could not determine:** whether the 504 and the ReadTimeout share one
cause on ECB's side, or are two independent transient failures that
happened to land in the same cycle.

## 2026-09-08T06:44Z - cycle 541

**Changed:** ABS healthy -> gateway_issue -> healthy (flapped and recovered between runs)

**Cycle saw:** cycle 539 (started 2026-09-08T02:01:22Z) shows ABS
`gateway_issue`, failing only `gateway metadata: Error:` (empty error body,
matching every prior occurrence of this pattern). Gateway data and all
three direct checks passed the same cycle. Cycles 538, 540, and 541 all
read healthy for ABS.

**Live recheck:** direct GET of `https://data.api.abs.gov.au/rest/dataflow/ABS`
at 06:44Z returned HTTP 200 in under 3 seconds.

**Classification:** `gateway_issue` (direct path healthy, gateway path
failed) -- ours, not the provider's, per the monitor's own classification.
Resolved by the next cycle.

**History:** thirteenth occurrence of this exact shape (gateway metadata
`Error:` with an empty body); prior occurrence was cycle 527, resolved by
528. All thirteen occurrences on record have resolved within one cycle. The
empty error message itself remains an open, code-change-scope fix
(`GatewayError`/`next_step` in `monitor/checks_gateway.py`), not actioned
by this read-only routine.

**Recommended action:** none beyond the standing recommendation to fix the
empty error message; no new action needed for the flap itself.

**Could not determine:** the underlying cause of the gateway-side error,
same as every prior occurrence -- ABS gives no error detail beyond the
empty message.

## 2026-09-08T00:47Z - cycle 538

**Changed:** ECB provider_down -> healthy (confirmed recovery)

**Cycle saw:** cycle 536 shows ECB with all checks passing, no failing
entries. History from cycle 533 through 538 reads healthy, healthy,
provider_down (535), healthy, healthy, healthy -- so the whole-provider 503
outage reported by the previous run (cycle 535) lasted exactly one cycle and
had already cleared by cycle 536. Cycles 536-538 (roughly 6 hours) show no
recurrence, and no other endpoint's status moved in that window. `/api/status`
for cycle 538 reports `stale: false`, `gateway_up: true`, no drift. The two
contract assertions that showed a was/now change (`auth:listing` and
`errors:missing_artefact`, both `503 -> ` their normal values) are exactly the
tail of that same recovery, not a new issue; verdict stayed `ok` /
`conforms` throughout.

**Live recheck:** direct GET of
`https://data-api.ecb.europa.eu/service/dataflow/ECB/all/latest` at 00:43Z:
first attempt timed out after 30s with zero bytes received, three immediate
retries all returned HTTP 200 in under a second each. BIS and IMF answered
HTTP 200 on the first try in the same window, so this reads as a local/session
network blip rather than an ECB problem, consistent with the monitor's own
cycle 538 reading of healthy.

**Classification:** recovery confirmed. The cycle 535 event stays classified
as `provider_down` (the provider's own infrastructure, not the gateway's
fault); nothing here changes that classification.

**History:** closes the open item from the previous run. First and only
occurrence of a whole-provider 503 outage for ECB (aside from the unrelated,
metadata-only cycle 199 blip); resolved within a single cycle, the usual
pattern for this class of failure. Watch for a second occurrence.

**Recommended action:** none. Continue watching; no code change indicated.

**Could not determine:** the cause on ECB's side (deploy, maintenance
window, or genuine incident) -- unchanged from the previous run, ECB gives
no public status signal consulted by this routine.

## 2026-09-07T18:43Z - cycle 535

**Changed:** ECB healthy -> provider_down

**Cycle saw:** cycle 535 (started 2026-09-07T18:01:22Z) shows every ECB check
failing with HTTP 503: gateway metadata (`Server error '503 Service
Temporarily Unavailable'` from `data-api.ecb.europa.eu/service/dataflow/ECB/all/latest`),
gateway data, and all three direct checks (metadata, data, json). All twelve
of the associated contract assertions read `503` too; nine come back
`broken` (`constraint:availableconstraint`, `errors:missing_artefact`, and
the seven `references:*` assertions), since none of them normally return
503. Cycles 528 through 534 (the preceding 14 hours) were all healthy for
ECB with no failing checks.

**Live recheck:** direct GET of
`https://data-api.ecb.europa.eu/service/dataflow/ECB/all/latest` at 18:43Z
(about 40 minutes after the cycle) returned HTTP 200. Other providers'
hosts (BIS, IMF, OECD, ABS) all answered normally in the same window,
ruling out a network problem on this routine's side.

**Classification:** `provider_down` (metadata failing on both the gateway
and the direct path) for cycle 535 only. This is the ECB's own
infrastructure, whole-service `503`, not the gateway's fault.

**History:** new. This is not the old HTTP 406 `Accept` header issue that
was open through cycle 43 and fixed by retrying `text/csv` -- that was a
gateway-side content-negotiation bug, this is a blanket 503 from the
provider itself, and no ECB failure of any shape has been seen since
cycle 199 (a one-cycle metadata 503, also self-resolved). First occurrence
of a whole-provider 503 outage on record for ECB.

**Recommended action:** none beyond watching for a second occurrence. The
live recheck already shows recovery; treat this as a one-cycle provider
outage unless it recurs.

**Could not determine:** the cause on ECB's side (deploy, maintenance
window, or genuine incident); ECB gives no public status signal consulted
by this routine.

## 2026-09-07T06:44Z - cycle 529

**Changed:** ABS healthy -> gateway_issue -> healthy (between runs)

**Cycle saw:** cycle 527 (started 2026-09-07T02:01:22Z) shows ABS gateway
metadata failing with an empty error message (`gateway metadata: Error:`),
same shape as the eleven prior occurrences on file, the latest at cycle
381. Gateway data, direct metadata, direct data, and direct json all
passed in cycle 527. Cycle 526 (the last cycle seen by the previous run)
and cycle 528 onward are all healthy for ABS, so this failed and recovered
entirely between the previous run and this one.

**Live recheck:** direct GET of `https://data.api.abs.gov.au/rest/dataflow/ABS/all/latest`
at 06:44Z returned HTTP 200 on three consecutive attempts (one earlier
attempt in this session timed out at 30s with no response, but immediate
retries succeeded in under 2s each, so that looks like a local/transient
blip on this session's side, not the provider).

**Classification:** `gateway_issue` for that one cycle, matching the
known ABS empty-error-body flap. All twelve occurrences of this pattern
(cycle 198 [different, 502], 381, and now 527) have resolved within one
cycle.

**History:** twelfth occurrence of this specific empty-error-body shape.
Not new; consistent with the chronic pattern already on file. The empty
error message itself remains worth fixing under code-change scope
(`GatewayError`/`next_step` in `monitor/checks_gateway.py`), not actioned
by this read-only routine.

**Recommended action:** none beyond continuing to watch. This is the
same recurring, self-resolving flap as before.

**Could not determine:** the root cause of the empty error body itself;
this has never been established across any of the twelve occurrences.

## 2026-09-07T06:44Z - cycle 529

**Changed:** ILO gateway_issue -> healthy (resolves the cycle 526 entry below)

**Cycle saw:** cycle 527 (started 2026-09-07T02:01:22Z) already shows ILO
back to `healthy`, no failing checks. Cycles 528 and 529 (started
2026-09-07T04:01:22Z and 06:01:22Z, the newest at this run) both stayed
healthy. Resolved within one cycle of the cycle 526 flare recorded below.

**Live recheck:** direct GET of `https://sdmx.ilo.org/rest/dataflow/ILO/all/latest`
at 06:44Z returned HTTP 200, consistent with the monitor's own healthy
reading.

**Classification:** resolved. The cycle 526 episode is now confirmed a
one-cycle flap, matching the general ILO flap-and-recover pattern rather
than the start of a new standing block.

**History:** this closes out the "first sighting" from cycle 526 (see
entry below) as a single-cycle occurrence of that gateway-metadata-only
403 shape. No second occurrence yet.

**Recommended action:** none. Continue watching for a second occurrence
of this specific shape to confirm whether it becomes a recurring pattern.

**Could not determine:** nothing outstanding; the open question from the
cycle 526 entry (one-off vs standing block) is now answered: one-off.

## 2026-09-07T00:42Z - cycle 526

**Changed:** ILO healthy -> gateway_issue

**Cycle saw:** gateway metadata check failed with `Client error '403
Forbidden' for url 'https://sdmx.ilo.org/rest/dataflow/ILO/all/latest'`
(2 attempts). Gateway data, direct metadata, direct data, and direct json
all passed in the same cycle (526, started 2026-09-07T00:01:22Z). The
previous 24 consecutive cycles (503-525, back to 2026-09-05T02:01:22Z) were
all healthy for ILO.

**Live recheck:** direct GET of the same URL
(`https://sdmx.ilo.org/rest/dataflow/ILO/all/latest`) at 00:42Z returned
HTTP 200. Also rechecked ECB (200) and IMF (404, expected for that bare
path) directly to confirm this session's own network path is fine, ruling
out a local network problem.

**Classification:** `gateway_issue` (direct path OK, gateway path failing)
-> ours per the monitor's vocabulary, but the live recheck against the same
URL from a different network path succeeded immediately, and ILO's history
has repeated single-cycle 403 flares that resolve on their own (see below).
No code fix is being made from this read-only routine either way.

**History:** new as of cycle 526. Distinct in shape from every ILO episode
already on file: it is gateway-metadata-only (data still passed), 403 (not
500), and does not touch `/api/contracts` (all ILO contract rows still
read `ok`/`ignored`, no blanket 403 across assertions as seen in the
contract-only episodes). Closest prior pattern is the cycle 268-269
gateway_issue episode (gateway metadata only, direct healthy throughout),
but that was HTTP 500, not 403. Not yet confirmed as a new recurring shape;
this is the first sighting.

**Recommended action:** watch the next cycle before concluding anything
further. If it resolves within one cycle, matches the general ILO
flap-and-recover pattern and needs no code change. If it persists past one
cycle, or recurs, it is worth a closer look at the gateway's ILO listing
call (`fresh=True` cache bypass, from monitor/checks_gateway.py) since the
direct path proves ILO is answering fine right now.

**Could not determine:** whether this is a one-off flap (most likely, going
by history) or the start of a new standing gateway-specific block. Also
could not directly probe the gateway's own outbound path (its host is not
in this routine's network allowlist), so the "ours vs theirs" call rests on
the monitor's own classification plus the live direct-path recheck, not on
reproducing the gateway's exact call.

## 2026-09-06T06:44Z - cycle 517

**Changed:** UNICEF degraded -> healthy, confirming the recovery the last run
left open (cycle 514's entry could not wait for the monitor's next cycle)

**Cycle saw:** cycle 515 (started 02:01:22Z) already shows UNICEF back to
`healthy`, no failing checks. Cycles 516 and 517 (started 04:01:22Z and
06:01:22Z, the newest at this run) both stayed healthy. No other endpoint
changed status across cycles 514-517, `stale` is false, `gateway_up` is
true. `/api/contracts` `changes` shows only the known cosmetic Content-Type
parameter-order flap, this time on ABS and OECD `encoding:structure_xml`
(verdict stays `ok`, not re-reported per standing note), and the long-open
STATSNZ `auth:listing` `capability_appeared` row is unchanged from prior
runs.

**Live recheck:** direct GET of UNICEF's data endpoint
(`https://sdmx.data.unicef.org/ws/public/sdmxapi/rest/data/UNICEF,GLOBAL_DATAFLOW,1.0/.`)
at 06:44Z returned HTTP 200. ECB's direct path also answered 200 in the same
recheck, ruling out a network problem on this session's side.

**Classification:** provider-side, resolved (`healthy`; the prior cycle's
failure was `direct data: HTTP 429` only, gateway data had already passed
throughout, so this was never a gateway bug).

**History:** this closes out the ninth occurrence of the recurring UNICEF
HTTP 429 flap (first reported at cycle 514), resolved within one cycle
(514 -> 515) exactly matching all eight prior occurrences (cycles 126, 178,
262, 305, 346, 430, plus two earlier ones on record). No sign of a longer
standing block like the ILO ninth-occurrence episode.

**Recommended action:** none. Pattern behaves as expected. Watch for a
tenth occurrence.

**Could not determine:** nothing outstanding on this item; the open
question from the last run (whether cycle 515/516 would show recovery) is
now answered yes.

## 2026-09-06T00:43Z - cycle 514

**Changed:** UNICEF healthy -> degraded (last run's state was cycle 511, healthy)

**Cycle saw:** cycles 512 and 513 (started 20:01:22Z and 22:01:22Z) stayed
healthy. Cycle 514 (started 00:01:22Z, the newest at this run) shows
`degraded`, one failing check: `direct data: HTTP 429`. Gateway metadata,
gateway data, direct metadata, and direct json all passed. No other
endpoint changed status across cycles 512-514, `stale` is false, `gateway_up`
is true, and `/api/contracts` `changes` shows only the known cosmetic
Content-Type parameter-order flap on ABS `encoding:structure_xml` (verdict
stays `ok`, not re-reported per standing note).

**Live recheck:** direct GET of the same query
(`https://sdmx.data.unicef.org/ws/public/sdmxapi/rest/data/UNICEF,GLOBAL_DATAFLOW/ALB.CME_MRY0T4._T?firstNObservations=1`)
at 00:42Z returned HTTP 200 with the expected observation. ABS and OECD
direct paths also answered 200 in the same recheck, ruling out a network
problem on this session's side. Disagreement between the cycle's 429 and
this recheck's clean 200 is expected for this pattern: transient
rate-limiting, not a standing outage.

**Classification:** provider-side, mixed (`degraded`; only the direct data
check failed, gateway data succeeded, so this is not a gateway bug).

**History:** this is the ninth occurrence of the recurring UNICEF HTTP 429
flap. Prior occurrences: cycle 126, 178, 262, 305, 346, and the eighth at
cycle 430, all resolved within one cycle. New as of cycle 514.

**Recommended action:** none. Expect resolution by the next cycle, matching
every prior occurrence. Watch for a tenth occurrence.

**Could not determine:** whether the monitor's own next cycle (516, due
~02:01Z) actually records recovery; this run cannot wait for it and does
not call `/api/refresh` to force one.

## 2026-09-05T12:44Z - cycle 508

**Changed:** ESTAT gateway_issue -> healthy, confirming the recovery left open
by the last run (cycle 505's entry could not confirm resolution yet)

**Cycle saw:** cycle 506 (started 08:01:22Z) shows ESTAT back to `healthy`,
no failing checks. Cycles 507 and 508 (started 10:01:22Z and 12:01:22Z, the
newest at this run) both stayed healthy. No other endpoint changed status
across cycles 505-508, `stale` is false, `gateway_up` is true, and
`/api/contracts` `changes` is empty.

**Live recheck:** not needed; the monitor's own cycle 506 already shows
full recovery, one cycle after the cycle 505 timeout, matching every prior
occurrence of this pattern.

**Classification:** provider-side/self-inflicted transient (`gateway_issue`,
the gateway's own 60s call deadline firing under a slow `list_dataflows`
response from ESTAT, not a new bug) -> resolved.

**History:** this closes the twenty-eighth occurrence (cycle 505) of the
long-running ESTAT list_dataflows timeout pattern. Resolved within one
cycle, same as all twenty-seven prior occurrences on record. No escalation;
the standing recommendation (raise the gateway's call deadline, stream the
listing, or cache the parsed result in `monitor/checks_gateway.py`) remains
open as a code-change-scope fix, not something this read-only routine can
action.

**Recommended action:** none. Continue watching for a twenty-ninth
occurrence; only escalate if a future occurrence fails to resolve within
one to two cycles.

**Could not determine:** nothing outstanding for this item.

## 2026-09-05T06:43Z - cycle 505

**Changed:** ESTAT healthy -> gateway_issue, twice since the last run (last
run's state was cycle 502, healthy)

**Cycle saw:** cycle 503 (started 02:01:22Z) recorded ESTAT `gateway_issue`
with one failing check: `gateway metadata: tool call list_dataflows timed
out after 60.0s`. Cycle 504 (started 04:01:22Z) shows full recovery,
healthy. Cycle 505 (started 06:01:22Z, the newest cycle at this run) shows
`gateway_issue` again, with the identical failing check and message. No
other endpoint changed status across cycles 502-505.

**Live recheck:** direct GET of ESTAT's own dataflow listing
(`https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/dataflow/ESTAT/all/latest`)
at 06:43Z returned HTTP 200 in 26.2s, well under the gateway's 60s deadline.
The listing is a ~37 MB response, consistent with a large payload that
occasionally crosses the deadline under load rather than a hard failure.
Disagreement between the cycle's timeout and this recheck's clean 26s
response is expected for this pattern: it means the slowness is transient
and load-dependent, not a standing outage.

**Classification:** provider-side/self-inflicted transient (`gateway_issue`,
matches the standing note: this is the gateway's own 60s call deadline
firing under a slow `list_dataflows` response from ESTAT, not a new bug)

**History:** twenty-seventh and twenty-eighth occurrences of this exact
pattern (prior occurrence was cycle 498, resolved by cycle 499). The
twenty-seventh (cycle 503) resolved within one cycle, matching every prior
occurrence on record. The twenty-eighth (cycle 505) is the current status as
of this run; the live recheck above suggests it is likely to resolve on the
next cycle as usual, but that is not yet confirmed by the monitor itself.

**Recommended action:** none beyond the existing standing recommendation
(raise the gateway's call deadline, stream the dataflow listing, or cache
the parsed result in `monitor/checks_gateway.py`), which remains open as a
code-change-scope fix, not something this read-only routine can action.

**Could not determine:** whether cycle 505's occurrence has already
resolved by the time of this run; the monitor had not started a cycle 506
yet when this check ran. The next run's history will show whether it
recovered within one cycle as usual.

## 2026-09-04T18:42Z - cycle 499

**Changed:** ESTAT healthy -> gateway_issue -> healthy, flapped between runs

**Cycle saw:** cycle 498 (started 16:01:22Z) recorded ESTAT `gateway_issue`
with one failing check: `gateway metadata: tool call list_dataflows timed
out after 60.0s`. The direct path was not reported as failing. Cycle 499
(started 18:01:22Z, the newest cycle at this run) shows ESTAT back to
`healthy`, all checks passing. Cycle 497 (started 14:01:22Z, the cycle right
after the last run's cycle 496) was also healthy, so the failure was
isolated to the single cycle 498.

**Live recheck:** none needed beyond the monitor's own next cycle: cycle 499
started about 40 minutes before this check and already shows full recovery.
No other endpoint changed status across cycles 497-499, so there is no
indication of a shared network or gateway problem at that time.

**Classification:** provider-side/self-inflicted transient (`gateway_issue`,
matches the standing note: this is the gateway's own 60s call deadline
firing under a slow `list_dataflows` response from ESTAT, not a new bug)

**History:** twenty-sixth occurrence of this exact pattern (prior occurrence
was cycle 403, resolved by cycle 404). Every occurrence on record has
resolved within one cycle. Not flapping in the concerning sense; this is the
long-running expected behavior described in the skill's known-flap list.

**Recommended action:** none beyond the existing standing recommendation
(raise the gateway's call deadline, stream the dataflow listing, or cache
the parsed result in `monitor/checks_gateway.py`) which remains open as a
code-change-scope fix, not something this read-only routine can action.

**Could not determine:** nothing outstanding; the monitor and gateway were
both reachable throughout this check and the recovery is directly observed
in cycle 499.

---

## 2026-09-04T06:42Z - cycle 493

**Changed:** ILO `degraded` -> `healthy`, contract blanket-403 resolved

**Cycle saw:** at cycle 493, all twelve ILO contract assertions read `ok`
except `references:contentconstraint`, which reads `ignored` (the known
architectural fact: ILO accepts the parameter and silently drops it, not a
failure). All seven `references:*` assertions that were `broken`/403 at
cycle 490 (`all`, `children`, `contentconstraint`, `descendants`, `none`,
`parents`, `parentsandsiblings`) are back to HTTP 200. The five basic checks
stayed `ok` throughout, as they did at cycle 490 too. `/api/contracts`
`changes` for this cycle lists only the known cosmetic `encoding:structure_xml`
Content-Type parameter-order flap on ABS (verdict stays `ok`, not
re-reported per standing note), so ILO's contracts did not change between
cycle 492 and 493 -> the recovery happened at some point in cycle 491 or
492, exact cycle not observable since `/api/contracts` exposes only current
state plus the latest single-cycle diff, not a full contract history.

**Live recheck:** monitor's own cycle 493 snapshot (started 06:01:22Z,
about 40 minutes before this check) already shows full recovery with normal
latencies (342-913ms). A direct recheck from this session against
`sdmx.ilo.org` was inconclusive: `references=children`, `contentconstraint`,
and `none` returned HTTP 200, but `all`, `descendants`, and `parents` timed
out after 20s with no bytes received. A parallel direct check against ECB
(200) ruled out a general network problem on this session's side; ILO
specifically is known to be flaky under direct load (see the standing ILO
flap entries below), so the timeouts are attributed to that, not treated as
a fresh finding.

**Classification:** provider-side transient (contract-only degradation,
matches the `gateway_issue`/`degraded` distinction from cycle 490: basic
gateway and direct checks passing throughout, only the contract layer was
affected, and only briefly)

**History:** second occurrence of this exact contract-only blanket-403
shape (first was cycle 418, resolved by the next cycle). This one lasted
longer, from cycle 490 through some point in 491-492, resolved by 493 at
the latest -- roughly 2-4 hours, still well inside the one-to-few-cycle
pattern this failure mode has always shown, unlike the ninth `provider_down`
blanket episode (cycles 396-411) which ran to a ~24h standing block.

**Recommended action:** none: this closes out the cycle 490 alert as
resolved. Continue watching for a third occurrence of this exact shape.

**Could not determine:** the exact cycle within 491-492 that the contract
checks flipped back to `ok`, since the API does not expose per-cycle
contract history, only the current snapshot and the latest diff.

## 2026-09-04T00:43Z - cycle 490

**Changed:** ILO `healthy` -> `degraded`, contract-only blanket 403

**Cycle saw:** all seven non-ignored `references:*` contract assertions
(`references:all`, `references:children`, `references:contentconstraint`,
`references:descendants`, `references:none`, `references:parents`,
`references:parentsandsiblings`) flipped to HTTP 403 / verdict `broken` in
`/api/contracts` `changes` at cycle 490. The five basic checks (gateway and
direct metadata/data/json) all stayed `ok:true`, and `auth:listing`,
`constraint:availableconstraint`, `dialect:sdmx3`, `encoding:structure_xml`,
and `errors:missing_artefact` all stayed `ok`. `/api/history` still reports
`ILO` as `healthy` with `failing: []` at cycle 490, because that series
tracks only the five basic checks; the `degraded` status in `/api/status`
comes from the contract breakage alone. Cycles 476-489 (the preceding 48h)
were clean.

**Live recheck:** at 2026-09-04T00:43Z, direct queries against
`https://sdmx.ilo.org/rest/dataflow/ILO/DF_GED_XLU1_SEX_HHT_CHL_RT/latest`
with each `references=` value: `children`, `parents`, `descendants`,
`parentsandsiblings`, and `all` all HTTP 200; `contentconstraint` still HTTP
403; `none` HTTP 403 on the first check, then HTTP 200 on an immediate
second check ~15 seconds later. So most of the block had already lifted by
the time of this recheck, with `none` and `contentconstraint` still
flickering. Disagreement between the cycle snapshot (all seven broken) and
the live recheck (five of seven already recovered) confirms this is
transient, not a sustained block.

**Network sanity:** direct-hit ECB and OECD at the same time -> both HTTP
200 promptly. Only ILO is affected; the live network from this routine is
not implicated.

**Classification:** `degraded` (contract assertions broken, all five basic
checks and the non-`references:*` contract assertions passing) -> theirs,
nothing to fix in our code. This is the same contract-only blanket-403
shape first seen at cycle 418, distinct from the broader blanket-403
episodes that also fail the basic checks (cycles 382, 396-411, 442).

**History:** second occurrence of this exact contract-only shape. The first
was cycle 418, resolved by the next cycle with no recurrence through cycle
487 per the last run's open items. This is a new occurrence as of cycle
490, not yet confirmed resolved by a later monitor cycle (this run's live
recheck shows it resolving, but the monitor's own next cycle has not run
yet).

**Recommended action:** none. Watch the next cycle to confirm the
monitor's own record shows recovery; escalate only if this widens to the
basic checks or fails to clear within a cycle or two, matching the general
ILO blanket-403 family's usual one-to-two-cycle resolution pattern.

**Could not determine:** the underlying cause on ILO's side, as with every
prior occurrence of this pattern; ILO gives no public status signal.

## 2026-08-31T06:43Z - cycle 445

**Changed:** ILO `provider_down` -> `healthy`, confirmed resolved.

**Cycle saw:** cycle 443 already shows `failing: []` for ILO, and cycles
444 and 445 stay clean. This closes the blanket-403 episode reported at
cycle 442 in the previous run (see entry below), which had already been
marked "already recovered" via a live recheck at the time. This run's own
visibility (last known state was cycle 442, `provider_down`) only now
confirms the monitor's official cycle record agrees. `/api/contracts`
shows zero `changes` this cycle, consistent with all twelve ILO
assertions having reverted to their normal verdicts.

**Live recheck:** direct dataflow listing
(`https://sdmx.ilo.org/rest/dataflow/ILO/all/latest`) -> HTTP 200 at
2026-08-31T06:43Z.

**Classification:** `healthy`, both gateway and direct paths recovered ->
this was always the provider's own transient block, not ours to fix.

**History:** resolved within one cycle (443), matching the usual pattern
for this recurring ILO blanket-403 family (most episodes clear in one to
two cycles; only the 396-411 episode ran long, escalating past the
~24h/12-cycle mark). This is the eleventh recorded occurrence of the
blanket-403 shape. No new pattern.

**Recommended action:** none. Continue watching for a twelfth occurrence.

**Could not determine:** the underlying cause on ILO's side, as with every
prior occurrence of this pattern; ILO gives no public status signal.

## 2026-08-31T00:44Z - cycle 442

**Changed:** ILO `healthy` -> `provider_down`

**Cycle saw:** gateway metadata: `Error: Client error '403 Forbidden' for
url 'https://sdmx.ilo.org/rest/dataflow/ILO/all/latest'`; gateway data:
`probe status: error; HTTP 403 from provider`; direct metadata, direct
data, and direct json all `HTTP 403`. All twelve non-ignored ILO contract
assertions flipped to HTTP 403 / verdict `broken` in the same cycle
(`/api/contracts` `changes`), the same blanket shape as prior episodes.
Cycles 419 through 441 (the full 48h history window, and every cycle since
this routine's last run at cycle 439) were clean; the failure appears only
at cycle 442.

**Live recheck:** direct dataflow listing
(`https://sdmx.ilo.org/rest/dataflow/ILO/all/latest`) -> HTTP 200 at
2026-08-31T00:44Z. Direct data
(`https://sdmx.ilo.org/rest/data/DF_GED_XLU1_SEX_HHT_CHL_RT/all`) -> also
HTTP 200, though slow (~39s). Already recovered by the time of this
recheck, roughly 40 minutes after the cycle started.

**Network sanity:** direct-hit ECB and OECD at the same time -> both HTTP
200 promptly. Only ILO was affected; the live network from this routine is
not implicated.

**Classification:** `provider_down` (metadata failing on both the gateway
and direct paths) -> theirs, nothing to fix in our code. The full-basic-plus-contracts
blanket-403 shape matches the recurring ILO episode family (see prior
episodes resolved at cycles 200s-412), not the narrower gateway-issue or
contract-only variants.

**History:** this is a new occurrence as of cycle 442, the first blanket-403
episode since the ninth one resolved at cycle 412 (roughly 32 hours, cycles
396-411) and the contract-only variant at cycle 418. No second cycle of
data yet to say whether this resolves within one cycle like most priors, or
escalates like the 396-411 episode did past the ~24h/12-cycle mark.

**Recommended action:** watch the next cycle; if ILO is still down, this
is not yet the standing-block threshold (12 consecutive cycles / ~24h) but
is worth flagging again if it reaches it. No code change indicated; this
matches the provider's own known-flaky auth/rate-limit surface.

**Could not determine:** whether the underlying cause on ILO's side is the
same as previous blanket-403 episodes (no cause has ever been confirmed
for those either); ILO gives no public status signal.

## 2026-08-30T06:43Z - cycle 433

**Changed:** UNICEF `degraded` -> `healthy`, confirmed resolved.

**Cycle saw:** cycle 431 already shows `failing: []` for UNICEF, and cycles
432 and 433 stay clean. This closes the eighth occurrence of the known
UNICEF HTTP 429 flap reported at cycle 430 in the previous run (see entry
below), which had already been marked "already recovered" via a live
recheck at the time. This run's own visibility (last known state was cycle
430, degraded) only now confirms the monitor's official cycle record agrees.

**Live recheck:** direct metadata and direct data both HTTP 200 at
2026-08-30T06:43Z.

**Classification:** `healthy`, no gateway-side involvement -> this was
always the provider's own rate limiting, not ours to fix.

**History:** eighth occurrence of the recurring UNICEF 429 flap, resolved
within one cycle like all seven priors (cycle 126, 178, 262, 305, 346, 430).
No new pattern.

**Recommended action:** none. Continue watching for a ninth occurrence.

**Could not determine:** nothing outstanding; both the monitor's own history
and a live recheck agree.

## 2026-08-30T00:43Z - cycle 430

**Changed:** UNICEF `healthy` -> `degraded`

**Cycle saw:** gateway data: `probe status: error; HTTP 429 from provider.`;
direct data: `HTTP 429`; direct json: `HTTP 429`. Both gateway metadata and
direct metadata stayed `ok:true`. Cycles 428 and 429 (the two cycles since
this routine's last run at cycle 427) were both clean; the failure appears
only at the current cycle 430.

**Live recheck:** direct data (`https://sdmx.data.unicef.org/ws/public/sdmxapi/rest/data/UNICEF,GLOBAL_DATAFLOW/ALB.CME_MRY0T4._T?firstNObservations=1`)
-> HTTP 200 now, and direct metadata also HTTP 200. Already recovered by the
time of this recheck, roughly 40 minutes after the cycle started.

**Network sanity:** direct-hit ECB and ABS at the same time -> both HTTP 200.
Only UNICEF was affected in cycle 430's history; no other endpoint deviated
from `healthy` in cycles 428 through 430, so this routine's own network is
not implicated.

**Classification:** `degraded` (both gateway and direct data paths hit a
provider-side HTTP 429, metadata unaffected on both paths). Provider-side
rate limiting on the data probe specifically, not a gateway bug: the gateway
path failed with the same 429 the direct path saw, and the metadata call
(a different endpoint) succeeded on both paths throughout.

**History:** seventh occurrence of the known UNICEF 429 flap. Prior
occurrences: cycle 126, 178, 262, 305, 346, all resolved within one cycle.
This one matches the pattern: single cycle, already recovered by recheck.

**Recommended action:** none beyond the standing watch; no code change
indicated. Continue watching for an eighth occurrence.

**Could not determine:** whether cycle 431 (not yet run) will also show
`failing: []`; the live recheck confirms the provider is currently answering,
but the monitor's own next cycle is the fuller confirmation.

## 2026-08-29T06:44Z - cycle 421

**Changed:** IMF `healthy` -> `provider_down` -> `healthy`, flapped and
recovered between runs. Cycle 419 failed; cycle 420 and the current cycle
421 are clean. This routine's last recorded state (cycle 418) was healthy,
so the whole episode happened and cleared in the gap between runs.

**Cycle saw (IMF, cycle 419):** `failing` array: gateway metadata `Error:
Server error '503 Service Unavailable' for url
'https://api.imf.org/external/sdmx/2.1/dataflow/IMF.STA/all/latest'`,
gateway data `probe status: error; HTTP 503 from provider.`, direct
metadata `HTTP 503`, direct data `ReadTimeout:`. Both gateway and direct
paths failed together. Cycle 420 and 421 both show `failing: []`.

**Live recheck:** direct metadata (`https://api.imf.org/external/sdmx/2.1/dataflow/IMF.STA/all/latest`)
-> HTTP 200 now. Confirms the cycle 420 recovery is real, not a stale-cycle
artifact.

**Network sanity:** direct-hit ECB at the same time -> HTTP 200. Only IMF
was affected across all twelve endpoints in cycle 419's history, and no
other endpoint deviated from `healthy` in cycles 415 through 421, so this
routine's own network is not implicated.

**Classification:** `provider_down` (gateway and direct both failed with
`503`/timeout at the same time). Provider-side; nothing to fix in our code.

**History:** first occurrence of an IMF `provider_down` cycle found in the
last 48 hours of `/api/history`; not one of the previously tracked IMF
flap patterns (those were the cycle 161 `references:*` 401 contract flap).
Resolved within a single cycle (419 -> 420).

**Recommended action:** none needed beyond watching for a second
occurrence; single-cycle self-resolving provider outage, no code involved.

**Could not determine:** the cause of the 503s on IMF's side. No public
IMF status page was checked.

**Also noted (not a new event):** the ILO contract-only blanket-403 flap
reported at cycle 418 (previous entry below) stayed resolved through
cycles 419-421 with no second occurrence; `endpoint_status_at_last_run`
below is updated to `healthy` to match, but no new report entry is written
for it since the recovery was already confirmed live in that same cycle
418 entry.

## 2026-08-29T00:44Z - cycle 418

**Changed:** ILO `healthy` -> `degraded`. All nine of ILO's non-`ignored`
contract assertions (`auth:listing`, `constraint:availableconstraint`,
`errors:missing_artefact`, and all six `references:*` variants except
`contentconstraint`, which was already `ignored`) flipped to `403` and
verdict `broken` in the same cycle. `dialect:sdmx3` also flipped `400 -> 403`
but stayed verdict `ok` (both are non-200, so the assertion's own logic
treats them the same).

**Cycle saw (ILO basic checks):** all five basic checks (gateway metadata,
gateway data, direct metadata, direct data, direct json) report `ok: true`,
`failing: []`, in the same cycle 418. This is not the blanket-403
`provider_down` pattern from cycles 396-411 (resolved at 412): that episode
failed the basic checks too. Here only the contract probes were denied.

**Live recheck (ILO), 2026-08-29T00:44Z:**
- `GET /rest/dataflow/ILO/DF_GED_XLU1_SEX_HHT_CHL_RT/latest` (unauthenticated,
  `Accept: application/vnd.sdmx.structure+xml;version=2.1`, matches
  `auth:listing` and the references baseline) -> HTTP 200
- same URL with `?references=all&detail=allstubs` -> HTTP 200
- `/rest/availableconstraint/DF_GED_XLU1_SEX_HHT_CHL_RT/all/all/all` -> HTTP
  500 (the documented architectural fact, not new)
- `/rest/dataflow/ILO/NONEXISTENT_XYZ_2026/latest` -> HTTP 404 (expected)

All four already back to normal, roughly 43 minutes after the cycle started.
Disagreement between what the cycle saw and this recheck means transient.

**Classification:** `degraded` per `monitor/derive.py` (contract broken,
basic checks otherwise healthy). Provider-side: same URLs behind the same
network path answered fine an hour later, and every other endpoint in this
cycle was clean, so the routine's own network is not implicated.

**History:** new as of cycle 418; no prior cycle in the last 48 hours shows
this shape. It resembles the `provider_down` blanket-403 pattern (cycles
396-411) in breadth -- effectively all query shapes on ILO denied at once --
but differs in that the plain metadata/data GETs the basic checks use kept
succeeding. First occurrence of a contract-only blanket 403 while basic
checks stay healthy.

**Recommended action:** watch for a second occurrence of this exact shape
(contract probes denied, basic checks healthy). If it recurs or widens to
the basic checks too, treat it as the same recurring ILO block family
already tracked (nine prior `provider_down` episodes) rather than a new bug.

**Could not determine:** why the contract probes specifically were denied
while the basic checks were not in the same cycle -- the two request sets hit
overlapping URLs (the `auth:listing` probe and the direct metadata check use
the identical URL), so this looks like a narrow, short-lived block on ILO's
side rather than anything the request shape controls.

## 2026-08-28T12:46Z - cycle 412

**Changed:** ILO `provider_down` -> `healthy`. This is the recovery of the
standing block first reported at cycle 382 and escalated to a standing block
at cycle 409. It ran 16 consecutive cycles (396 through 411), roughly 32
hours, and cleared between cycle 411 and cycle 412.

**Cycle saw (ILO):** cycle 412's `failing` array is empty; all checks
(gateway metadata, gateway data, direct metadata, direct data, direct json)
report `ok: true`. Cycle 411 still showed the same blanket 403 shape as every
prior cycle in the episode.

**Live recheck (ILO):** `GET https://sdmx.ilo.org/rest/dataflow/ILO/all/latest`
direct at 2026-08-28T12:46:06Z -- HTTP 200. Confirms the recovery live, not a
stale-cycle artifact.

**Network sanity:** direct-hit ECB at the same moment returned HTTP 404 (a
normal response for that bare path, not a connection failure) -- the routine's
own network answered fine before and during this check.

**Contracts:** all ten previously-`broken` ILO assertions
(`auth:listing`, `dialect:sdmx3`, `errors:missing_artefact`, and all eight
`references:*` variants) now read `verdict: ok`, was `403` now `200` (or the
expected status per assertion). `constraint:availableconstraint` moved
`403 -> 500`, which is the long-documented architectural fact for ILO
(`/availableconstraint/` returns 500; constraints come via `references=all`),
not a new problem -- verdict is `ok`. `references:contentconstraint` reads
`ignored` (200, parameter silently dropped), also already-known ILO
behaviour, not new.

**Classification:** recovery from `provider_down`. No gateway-side change is
implicated; the block lifted on ILO's side the same way it did in the eight
prior shorter episodes on record (244, 251, 260, 264, 272, 281, 321, plus this
one). Nothing else changed: all other eleven endpoints stayed healthy straight
through cycles 410, 411, and 412, and no other contract assertion changed.

**Could not determine:** why the block lifted, or whether ILO made any
change on their side. No public status information was available to check.

**Recommended action:** close the "standing block needing a human decision"
item from cycle 409 as resolved. Keep watching for a tenth recurrence of this
blanket-403 pattern; if it recurs, the roughly-24h/12-cycle point is already
established as the threshold to re-flag it as a standing block rather than a
transient outage.

## 2026-08-28T06:43Z - cycle 409

**Changed:** nothing in raw status terms -- ILO `provider_down` is still
open and unchanged since cycle 406, and all other eleven endpoints stayed
healthy straight through cycles 407, 408, and 409. This entry exists
because the ILO episode has now crossed the escalation threshold the
previous run set for itself, not because any status flipped.

**Cycle saw (ILO):** same blanket shape as every prior cycle in this
episode -- gateway metadata `Client error '403 Forbidden'` on
`dataflow/ILO/all/latest`, gateway data probe HTTP 403, and all three
direct checks (metadata, data, json) also HTTP 403. Unchanged across
cycles 396 through 409, confirmed cycle-by-cycle with no gap.

**Live recheck (ILO):** re-ran `GET https://sdmx.ilo.org/rest/dataflow/ILO`
directly at 2026-08-28T06:42:57Z -- still HTTP 403. Confirmed live, not a
stale cycle artifact.

**Network sanity:** direct-hit ECB (`dataflow/ECB`) at the same moment --
HTTP 200. The routine's own network is fine; the block is isolated to ILO.

**Contracts:** the same ten ILO assertions (`auth:listing`,
`constraint:availableconstraint`, `errors:missing_artefact`, and all eight
`references:*` variants) still read `broken` with `observed: 403`, unchanged
from cycle 406 -- the same blanket condition, not a separate finding. The
one `changes` entry this cycle (ABS `encoding:structure_xml`,
charset/version parameter order, verdict stays `ok`) is the known cosmetic
flap already on record -- not re-reporting. STATSNZ `auth:listing` still
reads `capability_appeared`, unchanged since cycle 60 -- not re-reporting.

**Classification:** `provider_down` (both gateway and direct paths 403);
provider-side, nothing to fix in our code. Nothing here points at a
gateway-side cause (headers, retry pattern) as opposed to a genuine
provider-side block, but the duration itself is now the notable fact.

**History:** the blanket-403 episode (started cycle 396, 2026-08-27T04:01Z)
has now run fourteen consecutive cycles (396-409) covering 26 hours without
a single healthy reading in between, crossing the "roughly 24h/12 cycles"
mark (cycle 407-408) that the previous run explicitly set as the point to
stop treating this as a transient outage. Every prior occurrence on record
(cycles 244, 251, 260, 264, 272, 281, 321, 382) resolved within one cycle,
except 321 which took two. This occurrence is now roughly seven times
longer than the previous longest, with no sign of resolving.

**Recommended action:** treat this as a standing block, not a transient
outage. The gateway's ILO request pattern (headers, rate, or IP
reputation) likely needs review -- this is beyond what this read-only
routine can act on, but it should stop being logged as "still watching"
and start being treated as an open problem needing a human decision (e.g.
contact ILO, or route ILO calls differently).

**Could not determine:** whether this is ILO throttling/blocking the
gateway's egress IP specifically, a longer scheduled provider-side
maintenance window, or an unrelated infrastructure change on ILO's side.
The response body carries no diagnostic detail beyond a bare 403 on every
path and every check kind.

## 2026-08-28T00:43Z - cycle 406

**Changed:** ESTAT recovered: `gateway_issue` (open at cycle 403) ->
`healthy`, and has stayed healthy through cycles 404, 405, and 406. ILO
`provider_down` is still open and unchanged in status since the last run,
now ten consecutive cycles (396-406) without a healthy reading.

**Cycle saw (ESTAT):** cycle 403 was the last one showing `gateway
metadata: tool call list_dataflows timed out after 60.0s`; cycles 404-406
all show `healthy` with no failing checks.

**Cycle saw (ILO):** same blanket shape as every prior cycle in this
episode -- gateway metadata `Client error '403 Forbidden'` on
`dataflow/ILO/all/latest`, gateway data probe HTTP 403, and all three
direct checks (metadata, data, json) also HTTP 403. Unchanged across
cycles 396 through 406.

**Live recheck (ILO):** re-ran `GET https://sdmx.ilo.org/rest/dataflow/ILO/all/latest`
directly at 2026-08-28T00:43:09Z -- still HTTP 403. Confirmed live, not a
stale cycle artifact.

**Network sanity:** direct-hit ECB (`dataflow/ECB`) at the same moment --
HTTP 200. The routine's own network is fine; the block is isolated to ILO.

**Contracts:** the ten ILO assertions (`auth:listing`,
`constraint:availableconstraint`, `errors:missing_artefact`, and all eight
`references:*` variants) still read `broken` with `observed: 403`, the same
blanket-403 condition surfacing through contracts, not a separate finding.
The one `changes` entry this cycle (ABS `encoding:structure_xml`,
charset/version parameter order, verdict stays `ok`) is the known cosmetic
flap already on record -- not re-reporting. STATSNZ `auth:listing` still
reads `capability_appeared`, unchanged since cycle 60 -- not re-reporting.

**Classification:** ESTAT's recovery matches the long-running one-cycle
`list_dataflows` timeout pattern (the gateway's own 60s call deadline
firing under a slow response), not a new bug -- this is its twenty-fifth
episode overall, resolved within one cycle as usual. ILO remains
`provider_down` (both gateway and direct 403; provider-side, nothing to fix
in our code).

**History:** ILO's blanket-403 episode (started cycle 396) has now run ten
consecutive cycles (396-406), roughly 20 hours, without a single healthy
reading in between. This is short of the "roughly 24h/12 cycles" mark
(cycle 407-408) previously set as the point to treat this as a standing
block; the next run will show whether it crosses that line. All other ten
endpoints stayed healthy through cycles 404, 405, and 406, ruling out the
routine's own network for either finding.

**Recommended action:** ILO -- keep watching; if the next run still shows
no healthy reading, treat it as a standing block and flag that the
gateway's ILO request pattern (headers, rate) may need review, which is
beyond what this read-only routine can act on. No action needed for ESTAT;
already resolved.

**Could not determine:** why this ILO occurrence is running longer than
every prior one on record -- whether it is a longer provider-side outage, a
rate limit that escalated to a longer ban, or an IP/UA block on the
monitor's egress. Nothing in the response body distinguishes these; the
next run will show whether it has cleared.

## 2026-08-27T18:44Z - cycle 403

**Changed:** ILO `provider_down` still open, now eight consecutive cycles
(396-403) without resolving -- this exceeds the five-cycle mark reported
last run and keeps climbing. ESTAT flapped twice since cycle 400: `healthy`
-> `gateway_issue` (401) -> `healthy` (402) -> `gateway_issue` (403, still
open at time of writing).

**Cycle saw (ILO):** same blanket shape as every prior cycle in this
episode -- gateway metadata `Client error '403 Forbidden'` on
`dataflow/ILO/all/latest`, gateway data probe HTTP 403, and all three
direct checks (metadata, data, json) also HTTP 403. Unchanged across
cycles 396 through 403.

**Live recheck (ILO):** re-ran `GET https://sdmx.ilo.org/rest/dataflow/ILO/all/latest`
directly at 2026-08-27T18:43:24Z -- still HTTP 403. Confirmed live, not a
stale cycle artifact.

**Network sanity:** direct-hit ECB (`dataflow/ECB`) and OECD
(`dataflow/all`) at the same moment -- both HTTP 200. The routine's own
network is fine; the block is isolated to ILO.

**Cycle saw (ESTAT):** cycles 401 and 403 both show `gateway metadata: tool
call list_dataflows timed out after 60.0s`; cycle 402 was clean `healthy`
with no failing checks.

**Live recheck (ESTAT):** re-ran the direct `dataflow/ESTAT` listing just
now -- HTTP 200 in 28.4s, under the 60s deadline. Consistent with the known
pattern of the gateway's own call deadline firing under a slow response,
not a provider outage.

**Contracts:** the ten ILO assertions (`auth:listing`,
`constraint:availableconstraint`, `errors:missing_artefact`, and all eight
`references:*` variants) still read `broken` with `observed: 403`, the same
blanket-403 condition surfacing through contracts, not a separate finding.
The one `changes` entry this cycle (ABS `encoding:structure_xml`,
charset/version parameter order, verdict stays `ok`) is the known cosmetic
flap already on record -- not re-reporting. STATSNZ `auth:listing` still
reads `capability_appeared`, unchanged since cycle 60 -- not re-reporting.

**Classification:** ILO remains `provider_down` (both gateway and direct
403; provider-side, nothing to fix in our code). ESTAT is `gateway_issue`
(direct path fine, only the gateway's `list_dataflows` tool call timed out;
on our side, but the known architectural pattern, not a new bug).

**History:** ILO's blanket-403 episode (started cycle 396) has now run
eight consecutive cycles (396-403), roughly 16 hours, without a single
healthy reading in between. Every prior occurrence on record (244, 251,
260, 264, 272, 281, 321, 382) resolved within one or two cycles at most.
This is now well past all of those and is approaching the "roughly 24h/12
cycles" mark previously set as the point to treat this as a standing block
rather than a transient outage; four more cycles (24 hours from the block's
start) will cross it. ESTAT's two flaps this window (401, 403) are its
twenty-third and twenty-fourth episodes overall of the same one-cycle
`list_dataflows` timeout pattern, consistent with the long-running
architectural cause. All other ten endpoints stayed healthy through cycles
401, 402, and 403, ruling out the routine's own network for either finding.

**Recommended action:** ILO -- keep watching; if it reaches 12 consecutive
cycles (cycle 407, roughly 24h) without a healthy reading, treat it as a
standing block and flag that the gateway's ILO request pattern (headers,
rate) may need review, which is beyond what this read-only routine can act
on. No new action for ESTAT beyond the standing recommendation already on
record (raise the call deadline, stream the listing, or cache the parsed
result in `monitor/checks_gateway.py`).

**Could not determine:** why this ILO occurrence is running longer than
every prior one -- whether it is a longer provider-side outage, a rate
limit that escalated to a longer ban, or an IP/UA block on the monitor's
egress. Nothing in the response body distinguishes these; the next run
will show whether it has cleared.

## 2026-08-27T12:47Z - cycle 400

**Changed:** ILO `provider_down` still open, now five consecutive cycles
(396-400) without resolving -- this exceeds every prior occurrence on record.
ESTAT `gateway_issue` (open at cycle 397) recovered to `healthy` by cycle 398
and stayed healthy through 399 and 400.

**Cycle saw (ILO):** same blanket shape as cycle 397 -- gateway metadata
`Client error '403 Forbidden'` on `dataflow/ILO/all/latest`, gateway data
probe HTTP 403, and all three direct checks (metadata, data, json) also
HTTP 403, unchanged across cycles 396, 397, 398, 399, 400.

**Live recheck (ILO):** re-ran `GET https://sdmx.ilo.org/rest/dataflow/ILO/all/latest`
directly just now (2026-08-27T12:46Z) -- still HTTP 403. Confirmed live,
not a stale cycle artifact.

**Network sanity:** direct-hit ECB and OECD at the same moment -- both
HTTP 200. The routine's own network is fine; this is isolated to ILO.

**Cycle saw (ESTAT):** cycle 397 showed the usual `gateway metadata: tool
call list_dataflows timed out after 60.0s`; cycles 398-400 all show clean
`healthy` with no failing checks.

**Contracts:** every ILO contract assertion (`auth:listing`,
`constraint:availableconstraint`, `errors:missing_artefact`, and all eight
`references:*` variants) now reads `broken` at cycle 400, each with
`observed: 403` in place of its normal expected response. This is the same
blanket-403 condition surfacing through the contract checks, not a separate
new finding. The one contract `changes` entry this cycle (OECD
`encoding:structure_xml`, charset/version parameter order, verdict stays
`ok`) is the known cosmetic flap already on record -- not re-reporting per
the standing note. STATSNZ `auth:listing` still reads `capability_appeared`,
unchanged since cycle 60 -- not re-reporting.

**Classification:** ILO remains `provider_down` (both gateway and direct
403; provider-side, nothing to fix in our code). ESTAT is back to `healthy`,
resolving within the known one-to-two-cycle flap pattern for its
`list_dataflows` timeout.

**History:** ILO's blanket-403 episode (started cycle 396) has now run five
consecutive cycles (396, 397, 398, 399, 400) without a single healthy
reading in between. Every prior occurrence on record (244, 251, 260, 264,
272, 281, 321, 382) resolved within one or two cycles at most (321 was the
previous worst, at two cycles). This is now three cycles past that
precedent and is new territory for this pattern -- either the provider is
in a longer-than-usual outage or something about the block has changed
(e.g. it stopped being a transient rate-limit and become a standing IP or
UA block). ESTAT's timeout was a one-cycle flap, its twenty-second episode
overall, consistent with the long-running architectural pattern (the
gateway's own 60s call deadline firing under a slow response).

**Recommended action:** ILO -- keep watching; if this reaches roughly
24h/12 cycles without a healthy reading, treat it as a standing block
rather than an outage and consider whether the gateway's ILO request
pattern (headers, rate) needs review, which is beyond what this read-only
routine can act on. No action for ESTAT.

**Could not determine:** why this ILO occurrence is running longer than
every prior one -- whether it is a longer provider-side outage, a rate
limit that escalated to a longer ban, or an IP/UA block on the monitor's
egress. Nothing in the response body distinguishes these; the next run
will show whether it has cleared.

## 2026-08-27T06:43Z - cycle 397

**Changed:** ILO `healthy` -> `provider_down` (cycle 396, still open at cycle
397). ESTAT `healthy` -> `gateway_issue` (cycle 395) -> `healthy` (396) ->
`gateway_issue` (397, still open).

**Cycle saw (ILO):** gateway metadata `Client error '403 Forbidden'` on
`dataflow/ILO/all/latest`, gateway data probe HTTP 403, and all three direct
checks (metadata, data, json) also HTTP 403. Blanket failure across gateway
and direct paths alike.

**Live recheck (ILO):** re-ran `GET https://sdmx.ilo.org/rest/dataflow/ILO/all/latest`
directly just now -- still HTTP 403. Confirmed live, not a stale cycle
artifact.

**Cycle saw (ESTAT):** `gateway metadata: tool call list_dataflows timed out
after 60.0s`, direct path healthy throughout.

**Live recheck (ESTAT):** re-ran the direct `dataflow/ESTAT` listing just
now -- HTTP 200 in 32.9s, under the 60s deadline. Consistent with the known
pattern of this being the gateway's own call deadline firing under a slow
response, not a provider outage.

**Classification:** ILO is `provider_down` (both gateway and direct 403;
their problem, nothing to fix in our code). ESTAT is `gateway_issue` (direct
path fine, only the gateway's `list_dataflows` tool call timed out; on our
side, but the known architectural pattern, not a new bug).

**History:** ILO blanket-403 provider_down is now on its ninth on-record
occurrence (priors: 244, 251, 260, 264, 272, 281, 321, 382, all but 321
resolved within a single cycle; 321 took two cycles). This occurrence has
now spanned two cycles (396, 397) without resolving, matching the 321
precedent rather than the more common one-cycle recovery -- worth watching
for a third cycle. ESTAT's `list_dataflows` timeout is its twenty-second
episode overall (prior: cycle 395 resolved by 396), consistent with the
long-running flapping pattern already on record; all ten other endpoints
stayed healthy through both cycle 395 and 397, ruling out the routine's own
network.

**Recommended action:** no action for ILO (provider-side, nothing to fix in
our code); watch the next cycle for resolution. No new action for ESTAT
beyond the standing recommendation already on record (raise the call
deadline, stream the listing, or cache the parsed result in
`monitor/checks_gateway.py`), still a code-change-scope fix this read-only
routine cannot act on.

**Could not determine:** whether ILO's two-cycle persistence this time
signals something worse than the usual one-cycle blip, since it was still
failing live at the moment of this recheck; the next run will show whether
it clears within the 321-style two-cycle window or goes longer.

## 2026-08-26T18:43Z - cycle 391

**Changed:** ABS and ESTAT both `healthy` -> `gateway_issue` (cycle 389) ->
`healthy` (390, 391)

**Cycle saw:** at cycle 389 both ABS and ESTAT failed with the identical
failing check: `gateway metadata: tool call list_dataflows timed out after
60.0s`. All ten other endpoints (BIS, ECB, FBOS, ILO, IMF, OECD, SBS, SPC,
STATSNZ, UNICEF) stayed healthy through the same cycle, so this was not the
monitor's own network being unreachable.

**Live recheck:** not performed against the providers directly, since the
monitor's own history already shows recovery two cycles ago (390 and 391
both report all-healthy for both endpoints); no live evidence remains to
recheck against for a timeout that resolved on its own within one cycle.

**Classification:** `gateway_issue` for both -- the direct paths stayed
healthy, only the gateway's `list_dataflows` tool call timed out. This is
the gateway/monitor side, not a provider fault.

**History:** this is the second time ABS and ESTAT have shown `gateway_issue`
in the exact same cycle (first was cycle 319, see prior open item). Unlike
cycle 319, this occurrence carries new information: both endpoints failed
with the byte-identical failure message and the same 60-second deadline,
which points more toward a shared cause (the gateway or its host under load
for that cycle window) than coincidence. ESTAT alone has a long-standing
history of solo `list_dataflows` timeouts (nineteen prior episodes); this is
the first time that exact failure text has appeared on ABS, and the first
time it has appeared on two endpoints in the same cycle with matching text.

**Recommended action:** treat the standing recommendation for the ESTAT
timeout pattern (raise the call deadline, stream the listing, or cache the
parsed result in `monitor/checks_gateway.py`) as now also relevant to
whatever produced the ABS timeout at the same moment. Still a code-change,
not something this read-only routine can act on.

**Could not determine:** whether the shared cause is the gateway process
itself being under load, an upstream network blip affecting the monitor's
outbound calls to both providers' underlying `list_dataflows` handlers at
once, or purely a coincidence of two independent slow responses landing in
the same two-hour window. A third same-cycle occurrence, especially with
matching failure text again, would make the shared-cause reading much
stronger.

## 2026-08-26T06:45Z - cycle 385

**Changed:** ILO `provider_down` (cycle 382, open at last run) -> `healthy`
(383) -> `gateway_issue` (384) -> `healthy` (385)

**Cycle saw:** cycle 383 showed all checks passing (the blanket-403 episode
from cycle 382 cleared). Cycle 384 then showed gateway metadata HTTP 403
Forbidden and gateway data probe HTTP 403 from provider, with the direct
path healthy throughout -- a `gateway_issue` shape, not a repeat of the
provider_down episode. Cycle 385 shows all checks passing again.

**Live recheck:** a direct request to
`https://sdmx.ilo.org/rest/dataflow/ILO/all/latest` at the time of this run
returned HTTP 200. Direct requests to ECB and OECD control endpoints at the
same time also answered without error, so this routine's own network is not
a factor.

**Classification:** cycle 384 is `gateway_issue` (direct path succeeded,
gateway paths failed) -- ours, not theirs, but only while it lasted.

**History:** the cycle 382 blanket-403 (`provider_down`) episode reported
last run closed within one cycle, as all but one prior occurrence has. The
cycle 384 shape is new: both gateway metadata and gateway data 403 together,
with a fully healthy cycle (383) in between it and the provider_down episode
rather than being a direct tail of it. This does not match either previously
catalogued ILO gateway pattern (the gateway-data-only 403 flap at cycles 322
and 370, which leaves metadata passing; or the gateway-metadata-500 episode
at cycles 268-269, which is HTTP 500 not 403 and leaves data passing).
Treating it as a new, third gateway-side ILO shape to watch separately.

**Recommended action:** watch for a second occurrence of this specific
combination (gateway metadata + gateway data both 403, direct healthy, with
a healthy cycle preceding it). No code action indicated from a single
occurrence that resolved within one cycle.

**Could not determine:** whether cycle 384 was a fresh provider-side event
or a delayed tail effect of the cycle 382 episode that happened to skip
cycle 383. No other endpoint or contract changed in this window (382-385);
STATSNZ `auth:listing` remains `capability_appeared`, unchanged since cycle
60, not re-reported.

## 2026-08-26T00:42Z - cycle 382

**Changed:** ILO `healthy` -> `provider_down` (new this cycle, not yet resolved
as of this run)

**Cycle saw:** gateway metadata: HTTP 403 Forbidden from provider; gateway
data: probe status error, HTTP 403 from provider; direct metadata: HTTP 403.

**Live recheck:** a direct request to
`https://sdmx.ilo.org/rest/dataflow/ILO/all/latest` at the time of this run
returned HTTP 403, the same shape the cycle saw. Direct requests to ECB and
OECD at the same time both returned 200, ruling out this routine's own
network as the cause.

**Classification:** `provider_down` (metadata failing on both the gateway and
direct paths) -- theirs, nothing to fix in our code.

**History:** new as of cycle 382; ILO was healthy across cycles 375-381 (the
last state file, cycle 379, same branch, also recorded it healthy). This is
the eighth occurrence of the recurring ILO blanket-403 pattern (priors:
cycles 244, 251, 260, 264, 272, 281, 321; all but 321 resolved within a
single cycle, 321 took two cycles with a gateway-data-only tail at 322).

**Recommended action:** none beyond watching; every prior occurrence has
cleared on its own within one to two cycles. Re-check next run; escalate only
if this persists past cycle 383 or the recovery is staggered like cycle
321-322 was.

**Could not determine:** whether provider-side rate limiting or an IP block
is the cause; this routine has no visibility into ILO's infrastructure.

**Changed:** ABS `healthy` -> `gateway_issue` -> `healthy`, already resolved
by the time of this run

**Cycle saw (381):** gateway metadata failing with `Error:` (empty error
body), the recurring empty-error-body shape. All other ABS checks were
passing.

**Live recheck:** `/api/status` at cycle 382 shows ABS fully healthy across
all checks; the recovery had already held for one full cycle before this run
started.

**Classification:** `gateway_issue` (gateway-side metadata call failing) --
ours, matching the long-standing ABS empty-error-body flap. This is the
eleventh occurrence (the most recent prior was cycle 365, resolved by 366;
all ten prior occurrences resolved within one cycle).

**History:** resolved within a single cycle, consistent with every prior
occurrence. The underlying empty error message is still worth fixing under
code-change scope (`GatewayError`/`next_step` in `monitor/checks_gateway.py`),
not actioned by this read-only routine.

**Recommended action:** none; close this watch item. Continue watching for a
twelfth occurrence.

**Could not determine:** the underlying cause of the empty error body itself;
this remains the standing code-change-scope item, not a new investigation.

## 2026-08-25T12:44Z - cycle 376

**Changed:** ESTAT `healthy` -> `gateway_issue` -> `healthy`, already resolved
by the time of this run. Last state file (cycle 373, same branch) recorded
ESTAT healthy; history shows the change appeared at cycle 374 and had
already cleared by cycle 375, clean through cycle 376 (current). No other
endpoint changed status. `changes` array on `/api/contracts` is empty; the
only non-`ok` verdict in the current matrix is STATSNZ `auth:listing`
`capability_appeared`, which has been open and unchanged since cycle 60 and
is not re-reportable.

**Cycle saw (374):** gateway metadata failing with `tool call list_dataflows
timed out after 60.0s`. All other ESTAT checks (gateway data, direct
metadata, direct data, direct json) were not listed as failing.

**Live recheck:** cycle 376 finished at 12:02:38Z; this run started at
12:44Z, about 41 minutes later. `/api/status` shows ESTAT fully healthy
across all checks at cycle 376, and it had already recovered one full cycle
earlier (375, started 10:01:22Z). No separate direct-provider probe was
needed given two consecutive clean cycles plus this near-live status read.

**Classification:** `gateway_issue` (this routine's own 60s call deadline on
`list_dataflows` firing under provider load), matching the long-documented
ESTAT `list_dataflows` timeout pattern -- working as designed, not a gateway
bug. This is the nineteenth episode on record.

**History:** resolved within a single cycle, consistent with seventeen of
the eighteen prior episodes (the eighteenth, cycles 362-364, was the only
one to persist across three consecutive cycles before this run's last
report). No sign of multi-cycle persistence recurring this time.

**Recommended action:** none; close this watch item. Continue watching for a
twentieth episode and specifically whether multi-cycle persistence repeats.
The standing fix (raise the deadline, stream the listing, or cache the
parsed result) remains open as a code-change-scope fix, not actioned by
this read-only routine.

**Could not determine:** nothing outstanding for this entry; the resolution
is corroborated by two consecutive clean cycles and a near-live status
check.

## 2026-08-25T06:43Z - cycle 373

**Changed:** ILO `gateway_issue` -> `healthy`, resolved (already resolved by the
time of this run). Last state file (cycle 370, same branch) recorded ILO
`gateway_issue`; history shows the recovery landed at cycle 371 and has held
clean through cycles 372 and 373. No other endpoint changed status and no
non-cosmetic contract changed (`changes` array holds only the known
Content-Type parameter-order flap on ILO's `encoding:structure_xml`,
verdict stayed `ok`, not re-reportable per standing guidance).

**Cycle saw (371-373):** all five ILO checks passing (gateway metadata,
gateway data, direct metadata, direct data, direct json).

**Live recheck:** cycle 373 finished at 06:02:36Z; this run started at
06:43Z, about 40 minutes later, and `/api/status` still shows ILO fully
healthy across all checks, so the recovery has held for roughly 41 minutes
past the cycle that confirmed it. No separate direct-provider probe was
needed given three consecutive clean cycles plus this near-live status read.

**Classification:** confirms the prediction filed in the prior run's open
item -- this was the second true standalone occurrence of the
gateway-data-only 403 shape (first was cycle 370 itself; the only earlier
occurrence, cycle 322, was the tail of the cycle 321 blanket-403 episode).
It resolved within a single cycle, same as every ILO gateway_issue flap on
record. No second occurrence yet of a gateway-data-only 403 persisting past
one cycle.

**History:** ILO gateway_issue (gateway-data-only 403 flap, standalone
shape): now two occurrences, cycles 370 and (tail-end context) 322, both
resolved within one to two cycles. STATSNZ `auth:listing`
`capability_appeared` is still present at cycle 373 (first seen cycle 60);
not re-reported since it did not appear as a was/now entry in this cycle's
`changes` array.

**Recommended action:** none; close this watch item. If the gateway-data-only
403 shape recurs a third time, or persists past one cycle, that would be new
and worth deeper investigation into `probe_data_url` in
`monitor/checks_gateway.py`.

**Could not determine:** nothing outstanding for this entry; the resolution
is corroborated by three consecutive clean cycles and a near-live status
check.

## 2026-08-25T00:43Z - cycle 370

**Changed:** ILO `healthy` -> `gateway_issue`, new as of cycle 370 (current).
Last state file (cycle 367, same branch) recorded ILO healthy; history shows
it stayed clean through cycles 368 and 369, with the change appearing only at
370. No other endpoint changed status and no contract changed (`changes`
array empty at cycle 370).

**Cycle saw:** gateway data check failing with `probe status: error; HTTP 403
from provider.`. Gateway metadata (`list_dataflows`) and all three direct
checks (metadata, data, json) passed. `contracts.broken` empty; the only
`references:contentconstraint` row reads `ignored`, the known architectural
baseline for ILO, not a change.

**Live recheck:** direct `dataflow/ILO/DF_GED_XLU1_SEX_HHT_CHL_RT/latest`
returned HTTP 200 in 0.9s. The exact URL the gateway's data probe uses,
`data/ILO,DF_GED_XLU1_SEX_HHT_CHL_RT/ITA.....?firstNObservations=1`, also
returned HTTP 200, in 1.6s. A control request to ECB's direct dataflow
endpoint returned HTTP 200 too, ruling out a network-wide issue on this
routine's side. The live recheck disagrees with the cycle's failing gateway
probe: transient.

**Classification:** `gateway_issue` (direct path OK, gateway path failing) --
nominally ours, but the live recheck already resolves clean and the failure
sits entirely inside the provider round-trip (`probe_data_url` calling the
same pinned data URL that just answered 200 directly), not in any gateway
logic that transforms the request. No code site to point at from this
evidence alone.

**History:** this specific shape (gateway data check alone failing with
HTTP 403, gateway metadata and all direct checks healthy) has one prior
occurrence on record, at cycle 322, but that one was the tail end of a
blanket-403 `provider_down` episode (cycle 321) recovering in two stages
rather than one. This is the first time it has appeared standalone, with no
preceding blanket-403 cycle. ILO has a long history of separate 403-flavored
flaps (blanket `provider_down`, direct-only 403, this gateway-data-only 403);
each has resolved within one or two cycles every time it has been seen.

**Recommended action:** watch cycle 371. If it clears, file this as an
eighth blanket-403-adjacent flap variant and keep watching for a second
standalone occurrence. If it persists past cycle 371 with direct still
healthy, that would be new: no prior gateway-data-only 403 has lasted beyond
the two-cycle tail seen at 322-323, and none has occurred without a
preceding blanket-403 cycle.

**Could not determine:** why the gateway's outbound request to the exact
same URL failed at 403 while this routine's direct request to that URL
succeeded one cycle later. Could be an IP-specific block on the gateway's
egress that this routine's network cannot reproduce, or the failure could
simply have already cleared by the time of this recheck, roughly 40 minutes
after the cycle ran. No corroborating evidence to choose between them.

## 2026-08-24T18:46Z - cycle 367

**Changed (1 of 3):** ESTAT `gateway_issue` (at cycle 364, matches last state
file) -> `healthy` at cycle 365, clean through 366 and 367 (current).
Resolved.

**Cycle saw:** `gateway metadata: tool call list_dataflows timed out after
60.0s` through cycle 364, then no failing checks from 365 onward.
**Live recheck:** not needed; the monitor's own cycle 365-367 checks already
show three consecutive clean cycles (6 hours), and this is a resolution, not
an open failure.
**Classification:** `gateway_issue` resolved back to `healthy`. Same known
`list_dataflows` deadline pattern as the prior seventeen episodes.
**History:** eighteenth episode of the ESTAT `list_dataflows` timeout
pattern, previously flagged as notable for spanning cycles 362-364 (three
cycles, ~6 hours) versus one cycle for all seventeen priors. Now resolved,
having taken longer than any prior episode but recovering on its own
without intervention. Standing recommendation (raise deadline, stream
listing, or cache parsed result) remains open as a code-change-scope fix,
not actioned by this read-only routine.
**Could not determine:** whether the longer persistence this time reflects
a genuinely slower ESTAT deploy during that window or is within normal
variance for a provider whose `list_dataflows` response is already close
to the 60s deadline.

**Changed (2 of 3):** ABS `healthy` -> `gateway_issue` at cycle 365 ->
`healthy` at cycle 366, clean through 367 (current). Flapped between runs,
already resolved.
**Cycle saw:** `gateway metadata: Error:` (empty error body), the same
shape as all nine prior occurrences.
**Live recheck:** not applicable; resolved one cycle later per the
monitor's own data.
**Classification:** `gateway_issue` per `monitor/derive.py` (direct path
healthy throughout, gateway metadata failing). Matches the known ABS
empty-error-body flap.
**History:** tenth occurrence of this pattern (ninth was cycle 321,
resolved by 322). All ten occurrences have now resolved within one cycle.
The empty error message itself is still worth fixing under code-change
scope (`GatewayError`/`next_step` in `monitor/checks_gateway.py`), not
actioned here.

**Changed (3 of 3):** SBS `healthy` -> `gateway_issue` at cycle 366 ->
`healthy` at cycle 367 (current). Flapped between runs, already resolved.
Isolated to SBS: all other eleven endpoints were healthy at cycle 366.
**Cycle saw:** `gateway metadata: Error: [Errno -3] Temporary failure in
name resolution` and `gateway data: tool call probe_data_url timed out
after 60.0s`.
**Live recheck:** a plain request to `data-sdmx-disseminate.sbs.gov.ws`
from this session resolved and connected normally, consistent with the
monitor's own recovery at cycle 367.
**Classification:** `gateway_issue` per `monitor/derive.py`, but the
failure text is a DNS resolution error on the gateway's outbound call, the
same shape previously seen for FBOS at cycle 50 and treated there as
infrastructure rather than the provider being down. Since only SBS failed
this cycle while the other eleven endpoints resolved fine, this looks like
a transient DNS blip local to that one lookup rather than a network-wide
problem on the monitor's side.
**History:** first occurrence of this specific pattern for SBS. Watch for
recurrence; a second occurrence would be worth escalating as a possible
DNS caching or retry gap in the gateway's outbound calls.

**Contract changes:** one `changes` entry this cycle (ABS,
`encoding:structure_xml`, Content-Type parameter order flip), verdict
`ok`. Known cosmetic flap already on file, not re-reported as its own
item. One `capability_appeared` row (STATSNZ `auth:listing`), matching the
standing open item since cycle 60; not a new change.

**Recommended action:** none from this read-only routine on any of the
three. All three are resolved as of the current cycle.

## 2026-08-24T12:45Z - cycle 364

**Changed:** ESTAT `healthy` (at cycle 361, matches last state file, same
branch) -> `gateway_issue` at cycle 362, still `gateway_issue` at 363 and
364 (current). Ongoing, not yet resolved.

**Cycle saw (all of 362, 363, 364):** `gateway metadata: tool call
list_dataflows timed out after 60.0s`. Gateway data, direct metadata, and
direct data all passing throughout; direct json stays skipped as usual
(ESTAT does not serve SDMx-JSON).

**Live recheck:** direct `dataflow/ESTAT/all/latest` against
`ec.europa.eu` returned `HTTP 200` in 30.9s (37 MB payload), comfortably
under the 60s gateway deadline but well above ESTAT's usual response time.
Control request to ECB's direct dataflow endpoint returned `HTTP 200` in
1.0s, ruling out a network-wide issue on this routine's side.

**Classification:** `gateway_issue` per `monitor/derive.py` (direct path
healthy, gateway path timed out) -- ours in the sense that the gateway call
deadline is our own budget, tripped by provider-side slowness. Same known
`list_dataflows` deadline pattern as the prior seventeen episodes.

**History:** eighteenth episode of the ESTAT `list_dataflows` timeout
pattern. Notable departure from all seventeen priors: every previous
episode resolved within one cycle (2 hours); this one has now held for
three consecutive cycles (362, 363, 364), roughly 6 hours as of this run.
Still active at time of writing.

**Contract changes:** one `changes` entry this cycle (ABS,
`encoding:structure_xml`, Content-Type parameter order flip), verdict
`ok`. Known cosmetic flap already on file; not re-reported as its own
item.

**Recommended action:** none from this read-only routine. Standing
recommendation to raise the `list_dataflows` deadline, stream the listing,
or cache the parsed result remains open as a code-change-scope fix. Given
this episode's unusual persistence, the next run should check whether it
has resolved or is still ongoing; if still ongoing at the next scheduled
run (6+ hours further, ~4 cycles total), that would be a further escalation
worth calling out explicitly.

**Could not determine:** whether this cycle's outcome will be recorded as
resolved by the time this run's PR merges (the routine observed the state
as of 12:01-12:03 UTC cycle 364 and the live recheck a few minutes after);
whether the extended duration reflects a genuinely slower ESTAT deploy or
is coincidental variance within the existing pattern.

## 2026-08-23T00:42Z - cycle 346

**Changed:** UNICEF `healthy` (at cycle 343, matches last state file, same
branch, clean through 345) -> `degraded` at cycle 346 (current). New this
run, not seen flapping in the intervening cycles (344, 345 both healthy).

**Cycle saw:** gateway data: `probe status: error; HTTP 429 from provider`;
direct data: `HTTP 429`; direct json: `HTTP 429`. Metadata (both paths)
still passing. All 14 contract assertions still read `ok`, no entries in
`/api/contracts` `changes`.

**Live recheck:** direct `data/UNICEF,CME,1.0/all` against
`sdmx.data.unicef.org` returned `HTTP 200` on two successive tries, about
41 minutes after the cycle ran. Control request to ECB's direct data
endpoint also returned `HTTP 200`, ruling out a network-wide issue on this
routine's side.

**Classification:** `degraded` per `monitor/derive.py` (gateway and direct
paths both hit the same HTTP 429, metadata unaffected) -- provider-side
rate limiting, not a gateway bug. Already resolved by the time of the live
recheck.

**History:** fifth occurrence of the UNICEF HTTP 429 flap (priors: cycle
126, 178, 262, 305), all four priors resolved within one cycle. This one
also shows resolved already, ahead of the next scheduled cycle.

**Recommended action:** none. Watch for a sixth occurrence.

**Could not determine:** nothing outstanding; live recheck directly
corroborates recovery.

## 2026-08-21T12:43Z - cycle 328

**Changed:** ESTAT `healthy` (at cycle 325, matches last state file, same
branch) -> `gateway_issue` at cycle 326 -> `healthy` at 327, and clean
through 328 (current). Failed and recovered between runs; reporting once,
already resolved.

**Cycle saw (ESTAT, cycle 326):** `gateway metadata: tool call
list_dataflows timed out after 60.0s`. No other checks failing.

**Live recheck:** direct `dataflow/ESTAT/all/latest` against
`ec.europa.eu` returned `HTTP 200` in 28.5s, comfortably under the 60s
gateway deadline but well above ESTAT's usual response time. Control
request to ECB's direct dataflow endpoint returned `HTTP 200` in 1.2s,
ruling out a network-wide issue on this routine's side.

**Classification:** `gateway_issue` per `monitor/derive.py` (direct path
healthy, gateway path timed out) -- ours in the sense that the gateway call
deadline is our own budget, tripped by provider-side slowness. Not a bug to
fix; this is the known `list_dataflows` deadline pattern.

**History:** seventeenth episode of the ESTAT `list_dataflows` timeout
pattern (prior sixteen all resolved within one cycle; this one also
resolved within one cycle, healthy again by 327). No other endpoint
changed status in this window, and no `severe conditions` (`stale`,
`gateway_up`) were present at any point.

**Contract changes:** one `changes` entry this cycle (ABS,
`encoding:structure_xml`, Content-Type parameter order flip between
`version=2.1; charset=utf-8` and `charset=utf-8; version=2.1`), verdict
`ok`. This is the known cosmetic flap already on file; not re-reported as
its own item per the standing note. `STATSNZ auth:listing` still reads
`capability_appeared` in the current matrix but is unchanged from the last
run and does not appear in this cycle's `changes` list, so it is not new;
already tracked as an open item.

**Recommended action:** none. Standing recommendation to raise the
`list_dataflows` deadline, stream the listing, or cache the parsed result
remains open as a code-change-scope fix, not actioned by this read-only
routine.

**Could not determine:** nothing outstanding for this episode; the
provider-side latency spike and gateway-side timeout are directly
corroborated by the live recheck.

## 2026-08-21T06:43Z - cycle 325

**Changed:** one endpoint, comparing the last state file (cycle 322, same
branch) against the current cycle (325), with cycles 323-324 checked in
between.

- ILO: `gateway_issue` (at cycle 322, matches last state, gateway data probe
  still returning HTTP 403) -> `healthy` at cycle 323, and clean through 324
  and 325 (current). This closes the open item carried in the last state
  file, which asked to watch cycle 323 specifically.

**Cycle saw (ILO, cycle 323):** all five checks passing, per `/api/history`.
No `failing` entries logged for ILO at 323, 324, or 325.

**Live recheck (ILO, now):** direct `dataflow/ILO/all/latest` against
`sdmx.ilo.org` returned `HTTP 200`. A control request to ECB's direct
dataflow endpoint also returned `HTTP 200`, ruling out a network-wide issue
on this routine's side.

**Classification:** provider-side transient block (`provider_down` at 321,
theirs), fully resolved. The gateway-only tail at cycle 322 was `gateway_issue`
in the narrow sense of "gateway path still blocked after direct recovered,"
not a bug in our code -- it cleared on its own without a code change.

**History:** this is the resolution of the seventh blanket-403
`provider_down` occurrence (cycle 321, priors: 244, 251, 260, 264, 272,
281). It took two cycles to fully clear (322 partial, 323 full) instead of
the usual one -- the first time that has happened in this log, as flagged
in the last run's open items. No recurrence since; treating the "does a
staggered recovery repeat" question as answered no for now, but keeping the
underlying blanket-403 pattern itself on watch for an eighth occurrence.

**Contract changes:** two `changes` entries this cycle (ABS and ILO,
`encoding:structure_xml`, Content-Type parameter order flip between
`version=2.1; charset=utf-8` and `charset=utf-8; version=2.1`), verdict
`ok` both times. This is the known cosmetic flap already on file; not
re-reported as its own item per the standing note (verdict unchanged).

**Recommended action:** none. Close the ILO watch item from last run.

**Could not determine:** whether the two-cycle recovery shape reflects
something specific about this occurrence (e.g. an IP-level block on the
gateway's egress that needed a second retry cycle to clear) or is
coincidental variance within the existing pattern. No corroborating
evidence either way from this vantage point.

## 2026-08-21T00:43Z - cycle 322

**Changed:** three endpoints, comparing the last state file (cycle 319, same
branch) against the current cycle (322), with cycles 320-321 checked in
between.

- ABS: `gateway_issue` (at cycle 319, matches last state) -> `healthy` at 320
  -> `gateway_issue` again at 321 -> `healthy` at 322 (current). Flapped
  twice and is healthy now.
- ESTAT: `gateway_issue` (at cycle 319, matches last state) -> `healthy` from
  cycle 320 onward. Recovered and stayed healthy; this closes the "sixteenth
  episode, open as of cycle 319" item carried in the last state file.
- ILO: `healthy` through cycle 320 -> `provider_down` (blanket 403 on every
  path) at cycle 321 -> `gateway_issue` at cycle 322 (current), with only
  the gateway data probe still failing. This is new and still open as of
  this run.

**Cycle saw (ABS, cycle 321):** `gateway metadata: Error: ` (empty error
body), same shape as the cycle 319 occurrence and all priors. Direct and
gateway-data checks passing throughout.

**Cycle saw (ILO, cycle 321):** all five checks failing --
`gateway metadata: ... 403 Forbidden ...`, `gateway data: probe status:
error; HTTP 403 from provider.`, `direct metadata: HTTP 403`, `direct data:
HTTP 403`, `direct json: HTTP 403`. Cycle 322: only `gateway data: probe
status: error; HTTP 403 from provider.` remains; gateway metadata and all
three direct checks are back to passing.

**Live recheck (ILO, now):** direct `dataflow/ILO/DF_GED_XLU1_SEX_HHT_CHL_RT/latest`
against `sdmx.ilo.org` returned `HTTP 200` in 0.8s. Direct
`data/ILO,DF_GED_XLU1_SEX_HHT_CHL_RT/ITA.....?firstNObservations=1` (the
same URL the gateway's data probe uses) returned `HTTP 200` in 2.0s. The
provider answers cleanly from this routine's network right now, disagreeing
with the still-failing gateway data probe as of cycle 322 -- consistent with
either a residual, gateway-IP-specific block left over from the cycle 321
outage, or the gateway probe simply not having run again since cycle 322
started.

**Classification:** ABS `gateway_issue` (ours, in the empty-error-body sense
already on file) both times. ILO `provider_down` at 321 (theirs; nothing to
fix in our code), moving to `gateway_issue` at 322 (direct path recovered,
gateway path still failing on the data check specifically -- notable
because prior blanket-403 episodes always resolved cleanly to `healthy` in
one jump, not a staggered recovery like this).

**History:** ABS empty-error-body flap, ninth occurrence (eighth was cycle
319, itself resolved by 320; this is a second flap four hours later, also
resolved within one cycle). ESTAT timeout, confirms the sixteenth episode
closed clean at cycle 320 as expected from all fifteen priors. ILO
blanket-403 `provider_down`, seventh occurrence (priors: 244, 251, 260, 264,
272, 281, all resolved within one cycle) -- but this is the first time the
very next cycle did not come back fully healthy; instead the gateway data
check alone is still open one cycle later. That partial-recovery shape has
no precedent in this log.

**Recommended action:** watch cycle 323 for the gateway data probe to clear.
If it does, this reads as a slightly longer tail on an already-known
pattern. If it is still failing at 323 while direct stays healthy, treat it
as a second occurrence of a genuine `gateway_issue` (distinct from the
cycles 268-269 metadata-500 pattern, since this one is the data check and a
403, not a 500) and escalate per that pattern's standing "spans more than
one cycle" trigger.

**Could not determine:** whether the still-failing ILO gateway data probe
reflects a block on the gateway's own outbound IP that this routine's
network cannot reproduce (this routine's direct recheck succeeded, but it
runs from a different network path than the gateway), or simply that the
gateway has not re-probed since cycle 322 began and would already show
healthy if polled again right now.

## 2026-08-20T18:43Z - cycle 319

**Changed:** ABS `healthy` -> `gateway_issue` and ESTAT `healthy` ->
`gateway_issue`, both new as of this cycle. The prior state file (cycle 316,
this same branch) recorded both as healthy; history shows both clean through
cycle 318 and both failing starting at cycle 319, the current cycle. No
intermediate cycles to check since the last run was the immediately
preceding one.

**Cycle saw (ABS):** `gateway metadata: Error: ` (empty error body), direct
metadata/data/json and gateway data all passing.

**Cycle saw (ESTAT):** `gateway metadata: tool call list_dataflows timed out
after 60.0s`, direct metadata/data/json and gateway data all passing.

**Live recheck:** direct `dataflow/ABS/all/latest` against
`data.api.abs.gov.au` returned `HTTP 200` in 35.2s. Direct
`dataflow/ESTAT/all/latest` against `ec.europa.eu` returned `HTTP 200` in
28.7s. Both comfortably above their usual latency and close to or past the
60s gateway call deadline, consistent with provider-side slowness rather
than an outage. Checked ECB and BIS directly at the same time as a network
sanity check; both answered quickly, so the slowness is specific to ABS and
ESTAT, not this routine's network path.

**Classification:** both `gateway_issue` per `monitor/derive.py` (direct
path healthy, gateway path failing -- ours in the sense that gateway call
deadlines are our own budget, tripped by provider-side slowness).

**History:** ABS empty-error-body gateway metadata flap, eighth occurrence
(prior seven: most recently cycle 295, resolved by 296; before that cycle
206 and earlier). Always resolved within one cycle. ESTAT `list_dataflows`
timeout, sixteenth episode (prior fifteenth: cycle 312, resolved by 313).
Also always resolved within one cycle. Both endpoints failing in the same
cycle is new -- no prior entry shows them coinciding -- but each pattern
individually is well established and neither implicates the other.

**Recommended action:** none beyond watching the next cycle for recovery,
consistent with sixteen and eight priors respectively. Escalate for real if
either fails to clear by cycle 320, or if this becomes a pattern of the two
coinciding.

**Could not determine:** whether the same-cycle coincidence reflects a
shared upstream cause (e.g. broad EU/AU network congestion at this hour) or
is pure chance given how frequently each pattern occurs independently.

## 2026-08-20T06:43Z - cycle 313

**Changed:** ESTAT `healthy` -> `gateway_issue` -> `healthy`, flapped and
recovered between runs. The last state file (written at cycle 310) recorded
ESTAT as healthy; history shows it dropped at cycle 312 and was back to
healthy by cycle 313, the current cycle.

**Cycle saw:** cycle 312 failing array: `gateway metadata: tool call
list_dataflows timed out after 60.0s`. Direct metadata/data/json and gateway
data were not in the failing list, so only the gateway `list_dataflows` call
tripped the 60s deadline. Cycle 313: `failing: []`, all checks passing.

**Live recheck:** performed now, direct against `ec.europa.eu`. Requested
`dataflow/ESTAT/all/latest` and got `HTTP 200` in 31.1s, comfortably inside
the 60s deadline but close enough to it to confirm the provider is still
running slow under load rather than genuinely down.

**Classification:** was `gateway_issue` per `monitor/derive.py` while open
(direct path not in the failing list, gateway `list_dataflows` timed out --
ours, in the sense that the 60s deadline is our own call budget firing under
provider-side slowness). No longer applicable; resolved.

**History:** fifteenth episode of this exact ESTAT `list_dataflows` timeout
pattern (open_items on file: fourteenth episode was cycles 291-292, resolved
by 293). Like all fourteen priors, this one resolved by the very next cycle.
The standing recommendation (raise the deadline, stream the listing, or
cache the parsed result) remains an open code-change-scope item, not
actioned by this read-only routine.

**Recommended action:** none beyond continuing to watch; still resolving
within one cycle every time. Reconsider the code-change fix if a future
episode spans more than one cycle, which none of the fifteen have yet.

**Could not determine:** the exact load conditions on Eurostat's dissemination
API that push `list_dataflows` past 60s on some cycles and not others.

No other endpoint changed status (ABS, BIS, ECB, FBOS, ILO, IMF, OECD, SBS,
SPC, STATSNZ, UNICEF all healthy at cycle 310 and remain healthy at 313). No
contract assertions changed (`/api/contracts` `changes: []`, no `broken` or
`capability_appeared` verdicts). `stale: false`, `gateway_up: true`,
`drift: []` at cycle 313.

## 2026-08-19T18:42Z - cycle 307

**Changed:** UNICEF `healthy` -> `degraded` -> `healthy`, flapped and recovered
between runs. The last state file (written at cycle 304) recorded UNICEF as
healthy; history shows it dropped at cycle 305 and was back to healthy by
cycle 306, confirmed clean through the current cycle, 307.

**Cycle saw:** cycle 305 failing array: `direct data: HTTP 429`, `direct
json: HTTP 429`. Direct metadata and both gateway checks were not in the
failing list, so only the two rate-limited paths tripped. Cycle 306 onward:
`failing: []`.

**Live recheck:** performed now, ~13.5 hours after the failing cycle. UNICEF
metadata endpoint (`dataflow/UNICEF/all/latest`) returned `200`. A control
request against a different provider (ECB) also returned `200`, ruling out
a network-side cause for the recheck itself. Consistent with a transient
provider-side rate limit that has since cleared.

**Classification:** was `degraded` while open (mixed: only the direct
data/json paths failing, HTTP 429). No longer applicable; resolved.

**History:** fourth occurrence of this exact HTTP 429 pattern on UNICEF.
Priors: cycle 126, cycle 178, cycle 262 (per `open_items` in the state
file). All four resolved within one cycle of being observed, same as this
one.

**Recommended action:** none beyond continuing to watch. Four occurrences
of a single-cycle 429 that clears on its own is not yet a pattern that
needs a code change (e.g. backoff/retry on the direct data path); reconsider
if a future occurrence spans more than one cycle.

**Could not determine:** the exact request volume or timing that triggered
UNICEF's rate limit, since the monitor does not log request counts.

## 2026-08-19T00:43Z - cycle 298

**Changed:** ABS `gateway_issue` -> `healthy`, resolved by cycle 296. Recovered
between runs: the last state file (written at cycle 295) recorded ABS as
still open, but the routine that wrote it could not yet see cycle 296.

**Cycle saw:** cycle 295 failed with `gateway metadata: Error: ` (empty error
body), direct path healthy throughout, same shape as the six prior
occurrences of this pattern (most recently cycle 206). Cycle 296 onward:
`failing: []`, all checks passing. Clean through the current cycle, 298.

**Live recheck:** not performed. The failing cycle is already ~30 hours old
and three consecutive later cycles (296, 297, 298) confirm recovery, so a
live recheck would not add information the monitor's own history doesn't
already show.

**Classification:** was `gateway_issue` per `monitor/derive.py` while open
(direct path healthy, gateway path failing -- ours). No longer applicable;
resolved.

**History:** seventh occurrence of this exact empty-error-body pattern
(priors: cycle 26 and five more through cycle 206). All seven, including
this one, resolved by the cycle immediately following the one where they
were first observed -- consistent with the established pattern, not an
escalation. The previous run's note calling this "the first time it has not
resolved within the same cycle it was observed" was a snapshot taken before
cycle 296's data existed; with cycle 296 in hand, this occurrence behaved
exactly like the prior six.

**Recommended action:** none beyond the standing code-change-scope item
already on file: the empty error message (`GatewayError`/`next_step` in
`monitor/checks_gateway.py`) is itself worth fixing so a future empty-body
failure is diagnosable without waiting a cycle.

**Could not determine:** the underlying cause of the transient gateway
metadata failure at cycle 295 (no error detail beyond the empty body).

No other endpoint changed status (BIS, ECB, ESTAT, FBOS, ILO, IMF, OECD,
SBS, SPC, STATSNZ, UNICEF all healthy at cycle 295 and remain healthy at
298). No contract assertions changed (`/api/contracts` `changes: []`, no
`broken` or `capability_appeared` verdicts). `stale: false`, `gateway_up:
true` at cycle 298.

## 2026-08-18T18:44Z - cycle 295

**Changed:** OECD `gateway_issue` -> `healthy`, resolved by cycle 293 (was
open cycles 290-292, three cycles / ~6 hours). ESTAT `gateway_issue` ->
`healthy`, resolved by cycle 293 (was open cycles 291-292, two cycles).
ABS `healthy` -> `gateway_issue`, new as of cycle 295 (`gateway metadata:
Error: `, empty error body, direct path healthy). Three separate
findings, reported together since they all landed in the same poll.

**Cycle saw:**
- OECD (293-295, all healthy): no failing checks; the cycle 290-292 403
  Forbidden on gateway `list_dataflows` and gateway data probe is gone.
- ESTAT (293-295, all healthy): no failing checks; the cycle 291-292
  `list_dataflows` 60s timeout is gone.
- ABS (295, `gateway_issue`): gateway metadata check failed with
  `error: "Error: "` (empty body), 2 attempts, latency 32.7s. Gateway
  data, direct metadata, direct data, direct json all HTTP 200 /
  succeeded normally in the same cycle. No ABS contract assertion broke.

**Live recheck (18:44Z):** ABS direct metadata `GET
https://data.api.abs.gov.au/rest/dataflow/ABS/all/latest?references=none`
-> first two attempts from this session timed out at the TLS handshake
(connection hung after `CONNECT` and `Client Hello`, no response) while
ECB and BIS answered normally through the same proxy in ~1.2s each,
ruling out a session-wide network problem; a third attempt succeeded,
HTTP 200 in 1.5s with a normal SDMx-ML structure payload. Treat the
timeouts as noise on this session's path to ABS specifically, not
evidence about the provider or the gateway. Could not recheck the
gateway path itself (`sdmx-mcp-gateway-production.up.railway.app` is
outside this session's network allowlist, as in every prior run).

**Classification:** OECD and ESTAT -- both resolved, no classification
needed going forward; while open both were `gateway_issue` per
`monitor/derive.py` (direct healthy, gateway failing, ours to explain).
ABS -- `gateway_issue`, direct path healthy throughout, so this is ours,
not ABS's.

**History:**
- OECD: this closes the first-ever multi-cycle occurrence of this
  pattern for OECD (cycles 290-292, flagged in the prior run as unusual
  because it didn't clear within one cycle like every other known
  gateway/direct flap here). It did eventually self-resolve, just slower
  than the norm. Watch for a second occurrence; if a future one also
  spans more than one cycle this stops looking like a fluke.
- ESTAT: the fourteenth episode of the known `list_dataflows` 60s-timeout
  pattern (first to span two cycles, per the prior run) is now resolved.
  Fifteenth-episode watch stands; the standing recommendation (raise the
  deadline, stream the listing, or cache the parsed result) is still
  open as a code-change-scope fix.
- ABS: this is the seventh occurrence of the known gateway-metadata
  empty-error-body flap (`Error: ` with no message), first seen cycle 26,
  sixth occurrence at cycle 206 (per prior-run `open_items`), all six
  resolved within one cycle. (Separate from the one-off 502 Bad Gateway
  variant at cycle 198, a different error shape.) Cycle 296 (due
  ~20:01Z) will show whether this seventh occurrence also clears within
  one cycle.

**Recommended action:** OECD and ESTAT -- none beyond continuing to
watch; both resolved on their own as chronic patterns have before. ABS --
none yet; this is a known chronic flap that has always cleared in one
cycle. If ABS is still `gateway_issue` at cycle 296, that would be the
first time this pattern spans more than one cycle, matching the
escalation condition already used for OECD and ESTAT, and would be worth
raising as a real incident (plus still worth fixing the empty error
message itself under code-change scope, in `monitor/checks_gateway.py`).

**Could not determine:** whether OECD's and ESTAT's resolutions happened
gradually or all at once between cycles 292 and 293, since this run
skipped straight from 292 to 295 (the routine runs every ~6 hours, cycles
are 2 hours apart, so intermediate cycle 293-294 detail beyond `series`
status is not available). Also could not determine the actual cause of
ABS's empty gateway error, same as every prior occurrence of this
pattern -- the gateway's own logs are not visible from here.

## 2026-08-18T12:45Z - cycle 292

**Changed:** OECD `healthy` -> `gateway_issue` as of cycle 290, still
`gateway_issue` at cycle 292 (three consecutive cycles, about 6 hours).
ESTAT `healthy` -> `gateway_issue` at cycle 291, still `gateway_issue` at
cycle 292 (two consecutive cycles). Reported together since both are the
same shape (gateway path failing, direct path healthy), but they are two
separate findings.

**Cycle saw (292, 2026-08-18T12:01:22Z):**
- OECD: gateway metadata `list_dataflows` -> `Error: Client error '403
  Forbidden' for url 'https://sdmx.oecd.org/public/rest/dataflow/all/all/latest'`
  (2 attempts). Gateway data probe also failed with the same HTTP 403.
  Direct metadata, direct data, and direct json all HTTP 200. No OECD
  contract assertion broke.
- ESTAT: gateway metadata `list_dataflows` -> `tool call list_dataflows
  timed out after 60.0s` (2 attempts). Gateway data, direct metadata,
  direct data all healthy; direct json is permanently skipped by design
  (Eurostat has no SDMx-JSON). No ESTAT contract assertion broke.

**Live recheck (12:45Z):**
- OECD: `GET https://sdmx.oecd.org/public/rest/dataflow/all/all/latest`
  from this session -> HTTP 200, normal SDMx-ML structure response, no
  challenge page. The exact URL the gateway's `list_dataflows` call
  failed on answers fine from here.
- ESTAT: `GET
  https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/dataflow/ESTAT/all/latest`
  -> HTTP 200 in ~29s, well under the 60s deadline the gateway hit.
- Could not recheck the gateway path itself: the gateway's own host
  (`sdmx-mcp-gateway-production.up.railway.app`, from `monitor/main.py`
  `GATEWAY_URL`) is not on this environment's network allowlist and the
  proxy returns `403` for it. Only the monitor and the provider hosts
  listed in the skill are reachable from here.

**Classification:** `gateway_issue` per `monitor/derive.py` for both:
direct path healthy, gateway path failing, both are ours to explain, not
the providers'.

**History:**
- OECD: not in the known chronic-flap list. First occurrence found in
  `/api/history?hours=48`; no prior OECD gateway_issue in that window.
  New as of cycle 290 and has not self-resolved across cycles 290, 291,
  292 -- the known chronic gateway/direct flaps in this repo (ESTAT
  timeout, ABS empty-error) have always cleared within one cycle. This
  one has not, which is the reason to escalate rather than wait quietly.
- ESTAT: this is the fourteenth occurrence of the known `list_dataflows`
  60s-timeout pattern (prior episodes at cycles 285 and earlier per
  `triage-state.json` open items, thirteen total). Every prior episode
  resolved within one cycle. This one is still open at the next cycle
  (291 -> 292), which is new for this pattern and matches the escalation
  condition the prior run's state file called out ("escalate if a future
  episode still shows degraded/failing when the next cycle completes").

**Recommended action:** OECD -- since the direct path (same URL, from two
different networks) answers 200 with no Cloudflare challenge, the most
likely explanation is that OECD is blocking or rate-limiting the
gateway's own outbound IP (Railway) specifically, not a bug in the
request the gateway sends; worth checking the gateway's outbound
IP/User-Agent against OECD's Cloudflare rules if this persists past the
next cycle. ESTAT -- treat the same 60s-deadline fix already on record
(raise deadline, stream the listing, or cache the parsed result) as more
urgent than before, since this episode has now outlasted every prior one;
otherwise watch the next cycle before concluding it is a new, distinct
failure mode.

**Could not determine:** whether OECD's 403 is IP-based blocking, a
rate limit, or a header/User-Agent difference specific to the gateway's
MCP-driven request, since the gateway host itself is not reachable from
this session to test directly. Also could not determine whether either
episode will still be open at the next cycle, since this recheck happened
mid-episode.

## 2026-08-18T00:42Z - cycle 286

**Changed:** ILO `healthy` -> `degraded` at cycle 286 (direct metadata,
direct data both HTTP 403). ESTAT `healthy` -> `gateway_issue` at cycle
285, recovered by cycle 286. Reported together, both matching known
chronic patterns.

**Cycle saw (286, 2026-08-18T00:01:22Z):** ILO direct metadata and direct
data both HTTP 403 (2 attempts each). ILO direct json and both gateway
checks (metadata, data) stayed healthy throughout. No ILO contract
assertion broke; `references:contentconstraint` still reads `ignored` as
expected.
**Live recheck (00:42Z, ~40 min after the cycle):** direct metadata `GET
https://sdmx.ilo.org/rest/dataflow/ILO/DF_GED_XLU1_SEX_HHT_CHL_RT/latest`
-> HTTP 200. direct data `GET
https://sdmx.ilo.org/rest/data/ILO,DF_GED_XLU1_SEX_HHT_CHL_RT/ITA.....?firstNObservations=1`
-> HTTP 200. Both direct paths are back up; the 403 is already gone
ahead of the monitor's next cycle (due 02:01:22Z).
**Classification:** `degraded` per `monitor/derive.py` as recorded at
cycle 286, only the direct path failing, gateway path unaffected
throughout. Live recheck shows this has already self-resolved.
**History:** this is (by count) the tenth occurrence of the ILO
direct-path 403 flap. Prior occurrences: cycle 32, 94, 159, 166, 202, 238,
244, 249, 267 (the ninth, broader, hit all three direct checks; this one
hit two). Consistent with the established pattern of ILO periodically
blocking its direct REST path (likely WAF/Cloudflare-side) and
self-clearing within a cycle or two.
**Recommended action:** none. Continue treating as chronic and
self-resolving. Escalate only if a future occurrence spans more than one
cycle when next checked, or broadens beyond the direct path to include
the gateway path.
**Could not determine:** whether this occurrence had already cleared
before cycle 286 finished recording it, since the live recheck happened
well after the cycle ran.

**ESTAT, same window:** cycle 285 (2026-08-17T22:01:22Z) showed
`gateway_issue`, `gateway metadata: tool call list_dataflows timed out
after 60.0s`. Recovered by cycle 286, healthy. This is the thirteenth
episode of the known `list_dataflows` timeout-under-load pattern (twelfth
resolved by cycle 244). No live recheck needed; the monitor's own next
cycle already shows recovery. Standing recommendation to raise the
gateway call deadline, stream the listing, or cache the parsed result
remains open as a code-change-scope fix, unchanged from prior runs.

**Also observed, not alerted:** ECB `constraint:availableconstraint` and
`references:none` contract assertions each show a `was`/`now` pair in
`/api/contracts` `changes` (504 -> 404 and 504 -> 200 respectively).
`verdict` stayed `ok` throughout for both -- this is a transient timeout
on the assertion probe itself, not a change in what the gateway can rely
on, and ECB's basic health checks stayed `healthy` across cycles 280-286
with no failing checks recorded. Not reported as an incident; noted here
only because it appeared in the same poll.

No other endpoint changed status across cycles 283-286 (the remaining ten
endpoints stayed `healthy` throughout). `STATSNZ auth:listing`
`capability_appeared` is still present (open since cycle 60, listing
served without credentials) but unchanged from the last run, so not
re-reported here.

## 2026-08-17T18:43Z - cycle 283

**Changed:** ILO `healthy` -> `provider_down` at cycle 281, recovered by
cycle 282. Reported once, already resolved.

**Cycle saw (281, 2026-08-17T14:01:22Z):** all five ILO basic checks failing
with HTTP 403 (`gateway metadata`, `gateway data`, `direct metadata`,
`direct data`, `direct json`). Classified `provider_down`. Recovered by
cycle 282 (2026-08-17T16:01:22Z), all checks healthy, and still healthy at
cycle 283 (2026-08-17T18:01:22Z).
**Live recheck (18:43Z, direct metadata `GET
https://sdmx.ilo.org/rest/dataflow/ILO/all/latest`):** HTTP 200. Confirms
the cycle-282/283 recovery; the 403 is gone.
**Classification:** `healthy` per `monitor/derive.py`, fully recovered
after one cycle.
**History:** this is the sixth occurrence of the ILO blanket-403
`provider_down` pattern (all five checks failing with 403 simultaneously,
both gateway and direct paths). Prior occurrences: cycle 244, 251, 260,
264, 272, all resolved within one cycle. This one also resolved within one
cycle, consistent with the established pattern of ILO periodically
blocking all paths (likely WAF/Cloudflare-side) and self-clearing.
`/api/contracts` `changes` for cycle 283 is empty; no contract assertion
moved.
**Recommended action:** none. Continue treating this as a chronic,
self-resolving ILO pattern. Escalate only if a future occurrence spans
more than one cycle, or if the occurrence rate visibly increases.
**Could not determine:** nothing outstanding; the live recheck confirms
the resolution the history series already showed.

No other endpoint changed status across cycles 280-283 (all eleven other
endpoints stayed `healthy` throughout). `STATSNZ auth:listing`
`capability_appeared` is still present (open since cycle 60, listing
served without credentials) but unchanged from the last run, so not
re-reported here.

## 2026-08-17T06:52Z - cycle 277

**Changed:** ILO `degraded` -> `healthy`, `references:contentconstraint`
`broken` -> `ignored`. This closes the watch item opened at cycle 274.

**Cycle saw (277, 2026-08-17T06:01:22Z):** all five ILO basic checks
passing. `references:contentconstraint` reads `ignored` (expected 200,
observed 200, byte-identical to `references=none`), matching the
pre-existing architectural baseline. `/api/contracts` `changes` for this
cycle contains one entry, unrelated to ILO (`ABS encoding:structure_xml`
content-type parameter order, `ok` both before and after, matching the
already-documented cosmetic flap; not re-reported).
**Live recheck (06:52Z, three requests to the same
`DF_GED_XLU1_SEX_HHT_CHL_RT?references=contentconstraint&detail=allstubs`
URL used at cycle 274):** 3 of 3 returned HTTP 200, consistent with the
current `ignored` reading and with none of them reproducing the cycle-274
500.
**Classification:** `healthy` per `monitor/derive.py`. Fully recovered.
**History:** `/api/history` reports basic-check status `healthy` for
cycles 274 through 277 (the `degraded` classification at cycle 274 came
from the contract layer, which `/api/history`'s per-cycle series does not
carry). The `changes` array's silence about ILO between cycles 275-277
indicates the assertion was already back to `ignored` well before this
run, consistent with the cycle-274 report's read that this was transient
WAF/Cloudflare-side flakiness rather than a durable change. Did not persist
beyond one cycle and did not recur a third time, so per the cycle-274
watch note this does not escalate.
**Recommended action:** none. Close this watch item. Continue treating a
third occurrence of this specific assertion flapping, or a `broken` reading
that persists past one cycle, as the threshold for a real investigation.
**Could not determine:** nothing outstanding on this item.

No other endpoint changed status across cycles 275-277 (all eleven other
endpoints stayed `healthy` throughout), and no other contract assertion
changed.

## 2026-08-17T00:45Z - cycle 274

**Changed:** ILO `healthy` -> `degraded` (contract `references:contentconstraint`
`ok`/`ignored` -> `broken`). Also, between this run and the last: ILO
blanket-403 `provider_down` at cycle 272, recovered by cycle 273.

**Cycle saw (272, 2026-08-16T20:01:22Z):** all five ILO checks failing with
HTTP 403 (`gateway metadata`, `gateway data`, `direct metadata`, `direct
data`, `direct json`). Classified `provider_down`. Recovered by cycle 273
(2026-08-16T22:01:22Z), all checks healthy.
**Cycle saw (274, 2026-08-17T00:01:22Z):** all five basic checks passing.
The `references:contentconstraint` contract assertion, which has read
`ignored` (accepted 200, payload byte-identical to `references=none`) for
every prior cycle, this time got `expected 200, observed 500` and was
classified `broken`. This is the sole entry in `/api/contracts` `changes`
for this cycle; nothing else in the matrix moved.
**Live recheck (00:44Z, five requests to
`https://sdmx.ilo.org/rest/dataflow/ILO/DF_GED_XLU1_SEX_HHT_CHL_RT/latest?references=contentconstraint&detail=allstubs`):**
4 of 5 returned HTTP 200 with a 1973-byte body byte-identical (apart from
the message ID and Prepared timestamp) to a `references=none` fetch taken
in the same window, i.e. `ignored`, matching the documented baseline. 1 of 5
returned HTTP 403. None reproduced the 500 the monitor saw at cycle 274.
**Classification:** `degraded` per `monitor/derive.py` (contract broken,
basic checks all passing). The live recheck disagrees with the cycle-274
observation, which points to transient flakiness on ILO's side rather than
a durable behavior change, consistent with ILO's already-documented
Cloudflare/WAF flakiness (blanket-403 episodes, direct-path 403 flap).
**History:** this exact assertion flapped once before, cycle 199 only
(`ignored-vs-ok blip`), with no recurrence through cycle 271. This is the
second occurrence, and the first to be classified `broken` rather than a
same-cycle blip that self-resolved before being observed live. The cycle-272
blanket-403 episode is the fifth occurrence of that pattern (prior: 244,
251, 260, 264), each one-cycle and self-resolved; this is unremarkable per
prior runs' watch note.
**Recommended action:** do not file a code fix. Watch cycle 275
(due approximately 2026-08-17T02:01Z) to confirm the contract reading
returns to `ok`/`ignored`. If `broken` persists for more than one cycle, or
recurs a third time, treat it as a real change in ILO's handling of this
parameter rather than WAF noise.
**Could not determine:** whether the HTTP 500 the monitor captured at
cycle 274 came from the same Cloudflare/WAF layer producing the blanket-403
episodes, or a distinct backend fault. ILO gives no error body distinguishing
the two failure modes.

No other endpoint changed status across cycles 271-274, and no other
contract assertion changed.

## 2026-08-16T18:42Z - cycle 271

**Changed:** ILO `gateway_issue` (cycles 268-269) -> `healthy` (cycles 270-271).
Recovered before this run started; nothing was open at check time.

**Cycle saw (268, 12:01:22Z and 269, 14:01:22Z):** gateway metadata failing
with `Error: Server error '500 Internal Server Error' for url
'https://sdmx.ilo.org/rest/dataflow/ILO/all/latest'`. Direct path stayed
healthy across both cycles.
**Cycle saw (270, 16:01:22Z and 271, 18:01:22Z):** all ILO checks passing,
gateway metadata included.
**Live recheck:** `GET https://sdmx.ilo.org/rest/dataflow/ILO/all/latest`
returns HTTP 200 now, consistent with cycles 270-271.
**Classification:** was `gateway_issue` per `monitor/derive.py` (ours, not
provider's, since direct never broke). Fully recovered; no code fix pending.
**History:** the episode spanned two consecutive cycles (268-269, about 4
hours), which meets the escalation threshold the previous run set for this
exact watch item ("escalate ... only if gateway metadata keeps failing while
direct stays healthy across more than one cycle"). It self-resolved before
any deeper investigation was needed. This was the first occurrence of this
specific HTTP-500-on-gateway-metadata pattern in ILO's catalogued history.
**Recommended action:** none required now, the episode is closed. If a
similar >1-cycle gateway-only 500 recurs on ILO's dataflow listing, it is
worth checking whether the gateway is retrying/caching a request shape that
triggers this, since the direct path never showed the same 500 in the same
window.
**Could not determine:** why the gateway path returned 500 for two cycles
while the direct path never did. The cause resolved on its own before it
could be inspected further, so it remains unexplained.

No other endpoint changed status across cycles 268-271, and no contract
assertion changed (`changes` array empty; `STATSNZ auth:listing` remains the
only `capability_appeared`, unchanged from prior runs).

## 2026-08-16T12:44Z - cycle 268 (still open at report time)

**Changed:** ILO `healthy` (cycle 265, baseline) -> `degraded` (cycle 267) ->
`gateway_issue` (cycle 268, current). Not yet resolved as of this run.

**Cycle saw (267, 2026-08-16T10:01:22Z):** all three direct-path checks
failed with HTTP 403 (direct metadata, direct data, direct json). Gateway
paths were fine that cycle.
**Cycle saw (268, 2026-08-16T12:01:22Z):** direct paths recovered (all
200), but gateway metadata now failed: `Server error '500 Internal Server
Error' for url 'https://sdmx.ilo.org/rest/dataflow/ILO/all/latest'`.
Gateway data still succeeded. Monitor classifies the endpoint
`gateway_issue` (direct path OK, gateway path failing).
**Live recheck (12:44Z, about 40 minutes after cycle 268):** a direct GET
to that same URL (`https://sdmx.ilo.org/rest/dataflow/ILO/all/latest`)
also returned HTTP 500, but with a different body than the gateway's
error: `Value cannot be null. (Parameter 'Indicator 'EIP_3EET_SEX_AGE_NB'
is not found in the indicator codelist dictionary.')`. All other providers
checked healthy in this same window, so this is not a network problem on
this run's side.
**Classification:** monitor says `gateway_issue` (ours) based on cycle
268's snapshot. The live recheck disagrees: the *direct* path, hitting the
identical URL, also failed just afterward, with a distinct server-side
error mentioning a missing indicator codelist entry. That points at ILO's
dataflow-listing endpoint being intermittently flaky server-side
(different requests hit different internal errors) rather than a stable
bug specific to our gateway's call shape. Adopting the monitor's
`gateway_issue` label for the record, but flagging the disagreement since
it changes where the likely fault lies.
**History:** the cycle 267 direct-403 episode is broader than the
previously catalogued "ILO direct-path 403 flap" pattern (open_items:
eighth occurrence at cycle 249 hit only direct metadata; this one hit all
three direct checks). The cycle 268 gateway_issue with a 500 (rather than
403) has not been seen before in this endpoint's catalogued history.
**Recommended action:** watch cycle 269/270 (14:01Z, 16:01Z) before
escalating further. If gateway metadata keeps failing while direct
succeeds across more than one cycle, that would confirm a real
gateway-side bug worth investigating in `monitor/checks_gateway.py`'s
`list_dataflows` call (likely a request-shape difference, e.g. `fresh=True`
or params, that happens to hit ILO's flaky indicator lookup more often).
If instead direct also keeps failing intermittently, that confirms
provider-side flakiness and no code change is needed.
**Could not determine:** whether the gateway's specific request
parameters make it more likely to trigger ILO's indicator-codelist error
than a plain direct GET, since only one gateway_issue cycle exists so far
to compare against.

## 2026-08-16T06:43Z - cycle 264 (surfaced at cycle 265)

**Changed:** ILO `healthy` -> `provider_down` -> `healthy`, entirely between
runs. Previous run's baseline was cycle 262 (healthy). History shows cycle
263 healthy, cycle 264 `provider_down`, cycle 265 (current) healthy again.
Reporting per the flap rule even though it already resolved.

**Cycle saw (264, 2026-08-16T04:01:22Z):** all five basic checks failed with
HTTP 403: gateway metadata, gateway data, direct metadata, direct data,
direct json.
**Live recheck (06:43Z):** direct dataflow listing returned HTTP 200. ECB
and UNICEF direct paths also returned 200 in the same recheck, so this is
not a network problem on this run's side.
**Classification:** `provider_down` (both gateway and direct paths failed
identically with 403, theirs not ours).
**History:** fourth occurrence of the ILO blanket-403 `provider_down`
pattern. First occurrence cycle 244, second cycle 251, third cycle 260, all
three resolved within the same cycle. This fourth episode also resolved
within a single cycle (264 only, healthy again by 265). Distinct from the
separate direct-metadata-only 403 flap tracked since cycle 32 (eighth
occurrence at cycle 249, clean since). Gap between occurrences is
narrowing: cycle 244 to 251 is 7 cycles, 251 to 260 is 9 cycles, 260 to 264
is only 4 cycles.
**Recommended action:** per the standing note, escalate for real only if a
future episode spans more than one cycle; that has not happened yet. Worth
flagging on its own that the interval between occurrences is shrinking
(14h, then 18h, now 8h) even though each individual episode still
self-resolves. Continue watching; a fifth occurrence on a similarly short
interval, or one that does not clear within a cycle, should be treated as
a real incident.
**Could not determine:** whether ILO is rate-limiting or blocking on a
schedule; occurrence times so far (cycle 244 ~13:00Z, cycle 251 ~02:00Z,
cycle 260 ~20:00Z, cycle 264 ~04:00Z) still show no obvious time-of-day
pattern.

## 2026-08-16T06:43Z - cycle 263 (confirmed clean through cycle 265)

**Changed:** UNICEF `degraded` -> `healthy`. This confirms the recovery the
previous run (cycle 262) was watching for.

**Cycle saw (263, 2026-08-16T02:01:22Z):** all checks passing, no failing
entries.
**Live recheck (06:43Z):** UNICEF direct path returned HTTP 200.
**Classification:** resolved; no gateway-side issue was ever indicated
(metadata paths stayed healthy throughout the cycle 262 episode).
**History:** third occurrence of the UNICEF 429 pattern (cycle 262) is now
confirmed resolved by cycle 263, and has stayed clean through cycle 265.
No fourth occurrence followed.
**Recommended action:** none. Continue watching for a fourth occurrence of
the same pattern.
**Could not determine:** nothing outstanding; this closes the item opened
at cycle 262.

## 2026-08-16T00:43Z - cycle 262

**Changed:** UNICEF `healthy` -> `degraded`. Failing: gateway data, direct
data, direct json. Metadata (both paths) still ok.

**Cycle saw (262, 2026-08-16T00:01:22Z):** gateway data probe returned
"HTTP 429 from provider" after 2 attempts; direct data returned HTTP 429;
direct json returned HTTP 429.
**Live recheck (00:42Z, ~40 min later):** direct metadata and direct data
both returned HTTP 200 with real observations (sample "2.59"-style values
came back fine on other endpoints too; UNICEF data body parsed normally).
All 11 other endpoints were healthy in this same cycle, so this is not a
network problem on this run's side.
**Classification:** provider-side (`degraded`, data/json paths rate-limited
by UNICEF, metadata unaffected, nothing pointing at the gateway).
**History:** third occurrence of this exact UNICEF 429 pattern. First
occurrence cycle 126, resolved cycle 127. Second occurrence cycle 178,
resolved cycle 179. Clean through cycle 259. This occurrence differs
slightly: previous two hit only the direct path; this one also hit
gateway data, not just direct data/json.
**Recommended action:** no code change; matches the known transient
UNICEF rate-limit flap. The live recheck suggests it has already cleared,
but the monitor has not yet completed a cycle confirming that. Watch the
next cycle for confirmation and for a fourth occurrence.
**Could not determine:** whether the next completed cycle (263) actually
shows UNICEF healthy again, since this run's live recheck cannot substitute
for the monitor's own gateway-path probe.

## 2026-08-16T00:43Z - cycle 260 (surfaced at cycle 262)

**Changed:** ILO `healthy` -> `provider_down` -> `healthy`, entirely
between runs. Previous run's baseline was cycle 259 (healthy). History
shows cycle 260 `provider_down`, cycle 261 healthy, cycle 262 (current)
still healthy. Reporting per the flap rule even though it already
resolved.

**Cycle saw (260, 2026-08-15T20:01:22Z):** all five basic checks failed
with HTTP 403: gateway metadata, gateway data, direct metadata, direct
data, direct json.
**Live recheck:** not applicable; already two cycles resolved (261, 262
both healthy) by the time this run happened.
**Classification:** `provider_down` (both gateway and direct paths failed
identically with 403, theirs not ours).
**History:** third occurrence of the ILO blanket-403 `provider_down`
pattern. First occurrence cycle 244, second cycle 251, both resolved
within the same cycle. This third episode also resolved within a single
cycle (260 only, healthy again by 261). Distinct from the separate
direct-metadata-only 403 flap tracked since cycle 32 (eighth occurrence at
cycle 249, clean since); this cycle 260 episode is the blanket kind (all
five checks, matching cycles 244 and 251).
**Recommended action:** per the standing note from the first two
occurrences, escalate for real only if metadata+data failure recurs again
in a way that spans more than one cycle. That has not happened; this is
still resolving within a single cycle each time. Continue watching; a
fourth occurrence, or one that does not clear within a cycle, should be
treated as a real incident.
**Could not determine:** whether ILO is rate-limiting or blocking on a
schedule; the three occurrences so far (cycle 244 ~13:00Z, cycle 251
~02:00Z, cycle 260 ~20:00Z) still show no obvious time-of-day pattern.

## 2026-08-15T06:43Z - cycle 253

**Changed:** ILO `healthy` -> `provider_down` -> `healthy`, entirely between runs.
Previous run's baseline was cycle 250 (healthy). History shows cycle 251
`provider_down`, cycle 252 healthy, cycle 253 (current) still healthy.
Reporting per the flap rule even though it already resolved.

**Cycle saw (251):** all five basic checks failed with HTTP 403: gateway
metadata, gateway data, direct metadata, direct data, direct json.
**Live recheck:** direct metadata now returns HTTP 200. Other providers
(OECD) answer normally, so this is not a network problem on this run's side.
ILO is currently healthy.
**Classification:** `provider_down` (both gateway and direct paths failed
identically with 403, so this is theirs, not a gateway bug).
**History:** second occurrence of the ILO blanket-403 `provider_down`
pattern. First occurrence was cycle 244 (reported 2026-08-14T13:05Z),
resolved within that cycle, clean for six cycles (245-250). This second
episode also resolved within a single cycle (251 only, healthy again by
252). Separately, ILO has flapped direct-metadata-only 403 eight times
before (most recently cycle 249); this cycle 251 episode is the blanket
kind (all five checks, not just direct metadata), matching the cycle 244
shape.
**Recommended action:** per the open item from cycle 244, escalate when
"metadata failure recurs alongside data failure" - that condition is met
here (both metadata and data failed together, on both paths). The episode
still resolved within one cycle, same as last time, so this is not yet a
standing outage. Continue watching; a third occurrence, or one that spans
more than a single cycle, should be treated as a real provider-side
incident worth raising with ILO or adding retry/backoff around.
**Could not determine:** whether ILO is rate-limiting or blocking on some
schedule (both occurrences so far happened at different times of day, cycle
244 ~13:00Z and cycle 251 ~02:00Z, so no obvious pattern yet).

## 2026-08-15T00:43Z - cycle 250

**Changed:** ILO `healthy` -> `degraded` -> `healthy`, entirely between runs.
Previous run's baseline was cycle 247 (healthy). History shows cycle 248
healthy, cycle 249 `degraded`, cycle 250 (current) back to healthy. Reporting
per the flap rule even though it already resolved.

**Cycle saw (249):** one failing check, `direct metadata: HTTP 403`. All
other basic checks passed that cycle; contracts data was not separately
retained for cycle 249, and the current `/api/contracts` `changes` array
(computed 249 -> 250) is empty, so no contract assertion is recorded as
having flipped.

**Live recheck:** fetched the configured ILO direct metadata URL just now,
`https://sdmx.ilo.org/rest/dataflow/ILO/DF_GED_XLU1_SEX_HHT_CHL_RT/latest` ->
HTTP 200. Also checked ECB's dataflow listing as a network sanity check ->
HTTP 200, ruling out a problem on this session's network path.

**Classification:** provider-side (`degraded`, single direct-path check
failing, gateway path unaffected; not a gateway bug).

**History:** this is the narrower, single-check ILO direct-path 403 flavor
tracked separately from the cycle 244 blanket-403 episode. Prior occurrences
of this specific shape: cycles 32, 94, 159, 166, 202, 238, 244. This is the
eighth, and like all seven before it, resolved within one cycle.

**Recommended action:** none. Consistent with the long-standing recurring
pattern; continue watching for a ninth occurrence or for one that spans more
than one cycle, which would be new.

**Could not determine:** whether cycle 249's contract assertions for ILO
were affected, since per-cycle contract history is not exposed by
`/api/contracts` (it only carries the latest cycle's rows and its diff
against the immediately preceding cycle).

## 2026-08-14T13:05Z - cycle 244

**Changed:** ILO `healthy` -> `provider_down`. Three consecutive healthy
cycles (239, 240, 241, the last one being the previous run's baseline) held
through cycles 242 and 243, then broke at cycle 244, the current cycle at the
time of this run.

**Cycle saw:** all five basic checks failing with HTTP 403 - gateway metadata
(`Error: Client error '403 Forbidden' for url
'https://sdmx.ilo.org/rest/dataflow/ILO/all/latest'`), gateway data
(`probe status: error; HTTP 403 from provider.`), direct metadata (HTTP 403),
direct data (HTTP 403), and direct json (HTTP 403). This is the first time
metadata has failed alongside data on both paths; every prior ILO 403 episode
on record left at least one metadata check passing. 10 of 12 contract
assertions for ILO flipped to `broken` (all `references:*`,
`constraint:availableconstraint`, `errors:missing_artefact`,
`auth:listing`), one `skipped` (`encoding:structure_xml`, judged unreadable
under a blanket 403), and one still read `ok` (`dialect:sdmx3`, which expects
a 4xx and got one). `stale: false`, `gateway_up: true`, all other 11
endpoints healthy in this cycle, no other endpoint changed status.

**Live recheck:** fetched the same three URLs just now -
`https://sdmx.ilo.org/rest/dataflow/ILO/all/latest` (the gateway's metadata
URL), the configured direct metadata path
(`https://sdmx.ilo.org/rest/dataflow/ILO/DF_GED_XLU1_SEX_HHT_CHL_RT/latest`),
and the configured direct data path
(`https://sdmx.ilo.org/rest/data/ILO,DF_GED_XLU1_SEX_HHT_CHL_RT/ITA.....?firstNObservations=1`).
All three now return HTTP 200. This disagrees with the cycle's 403 across
the board, so the failure was transient and had already cleared by the time
of this recheck. Checked OECD and ECB directly at the same time to rule out
a network-side problem on this session's end; both answered 200, so the
403s were specific to ILO.

**Classification:** provider-side (`provider_down`, metadata failing on both
gateway and direct paths is the monitor's definition of provider-down; the
gateway itself was reachable and correctly relayed ILO's 403, so this is not
a gateway bug).

**History:** related to, but broader than, the known recurring shape. ILO
direct-path 403 on data-only checks has recurred six times before (cycles
32, 94, 159, 166, 202, 238), and a combined gateway+direct 403 on data
specifically occurred at cycles 226 and 238, each resolved within one cycle.
This is the first occurrence where metadata was also blocked and the
endpoint reached `provider_down` rather than `gateway_issue` or `degraded`.
Treating this as a new, more severe variant of the same recurring pattern
rather than folding it silently into the existing watch item.

**Recommended action:** no code change; watch for a second occurrence of
this specific "blanket 403 including metadata" shape. If it recurs or lasts
more than one cycle, escalate - a metadata-inclusive block looks more like
ILO rate-limiting or blocking this monitor's traffic outright than the
narrower data-query rejection seen before.

**Could not determine:** why this episode blocked metadata in addition to
data when none of the prior six 403 episodes did; whether this reflects a
change on ILO's side (broader WAF rule, IP-range block) or coincidental
timing with unrelated ILO-side load.

**Also seen (not alerting):** ESTAT `list_dataflows` timed out at 60s on the
gateway metadata check at cycles 242 and 243 (`gateway_issue`), then
recovered by cycle 244 (current status: healthy). This is the twelfth
occurrence of the already-documented pattern (our own call deadline firing
under load, working as designed); no new information here.

## 2026-08-14T00:51Z - cycle 238

**Changed:** ILO `healthy` -> `degraded`. Twelve consecutive healthy cycles
(cycles for this endpoint through 237, since the last run at cycle 235) ended
at cycle 238, the current cycle at the time of this run.

**Cycle saw:** both data checks failing with HTTP 403 - `gateway data`
("probe status: error; HTTP 403 from provider.") and `direct data` (HTTP 403
on `https://sdmx.ilo.org/rest/data/ILO,DF_GED_XLU1_SEX_HHT_CHL_RT/ITA.....?firstNObservations=1`).
Both metadata checks (gateway and direct) and the direct json check stayed
healthy in the same cycle. All 12 contract assertions for ILO read `ok`
(11) or `ignored` (1, `references:contentconstraint`, the known accepted-
but-dropped pattern) - none `broken`. `stale: false`, `gateway_up: true`, all
other 11 endpoints healthy, no contract `changes` reported.

**Live recheck:** fetched the same direct data URL just now -
`https://sdmx.ilo.org/rest/data/ILO,DF_GED_XLU1_SEX_HHT_CHL_RT/ITA.....?firstNObservations=1`
returned HTTP 200 with a normal GenericData payload, and the direct metadata
URL also returned 200. This disagrees with the cycle's 403, so the failure
was transient. Could not independently recheck the gateway data path (the
MCP gateway is not directly callable from this session); the monitor's own
gateway-metadata check on the same cycle succeeded, so the gateway itself
was reachable.

**Classification:** provider-side (`degraded`, both gateway and direct data
checks failed identically with 403 while both metadata checks passed on both
paths - this looks like ILO transiently rejecting this specific data query
rather than a gateway bug).

**History:** matches a known recurring shape. Direct-path 403 on ILO basic
checks has recurred five times before (cycles 32, 94, 159, 166, 202), each
resolved within one cycle. A combined gateway+direct 403 on data specifically
also occurred once before at cycle 226 (reported 2026-08-13T00:44Z), which
resolved the same run. This is at minimum the sixth occurrence of the
direct-path flavor and the second of the combined gateway+direct flavor.

**Recommended action:** none needed now; live recheck confirms already
resolved. Continue watching; escalate if a future episode is still failing
at live-recheck time instead of having already cleared, or if it starts
spanning more than one cycle.

**Could not determine:** whether ILO's 403 on this cycle was scoped to the
specific dataflow/key queried (`ITA.....`) or a broader transient block,
since only this one data query is exercised per cycle.

## 2026-08-13T18:45Z - cycle 235

**Changed:** ABS `healthy` -> `degraded` -> `healthy`, already resolved before
this run started. Contract assertion `errors:missing_artefact` went `ok` ->
`broken`.

**Cycle saw:** at cycle 234 (2026-08-13T16:01:22Z), two ABS contract checks
both returned HTTP 503 instead of their expected codes: `dialect:sdmx3`
(expected 400, observed 503) and `errors:missing_artefact` (expected 404,
observed 503, `error semantics changed from HTTP 404`). The endpoint-level
status for that cycle was `degraded`, reason "API contract broken:
errors:missing_artefact". Cycle 233 was clean (no broken contracts, status
healthy) and cycle 235 (current) is back to matching expectations for both
assertions (400 and 404 respectively), status `healthy`, all 12 endpoints
healthy, `stale: false`, `gateway_up: true`.

**Live recheck:** fetched both underlying ABS URLs directly just now -
`https://data.api.abs.gov.au/rest/dataflow/ABS/NONEXISTENT_XYZ_2026/latest`
returned 404, and `https://data.api.abs.gov.au/rest/structure/dataflow/ABS/CPI/latest`
returned 400. Both match the expected codes, confirming recovery. Sanity
check against ECB (`data-api.ecb.europa.eu`) returned 200, so this run's
network path is not the explanation for the earlier 503s.

**Classification:** provider-side. Both failing checks are direct requests
against ABS's own structure/dataflow endpoints (not gateway-mediated), so
this is ABS returning 503 for one cycle, not a gateway bug.

**History:** single-cycle event, onset and resolution both at cycle 234; no
prior occurrence found in this file of a 503 on `dialect:sdmx3` or
`errors:missing_artefact` specifically (the existing tracked ABS pattern is a
`gateway_issue` / empty-error-body flap on the gateway metadata check, a
different check entirely). Treating this as a new, first-seen flap shape
rather than a recurrence of the known one.

**Recommended action:** none needed now; already resolved. Watch for a second
occurrence of 503 on these two contract checks specifically - if it recurs or
spans more than one cycle, it would suggest a genuine ABS-side issue rather
than a one-off blip.

**Could not determine:** whether the 503 was ABS-wide (e.g. a brief
maintenance window or upstream hiccup affecting all of `data.api.abs.gov.au`)
or scoped to just these two request shapes, since the other three ABS checks
in the same cycle (gateway metadata, gateway data, direct metadata/data/json)
all passed normally at cycle 234.

## 2026-08-13T00:44Z - cycle 226

**Changed:** ILO `healthy` -> `gateway_issue`. 24 consecutive healthy cycles
(203-225) ended at cycle 226, the first cycle of this run's window.

**Cycle saw:** gateway path failing on both basic checks - gateway metadata
and gateway data both returned `403 Forbidden` for
`https://sdmx.ilo.org/rest/dataflow/ILO/all/latest`. Direct path (metadata,
data, json) stayed fully healthy (HTTP 200) in the same cycle. Eight contract
assertions also flipped to `403` in the same cycle: `auth:listing`
(200 -> 403, flagged `broken` as "provider now demands credentials"),
`constraint:availableconstraint` (500 -> 403, `broken`),
`dialect:sdmx3` (400 -> 403, stayed `ok`, uninformative fallthrough),
`encoding:structure_xml` (skipped, judged unreadable under 403),
`errors:missing_artefact` (404 -> 403, `broken`), `references:all`
(200 -> 403, `broken`), `references:contentconstraint` (200 -> 403,
`broken`), `references:parents` (200 -> 403, `broken`). Four other ILO
contract checks in the same cycle (`references:children`,
`references:descendants`, `references:none`,
`references:parentsandsiblings`) stayed `200 ok`, so the block was not a
blanket ban on the host.

**Live recheck:** all of it is gone now. Direct curl against
`https://sdmx.ilo.org/rest/dataflow/ILO/all/latest` with the gateway's actual
Accept header (`application/vnd.sdmx.structure+xml;version=2.1`) returned
`200` on four separate attempts. The `auth:listing`, `references:all`, and
`references:parents` URLs all returned `200` unauthenticated. The
`errors:missing_artefact` URL returned `404` (matches the pre-existing
expectation, not 403). The `constraint:availableconstraint` URL returned
`500` (matches the documented ILO architectural fact, not 403). Other
providers (Pacific Data, ECB, several root checks) answered normally in the
same window, so this was not a network problem on the runner's side.

**Classification:** transient. The monitor called this `gateway_issue`
("ours") because the gateway path 403'd while the direct path succeeded in
the same cycle, but the live recheck shows the gateway's own request shape
is not at fault - the identical request now succeeds cleanly. This reads as
a short-lived block or rate limit on ILO's side that had already cleared by
the time this run checked, well within the same two-hour window.

**History:** new episode, distinct from the resolved "ILO contract-layer 403
episode" noted at cycle 214 in the state file's open items (that one did not
touch the basic gateway/direct path checks; this one did). First occurrence
of this exact shape (gateway-path 403 alongside partial contract 403s) in
the run's visibility.

**Recommended action:** none from this run; treat as resolved given the
clean live recheck. Watch for a second occurrence. If it recurs and this
time overlaps a live recheck (i.e. still failing when checked), escalate:
that would move it from "provider blip" to something worth a code-side
retry/backoff change in the gateway's ILO handling.

**Could not determine:** whether the block was IP-based rate limiting, a WAF
rule, or a maintenance blip on ILO's side; the provider gives no diagnostic
detail beyond a bare `403 Forbidden`. No other endpoint or contract changed
between cycle 223 and cycle 226.

## 2026-08-12T12:49Z - cycle 220

**Changed:** ESTAT `gateway_issue` -> `healthy`. All checks and all 12
contract assertions read `ok` at cycle 220; no `broken` verdicts anywhere
across all twelve endpoints.

**Cycle saw:** cycles 218, 219, and 220 all show ESTAT fully healthy
(`failing: []` in each). The gateway `list_dataflows` timeout that opened
this episode at cycle 217 did not recur.

**Live recheck:** not performed; this is a status recovery already
confirmed clean for three consecutive cycles (218-220) by the monitor's
own checks, not a new failure needing independent verification.

**Classification:** resolved. Eleventh episode of the known
`list_dataflows` timeout pattern closed after a single cycle (onset 217,
resolved by 218), matching the typical shape of prior episodes rather than
the alternating tenth episode.

**History:** per the prior entry and the state file's open items, this was
flagged to watch for whether it "resolved within a cycle like most prior
ones, or persisted like the tenth." It resolved within a cycle. Standing
recommendation (raise the gateway deadline for `list_dataflows`, stream
the listing, or cache the parsed result) remains open as a code-change-
scope fix; no new occurrence changes that recommendation.

**Recommended action:** none from this run. Continue watching for a
twelfth episode.

**Could not determine:** nothing outstanding on ESTAT; this entry only
records the recovery for the log. No other endpoint or contract changed
between cycle 217 and cycle 220.

## 2026-08-12T06:43Z - cycle 217

**Changed:** ESTAT `healthy` -> `gateway_issue`. Gateway metadata check
(`list_dataflows`) timed out after 60.0s across 2 attempts. Direct metadata
and direct data both stayed `ok` (716ms and 308ms). Gateway data also
stayed `ok`.

**Cycle saw:** cycle 217 (started 2026-08-12T06:01:22Z). Only the gateway
`list_dataflows` metadata call failed, with `error: "tool call
list_dataflows timed out after 60.0s"`. Direct path and all 12 contract
assertions for ESTAT read `ok`.

**Live recheck:** fetched `https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/dataflow/ESTAT`
directly just now. It returned HTTP 200 after 29.0s, with a 37MB response
body. Slow, but well under the gateway's 60s deadline taken alone - the
gateway path is presumably losing the race when Eurostat's full dataflow
list is slow to render on top of whatever the gateway's list_dataflows
tool does with it.

**Classification:** `gateway_issue` (ours), same recurring cause as prior
episodes: the ESTAT dataflow list is very large and Eurostat's render time
for it is inconsistent, so our fixed 60s deadline sometimes gets exceeded
under load. Not a provider outage; direct path answers every time, just
sometimes slowly.

**History:** eleventh episode of this pattern (per `docs/monitor/triage-
state.json` open items, most recently the tenth: onset cycle 208, resolved
by cycle 211 with an alternating fail/recover shape in between). Clean for
cycles 211-216 (6 consecutive healthy cycles). This episode's onset is
cycle 217, single cycle so far.

**Recommended action:** unchanged standing recommendation, carried forward
again: raise the gateway's deadline for this specific call, switch to
streaming the dataflow listing, or cache the parsed result. This is a
code-change-scope fix, not something this triage run makes.

**Could not determine:** whether cycle 217 alone is the whole episode or
the start of a longer run like the tenth one; next run's history check
will show whether it resolved within a cycle or persisted.

## 2026-08-12T06:43Z - cycle 217 (ILO recovery)

**Changed:** ILO `degraded` -> `healthy`. All 12 contract assertions read
`ok` or the expected architectural `ignored` (for
`references:contentconstraint`); none `broken`.

**Cycle saw:** cycle 217, all ILO checks and contracts clean.

**Live recheck:** not needed; this is a status recovery, not a new
failure, and the prior run's own live recheck (cycle 214, minutes after
the failing cycle) had already confirmed the provider was back to the
documented baseline (500 for `/availableconstraint/`, 200 for the four
`references=*` checks).

**Classification:** resolved. The prior entry's contract-layer 403 episode
did not recur in cycles 215, 216, or 217.

**History:** the cycle 214 episode was the only occurrence; it did not
span a second cycle, so per the prior entry's stated escalation threshold
("escalate if a future episode spans a second full cycle without
clearing") no escalation is warranted. Closing the open item.

**Recommended action:** none. No code change indicated by a single-cycle
blip that already cleared.

**Could not determine:** nothing outstanding; this entry only records the
recovery for the log.

## 2026-08-12T00:43Z - cycle 214

**Changed:** ILO `healthy` -> `degraded`. Five contract assertions turned
`broken` in the same cycle: `constraint:availableconstraint` (expected 500,
observed 403), `references:all` (expected 200, observed 403),
`references:contentconstraint` (expected 200, observed 403),
`references:descendants` (expected 200, observed 403), and
`references:parentsandsiblings` (expected 200, observed 403). All five
`was` values in `/api/contracts`'s `changes` array match the long-standing
architectural baseline (500 for availableconstraint, 200 for the four
references checks), so this is a fresh, single-cycle deviation, not a
config drift.

**Cycle saw:** cycle 214 (started 2026-08-12T00:01:22Z). ILO's basic health
checks (gateway metadata, gateway data, direct metadata, direct data, direct
json) all stayed `ok`, including direct metadata and direct data returning
HTTP 200 with real observation counts. Only the contract-probe layer's
`references=*` and `/availableconstraint/` requests came back 403. This is a
different shape than the previously logged "ILO direct-path 403 flap" (which
hit the basic direct-path metadata/data/json checks); this one hit five
contract assertions simultaneously while the basic checks stayed clean.

**Live recheck:** ran the same requests directly against
`https://sdmx.ilo.org/rest` just now: `/availableconstraint/DF_GED_XLU1_SEX_HHT_CHL_RT/all/all/all`
returned 500 (matches the documented baseline), and
`/dataflow/ILO/DF_GED_XLU1_SEX_HHT_CHL_RT/latest` with `references=all`,
`references=contentconstraint`, and `references=none` all returned 200. All
four recheck calls matched the pre-existing expected behavior, not the 403
the monitor's cycle 214 saw. Disagreement between the cycle and the live
recheck, resolved already less than an hour later.

**Classification:** provider-side (`degraded`, contract-probe layer only;
basic gateway and direct paths both `ok` throughout, so nothing indicates a
gateway bug here).

**History:** new shape as of cycle 214; no prior occurrence of all five
`references:*`/`availableconstraint` assertions failing together. The
open item log has five prior ILO direct-path 403 episodes (cycles 32, 94,
159, 166, 202), each resolving within one cycle and each on the basic
direct-path checks rather than the contract layer. Plausibly the same
underlying cause (provider-side throttling under the contract probes' burst
of near-simultaneous requests) manifesting on a different set of endpoints
this time.

**Recommended action:** watch the next cycle. If a second consecutive cycle
shows the same five contracts broken, escalate; a single-cycle blip that
already cleared on live recheck does not warrant a code change.

**Could not determine:** whether this was caused by rate limiting specific
to the contract probe's request burst (as suspected for the similar IMF
references:* 401 flap and the ILO direct-path 403 flap) or something else
transient on ILO's side; the live recheck a few minutes later cannot rule
either out, only confirm the effect did not persist.

## 2026-08-11T18:43Z - cycle 211

**Changed:** ESTAT `gateway_issue` -> `healthy`, resolved, but with a relapse
in between (closes the open item from cycle 208).

**Cycle saw:** last recorded state was cycle 208, ESTAT `gateway_issue` on the
`list_dataflows` timeout. Checked cycles 209, 210, and 211 individually via
`/api/history`: cycle 209 shows `healthy` (recovered after one cycle, same as
prior episodes), but cycle 210 shows `gateway_issue` again with the identical
failure (`gateway metadata: tool call list_dataflows timed out after 60.0s`),
and cycle 211 (the newest) is `healthy` again. Gateway data, direct metadata,
and direct data checks stayed `ok` throughout; direct json stayed `skipped`
as designed. No contract assertion broken across any of these cycles; the
only entry in the `changes` array is the known cosmetic ABS
`charset`/`version` order flip on `encoding:structure_xml` (verdict stays
`ok`, not re-reported per standing instruction).

**Live recheck:** fetched ESTAT's full agency-wide dataflow listing
(`/dataflow/ESTAT?references=none`) directly just now. It completed in
28.0s at 37.2 MB, well under the gateway's 60s deadline this time. Confirms
the listing's size is the root cause and its response time varies
cycle-to-cycle under load, consistent with prior episodes and with cycle
208's live recheck (65s+, 24.8 MB partial).

**Classification:** provider-side load, not a gateway bug (matches the
skill's documented flap pattern: "ESTAT: `list_dataflows` times out at 60s
under load, then recovers. This is our own call deadline firing, working as
designed.").

**History:** tenth known episode, onset cycle 208. Unlike most prior
episodes (which failed for one or two consecutive cycles then stayed clean),
this one alternated: fail (208), recover (209), fail again (210), recover
(211). That alternating shape is new for this pattern - the ninth episode
(cycles 144-145) was two consecutive failing cycles with a clean recovery
after, not a fail/recover/fail/recover sequence. Worth a closer look if a
future episode repeats this shape, since it could mean load is now closer to
the 60s boundary more persistently rather than a single spike.

**Recommended action:** none beyond continuing to watch. Standing
recommendation to raise the gateway's deadline, stream the listing, or cache
the parsed result carries forward for a session with code-change scope; this
is a docs-only run.

**Could not determine:** whether the alternating shape (as opposed to
consecutive-then-clean) reflects a genuine change in ESTAT's load pattern or
is coincidental variance across two data points; only one episode has shown
it so far.

## 2026-08-11T12:49Z - cycle 208

**Changed:** ESTAT `healthy` -> `gateway_issue`, current as of this cycle (still
in that state as of this run, roughly 46 minutes after cycle start).

**Cycle saw:** cycle 208 (started 2026-08-11T12:01:22Z) shows ESTAT gateway
metadata check (`list_dataflows`) failing with `tool call list_dataflows
timed out after 60.0s`, 2 attempts. Gateway data check, direct metadata,
and direct data checks all `ok`; direct json is `skipped` as designed
(Eurostat returns 406 for SDMx-JSON, expected). No contract assertion
broken; `changes` array showed only the known cosmetic ABS
`charset`/`version` order flip (verdict stays `ok`, not re-reported per
standing instruction).

**Live recheck:** fetched ESTAT's full agency-wide dataflow listing
(`/dataflow/ESTAT`) directly just now. It did not finish within 65 seconds
and had already downloaded 24.8 MB when the recheck's own timeout cut it
off. This confirms the listing genuinely is large and slow right now, not
a gateway-side bug: the gateway's `list_dataflows` call is timing out
against a real large/slow response, exactly the shape of the
already-known pattern.

**Classification:** provider-side load, not a gateway bug (`gateway_issue`
status label reflects which path failed, not fault - matches this
endpoint's established pattern per the skill's flap list: "ESTAT:
`list_dataflows` times out at 60s under load, then recovers. This is our
own call deadline firing, working as designed.").

**History:** ESTAT `list_dataflows` timeout pattern, now its tenth known
episode (prior: onset then resolution across cycles up to the ninth
episode at cycles 144-145, clean for 60 consecutive cycles through cycle
205 per the last state file). Onset this time is cycle 208, the latest
cycle available at the time of this run - not yet confirmed resolved
since no cycle 209 exists yet.

**Recommended action:** none beyond watching for cycle 209 to confirm
recovery, consistent with every prior episode. Standing recommendation to
raise the gateway's deadline, stream the listing, or cache the parsed
result carries forward for a session with code-change scope; this is a
docs-only run.

**Could not determine:** whether cycle 209 will show recovery, since it
has not started yet at the time of this run.

## 2026-08-11T12:49Z - cycle 206 (resolved by 207)

**Changed:** ABS `healthy` -> `gateway_issue` -> `healthy`, resolved before
this run started (flap happened between the last two runs).

**Cycle saw:** cycle 206 (started roughly two hours before cycle 208)
shows ABS gateway metadata check failing with an empty error message
(`"error": "Error: "`), 2 attempts, latency 31.9s. Gateway data check and
all three direct-path checks (metadata, data, json) were `ok`. No contract
assertion broken in cycle 206. By cycle 207, ABS gateway metadata is `ok`
again and status reads `healthy` through cycle 208.

**Live recheck:** not applicable - the failure had already self-resolved
by the time this run started, one cycle after onset.

**Classification:** provider-side (`gateway_issue` while it lasted, direct
path never affected). Matches the pre-existing "ABS gateway metadata
empty-error-body flap" pattern exactly, including the shape of the error
(empty message after "Error: ").

**History:** sixth occurrence of this recurring pattern. Fifth occurrence
was cycles 150-152 (3 consecutive cycles, the longest yet); this one
lasted a single cycle, clean again by cycle 207. 54 consecutive healthy
cycles for this shape preceded this occurrence.

**Recommended action:** none for this occurrence beyond logging it. The
empty error message itself remains worth fixing under code-change scope
(`GatewayError`/`next_step` in `monitor/checks_gateway.py`), carried
forward from prior runs.

**Could not determine:** nothing outstanding; the flap is fully bounded
(one cycle, self-resolved, confirmed via `/api/cycle/206` and
`/api/status` for 207/208).

## 2026-08-11T06:46Z - cycle 205

**Changed:** ILO `degraded` -> `healthy`, resolved (closes the open item from
cycle 202).

**Cycle saw:** last recorded state was cycle 202 (2026-08-11T00:01:22Z), ILO
`degraded` with 9 of 12 contract assertions returning `403`, live recheck at
that time still showing mixed 200/403 and marked "not confirmed clean yet."
Checked cycles 203, 204, and 205 individually via `/api/cycle/{id}` and
`/api/status` (not just `/api/history`, which does not reflect contract-probe
degradation). ILO's `contracts.broken` list is empty in all three cycles; the
only non-`ok` row is the expected `references:contentconstraint` -> `ignored`
informational verdict. Endpoint status reads `healthy` in cycles 203, 204, and
205. Resolution happened by cycle 203, one cycle after onset - same as all
four prior occurrences (cycles 32, 94, 159, 166). This does not extend into a
second full cycle, so it stays inside the known pattern rather than becoming
new territory.

**Live recheck:** against the contract probe's actual dataflow
(`DF_GED_XLU1_SEX_HHT_CHL_RT`), `references=none/children/descendants/parents/all`
all returned `200` just now. A separate probe against the full agency-wide
listing with `references=all` (a much heavier, unrelated query) timed out
after 45s; other providers (ECB, ILO root, ABS, BIS) answered normally in the
same window, so this is that one heavy query being slow, not a provider or
network outage - it is not part of the contract check the monitor runs and is
not being carried forward as an issue.

**Classification:** provider-side, resolved. No gateway code implicated (the
prior classification for the degraded episode already ruled that out).

**History:** fifth occurrence of this recurring pattern, onset cycle 202,
resolved by cycle 203, clean through cycle 205 (3 consecutive healthy
cycles including the contract-probe layer). Confirms the pattern still
self-resolves within one cycle every time it has been observed.

**Recommended action:** none. Keep watching for a sixth occurrence and for
any future case where it does not clear within a cycle.

**Could not determine:** nothing outstanding for this item; fully confirmed
resolved by direct cycle-by-cycle inspection and a live recheck.

## 2026-08-11T00:45Z - cycle 202

**Changed:** ILO `healthy` -> `degraded`, current as of this cycle (still
partly occurring at live recheck time, roughly 40 minutes after cycle start).

**Cycle saw:** last run's state was cycle 199 (2026-08-10T18:01:22Z), ILO
`healthy`. `/api/history` shows ILO `healthy` through cycles 199, 200, 201
- but that series does not reflect contract-probe-only degradation (a known
gap, already noted from prior ILO occurrences). `/api/status` for the
current cycle 202 (started 2026-08-11T00:01:22Z) shows ILO `degraded`,
reason "API contract broken", with 9 of 12 contract assertions returning
`403` where `200`, `500`, or `404` was expected: `auth:listing`,
`constraint:availableconstraint`, `errors:missing_artefact`,
`references:all`, `references:children`, `references:contentconstraint`,
`references:descendants`, `references:none`, `references:parentsandsiblings`.
`references:parents` stayed `ok` (200). All five basic gateway/direct
checks (metadata, data, json on both paths) stayed `ok` throughout - only
contract-probe traffic drew the 403, matching the pattern already tracked
as "ILO direct-path 403 flap" in the state file's open items.

**Live recheck:** mixed and still flapping. Agency-wide listing
(`/rest/dataflow/ILO/all/latest`) and its `references=none` returned `200`;
`references=all` on the same agency-wide query timed out after 45s with no
response. Against the contract probe's specific dataflow
(`DF_GED_XLU1_SEX_HHT_CHL_RT`): `references=none` `403`, `references=children`
`200`, `references=descendants` `403`, `references=parents` `403`,
`references=parentsandsiblings` `403`, `references=all` `200`,
`availableconstraint` `500` (back to the expected shape), missing-artefact
probe `404` (also back to expected). ECB and OECD answered `200` on
unrelated checks in the same window, ruling out a network problem on this
session's side.

**Classification:** provider-side (`degraded`, contract-probe traffic only;
basic gateway and direct checks unaffected - nothing gateway-specific,
nothing to fix in our code).

**History:** fifth occurrence of the recurring ILO 403 flap. Prior
occurrences: cycle 32, cycle 94, cycle 159 (10 of 12, broadest until now),
cycle 166 (5 of 12). All four resolved within one cycle. This one hit 9 of
12 - close to the broadest occurrence yet - and unlike the prior four, it
had not fully cleared by the time of this run's live recheck (still mixed
200/403 responses on the same probe set).

**Recommended action:** none beyond watching. This is the same recognized
pattern (provider-side throttling tripped by contract-probe volume, not a
general ILO outage) as the four prior occurrences; the next run should
confirm it has cleared. If it spans into a second full cycle, that would be
new territory for this pattern and worth escalating.

**Could not determine:** whether this occurrence has fully resolved as of
this run, since the live recheck still showed intermittent `403`s roughly
40 minutes after the cycle that first saw it.

---

## 2026-08-10T18:45Z - cycle 199

**Changed:** ECB `healthy` -> `provider_down`, current as of this cycle
(not yet resolved when this run started, recovered by the time of the live
recheck ~44 minutes later).

**Cycle saw:** last run's state was cycle 196 (2026-08-10T12:01:22Z), all 12
endpoints `healthy`. `/api/history` shows ECB `healthy` through cycles 196,
197, 198, then `provider_down` at 199 (2026-08-10T18:01:22Z), reason
"metadata failing on both the gateway and the direct path". Both `gateway
metadata` and `direct metadata` returned `Error: Server error '503 Service
Temporarily Unavailable'` / `HTTP 503` for
`https://data-api.ecb.europa.eu/service/dataflow/ECB/all/latest`. `gateway
data`, `direct data`, and `direct json` all stayed `ok` - only the metadata
listing failed. `/api/contracts` `changes` confirms the same cycle: 8
`references:*` and `errors:missing_artefact` assertions flipped `200` ->
`503`, verdict `broken`; `encoding:structure_xml` flipped to `skipped`
(also 503).

**Live recheck:** an unauthenticated direct GET to
`data-api.ecb.europa.eu/service/dataflow/ECB/all/latest` returned `200` with
a normal structure payload. ILO answered `200` on the same check moments
earlier, ruling out a network problem on this session's side. ECB has
recovered.

**Classification:** provider-side (`provider_down`, both gateway and direct
paths failing identically with 503 - nothing gateway-specific, nothing to
fix in our code).

**History:** new failure mode. Not the same issue as the earlier, resolved
ECB `406` problem (fixed by retrying `text/csv` on 406, healthy since,
noted in this skill's known-flaps list). This is the first observed ECB
`503` on the metadata endpoint.

**Recommended action:** none needed now that it has recovered; watch for a
second occurrence. If ECB `503`s recur, treat it as a recognized pattern
the way the ILO 403 and IMF 401 contract-probe flaps are tracked.

**Could not determine:** whether the 503 came from an ECB-side deploy,
maintenance window, or transient overload; the outage window was too short
to tell from outside.

---

**Also seen, both already resolved between the last run and this one (found
by checking intermediate cycles individually, since `/api/history` and
`/api/contracts` `changes` only cover the two newest cycles):**

- **UNICEF** `healthy` -> `degraded` at cycle 197 (2026-08-10T14:01:22Z),
  resolved by cycle 198. `gateway data`, `direct data`, and `direct json`
  all returned `HTTP 404` ("no data found for this query"); metadata
  unaffected. The `constraint:availableconstraint` contract assertion also
  went `broken` (expected 200, observed 404) in the same cycle. This is a
  different shape than the UNICEF `429` flap already tracked in
  `open_items` (first at cycle 126, second at cycle 178) - first time a 404
  "no data" shape has been seen here. Likely a transient empty result for
  the probe's specific dataflow/period rather than an outage; resolved
  within one cycle.

- **ABS** `healthy` -> `gateway_issue` at cycle 198 (2026-08-10T16:01:22Z),
  resolved by cycle 199. Only `gateway metadata` failed, with `Error:
  Server error '502 Bad Gateway'` from `data.api.abs.gov.au`; `direct
  metadata`, `direct data`, `direct json`, and `gateway data` all stayed
  `ok` in the same cycle. This is a different shape than the tracked ABS
  "empty error body" flap in `open_items` (which has no error message at
  all) - here the 502 and message are both present, and it came from ABS's
  own server rather than a gateway-side empty response. Classified
  `gateway_issue` per the monitor's own rules (direct succeeded, gateway
  path failed), but the underlying 502 originated at ABS, propagated
  through the gateway's HTTP client. Resolved within one cycle.

**Minor, not alerted:** ILO's `references:contentconstraint` contract
verdict read `ok` at cycle 199 instead of the expected `ignored` (expected
"200", observed "200" in both cases, so it did not show up in
`/api/contracts` `changes`, which only diffs those fields). A live recheck
against `sdmx.ilo.org/rest/dataflow/ILO/DF_GED_XLU1_SEX_HHT_CHL_RT/latest`
just now shows `references=none` and `references=contentconstraint`
returning the same payload size (7699 bytes) with identical content once
the per-request `message:ID`/`Prepared` header fields are excluded - i.e.
the parameter is still silently dropped in substance. Reads as one-cycle
noise in the monitor's own ignored-vs-ok comparison, not a real capability
change. Not `broken` or `capability_appeared`, so not treated as
notify-worthy on its own; noting here in case it recurs.

## 2026-08-09T12:45Z - cycle 184

**Changed:** ECB `healthy` -> `degraded` (contract-probe only), already
resolved before this run started.

**Cycle saw:** last run's newest cycle was 181 (2026-08-09T06:01:22Z), all 12
endpoints `healthy`, ECB clean. `/api/history` for the intervening cycles
shows ECB `healthy` at 182, 183, and 184 - but that series does not reflect
contract-probe-only degradation, as noted in `open_items` for the ILO 403
pattern, so per-cycle detail was pulled directly. `/api/cycle/182` showed ECB
`degraded`, reason "API contract broken: references:descendants,
references:none, references:parents" - all three returned HTTP 504 where
`200` was expected, plus `encoding:structure_xml` `skipped` (also 504).
`/api/cycle/183` showed ECB `degraded` again with a different pair broken:
`references:children` and `references:contentconstraint`, again HTTP 504.
`/api/cycle/184` shows ECB fully `healthy`, all contract rows `ok`.
`/api/contracts` `changes` (which only diffs the two newest cycles) surfaced
only the 183->184 half of this: `references:children` and
`references:contentconstraint` `504` -> `200`, verdict `ok`. No other
endpoint changed status across cycles 182-184.

**Live recheck:** direct, unauthenticated requests to
`data-api.ecb.europa.eu/service/dataflow/ECB/EXR` with `references=children`
and `references=contentconstraint` both returned `200` in under 1.2s. IMF
answered `200` on the same check during this recheck, ruling out a network
problem on this session's side.

**Classification:** provider-side timeout (`degraded`, HTTP 504 on
`references=*` structure queries only; basic gateway/direct health checks -
metadata, data, json - stayed `ok` throughout both cycles). Nothing to fix in
gateway code.

**History:** first observed occurrence of an ECB `references=*` 504 flap.
Not the same failure mode as ECB's earlier 406 issue (resolved, no longer a
known failure per `open_items`). Spans two consecutive cycles (182 and 183,
4 hours), each affecting a different subset of the `references:*` contract
assertions, then fully clean by 184.

**Recommended action:** none needed; watch for a second occurrence. If
`references=*` 504s recur soon, or affect the basic metadata/data checks
rather than only contract probes, treat it as a recognized recurring pattern
like the ILO 403 flap or IMF 401 flap rather than a one-off.

**Could not determine:** whether the 504s came from ECB-side load, a CDN or
proxy timeout in front of ECB, or throttling triggered by the monitor's own
contract-probe volume (the same mechanism suspected for the ILO and IMF
flaps).

## 2026-08-09T00:43Z - cycle 178

**Changed:** UNICEF `healthy` -> `degraded`, already resolved before this run
started.

**Cycle saw:** last run's newest cycle was 175 (2026-08-08T18:01:22Z), all 12
endpoints `healthy`. Checked the intermediate cycles individually via
`/api/history`: 176 and 177 both clean. Cycle 178 (2026-08-09T00:01:22Z)
showed UNICEF `degraded`, reason "failing: gateway data, direct data, direct
json" - all three failing checks returned HTTP 429 from the provider. Direct
metadata and gateway metadata both stayed `ok`. `/api/contracts` `changes`
is empty and no contract row is `broken`; the only non-`ok` contract row
anywhere is STATSNZ `auth:listing` `capability_appeared`, open since cycle
60, unchanged, not re-reported. No other endpoint shows a status change
across cycles 176-178.

**Live recheck:** performed now, cycle 178 about 40 minutes old. Direct,
unauthenticated request to `sdmx.data.unicef.org` for
`data/UNICEF,GLOBAL_DATAFLOW/ALB.CME_MRY0T4._T?firstNObservations=1` returned
`200` in 0.75s. The `dataflow/UNICEF/all/latest?detail=allstubs` metadata
path also returned `200`. Confirms the episode has already cleared. Other
providers (ECB, IMF) answered fine during the same check, ruling out a
network problem on this session's side.

**Classification:** provider-side rate limiting (`degraded`, HTTP 429 on
data paths only, metadata unaffected on both gateway and direct). Nothing to
fix in gateway code.

**History:** second occurrence of the UNICEF direct-path 429 flap noted in
`open_items` (first: cycle 126, direct data + direct json only, resolved by
cycle 127). This time gateway data also drew a 429, since the gateway proxies
the same provider call. Both occurrences resolved within one cycle.

**Recommended action:** none needed; watch for a third occurrence. If a
third episode arrives soon or fails to clear within a cycle, treat UNICEF
429 as a recognized recurring pattern like the ILO 403 flap rather than a
one-off.

**Could not determine:** the exact provider-side trigger (rate limit window,
request volume, or scheduled maintenance) for either 429 episode; UNICEF
does not expose that in its response body.

## 2026-08-08T00:42Z - cycle 166

**Changed:** ILO `healthy` -> `degraded` (contracts broken), already resolved
before this run started.

**Cycle saw:** last run's newest cycle was 163 (18:01:22Z), all 12 endpoints
`healthy`. This run's newest cycle is 166 (2026-08-08T00:01:22Z). Pulling
`/api/cycle/164` and `/api/cycle/165` directly found both clean; `/api/cycle/166`
showed ILO `degraded`, reason `"API contract broken: references:all,
references:children, references:descendants, references:parents,
references:parentsandsiblings"`. All five assertions returned HTTP 403 where
`200` was expected. `/api/contracts` `changes` confirms the same five
was:200 -> now:403 entries and nothing else. Basic gateway/direct checks
(metadata, data, json on both paths) for ILO stayed `ok` throughout cycle 166 -
only the `references:*` contract probes drew the 403. No other endpoint
appears degraded across cycles 164-166, and STATSNZ's long-standing
`auth:listing` `capability_appeared` (open since cycle 60) is the only other
non-`ok` contract row present - unchanged, not re-reported.

**Live recheck:** performed now, cycle 166 about 40 minutes old. Direct,
unauthenticated requests to `sdmx.ilo.org` for
`dataflow/ILO/DF_GED_XLU1_SEX_HHT_CHL_RT/latest` with `references=all`,
`children`, `descendants`, `parents`, `parentsandsiblings`, and `none` all
returned `200` now - confirms the episode has already cleared, no
disagreement with what the pattern predicts.

**Classification:** provider-side. Same shape as every prior ILO
`references:*` 403 flap: probe-only traffic tripping something on ILO's side
(rate limit or transient WAF rule) while the checks the gateway's actual tool
calls exercise stayed healthy throughout.

**History:** this is the fourth occurrence of the ILO direct-path 403 flap
tracked in `open_items` (prior: cycle 32, cycle 94, cycle 159). Breadth this
time (5 of 12 assertions - all the `references:*` checks except
`contentconstraint` and `none`) is narrower than cycle 159's 10 of 12, closer
to cycle 94's shape. All four occurrences have now resolved within a single
cycle.

**Recommended action:** no code change; keep watching for a fifth occurrence
or one that fails to clear within a cycle, which would upgrade this from
"known flap" to "new problem."

**Could not determine:** whether ILO's 403 was a deliberate rate-limit
response to the contract probe's request volume/pattern, or an unrelated
provider-side blip that happened to coincide with the probe window.

## 2026-08-07T18:43Z - cycle 163

**Changed:** IMF `healthy` -> `degraded` (contracts broken) -> `healthy`, already resolved before this run started.

**Cycle saw:** last run's newest cycle was 160 (12:01:22Z), all 12 endpoints
`healthy`. This run's newest cycle is 163 (18:01:22Z), also all `healthy`, and
`/api/contracts` `changes` is empty (it only diffs the two most recent cycles).
Pulling `/api/cycle/161` and `/api/cycle/162` directly (the two intermediate
cycles) found it: at cycle 161 (14:01:22Z) IMF status was `degraded`, reason
`"API contract broken: references:all, references:children,
references:descendants, references:parentsandsiblings"`. All four assertions
returned HTTP 401 where `200` was expected. Cycle 162 (16:01:22Z) and cycle
163 are both clean - the episode is exactly one cycle wide. As with the ILO
episode logged at cycle 160, `/api/history?hours=48`'s per-endpoint
`status`/`failing` series shows `healthy`/`[]` for IMF at cycle 161 - it only
tracks the five basic gateway/direct checks, not contract assertions, so it
missed this too. `/api/cycle/{id}` is the only view that caught it. No other
endpoint appears degraded across cycles 161-163, and STATSNZ's long-standing
`auth:listing` `capability_appeared` (open since cycle 60) is the only other
non-`ok` contract row present at any of these cycles - unchanged, not
re-reported.

**Live recheck:** performed now, cycle 161 nearly 5 hours old. Direct,
unauthenticated requests to `api.imf.org` for `dataflow/IMF.STA/CPI` with
`references=all`, `children`, `descendants`, and `parentsandsiblings` all
returned `200` - confirms the monitor's own cycle-162 recovery, no
disagreement.

**Classification:** provider-side. Cycle 161's basic gateway and direct
checks for IMF (metadata, data on both paths; direct json is permanently
skipped since IMF ignores the JSON `Accept` header) all stayed `ok` - only
the four `references:*` contract probes drew `401`. IMF has no separate
listing/auth-probe endpoint the way ILO does, but the shape is the same as
the ILO cycle-159 and cycle-32/94/159 flaps: probe-only traffic tripping
something on the provider side (rate limit or transient auth check) while
the checks the gateway's actual tool calls exercise stayed healthy
throughout.

**History:** new as of cycle 161; no prior IMF flap is recorded in this log
or in the previous run's `open_items`. Not (yet) known to be chronic or
flapping - this is the first occurrence.

**Recommended action:** no code change; watch for a second IMF `references:*`
401 occurrence. If it recurs, treat it the same as the ILO pattern (probe
volume triggering provider-side throttling) rather than a gateway bug, since
the basic health checks are unaffected both times.

**Could not determine:** whether the 401 came from a real IMF auth/rate-limit
system or a transient IMF-side fault unrelated to request volume; IMF does
not expose enough detail in the response to distinguish the two.

## 2026-08-07T12:49Z - cycle 160

**Changed:** ILO `healthy` -> `degraded` (contracts broken) -> `healthy`, already resolved before this run started.

**Cycle saw:** last run's newest cycle was 157 (06:01:22Z), `healthy`. `/api/status`
at cycle 160 (12:01:22Z, this run's newest) shows all 12 endpoints `healthy`,
`gateway_up: true`, `stale: false`, `drift: []`. But `/api/contracts` `changes`
listed 12 ILO entries with `was: 403` across `auth:listing`,
`constraint:availableconstraint`, `dialect:sdmx3`, `encoding:structure_xml`,
`errors:missing_artefact`, and all seven `references:*` assertions. Pulling
`/api/cycle/159` (10:01:22Z, the cycle between 157 and 160) directly confirmed
it: ILO status was `degraded` that cycle, reason `"API contract broken:
auth:listing, constraint:availableconstraint, errors:missing_artefact,
references:all, references:children, references:contentconstraint,
references:descendants, references:none, references:parents,
references:parentsandsiblings"`. 10 of 12 contract assertions returned HTTP 403
that cycle (`dialect:sdmx3` still read `ok` since its expectation is `n/a`, and
`encoding:structure_xml` was `skipped` because the 403 pre-empted it). Cycle 158
(08:01:22Z) was clean, and cycle 160 is clean again - the episode is exactly
one cycle wide. Note: `/api/history?hours=48`'s per-endpoint `status`/`failing`
series shows `healthy`/`[]` for ILO at cycle 159 - that series tracks only the
five basic gateway/direct checks, not contract assertions, so it would have
missed this entirely. `/api/cycle/{id}` and `/api/contracts` are the only
views that caught it. All 11 other endpoints stayed `healthy` across cycles
158-160, and no other endpoint appears in the `changes` array.

**Live recheck:** performed now, cycle 160 already 48 minutes old. Direct,
unauthenticated requests to ILO's listing, `references=all`, and
missing-artefact URLs all returned normally (`200`, `200`, `404` respectively)
- confirms the monitor's own cycle-160 recovery, no disagreement.

**Classification:** provider-side. The basic gateway and direct data/metadata
checks (the ones the gateway's actual tool calls exercise) stayed `ok` through
cycle 159 - only the contract probes, which hit ILO's listing/structure
endpoints directly and more frequently than normal traffic, drew a blanket 403
for that one cycle. Reads like a transient rate-limit or WAF trip on ILO's
side against the probe traffic pattern, not a gateway bug and not a change in
what the gateway itself can reach.

**History:** this is the third occurrence of the ILO direct-path 403 flap
tracked in `open_items`, and clearly the broadest yet - 10 contract assertions
broken this time, versus 4 at cycle 94 and data+json only at cycle 32. All
three have now resolved within a single cycle. The escalating breadth (4 of 12
-> 10 of 12) is worth continuing to watch; a fourth occurrence, or one that
fails to clear within a cycle, would upgrade this from "known flap" to "new
problem."

**Recommended action:** no code change - watch for a fourth occurrence.
Because `/api/history` doesn't surface contract-driven degradation, future
runs need to keep checking `/api/contracts` `changes` and individual
`/api/cycle/{id}` calls for the cycles between runs, not just the history
series, or a repeat of this could be missed.

**Could not determine:** whether ILO's 403 was a deliberate rate-limit
response to the contract probe's request volume/pattern, or an unrelated
provider-side blip that happened to hit during that cycle's probe window.

## 2026-08-07T00:42Z - cycle 154

**Changed:** ABS `gateway_issue` -> `healthy`, already resolved before this run started.

**Cycle saw:** last run's newest cycle (151, 18:01:22Z) was `gateway_issue`.
The history series for cycles 148-154 shows the episode ran longer than
recorded last time: `gateway_issue` at 150, 151, and 152 (16:01:22Z through
20:01:22Z, three consecutive cycles, all on the same failing check `gateway
metadata: Error:` with an empty body after the colon), then `healthy` again
at 153 (22:01:22Z) and 154 (00:01:22Z, this run's newest). All other 11
endpoints stayed `healthy` across the whole window. `/api/status` at cycle
154: `gateway_up: true`, `stale: false`, `drift: []`. `/api/contracts`
`changes` is empty - no contract assertion changed. STATSNZ `auth:listing`
is still `capability_appeared`, same as every run since cycle 60, not a new
change.

**Live recheck:** not performed against the ABS failure itself - by the time
this run started the condition had already cleared for two full cycles
(153 and 154), so there was nothing live to catch. Cycle 154 (41 minutes old
at run time) already shows ABS gateway metadata passing at 404ms.

**Classification:** was `gateway_issue` (ours) while it lasted - direct path
stayed fine throughout, only the gateway path failed. Same code site as the
last two occurrences: `gateway_metadata_check` in `monitor/checks_gateway.py`
surfaces the gateway's own `next_step` field verbatim when `total_found < 1`
and the field starts with `"Error"`; here that field carried no message after
the colon, so the underlying cause on the gateway side is still not visible
from the monitor's output. The empty-message gap itself remains open and
unfixed - this run is docs-only and out of scope for a code change.

**History:** fifth occurrence of the ABS empty-error-body pattern overall
(prior: cycle 26, cycle 134, cycle 143, and the 150-151 span reported last
run), and now the longest one seen: three consecutive cycles (150-152, 4
hours from first failure to last), one cycle longer than the 150-151 span
already flagged as unusual last time. It resolved on its own by cycle 153
without any intervention (this routine never calls `/api/refresh`).

**Recommended action:** the escalating duration (1 cycle historically, then
2, now 3) is worth watching as a trend rather than dismissing as the same
old flap. If a sixth occurrence spans four or more cycles, treat it as a
genuine regression rather than a known cosmetic pattern, and prioritize the
empty-error-message fix in `checks_gateway.py` / the gateway's `next_step`
construction so a real cause is visible next time instead of a blank string.

**Could not determine:** what change on ABS's or the gateway's side made
this episode last three cycles instead of one or two, and whether it is
still the same root cause (ABS's own `references=none` listing being slow,
as the live recheck during cycle 151 suggested) or something new, since no
live recheck was possible this run once the condition had already cleared.

## 2026-08-06T18:45Z - cycle 151

**Changed:** ABS `healthy` -> `gateway_issue`, ongoing for two consecutive cycles.

**Cycle saw:** cycle 148 (this run's previous state) was healthy. Cycle 150
(16:01:22Z) flipped to `gateway_issue` on `gateway metadata: Error:` (empty
error body after the colon), `attempts: 2`, `latency_ms: 32197`. Cycle 151
(18:01:22Z, this run's newest) is still `gateway_issue`, same failing check,
same empty error text. Direct path stayed fine both cycles (metadata 200 in
246ms, data 200 with a sample observation). All other 11 endpoints are
`healthy` at cycle 151. `/api/contracts` `changes` shows one entry: FBOS
`encoding:structure_xml` Content-Type parameter order flipped (charset before
version, now version before charset), verdict stays `ok` - this is the known
cosmetic flap already covered by the standing note (previously seen on ABS,
OECD, ILO; FBOS is a new endpoint added to that list, not a new kind of
change). No `broken` verdicts on any endpoint. STATSNZ `auth:listing` is
still `capability_appeared`, unchanged since cycle 60, not re-reported.

**Live recheck:** fetched the direct ABS dataflow listing
(`https://data.api.abs.gov.au/rest/dataflow?references=none`) live during
this run. First two attempts (15s and 20s caps) timed out with no response;
a third attempt with a 40s cap succeeded, HTTP 200, 3,218,152 bytes, 12.9s.
Ruled out a network-wide problem first: ECB and OECD direct endpoints, plus
the monitor's own `/healthz`, all answered normally in the same window, so
the timeouts were specific to ABS, not this routine's network path.

**Classification:** `gateway_issue` (ours) per the monitor - direct path OK,
gateway path failing. `gateway_metadata_check` in `monitor/checks_gateway.py`
takes the `next_step` field from a `total_found < 1` response when it starts
with `"Error"`; an empty string after the colon means the gateway's own
`list_dataflows` call returned that literal placeholder with no underlying
message, not that ABS returned nothing. The live recheck suggests why: ABS's
`references=none` dataflow listing is large (3.2MB) and was slow and variable
tonight (over 20s on two attempts, 12.9s on the third), which plausibly pushes
the gateway's own internal timeout for this call past its budget on some
attempts. This is consistent with, not a repeat of, the pattern already open
for ABS (see standing item below) - same empty-error-body shape, but every
prior occurrence resolved within a single cycle, and this one has now held for
two.

**History:** fourth occurrence of the ABS empty-error-body pattern (prior:
cycle 26, cycle 134, cycle 143), and the first that has not self-resolved
within one cycle - it has now spanned cycles 150 and 151 (4 hours). The
standing recommendation already called the empty message itself worth fixing
after the third occurrence; a fourth occurrence that also broke the
one-cycle-recovery habit raises that from "worth fixing eventually" to "worth
fixing soon," for a session with code-change scope. No fix applied here
(docs-only scope).

**Recommended action:** watch cycle 152. If it recovers, note the total
duration and close as a longer but still self-resolving episode. If it is
still `gateway_issue` at cycle 152, treat this as a genuine escalation of the
known pattern and raise priority on fixing the empty-error-body message and
reviewing whether the gateway's internal timeout for `list_dataflows` needs to
account for large provider listings like ABS's, not just ESTAT's (see the
ESTAT `list_dataflows` timeout item below - the two may share a root cause:
a call-time budget that does not scale with listing size).

**Could not determine:** whether tonight's ABS slowness is itself a new,
separate condition on ABS's side (their listing endpoint under load) or pure
coincidence with the gateway's known empty-error-body bug; the live recheck
shows ABS actually is slow right now, but cannot show what the gateway's
internal call experienced on cycles 150-151 specifically.

## 2026-08-06T12:45Z - cycle 148

**Changed:** ESTAT `gateway_issue` -> `healthy`, resolved.

**Cycle saw:** cycle 145 (this run's previous state) was still `gateway_issue`
on `list_dataflows` timeout, second consecutive cycle. Cycle 146 (08:01:22Z)
recovered to `healthy`, and stayed `healthy` through cycles 147 and 148
(this run's newest, 12:01:22Z). All 12 endpoints are `healthy` at cycle 148.
`/api/contracts` `changes` shows one entry: OECD `encoding:structure_xml`
Content-Type parameter order flipped (charset before version, now version
before charset), verdict stays `ok` - this is the known cosmetic flap already
covered by the standing note, not re-reported as new. No `broken` verdicts on
any endpoint. STATSNZ `auth:listing` is still `capability_appeared` (listing
served without credentials), unchanged since first seen at cycle 60, not
re-reported per the standing open item.

**Live recheck:** not performed; the cycle 148 data already shows three
consecutive healthy cycles (146, 147, 148) after the failure, which is
sufficient confirmation of recovery without a live fetch.

**Classification:** `gateway_issue` (ours) resolved on its own, consistent
with all eight prior episodes of this pattern - the gateway's own ~60s call
deadline for `list_dataflows` firing against Eurostat's large listing, then
succeeding on a later attempt. Not a provider outage.

**History:** ninth episode on the ESTAT `list_dataflows` timeout pattern
closes out: began cycle 144, held through cycle 145 (the first time it lasted
two consecutive cycles instead of one), recovered by cycle 146. No fix
applied; this remains a docs-only-scope routine. Standing recommendation
carried forward: raise the deadline, stream the listing, or cache the parsed
result, for a session with code-change scope.

**Recommended action:** no action this run. Continue watching for a tenth
episode or one that fails to resolve within a cycle or two, which would raise
priority on the standing recommendation.

**Could not determine:** nothing outstanding; the recovery is confirmed by
three consecutive healthy cycles from the monitor's own record.

## 2026-08-06T06:43Z - cycle 145

**Changed (1 of 2):** ESTAT `healthy` -> `gateway_issue`, ongoing for two
consecutive cycles.

**Cycle saw:** cycle 143 (02:01:22Z, previous run's newest) was healthy.
Cycle 144 (04:01:22Z) flipped to `gateway_issue` on the usual failing check:
`gateway metadata: tool call list_dataflows timed out after 60.0s`. Cycle 145
(06:01:22Z, this run's newest, finished 06:03:32Z) is still `gateway_issue`,
same failing check, `attempts: 2`. Direct path stayed fine both cycles
(metadata 200, data 200 with a sample observation). All other 11 endpoints
are `healthy` at cycle 145; `/api/contracts` `changes` is empty; no
`broken` or `capability_appeared` verdicts anywhere.

**Live recheck:** fetched the direct ESTAT full dataflow listing
(`https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/dataflow/ESTAT/all`)
live during this run: HTTP 200, 37,156,652 bytes, 27.8s. Consistent with
every prior recheck of this same payload; the listing itself has not grown
pathologically or gone fully unresponsive.

**Classification:** `gateway_issue` (ours) - direct path healthy, gateway
path failing. Same root cause as all eight prior episodes: the gateway's
own ~60s call deadline for `list_dataflows` occasionally fires against
Eurostat's large, unpaginated, slow listing. Not a provider outage.

**History:** ninth data point on the ESTAT `list_dataflows` timeout
pattern (prior episodes at cycles ~54-55, then six more through episode
eight at cycles 134/136, resolved by cycle 137 and confirmed clean through
143). Every prior episode resolved within one to a few cycles; this is the
first time the pattern has held for two consecutive cycles rather than
recovering after one. Worth watching whether cycle 146 recovers or this
has become a longer-lived episode.

**Recommended action:** watch cycle 146. If still `gateway_issue` there,
treat it as an escalation of the known pattern (episode lasting 3+ cycles
for the first time) rather than routine flapping. Standing recommendation
unchanged: raise the gateway's per-call deadline for `list_dataflows`,
stream the listing, or cache the parsed result, under a future session
with code-change scope.

**Could not determine:** whether the two-cycle persistence reflects a
slower listing right now (this run's live fetch, 27.8s, is well within
prior norms and doesn't show that) or purely gateway-side load/timing
variance.

**Changed (2 of 2):** ABS `healthy` -> `gateway_issue` -> `healthy`, third
occurrence of the empty-error-body flap, already resolved.

**Cycle saw:** cycle 142 (00:01:22Z, previous run) was healthy. Cycle 143
(02:01:22Z) flipped to `gateway_issue` on `gateway metadata: Error:` (empty
error body, same shape as the two prior occurrences at cycles 26 and 134).
Cycle 144 (04:01:22Z) recovered fully and stayed healthy through cycle 145.

**Live recheck:** not applicable; the flap was already resolved two cycles
before this run started, and ABS is healthy now (all checks passing,
contracts all `ok`/`ignored` as expected).

**Classification:** `gateway_issue` while it lasted - an empty error
message on the gateway metadata path, not a provider-side failure signal
by itself.

**History:** third occurrence of this exact flap (cycle 26, cycle 134, now
cycle 143). All three resolved within one cycle. The open item from the
last run said a third occurrence would make the empty error message itself
worth fixing.

**Recommended action:** the empty-body error message
(`GatewayError` stringifying an empty `isError` payload in
`monitor/checks_gateway.py`, per the standing note) has now recurred three
times at roughly the same shape and severity. Worth fixing under
code-change scope so future occurrences carry an actual message; this
docs-only run cannot make that change.

**Could not determine:** the underlying cause of the empty-body error
itself (gateway-side exception, transient network blip, or something else)
since no code-change-scope session has inspected it yet.

## 2026-08-05T18:43Z - cycle 139

**Changed:** ESTAT `gateway_issue` -> `healthy`, seventh episode resolved.

**Cycle saw:** at cycle 136 (12:01:22Z, previous run) ESTAT was `gateway_issue`
on `gateway metadata: list_dataflows` (seventh episode, ongoing at that run).
History shows it recovered at cycle 137 (14:01:22Z) and has stayed healthy
through cycle 138 (16:01:22Z) and cycle 139 (18:01:22Z, this run's newest,
finished 18:02:15Z) - three clean cycles. All 12 endpoints are `healthy` at
cycle 139; `/api/contracts` `changes` is empty; the only non-`ok` contract
verdicts are the already-known `STATSNZ auth:listing capability_appeared`
(open since cycle 60) and `ignored` on `references:contentconstraint` for
BIS/ILO/IMF (architectural, documented in the skill). None of these are new.

**Live recheck:** cycle 139's own `gateway metadata` check for ESTAT
(`list_dataflows`) took 48,437ms and passed, under the 60s deadline that has
been tripping this pattern. Independently fetched the direct ESTAT full
dataflow listing (`.../dataflow/ESTAT/all/latest`) live during this run:
HTTP 200, 37MB in 27.8s, consistent with prior reckecks of the same payload.
Recovery looks genuine, not a monitor artifact.

**Classification:** resolved. Same known pattern as episodes one through
six: the gateway's own call deadline occasionally fires against Eurostat's
slow, unpaginated dataflow listing, working as designed rather than a bug -
but the deadline keeps getting close enough to trip that a structural fix
(raise the deadline, stream the listing, or cache the parsed result) remains
worth doing under code-change scope, which this docs-only routine cannot do.

**History:** eighth data point on the ESTAT `list_dataflows` timeout pattern
(episodes now: cycles ~54-55 note in the skill, then five more before this
run's predecessor logged episodes six and seven at cycles 134 and 136).
Every episode so far has resolved within one to a few cycles. No other
endpoint changed status between cycle 136 and cycle 139.

**Recommended action:** none needed this run; all endpoints healthy. Carry
forward the standing recommendation (raise the gateway's per-call deadline
for `list_dataflows`, stream the listing, or cache the parsed result) for a
future session with code-change scope.

**Could not determine:** whether Eurostat's listing endpoint has gotten
structurally faster or this is normal variance within the known
slow/timeout pattern; only three clean cycles have been observed since the
seventh episode.

## 2026-08-05T12:47Z - cycle 136

**Changed (1 of 2):** ESTAT `healthy` -> `gateway_issue` -> `healthy` ->
`gateway_issue`, sixth and seventh episodes.

**Cycle saw:** cycle 133 (06:01:22Z, last run) was healthy. Cycle 134
(08:01:22Z) flipped to `gateway_issue` on the same failing check as every
prior episode: `gateway metadata: tool call list_dataflows timed out after
60.0s`. Cycle 135 (10:01:22Z) recovered fully (healthy, no failing checks).
Cycle 136 (12:01:22Z, this run, the newest) is `gateway_issue` again, same
failing check, latency 60,000ms, 2 attempts. Direct path (metadata, data)
and gateway data checks stayed healthy throughout all three cycles; only
`list_dataflows` fails. Counting the fifth episode (cycles 116-119, closed
at cycle 120 per the cycle-121 entry) as the last one logged, this is a
sixth episode (cycle 134 only, 1 cycle) that fully resolved, followed by a
seventh episode (cycle 136, ongoing as of this run). No other endpoint was
non-healthy at cycle 136. `/api/contracts` `changes` shows only a cosmetic
`encoding:structure_xml` Content-Type parameter-order flip on ILO (`charset`
vs `version` ordering, verdict stays `ok`) - the same flapping category
already on record for ABS/OECD, now also seen on ILO; not re-reported per
standing guidance. The only non-`ok` contract verdict is the already-known
`STATSNZ auth:listing capability_appeared` (open since cycle 60, unchanged).

**Live recheck:** fetched the direct ESTAT full dataflow listing
(`https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/dataflow/ESTAT/all/latest?references=none`)
live during this run: HTTP 200, 37MB in 30.2s, matching every prior recheck
of the same payload (27.9-30.2s across the cycle 106, 109, 112, and 118
entries). Raw transfer time is unchanged; the bottleneck remains
parse/processing time on the gateway side stacked on top of that transfer,
occasionally pushing the combined time past the 60s deadline. (A first
attempt at this recheck hit a 65s client-side cutoff before completing;
discarded as a one-off network hiccup rather than new evidence, since the
repeat came back consistent with history.)

**Classification:** `gateway_issue` (ours), consistent with every prior
episode. Likely code site unchanged: `monitor/checks_gateway.py`
(`READ_TIMEOUT_FLOOR_S = 60.0`) wrapping `list_dataflows` in
`tools/sdmx_tools.py` against the ESTAT metadata endpoint.

**History:** seventh data point on the same recurring pattern, with a sixth
episode in between that resolved within one cycle. Still no fix has been
applied (this run remains docs-only scope).

**Recommended action:** none for this run beyond recording the pattern.
Carry the standing recommendation forward again: the next session with
broader mandate should apply one of raise the deadline, stream the listing,
or cache the parsed result.

**Could not determine:** whether the seventh episode (cycle 136) will
resolve within one cycle like the sixth, or run longer; not yet known at
the time of this run since the next cycle is not due until roughly 14:01
UTC.

---

**Changed (2 of 2):** ABS `healthy` -> `gateway_issue` -> `healthy`, second
occurrence of the empty-error-body flap.

**Cycle saw:** cycle 134 (08:01:22Z) recorded ABS `gateway_issue` with
failing check `gateway metadata: Error:` - an empty error message after the
`Error:` prefix, same shape as the sole prior occurrence at cycle 26. Cycle
135 (10:01:22Z) and cycle 136 (12:01:22Z, this run) are both healthy with no
failing checks. Direct path and gateway data check were unaffected.

**Live recheck:** not attempted; the failure was already resolved by the
time this run started (two clean cycles since), and the failing check is
against the gateway's own tool call rather than the ABS provider directly,
so there is nothing live to re-verify for a closed episode.

**Classification:** `gateway_issue` (ours) while it lasted; the error
content itself, not just the failure, is the finding. `monitor/checks_gateway.py`
raises `GatewayError(str(payload)[:500])` when the MCP tool call returns
`result.isError`, and here that payload stringified to an empty body. That
the gateway (or the underlying MCP error payload) produced no message text
on this failure path is a real gap independent of whatever transient
condition triggered the error.

**History:** second occurrence of this exact empty-error-body shape. The
skill's standing note said explicitly: if this recurs, the empty message is
itself the bug to report. It has now recurred (cycle 26, then cycle 134,
108 cycles apart at 2h per cycle, roughly 9 days). The prior occurrence is
outside this run's 48-hour `/api/history` window, so that gap is derived
from the cycle numbers alone, not re-verified against the history series.

**Recommended action:** worth a small fix under a session with code-change
scope: ensure the ABS metadata tool call path always includes a non-empty
error message when `result.isError` is set, so a future occurrence is
diagnosable from the monitor alone rather than requiring log access.

**Could not determine:** the underlying transient cause of the cycle-134
ABS metadata failure itself (only that whatever it was produced no error
text); whether this is a periodic condition worth watching for a third
occurrence, or coincidence.

## 2026-08-04T18:43Z - cycle 127

**Changed:** UNICEF `healthy` -> `degraded` -> `healthy`, flapped between runs.

**Cycle saw:** cycle 126 (started 16:01:22Z) recorded UNICEF `degraded`, with
`direct data: HTTP 429` and `direct json: HTTP 429`. Cycle 125 (14:01:22Z) and
cycle 127 (18:01:22Z, the newest at this run) both show clean `healthy` with no
failing checks. Only the direct path failed; gateway checks are not listed in
`failing` for cycle 126, so the gateway path itself was not affected.

**Live recheck:** `GET https://sdmx.data.unicef.org/ws/public/sdmxapi/rest/dataflow/UNICEF`
returned HTTP 200 in 0.84s at 2026-08-04T18:43Z, agreeing with the monitor's
own cycle 127 recovery.

**Classification:** provider-side, resolved. Direct path only failed with
HTTP 429 (rate limiting), gateway path unaffected, so this is not a
`gateway_issue`; nothing in our code needs attention.

**History:** single-cycle event at 126, the only non-healthy UNICEF cycle in
the last 48 hours (24 cycles checked). This is a new occurrence, distinct
from the cycle-2 HTTP 503 flap already on record for UNICEF; that one is old
and this one is a different failure mode (429 vs 503).

**Recommended action:** none for now. One clean cycle since the recovery.
Watch for recurrence; a second 429 episode within a short window would
suggest the monitor's own check cadence is triggering UNICEF's rate limit
rather than a one-off provider event.

**Could not determine:** whether the 429 was UNICEF-side capacity limiting or
a shared-IP rate limit that also affects other consumers from this network.

## 2026-08-04T12:44Z - cycle 124

**Changed:** ECB `degraded` -> `healthy`, resolved.

**Cycle saw:** cycle 121's entry recorded ECB as `degraded` because four
contract assertions (`errors:missing_artefact`, `references:all`,
`references:descendants`, `references:parents`) had flipped to HTTP 504,
with a live recheck the same run already showing full recovery. That entry
flagged a watch: a second occurrence of any of those four going `broken`
would be grounds to escalate past docs-only tracking.

**Live recheck:** not needed this run; checked the monitor's own record
instead via `/api/cycle/122` and `/api/cycle/123` (the two cycles between
the last run and this one), both showing ECB `status: healthy`,
`contracts.broken: []`. Cycle 124, read directly via `/api/status`, is the
same: `healthy`, no broken contracts, plain health checks all passing.

**Classification:** provider-side, resolved. Three consecutive clean cycles
(122, 123, 124) since the cycle-121 blip, no recurrence of the four broken
assertions.

**History:** single-cycle event at 121, fully resolved by 122 onward. This
closes the watch opened in the cycle-121 entry.

**Recommended action:** none. Drop the "watch for a second occurrence" item
from state; treat a future ECB contract break as a fresh event, not a
continuation of this one.

**Could not determine:** nothing outstanding; the monitor's own historical
record for cycles 122-123 confirms the recovery independently of the
live-recheck already reported last run.

## 2026-08-04T06:43Z - cycle 121

**Changed (1 of 2):** ECB `healthy` -> `degraded`, new. This is news: ECB has
been healthy since cycle 43 and the standing assumption in this log has been
that its earlier HTTP 406 problem is closed.

**Cycle saw:** at cycle 121 (2026-08-04T06:01:22+00:00) four contract
assertions flipped from their normal fast responses to HTTP 504 after
~10.2s each: `errors:missing_artefact` (404 -> 504, "error semantics changed
from HTTP 404"), `references:all` (200 -> 504), `references:descendants`
(200 -> 504), `references:parents` (200 -> 504). A fifth assertion,
`references:contentconstraint`, came back `skipped` with
`RemoteProtocolError: Server disconnected without sending a response.`
`auth:listing` also drew a 504 but its verdict stayed `ok` (it only checks
for an auth wall, not success). The plain health checks (gateway
metadata/data, direct metadata/data/json) all stayed `ok: true` on the same
cycle, and `references:none`, `references:children`,
`references:parentsandsiblings`, `dialect:sdmx3`, `encoding:structure_xml`,
and `constraint:availableconstraint` all still passed. So this was narrow:
specific reference-heavy dataflow-structure queries against `ECB/EXR`
timing out or dropping the connection, not a wholesale ECB outage.

**Live recheck:** re-ran all four broken queries directly against
`https://data-api.ecb.europa.eu/service/dataflow/ECB/EXR/latest` at
2026-08-04T06:43Z, about 40 minutes after the cycle: `references=all` HTTP
200 in 1.18s, `references=parents` HTTP 200 in 0.92s, `references=descendants`
HTTP 200 in 0.76s, and the missing-artefact probe
(`/dataflow/ECB/NONEXISTENT_XYZ_2026/latest`) HTTP 404 in 0.63s, matching the
gateway's assumption again. `references=none` (baseline) also 200 in 0.64s.
Every one of them now passes and none are slow. Cycle saw failure, live
recheck sees full recovery: this looks transient on ECB's side rather than a
lasting break.

**Classification:** provider-side (`degraded`, contract assertions `broken`
on the direct-equivalent structure endpoint, not a `gateway_issue` - nothing
here points at gateway code). Other endpoints' checks in the same cycle
(ABS, BIS, ESTAT, FBOS, ILO, IMF, OECD, SBS, SPC, STATSNZ, UNICEF) were all
healthy, so this was not the monitor's network being generally impaired.

**History:** new as of cycle 121; `/api/history` shows ECB `healthy` with no
failing checks across every cycle from 98 through 121 (48 hours), which
confirms the underlying health-check series never flagged this - the
contract layer caught something the health checks did not.

**Recommended action:** no code change needed yet given the live recheck
passed cleanly. Watch the next 1-2 cycles for a repeat; if
`errors:missing_artefact`, `references:all`, `references:descendants`, or
`references:parents` go `broken` again against ECB, that is a second
occurrence and worth escalating past docs-only tracking.

**Could not determine:** the root cause of the ~10s ECB timeouts at cycle
121 (server-side load, a transient network path between Railway and
Frankfurt, or something else) - only that it was real at the time (four
independent assertions failing the same way) and gone by the time of this
run's recheck.

---

**Changed (2 of 2):** ESTAT `gateway_issue` -> `healthy`, recovered. Closes
out the fifth episode logged in the cycle 118 entry below.

**Cycle saw:** the fifth `gateway_issue` episode (same `gateway metadata:
tool call list_dataflows timed out after 60.0s` failure documented at cycle
118) was still failing at cycle 119 (2026-08-04T02:01:22+00:00) and
recovered at cycle 120 (2026-08-04T04:01:22+00:00); cycle 121
(2026-08-04T06:01:22+00:00, this run) is healthy too, so it has now held for
2 consecutive cycles (4 hours). Final length of the fifth episode: cycles
116-119, 4 cycles (8 hours) - longer than the fourth episode (1 cycle) and
now the joint-longest on record with the first.

**Live recheck:** not repeated this run; the cycle's own health check
already shows `list_dataflows` succeeding, and the cycle 118 entry already
confirmed the underlying direct-fetch transfer time (28s) is unchanged, so
there is nothing new to verify live for a recovery.

**Classification:** `gateway_issue` while it lasted (ours, unchanged
diagnosis from every prior episode); now resolved.

**History:** sixth data point on the same recurring pattern; still no fix
has been applied (this run remains docs-only scope). The next session with
broader mandate should still apply one of raise the deadline, stream the
listing, or cache the parsed result - deferring again only grows the count
of episodes logged without a fix.

**Recommended action:** none for this run beyond recording the recovery.
Carry the standing recommendation (deadline/streaming/caching fix) forward
again.

**Could not determine:** whether the two healthy cycles reflect a genuine
change in ESTAT's or the gateway's behavior or are within the same range of
variance as the healthy gaps between the first four episodes.

## 2026-08-04T00:43Z - cycle 118

**Changed:** ESTAT `healthy` -> `gateway_issue`, ongoing since cycle 116.

**Cycle saw:** cycle 115 was healthy (recorded in the last entry). Cycle 116
(2026-08-03T20:01:22+00:00) flipped to `gateway_issue` on the same failing
check as every prior episode: `gateway metadata: tool call list_dataflows
timed out after 60.0s`. It stayed failing at cycle 117
(2026-08-03T22:01:22+00:00) and is still failing at cycle 118
(2026-08-04T00:01:22+00:00, this run) - 3 consecutive cycles (6 hours) so
far, with no recovery yet. Cycle 118's own check detail shows 60,000ms
latency on 2 attempts, same shape as every prior timeout. The direct path
(metadata, data) and gateway data check stayed healthy throughout; only
`list_dataflows` fails. This is the fifth distinct `gateway_issue` episode
tracked in this log (first: ~7 cycles, second: 3 cycles, third: 3 cycles,
fourth: 1 cycle at cycle 113). No other endpoint changed status across
cycles 115-118; all eleven others stayed healthy throughout. `/api/contracts`
`changes` is empty at cycle 118 and no assertion is `broken` or newly
`capability_appeared`. The only non-`ok` verdict present is the same
already-known `STATSNZ auth:listing capability_appeared` (open since cycle
60, unchanged, not re-reported).

**Live recheck:** fetched the direct ESTAT full dataflow listing
(`https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/dataflow/ESTAT/all/latest`)
live during this run: HTTP 200, 37MB in 28.0s, matching every prior recheck
of the same payload (27.9-29.0s in the cycle 106, 109, and 112 entries). The
raw transfer time has still not changed; the bottleneck remains
parse/processing time on the gateway side stacked on top of that transfer.

**Classification:** `gateway_issue` (ours), consistent with every prior
episode. Likely code site unchanged: `monitor/checks_gateway.py`
(`READ_TIMEOUT_FLOOR_S = 60.0`) wrapping `list_dataflows` in
`tools/sdmx_tools.py` against the ESTAT metadata endpoint.

**History:** fifth episode, cycles 116-118 and still ongoing at the time of
this run (not yet resolved), already as long as the third episode (3
cycles) and longer than the fourth (1 cycle at cycle 113). The cycle 112
entry named the next occurrence after the fourth as the trigger to apply a
fix; that occurrence (the fourth, cycle 113) came and went without a fix
under docs-only scope, and this fifth episode is now running past it without
one either.

**Recommended action:** this run is scoped to `docs/monitor/` only and does
not carry authorization to change gateway or monitor code, so no fix is
applied here. The recommendation from the cycle 112 and 115 entries stands
and is now overdue by one more episode: the next session with a broader
mandate should apply one of raise the deadline, stream the listing, or cache
the parsed result, rather than let a sixth episode accumulate under
docs-only watching.

**Could not determine:** whether this episode has already recovered by the
time this entry is read, since it was still failing as of cycle 118 and the
next cycle is not due until roughly 02:01 UTC. Also could not determine
per-cycle latency for cycles 116 and 117 specifically (only the current
cycle's check detail is exposed by `/api/status`; `/api/history` gives
status and the failure message but not latency), so the closeness of each
of those two cycles to the 60s deadline is not observable after the fact.

## 2026-08-03T18:43Z - cycle 115

**Changed:** ESTAT `healthy` -> `gateway_issue` -> `healthy`, flapped between
runs.

**Cycle saw:** at cycle 113 (2026-08-03T14:01:22+00:00), the gateway metadata
check for ESTAT hit the hard 60,000ms deadline: `tool call list_dataflows
timed out after 60.0s`, 2 attempts, direct path (metadata, data, json) stayed
healthy throughout. It recovered at cycle 114 (2026-08-03T16:01:22+00:00),
latency 46,729ms on 2 attempts, and stayed healthy at cycle 115
(2026-08-03T18:01:22+00:00), latency 50,562ms on 1 attempt (84% of the
deadline). This is the same failing check as every prior ESTAT episode and,
per the cycle 112 entry's own framing, the fourth distinct occurrence since
cycle 85. It is also the shortest: 1 cycle, versus 7, ~6 (cleared 105-106),
and 3 for the first three. No other endpoint changed status across cycles
112-115; all eleven others stayed healthy throughout. `/api/contracts`
`changes` is empty at cycle 115, and ESTAT's own contract rows stayed `ok`
even during the cycle 113 timeout (12 total, 0 broken) - the timeout only
took out the gateway metadata check, nothing else. The only non-`ok` verdict
anywhere is the same already-known `STATSNZ auth:listing
capability_appeared` (open since cycle 60, unchanged, not re-reported).

**Live recheck:** current state confirmed live via cycle 115's own gateway
metadata check (50,562ms, ok) - no separate direct-path fetch was needed
since the endpoint is presently healthy and cycle 115 already re-ran the
exact check in question 42 minutes before this triage run.

**Classification:** `gateway_issue` (ours), consistent with every prior
episode: direct path fine, only the gateway's `list_dataflows` call fails.
Likely code site unchanged from the cycle 109/112 entries:
`monitor/checks_gateway.py` (`READ_TIMEOUT_FLOOR_S = 60.0`, the 60s deadline
that fired) wrapping whatever `list_dataflows` does in `tools/sdmx_tools.py`
against the ESTAT metadata endpoint.

**History:** fourth episode, cycles 113-113 (1 cycle, resolved same day).
Prior episodes: cycles ~85-96 (first, ~7 cycles per cycle 106 entry), cycles
100-106 (second, 7-cycle streak), cycles 107-109 (third, 3 cycles). The
cycle 112 entry explicitly flagged this as the trigger point: "treat the
next occurrence as the trigger to actually apply one of the outstanding
fixes rather than watching a fourth time." That next occurrence is this one.
The margin did not widen in between: cycle 112 sat at 49,095ms/60,000ms
(82%), cycle 113 timed out at exactly 60,000ms, cycle 114 recovered at
46,729ms (78%, 2 attempts), cycle 115 sits at 50,562ms (84%, 1 attempt). The
budget is being consumed at 78-84% on every recent passing cycle, not just
the ones that fail.

**Recommended action:** this run is scoped to `docs/monitor/` only and does
not carry authorization to change gateway or monitor code, so no fix is
applied here. Recording explicitly that the fourth-occurrence trigger named
in the cycle 112 entry has now been hit, so the next session with a broader
mandate should treat applying one of the three outstanding fixes (raise the
deadline, stream the listing, cache the parsed result) as due rather than
optional.

**Could not determine:** why cycle 113 timed out on the second attempt (2
attempts recorded, same as the recovered cycle 114) when the retry mechanism
apparently gives the call a second try within the same 60s budget - whether
both attempts share the deadline or each gets its own is not observable from
the monitor's output alone, and matters for judging how close to failing the
"healthy" cycles actually are.

## 2026-08-03T12:43Z - cycle 112

**Changed:** ESTAT `gateway_issue` -> `healthy`.

**Cycle saw:** the third `gateway_issue` episode (cycles 107-109, recorded in
the cycle 109 entry) cleared at cycle 110 (2026-08-03T08:01:22Z) and has held
healthy through cycles 110, 111, and 112 (2026-08-03T12:01:22+00:00) - 3
consecutive healthy cycles. No other endpoint changed status anywhere in
cycles 109-112; all eleven others stayed healthy throughout. `/api/contracts`
`changes` is empty at cycle 112. The only non-`ok` verdicts present are the
same two already-known, unchanged items: `STATSNZ auth:listing
capability_appeared` (open since cycle 60, still present, not re-reported
because unchanged) and `BIS`/`ILO`/`IMF` `references:contentconstraint
ignored` (architectural, expected).

**Live recheck:** fetched the direct ESTAT dataflow listing
(`https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/dataflow/ESTAT?references=none`)
just now: HTTP 200, 37MB in 28.1s, matching the transfer times seen in the
cycle 106 and cycle 109 entries (27.9s and 29.0s for the same payload). The
raw transfer time has not changed. More telling: cycle 112's own gateway
metadata check for ESTAT recorded a latency of 49,095ms against the 60,000ms
deadline - 82% of the budget consumed on a cycle the monitor still counted as
a pass. The symptom cleared, but the margin did not widen.

**Classification:** recovery from `gateway_issue` (ours). The underlying
mechanism named in the cycle 109 entry - transfer consistently fits in
~28-29s, so the remainder is gateway-side parse/processing time - is
unchanged. At 49.1s against a 60s deadline this cycle passed with roughly 11s
to spare, which is not a comfortable margin.

**History:** third episode (cycles 107-109) resolved after 3 cycles, the
shortest of the three recorded episodes (first: cycles 98-104, 7 cycles;
second: none, cleared 105-106; third: cycles 107-109, 3 cycles). No fix has
been applied yet; the cycle 109 entry's recommended actions (raise the
deadline, stream the listing, or cache the parsed result) remain outstanding.

**Recommended action:** the pattern has now recurred three times without a
code change, each time clearing on its own within a handful of cycles. Given
cycle 112's latency sat at 82% of the deadline while still passing, treat the
next occurrence as the trigger to actually apply one of the outstanding
fixes rather than watching a fourth time.

**Could not determine:** why parse/processing time varies enough to push the
same ~28s transfer over a 60s deadline on some cycles and not others (catalog
size at fetch time, host load, GC pauses are all plausible and none are
observable from outside the gateway).

## 2026-08-03T06:45Z - cycle 109

**Changed:** ESTAT `healthy` -> `gateway_issue`.

**Cycle saw:** the same failing check as every prior ESTAT episode: `gateway
metadata: tool call list_dataflows timed out after 60.0s`. Direct path (both
metadata and data) and gateway data checks kept passing throughout; only the
gateway's `list_dataflows` call failed. It started at cycle 107
(2026-08-03T02:01:22Z), right after the two healthy cycles (105, 106) the
last entry recorded, and was still failing at cycle 108 and cycle 109
(2026-08-03T06:01:22Z) - 3 consecutive cycles so far. No other endpoint
changed status across cycles 106-109; all eleven others stayed healthy. The
only `/api/contracts` `changes` entry at cycle 109 is OECD's
`encoding:structure_xml` observed value swapping the order of its
`charset`/`version` parameters (verdict stays `ok`), the same cosmetic
Content-Type reordering already known and dismissed for ABS. No assertion is
`broken` or newly `capability_appeared`; `STATSNZ auth:listing
capability_appeared` (open since cycle 60) and `BIS`/`ILO`
`references:contentconstraint ignored` remain the only non-`ok` verdicts,
both already known and architectural.

**Live recheck:** fetched the direct ESTAT full dataflow listing
(`https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/dataflow/ESTAT/all/latest?references=none`,
matching the cycle 106 entry's methodology) just now: HTTP 200, 37MB in
29.0s, essentially identical to the cycle 106 recheck (27.9s for the same
size). The raw transfer is not the bottleneck now any more than it was then.
An initial recheck attempt that omitted `?references=none` downloaded 27MB
in 65s without finishing, which only shows that the unqualified URL pulls a
much larger payload (likely `references=all`-equivalent) and is not a
like-for-like comparison; it is not used as evidence here.

**Classification:** `gateway_issue` (ours). Direct metadata and data both
succeed; only the gateway's own `list_dataflows` call exceeds its 60s
deadline. This points at parse/processing time on top of a transfer that
consistently fits in ~29s, not at Eurostat being unreachable or slow to
respond.

**History:** third distinct `gateway_issue` episode for this exact check.
First: cycles 98-104 (7 cycles, longest on record). Second: none between -
it cleared at 105-106. Third: cycles 107-109, ongoing as of this run. The
cycle 106 entry explicitly deferred action with the condition "if ESTAT
returns to `gateway_issue` a third time, ... action them rather than watched
again." This is that third time.

**Recommended action:** action one of the previously recommended fixes now
rather than deferring again: raise the gateway's call deadline for this
endpoint, paginate/stream the listing instead of parsing it whole, or cache
the parsed result between cycles.

**Could not determine:** whether this episode will clear on its own like the
first one did, or reflects a durable change (catalog growth, slower parsing
under load) that will keep recurring until one of the recommended fixes is
applied. No gateway-side parse-duration metric is exposed to distinguish
these.

## 2026-08-03T00:43Z - cycle 106

**Changed:** ESTAT `gateway_issue` -> `healthy`.

**Cycle saw:** ESTAT held `gateway_issue` continuously from cycle 98 through
104 (2026-08-02T08:01Z to 2026-08-02T20:01Z, 7 consecutive cycles, 14 hours),
the same failing check throughout: `gateway metadata: tool call
list_dataflows timed out after 60.0s`. It cleared on its own at cycle 105
(2026-08-02T22:01:22Z) and stayed clear at cycle 106
(2026-08-03T00:01:22Z), both with `failing: []`. No other endpoint changed
status across cycles 103-106; `ABS, BIS, ECB, FBOS, ILO, IMF, OECD, SBS, SPC,
STATSNZ, UNICEF` stayed healthy throughout. `/api/contracts` `changes` is
empty at cycle 106; the only non-`ok` verdicts in the matrix are the
already-known `STATSNZ auth:listing capability_appeared` (open since cycle
60) and `BIS references:contentconstraint ignored` (architectural, expected).

**Live recheck:** direct ESTAT full dataflow listing
(`https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/dataflow/ESTAT/all/latest?references=none`)
answered HTTP 200 just now, 37MB in 27.9s, in line with every prior live
recheck in this file (27.5-29.5s). The raw transfer has never been the
bottleneck; it is the gap between that and the gateway's 60s call deadline
that closed. Could not directly measure gateway-side XML parsing time, so
whether the recovery is a genuine speedup (less load, faster parse) or the
timeout margin narrowly clearing by chance is not established.

**Classification:** `gateway_issue` resolved. This was previously flagged
(cycle 103 entry) as a confirmed regression, not a flap, at double the
length of either prior streak (83-85, 92-94, three cycles each). It has now
cleared for two consecutive cycles, longer than the recovery window of
either prior streak, so treat it as resolved rather than a third occurrence
of the same flap. Nothing in this diagnosis pointed to a gateway code
change; the previous entry's recommended fixes (raise the deadline, stream
the listing, cache the parsed result) were not applied as far as this
routine can tell from the repository history available to it.

**History:** 7 consecutive cycles of `gateway_issue` (98-104), longest ESTAT
streak on record, now healthy at 105 and 106.

**Recommended action:** none required now that it has cleared. If ESTAT
returns to `gateway_issue` a third time, the recommended fixes from the
cycle 103 entry (raise the deadline for this endpoint, paginate/stream the
listing, or cache the parsed result) still apply and should be actioned
rather than watched again.

**Could not determine:** why the gateway-side timing recovered; no
gateway-side parse-duration metric is exposed by the monitor to confirm
whether this was a genuine speedup or a narrow margin clearing by chance.

## 2026-08-02T18:44Z - cycle 103

**Changed:** no status change since the cycle 100 entry (ESTAT was already
`gateway_issue` there), but the ESTAT streak has now crossed the threshold
that entry set up to watch for.

**Cycle saw:** ESTAT has held `gateway_issue` continuously from cycle 98
through cycle 103, six consecutive cycles (2026-08-02T08:01Z to
2026-08-02T18:01Z, 12 hours). The failing check is unchanged: `gateway
metadata: tool call list_dataflows timed out after 60.0s`. Direct path
stays healthy the whole window. No other endpoint changed status across
cycles 100-103; `ABS, BIS, ECB, FBOS, ILO, IMF, OECD, SBS, SPC, STATSNZ,
UNICEF` stayed healthy throughout. `/api/contracts` `changes` is empty at
cycle 103; the only non-`ok` verdict in the matrix is the already-known
`STATSNZ auth:listing capability_appeared` (open since cycle 60, not a new
development).

**Live recheck:** direct ESTAT full dataflow listing
(`https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/dataflow/ESTAT/all/latest`,
the same call the gateway's `list_dataflows` wraps) answered HTTP 200 just
now, 37MB in 28.1s. That is consistent with the two prior live rechecks in
this file (29.5s at cycle 100, 27.5s at cycle 97) - the raw transfer alone
stays comfortably under the 60s deadline. The gap between "raw fetch takes
~28s" and "gateway call times out at 60s" is presumably the gateway's own
XML parsing of a 37MB payload on top of the transfer, which this recheck
does not measure directly.

**Classification:** `gateway_issue` - direct path OK, gateway path failing.
Same mechanical cause as the last two occurrences (our own 60s call
deadline against a slow, large provider listing endpoint), but the
duration has changed character.

**History:** the cycle 100 entry explicitly flagged: "If ESTAT is still
`gateway_issue` at cycle 101 this streak would be longer than both prior
occurrences and should be treated as a possible regression." It is now
cycle 103 and the streak has not cleared at 101, 102, or 103 - six cycles
running, double the length of either prior streak (83-85 and 92-94, three
cycles each, both of which cleared on their own). This is no longer inside
the previously observed range.

**Recommended action:** treat as a regression rather than the same
recurring flap. Worth a real fix rather than another wait-cycle: either
raise the gateway's call deadline for this specific slow endpoint, have
`list_dataflows` stream/paginate the ESTAT listing instead of pulling the
full 37MB body, or cache the parsed listing between calls. Continue
watching status; if it clears on its own before a fix ships, note the
total duration in the next entry.

**Could not determine:** whether the gateway-side timing has actually
gotten worse (e.g. slower parsing, more dataflows in the payload) or
whether this is the same per-call timing as before just landing on the
unlucky side of the 60s boundary six times running. The recheck above
measures only the direct HTTP fetch, not the gateway's parsing step, so
the actual gateway-side duration for this run is not verified.

## 2026-08-02T12:44Z - cycle 100

**Changed:** ESTAT healthy -> gateway_issue

**Cycle saw:** ESTAT moved to `gateway_issue` at cycle 98 (2026-08-02T08:01Z)
and has held that status through cycles 99 and 100, three consecutive cycles.
The failing check each time is the same: `gateway metadata: tool call
list_dataflows timed out after 60.0s`. No other endpoint changed status
across cycles 97-100; `ABS, BIS, ECB, FBOS, ILO, IMF, OECD, SBS, SPC,
STATSNZ, UNICEF` stayed healthy the whole window. `/api/contracts` `changes`
is empty at cycle 100; the only non-`ok` verdict in the matrix is the
already-known `STATSNZ auth:listing capability_appeared`, unchanged.

**Live recheck:** direct ESTAT dataflow listing
(`https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/dataflow/ESTAT`)
answered HTTP 200 just now, 37MB in 29.5s, well under the 60s gateway
deadline on its own. Other endpoints are unaffected (confirmed by their
status remaining healthy at cycle 100), so this is not a network problem on
this run's side.

**Classification:** `gateway_issue` - direct path OK, gateway path failing.
This is the known/expected kind: our own 60s call deadline firing on a slow
provider listing endpoint, not a code bug, and not a provider outage.

**History:** matches the documented "list_dataflows times out at 60s under
load, then recovers" pattern (see the cycle 97 entry below and the skill's
flapping list). Two prior streaks of this exact pattern (83-85, 92-94) each
ran 3 cycles and cleared on their own. This is a third streak, currently 3
cycles long (98-100) and still open as of this run - at the edge of, not yet
past, the previously observed range.

**Recommended action:** watch the next cycle. If ESTAT is still
`gateway_issue` at cycle 101 this streak would be longer than both prior
occurrences and should be treated as a possible regression rather than the
same recurring pattern.

**Could not determine:** whether cycle 101 will clear on its own like the
prior two streaks, since that cycle has not run yet.

## 2026-08-02T06:44Z - cycle 97

**Changed:** ESTAT gateway_issue -> healthy, ILO degraded -> healthy (both
resolving the open items left by the cycle 94 entry below)

**Cycle saw:** ESTAT recovered to healthy at cycle 95 (2026-08-02T02:01Z)
and has held healthy through cycles 96 and 97. ILO recovered to healthy at
the same cycle 95 and has also held through 96 and 97. No other endpoint
changed status across cycles 94-97; `ABS, BIS, ECB, FBOS, IMF, OECD, SBS,
SPC, STATSNZ, UNICEF` stayed healthy the whole window. `/api/contracts`
`changes` is empty at cycle 97; the four ILO contract assertions that
broke at cycle 94 (`references:children`, `references:none`,
`references:parents`, `references:parentsandsiblings`) all read `ok`
again.

**Live recheck:** direct ILO metadata (`/rest/dataflow/ILO/all/latest`)
answered HTTP 200 in 2.6s just now, consistent with healthy. Direct ESTAT
dataflow listing (`/dataflow/ESTAT/all/latest`) answered HTTP 200 but took
27.5s, confirming the endpoint is still slow under the hood even though it
now finishes inside the 60s gateway deadline; this matches the documented
"list_dataflows times out at 60s under load, then recovers" pattern rather
than a new problem.

**Classification:** both resolved as predicted in the cycle 94 entry.
ESTAT: `gateway_issue`, the known/expected kind (our own timeout firing on
a slow provider endpoint, not a code bug). ILO: was provider-side
(403 on direct paths only, gateway paths stayed healthy throughout), now
fully recovered.

**History:** ESTAT's 92-94 streak ran 3 cycles, matching the length of the
prior 83-85 streak, then cleared - stays inside the previously observed
range, no escalation warranted. ILO's cycle 94 occurrence was a single
cycle, same shape as the cycle-32 flap in duration (one cycle) even though
it hit more checks (metadata+data+json plus four contract assertions,
versus data+json only at cycle 32).

**Recommended action:** none. Both open items from the cycle 94 entry are
now closed. Continue watching ILO for a third, broader occurrence, which
would be the point this stops looking like a flap.

**Could not determine:** the underlying cause on either provider's side
(ESTAT's server-side listing latency, ILO's transient 403) since neither
publishes incident information the routine can read.

## 2026-08-02T00:43Z - cycle 94

**Changed:** ILO healthy -> degraded (contract broken)

**Cycle saw:** at cycle 94 (2026-08-02T00:01Z) ILO's direct metadata, direct
data, and direct json checks all failed with HTTP 403. Gateway metadata and
gateway data checks passed. Four contract assertions flipped to `broken` on
the same cause: `references:children`, `references:none`,
`references:parents`, `references:parentsandsiblings` all went from `200`
to `403`. This is the same endpoint that flapped with a direct-path 403 at
cycle 32 (data and json only, recovered by the next cycle), but this
occurrence is broader: it now includes metadata and breaks four contract
checks that held through cycle 32.

**Live recheck:** fetched the exact monitor paths directly at 00:43 UTC
(about 40 minutes after the cycle), with the monitor's own User-Agent
header, three times each for metadata and data: HTTP 200 every time, both
paths. ECB and OECD direct fetches also succeeded in the same window,
ruling out a network problem on this routine's side. The live result
disagrees with what the cycle recorded, pointing at a transient block
(rate limit or WAF hiccup on ILO's side) that has already cleared rather
than a durable change.

**Classification:** provider-side, not `gateway_issue` (theirs, not ours).
Gateway checks passed while only direct checks failed, so the gateway code
path is unaffected; this reads as ILO blocking or rate-limiting the
monitor's direct client specifically for one cycle.

**History:** ILO was healthy for all 23 preceding cycles in the 48-hour
window (cycles 71 through 93). This is the only degraded cycle so far;
next cycle (expected ~02:01 UTC) will confirm whether it recovers as the
cycle-32 flap did.

**Recommended action:** watch the next cycle before filing anything
further. If the 403 recurs, especially with metadata included again, that
would be new behavior worth investigating on ILO's side (their WAF
tightening) rather than the transient blip this looks like now.

**Could not determine:** why the block hit metadata/data/json and four
contract checks simultaneously this time when the cycle-32 flap only hit
data/json; ILO gave no error body beyond the 403 status.

## 2026-08-02T00:43Z - cycle 94

**Changed:** ESTAT healthy -> gateway_issue

**Cycle saw:** `gateway metadata: tool call list_dataflows timed out after
60.0s` at cycles 92, 93, and 94 (2026-08-01T20:01Z through
2026-08-02T00:01Z), a fresh 3-cycle streak. Direct path checks all passed;
direct json is skipped as expected (Eurostat returns 406 for SDMx-JSON,
architectural). No contract assertions affected.

**Live recheck:** not applicable in the same way as a provider check: the
failure is the gateway's own `list_dataflows` tool call exceeding its
60-second deadline, which is the documented behavior noted in the prior
baseline ("ESTAT list_dataflows times out at 60s under load, then
recovers... our own call deadline firing, working as designed").

**Classification:** `gateway_issue`, but the known/expected kind: this is
our own timeout firing under load against a slow ESTAT list endpoint, not
a code bug. Ours by label, not a defect to fix per the existing baseline
note.

**History:** this endpoint flapped the same way at cycles 83-85 (3
cycles) and once at cycle 87, then held healthy through cycles 88-91 (4
cycles) per the last recorded state. This new streak (92-94, 3 cycles and
counting, still gateway_issue at the newest cycle) is longer than the
single-cycle blip at 87 but matches the 83-85 streak length. Not yet
resolved as of cycle 94.

**Recommended action:** continue watching. If this streak extends past 4-5
cycles (>8-10 hours) it would cross into new territory and merit a
gateway-side timeout/retry investigation; at 3 cycles it is still within
the previously observed range.

**Could not determine:** whether Eurostat's `list_dataflows` endpoint is
now consistently slower (a load-time regression on their side) or this is
ordinary variance, since the routine has no visibility into ESTAT's
server-side timing.

## 2026-08-01T18:41Z - cycle 91

**Changed:** IMF provider_down -> healthy

**Cycle saw:** IMF was already healthy again at cycle 89 (2026-08-01T14:01Z),
the very next cycle after the cycle 88 401 outage, and has stayed healthy
through cycles 90 and 91 (2026-08-01T16:01Z and 18:01Z), three consecutive
cycles / 6 hours. No other endpoint changed status across cycles 89-91; all
twelve were healthy at cycle 91.

**Live recheck:** fetched `https://api.imf.org/external/sdmx/2.1/dataflow/IMF.STA/all/latest`
directly at 18:41 UTC: HTTP 200. Matches the monitor's own reading.

**Classification:** recovery confirmed. This is the outcome the cycle 88
entry predicted: "watch the next cycle; if IMF is healthy again at cycle 89,
treat this as a one-off transient 401." That is exactly what happened, so
this closes the open item from the previous run.

**History:** provider_down for a single cycle only (cycle 88), healthy for
22 cycles before it and 3 cycles after it so far. No recurrence.

**Recommended action:** none. Treat as resolved; no gateway change needed.

**Could not determine:** the root cause of the original cycle 88 401 is
still unknown (IMF gave no error detail beyond the status code), but with
the endpoint stable for 6 hours this is no longer worth pursuing unless it
recurs.

## 2026-08-01T12:43Z - cycle 88

**Changed:** IMF healthy -> provider_down

**Cycle saw:** at cycle 88 (2026-08-01T12:01Z) every IMF check failed with
HTTP 401 Unauthorized: gateway metadata (`dataflow/IMF.STA/all/latest`),
gateway data, direct metadata, and direct data. Direct json is skipped as
expected (IMF ignores the JSON `Accept` header, a known architectural
fact). Ten contract assertions flipped to `broken` on the same underlying
cause; `auth:listing` reports "provider now demands credentials" (was
`200`, now `401`).

**Live recheck:** fetched `https://api.imf.org/external/sdmx/2.1/dataflow/IMF.STA/all/latest`
directly three times at 12:43 UTC, about 40 minutes after the cycle ran:
HTTP 200 every time. ECB and OECD direct fetches also succeeded in the
same window, which rules out a network problem on this routine's side.
The live result disagrees with what the cycle recorded, which points to a
transient failure that has already cleared rather than a durable new auth
requirement.

**Classification:** `provider_down` (theirs). Gateway and direct paths
failed identically, so nothing points at gateway code.

**History:** IMF had been healthy for at least 22 consecutive cycles
before this (cycle 66 through 87, 2026-07-30T14:25Z through
2026-08-01T10:01Z). No prior IMF auth failure appears in this log.

**Recommended action:** watch the next cycle. If IMF is healthy again at
cycle 89, treat this as a one-off transient 401 and take no further
action. If it recurs, that is new: IMF has never required credentials for
this listing before, and the gateway would need to start handling IMF
auth.

**Could not determine:** why the provider returned 401 for roughly the
two-hour cycle window despite being reachable again less than an hour
later; whether this was a brief provider-side auth rollout, a
misclassified rate limit, or unrelated infrastructure noise.

## 2026-08-01T12:43Z - cycle 88

**Changed:** ESTAT gateway_issue -> healthy

**Cycle saw:** ESTAT was healthy at cycle 88, continuing the known
`list_dataflows` timeout flapping pattern. Since the last recorded run
(cycle 85, `gateway_issue` for 3 consecutive cycles 83-85), it recovered
at cycle 86, recurred for one cycle at 87, then recovered again at 88.

**Live recheck:** not needed; the endpoint is currently healthy and
matches the cycle.

**Classification:** `gateway_issue` when failing (ours, `list_dataflows`
timeout against ESTAT); currently `healthy`.

**History:** matches the documented short-blip pattern - occurrences
under 4-5 cycles have always self-recovered so far. Only two prior
streaks (11 and 14 cycles) needed the gateway-side timing investigation
that remains undone. Neither the 83-85 streak nor the single cycle-87
recurrence reached that threshold.

**Recommended action:** none. Per the open item recorded at cycle 85 ("if
it clears, no action"), this occurrence is resolved. Continue watching for
a streak that clears the 4-5 cycle mark before doing the `list_dataflows`
timing investigation.

**Could not determine:** nothing outstanding for this occurrence.

## 2026-08-01T06:42Z - cycle 85

**Changed:** ESTAT healthy -> gateway_issue

**Cycle saw:** failing check `gateway metadata: tool call list_dataflows
timed out after 60.0s` at cycles 83, 84 and 85 (2026-08-01T02:01Z through
06:01Z), 3 consecutive cycles so far. Gateway data, direct metadata and
direct data all pass; direct json is skipped as expected (ESTAT returns 406
for SDMx-JSON, a known architectural fact). Last healthy cycle was 82
(2026-08-01T00:01Z), matching the state file's last recorded run.

**Live recheck:** fetched the same ESTAT full dataflow listing directly
just now (`https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/dataflow/ESTAT/all/latest`):
HTTP 200 in 28.0s, 37.1 MB, comfortably under the 60s deadline the gateway
call is missing. Consistent with every prior recheck of this same failure
(29.4s, 32s, 41.9s in earlier incidents) - the raw fetch is never close to
timing out.

**Classification:** `gateway_issue` (ours). Direct path healthy, gateway
path failing on `list_dataflows` specifically.

**History:** this is a fresh recurrence, not a continuation. The prior
streak (cycle 63-76, 14 cycles) recovered at cycle 77 and held healthy
through cycle 82 (6 cycles, noted as an open item to watch). It broke again
at cycle 83. Every prior short occurrence (cycles 49-50, 53-55, 63-65) ran
3 cycles or less before either recovering or turning into the long streak;
this one is at 3 cycles and still open as of this run.

**Recommended action:** watch the next cycle. If it clears on its own,
this matches the short-blip pattern and needs no further action. If it
extends past 4-5 cycles, that has twice before been the leading edge of a
much longer streak (11 and 14 cycles respectively) and is worth the
gateway-side `list_dataflows` timing investigation that two prior entries
already recommended and no one has yet done.

**Could not determine:** why the gateway's `list_dataflows` call for ESTAT
is slower than the raw HTTP fetch it wraps, since this routine can only
measure from outside the gateway process.

## 2026-07-31T18:43Z - cycle 79

**Changed:** ESTAT gateway_issue -> healthy

**Cycle saw:** all checks passing at cycle 79 (gateway metadata, gateway
data, direct metadata, direct data, direct json). Recovery actually landed
at cycle 77 (2026-07-31T14:01:22Z), two cycles before this run's comparison
point, and held through cycles 78 and 79 as well.

**Live recheck:** direct dataflow listing
(`https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/dataflow/ESTAT/all/latest`)
answered HTTP 200 in 32s just now, well under the 60s deadline that was
timing out during the incident, and consistent with the prior finding that
the direct fetch was never the slow side.

**Classification:** recovery from `gateway_issue` (ours). The failing check
throughout was `gateway metadata: tool call list_dataflows timed out after
60.0s`, i.e. the gateway's own call to `list_dataflows`, not the provider.

**History:** this closes the streak that ran cycle 63 through cycle 76 (14
consecutive cycles, ~27.6 hours), the longest continuous `gateway_issue`
period recorded for ESTAT so far. No other endpoint changed status in the
same window (cycles 77-79 all healthy across the board), and no contract
assertion changed (`changes: []` from `/api/contracts`). STATSNZ
`auth:listing` remains `capability_appeared` as before, unchanged since
cycle 60, not a fresh event.

**Recommended action:** none required now that it has cleared, but the
14-cycle duration is notably longer than ESTAT's prior single-cycle
`list_dataflows` timeouts (cycles 54-55). Worth a closer look next time it
recurs at whether the gateway-side timeout or retry behavior for ESTAT
specifically needs adjusting, since the direct path was never close to the
60s limit during the incident.

**Could not determine:** what caused the `list_dataflows` call to time out
for 14 cycles straight, or what changed at cycle 77 to clear it; no error
detail beyond the timeout message is available from the monitor.

## 2026-07-31T06:42Z - cycle 73

**Changed:** ABS gateway_issue -> healthy

**Cycle saw:** all checks passing at cycle 73 (gateway metadata, gateway
data, direct metadata, direct data, direct json). Recovery actually landed
at cycle 71 (2026-07-31T02:01:22Z), two cycles before this run's comparison
point, and held through cycles 72 and 73.

**Live recheck:** direct path
(`https://data.api.abs.gov.au/rest/dataflow/ABS/CPI/latest`) answered HTTP
200 in 1.4s just now. The gateway path goes through the `list_dataflows` MCP
tool, which is not reachable directly with curl from this session; the
monitor's own three consecutive healthy cycles are the evidence for that
side.

**Classification:** recovery from `gateway_issue` (ours). The empty-error
pattern (`gateway metadata: Error:`, no message body) first seen at cycle 26
and recurring at cycle 70 has cleared again.

**History:** matches the cycle-26 pattern: transient, self-resolving within
a cycle or two, no user-visible recurrence beyond a single blip.

**Recommended action:** none. If the empty-error pattern recurs a third
time, the empty error string itself is worth fixing in gateway code so the
next occurrence carries a diagnosable message.

**Could not determine:** what caused the cycle-70 failure or why it
cleared; the gateway gives no detail beyond the empty error string.

## 2026-07-31T06:42Z - cycle 73

**Changed:** ILO degraded -> healthy

**Cycle saw:** all checks and all twelve contract assertions passing at
cycle 73. Recovery landed at cycle 71, the cycle immediately after the
degraded one, and held through cycles 72 and 73.

**Live recheck:** attempted to re-verify directly just now and got a
confusing result: the pinned metadata path, the pinned CSV data path, and
the pinned JSON data path
(`.../data/ILO,DF_GED_XLU1_SEX_HHT_CHL_RT/ITA.....?firstNObservations=1`,
`Accept: application/vnd.sdmx.data+json;version=2.0.0`) all returned HTTP
403 "Access is denied" from ILO's Cloudflare/IIS front end on repeated
requests, including the metadata path, which had itself returned HTTP 200
on the very first request made minutes earlier. Reads like ILO's own
rate-limiting or WAF reacting to several requests in quick succession from
this session's IP, not a real outage: the monitor's own three consecutive
cycles (71, 72, 73) all recorded the same checks passing at 200, most
recently about 40 minutes before this recheck. Ruled out a broader network
problem on this session's side first: ABS and ESTAT direct requests both
answered normally in the same window.

**Classification:** recovery from `degraded` (provider-side, direct path
only; gateway path was unaffected throughout). The live-recheck 403s are
recorded but not trusted as current evidence of ILO's state, given the
likely self-inflicted rate-limit confound.

**History:** matches the cycle-32 pattern exactly: one cycle of HTTP 403 on
the direct path, then full recovery by the next cycle. Second occurrence of
this exact pattern, 41 cycles apart.

**Recommended action:** none beyond recording it. If a future run's live
recheck against ILO needs to be trusted, it should pace its requests
(single request per path, with delay) rather than firing several pinned
paths back to back, since that pattern alone was enough to draw a 403 this
time.

**Could not determine:** whether ILO's WAF has become stricter and is now
the reason this routine cannot reliably confirm ILO by direct recheck, or
whether this run's IP coincidentally tripped a threshold.

## 2026-07-31T06:42Z - cycle 73

**Changed:** none (status unchanged, still `gateway_issue`) - recorded
because the previous run set an explicit watch threshold for this endpoint
that this run crosses.

**Cycle saw:** `gateway metadata: tool call list_dataflows timed out after
60.0s`, continuously from cycle 63 (2026-07-30T08:25:41Z) through cycle 73
(2026-07-31T06:01:22Z): 11 consecutive cycles, roughly 22 hours with no
recovery cycle in between. Direct path passing throughout, per the
monitor's own classification.

**Live recheck:** fetched the same ESTAT full dataflow listing directly
just now
(`https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/dataflow/ESTAT/all`):
HTTP 200 in 29.4s, 37.1 MB, comfortably under the 60s deadline. Similar
order of magnitude to the 41.9s seen in the cycle-65 recheck.

**Classification:** `gateway_issue` by the monitor's own label; the direct
path keeps answering within the deadline while the gateway path keeps
missing it, so on its face this is still our own call deadline firing
against a slow provider response, not a provider outage.

**History:** the cycle-65 report called this "the longest run of
consecutive gateway_issue cycles observed for ESTAT so far (3)" and said
"if the streak extends past 3-4 more cycles ... that would be new
information worth a closer look." It has now extended to 11 consecutive
cycles, well past that threshold, with no recovery in between - unlike
every prior occurrence (cycles 49-50, 53-55, 63-65 as previously recorded),
none of which ran longer than 3 cycles.

**Recommended action:** worth the closer look the prior run flagged. Two
independent direct-fetch rechecks (29.4s and 41.9s) both land well under
60s, which does not obviously explain a gateway-side timeout sustained for
22 continuous hours. Either the gateway's effective budget for this call is
tighter than the raw HTTP fetch time it wraps, or something in the
gateway's own processing around the fetch (not the fetch itself) has
slowed. Worth checking gateway logs/timing for `list_dataflows` on ESTAT
specifically; a 22-hour continuous streak is no longer well explained by
"provider slow under load," which fit the earlier 2-6 hour blips.

**Could not determine:** whether the gateway's `list_dataflows` handling of
ESTAT carries overhead beyond the raw HTTP fetch, since this routine can
only measure the direct fetch time from outside, not the gateway's own
processing time.

## 2026-07-31T00:43Z - cycle 70

**Changed:** ILO healthy -> degraded

**Cycle saw:** direct json failing with HTTP 403. Contract assertions
`auth:listing` (200 -> 403, "provider now demands credentials"),
`references:descendants` (200 -> 403), and `references:parentsandsiblings`
(200 -> 403) all flipped to `broken`. Gateway metadata and gateway data both
passed; direct metadata and direct data both passed. Only the direct json
channel and three reference-style contract checks against ILO were affected.

**Live recheck:** re-ran all four requests directly against
`https://sdmx.ilo.org/rest/dataflow/ILO/DF_GED_XLU1_SEX_HHT_CHL_RT/latest`
just now (plain listing, `?references=descendants`,
`?references=parentsandsiblings`, `?references=none`): all four returned
HTTP 200. The json data query with `Accept: application/vnd.sdmx.data+json`
returned HTTP 400, not 403 (ILO does not serve SDMX-JSON for data queries;
this is the endpoint's documented behavior, not the 403 seen in the cycle).
Cycle and live recheck disagree on every point that changed, which points to
a transient condition at ILO that has already cleared.

**Classification:** provider-side (`degraded`, failures on the direct path
only; gateway path was unaffected). Not a `gateway_issue` and not caused by
our code.

**History:** ILO has flapped exactly this way before: HTTP 403 on direct
data and json at cycle 32, recovered by the next cycle. This looks like the
same pattern recurring, 38 cycles later. Healthy for the 8 preceding cycles
(62-69) before this one.

**Recommended action:** none beyond recording it. Live recheck already
shows recovery; watch the next scheduled cycle to confirm it stays healthy.

**Could not determine:** what caused the momentary 403 on ILO's side (rate
limiting, a backend blip, or a WAF rule); ILO gives no error body to go on.

## 2026-07-31T00:43Z - cycle 70

**Changed:** ABS healthy -> gateway_issue

**Cycle saw:** gateway metadata check failed with `error: "Error: "` (empty
message body), latency 31599ms across 2 attempts. Gateway data, direct
metadata, direct data, and direct json all passed.

**Live recheck:** could not re-run the failing call itself, since it goes
through the gateway's MCP tool (`list_dataflows`) rather than a plain HTTP
endpoint reachable with curl. Rechecked the direct provider path instead
(`https://data.api.abs.gov.au/rest/dataflow/ABS/CPI/latest`), which is
unaffected and answered normally, consistent with the cycle's own read that
the direct path was fine and only the gateway path failed.

**Classification:** `gateway_issue`, ours to fix, not ABS's. The failing
check is gateway metadata (`kind: metadata`, `path: gateway`), which is the
`list_dataflows` tool path.

**History:** this is a recurrence of a previously flagged pattern. Per prior
notes, ABS produced `gateway metadata: Error:` with an empty error body at
cycle 26 (2026-07-30), also recovering. That entry said explicitly: if this
recurs, the empty message is itself the bug to report. It has now recurred,
44 cycles later. ABS was healthy for the 21 preceding cycles (49-69).

**Recommended action:** the empty error message on this specific failure
path is worth fixing in its own right so a future occurrence carries an
actual exception message or type instead of `Error: ` with nothing after it.

**Could not determine:** whether the underlying failure is a timeout, a
connection error, or something else, because the error string carries no
detail. The 31599ms latency with 2 attempts suggests each attempt ran
roughly 15-16s before failing, well under any of this gateway's own 60s
deadlines, so it does not look like our own timeout firing the way the
ESTAT case does.

## 2026-07-30T18:46Z - cycle 68

**Changed:** contract `ABS encoding:structure_xml` was/now pair reported by
`/api/contracts`: `application/vnd.sdmx.structure+xml; charset=utf-8;
version=2.1` -> `application/vnd.sdmx.structure+xml; version=2.1;
charset=utf-8`. Verdict stayed `ok` on both sides; only the parameter order
in the `Content-Type` header differs.

**Cycle saw:** the was/now pair above, computed server-side by the monitor
against the previous contract check.

**Live recheck:** fetched `https://data.api.abs.gov.au/rest/dataflow/ABS?references=none`
directly five times in quick succession just now. Both orderings appeared
within the same short window: three responses came back
`version=2.1; charset=utf-8` and two came back `charset=utf-8; version=2.1`.
So this is not a one-off flip the monitor happened to catch; ABS's own
`Content-Type` header genuinely varies between requests, most likely because
requests land on different backend instances that serialize the header
differently.

**Classification:** provider-side, cosmetic. The media type and parameters
are semantically identical either way (`application/vnd.sdmx.structure+xml`,
version 2.1, UTF-8), so nothing consumes this ordering meaningfully and no
gateway assumption is invalidated. Recorded as `ok` throughout.

**History:** first time this specific was/now pair has appeared in the
`changes` array since the baseline at cycle 60. No endpoint status changed
this run: all twelve endpoints match the previous run's state exactly
(cycle 65 -> cycle 68), including ESTAT, which stayed `gateway_issue`.

**Recommended action:** none. Flagging this here mainly so a future run that
sees the header flip back doesn't re-report it as new; it is expected to
alternate.

**Could not determine:** how many distinct backend instances ABS is running
behind this endpoint, or whether the ordering correlates with anything
(region, load balancer, SDMX library version) beyond varying request to
request.

### ESTAT gateway_issue streak, update

Still `gateway metadata: tool call list_dataflows timed out after 60.0s`,
unchanged in shape since cycle 63. Now six consecutive cycles (63 through
68, 2026-07-30T08:25:41Z through 18:25:41+00:00), double the length reported
at cycle 65, and past the "3-4 more cycles" watch threshold set in that
entry.

**Live recheck:** fetched Eurostat's dataflow listing directly
(`https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/dataflow/ESTAT/all`)
just now: HTTP 200 in 29.9s, 37.6 MB payload, comfortably under the 60s
deadline this time. Other providers answered normally in the same window
(ECB 200 in under 2s), so this is not a network problem on this routine's
side.

**Classification:** unchanged from cycle 65: `gateway_issue` by the
monitor's label, but this is our own 60s call deadline firing against a
slow-but-working provider response, not a provider outage or a gateway bug.
The live recheck this run came in well under the deadline (29.9s vs the
41.9s seen at cycle 65), which argues against a provider-side regression in
response size or latency; the streak length looks more like the deadline
sitting close to ESTAT's typical response time than a worsening trend.

**Recommended action:** still no code change indicated. Continue watching;
if the streak extends for multiple more days rather than resolving, that
would be the point to consider raising the deadline or paginating this
check instead of pulling the full dataflow listing.

**Could not determine:** why this streak has run twice as long as any prior
occurrence when the live-fetch timing does not show it getting worse;
would need per-cycle latency numbers this routine does not have to say
whether it is bunched near a slow hour of day or genuinely more frequent
now.

### STATSNZ open item, unchanged

`auth:listing` still reads `capability_appeared` at cycle 68 (expected
"credentials required", observed 200), same as recorded at cycles 60 through
65. No new information this run; carried forward in the state file.

## 2026-07-30T12:43Z - cycle 65

**Changed:** ESTAT healthy -> gateway_issue

**Cycle saw:** `gateway metadata: tool call list_dataflows timed out after
60.0s`, first at cycle 63 (2026-07-30T08:25:41Z) and still present at cycles
64 and 65 (three consecutive cycles, six hours). Direct path passing
throughout, per the monitor's own classification.

**Live recheck:** fetched `https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/dataflow/ESTAT/all`
directly just now: HTTP 200 in 41.9s, 37.5 MB payload. Slow but under the 60s
deadline this time, so the live probe did not reproduce the timeout, only the
slowness that causes it.

**Classification:** `gateway_issue` by the monitor's own label, but this is
the known recurring failure mode documented for this endpoint: ESTAT's full
dataflow listing is large enough (tens of MB) that it intermittently crosses
our own 60s call deadline under load. It is our deadline firing as designed
against a slow provider response, not a gateway bug and not evidence the
provider is down. Other providers checked fine during the same window (ECB
200 in 1.3s), so this is not a network problem on the monitor's or this
routine's side.

**History:** not new. The same `list_dataflows` timeout was seen at cycles
49-50, 53-55, and now 63-65. Each prior occurrence recovered within a few
cycles. This is the longest run of consecutive gateway_issue cycles observed
for ESTAT so far (3, versus 2-3 previously), otherwise consistent with the
known pattern.

**Recommended action:** no code change indicated by this occurrence alone. If
the streak extends past 3-4 more cycles, or ESTAT stops recovering, that
would be new information worth a closer look (possible provider-side
regression in response size or latency, not just our deadline).

**Could not determine:** whether ESTAT's dataflow listing has grown larger or
slower recently, which would explain why this streak is longer than prior
ones; would need historical latency numbers this routine does not have.

### STATSNZ open item, unchanged

`auth:listing` still reads `capability_appeared` at cycle 65 (expected
"credentials required", observed 200), same as recorded at cycle 60 and
carried through cycle 62. No new information this run; not re-reported as a
fresh finding, carried forward in the state file.

## 2026-07-30T04:10Z - cycle 60 - baseline

First run, so this records the starting point rather than reporting a change.
No notification sent.

**Monitor:** `/healthz` 200, `stale: false`, `gateway_up: true`, latency 188 ms,
cycle 60 started 02:25:41Z and finished 02:26:36Z. No dataflow drift.

**All twelve endpoints healthy:** ABS, BIS, ECB, ESTAT, FBOS, ILO, IMF, OECD,
SBS, SPC, STATSNZ, UNICEF.

**Contracts:** 149 `ok`, 3 `ignored`, 1 `capability_appeared`, no `changes`
against the previous cycle.

### Open item carried from the baseline

**STATSNZ `auth:listing` reads `capability_appeared`.** Expected "credentials
required", observed 200. The contract probe deliberately withholds credentials,
so a 200 means the dataflow listing is now served without authentication. Either
Stats NZ opened the endpoint or their APIM gateway changed. Worth confirming
before acting: the gateway still holds an API key for STATSNZ, and if auth is
genuinely no longer required that key is redundant rather than wrong.

### Flap history over the preceding 7 days (59 cycles)

| Endpoint | Event | Cycle | Resolved |
| --- | --- | --- | --- |
| ECB | `HTTP 406 from provider` on gateway data | through 43 | yes, fix deployed |
| ESTAT | `list_dataflows` timed out after 60s | 54, 55 | yes |
| FBOS | `Temporary failure in name resolution` | 50 | yes |
| ILO | HTTP 403 on direct data and json | 32 | yes |
| SPC | HTTP 500 on direct data and json | 26 | yes |
| ABS | `gateway metadata: Error:` (empty message) | 26 | yes |
| UNICEF | HTTP 503 | 2 | yes |

**Could not determine:** whether FBOS cycle 50 was the provider or the monitor's
own DNS. The error text points at the monitor's resolver, but it was recorded as
`provider_down`, which would misattribute it. Flagged for the monitor rather
than for FBOS.
