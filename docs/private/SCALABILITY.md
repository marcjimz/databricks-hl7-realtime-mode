# Scalability, security, and production-readiness test plan

This plan is for showing that runtime subscriptions hold up with many apps, many subscriptions, and changing load,
and that apps stay isolated from each other while that happens.

Today's evidence:
- live apps on two hubs, each passing the 26 end-to-end checks through the Subscription API;
- registry and API tests against a real PostgreSQL;
- a first hub measurement at 1, 100, and 1,000 rules (below). It shows the hub's batch time growing with the rule
  count.

Each section names the test that will prove it, and the pass bar.

## What has to scale

| Dimension | Drives | Today |
|---|---|---|
| Subscriber apps (unique service principals) | hubs, consumer groups, access connectors, UC credentials, Postgres roles | 1 |
| Subscriptions per app and in total | hub batch time, registry reload size | ≤ 3 |
| Silver event rate | hub input per batch | ~200 msg/s HL7 (plus Epic JSON) |
| Match fan-out (matches per event) | hub output, Event Hubs ingress | low |
| Rule churn (changes per minute) | registry writes, reloads, activation time | manual |
| Consumers per app | partitions per app hub | 1 |

## Limits and where each one bites

| Component | Hard limit (published) | Consequence for this design | Lever |
|---|---|---|---|
| Event Hubs Premium hubs | 100 × PU per namespace (max 16 PU) | one hub per app: ~390 apps at 4 PU, ~1,590 at 16 PU (minus the 8 hot-path hubs) | more PU, more namespaces |
| Event Hubs partitions | 200 × PU per namespace; 100 per hub | app hubs at 4 partitions: ~190 apps at 4 PU. At 1 partition: ~760 | `partition_count` per app (1 for low-volume apps) |
| Kafka consumer groups | 1,000 per namespace | one group per app instance set, plus the E2E's throwaway groups | delete stale groups; namespace sharding |
| Brokered connections | 10,000 × PU | each app consumer ≈ 1 connection per broker it reads | fine to thousands of apps |
| Lakebase connections | by CU: 105 at 0.5 CU … 1,795 at 8 CU (min(max, 8 × min) rule) | hub: a bounded pool per hub pipeline (`hub_registry_connections`, default 4, plus 2); the API: a small pool per instance | raise min/max CU; read replica for the hub |
| Subscription API | 1–5 fixed instances per app (load-based autoscaling isn't available yet); each declare compiles new rules on a SQL warehouse | app declare/wait calls; the app checks status every 30 s (`?wait=0`) | more instances; warehouse sizing; measure (test P3) |
| UC temporary service credentials | **unpublished** | one call per app per token lifetime (~1 h), cached | measure (test P3) |
| Azure RBAC role assignments | 4,000 per subscription | 1 per app (Receiver on its hub) | fine to thousands; group-based assignment beyond |
| Hub compute | serverless autoscaling; one filter per rule per source per batch | batch time grows with rules: **the first bottleneck to measure** | single-pass evaluation, then hub shards (below) |

### The hub at its rule cap (measured)

*This section and the next measured the previous engine (Spark matching, one pipeline per source, a cap of 1,000 rules across all apps). The current engine is measured in "Hubs at 50 apps and 2,000 rules" below; its cap is 2,000 rules per hub and tier.*

The previous hub ran at most **1,000 enabled rules across all apps** (today: 2,000 per hub and tier, in
`subscription_registry.hubs`). The registry enforces the cap (`RULE_LIMIT_REACHED`) and the API returns it as a
refusal. For calibration: Fabric Activator allows 500 rules
per item. The cap has to *perform*, so here is how the hub got there. All runs are at demo load, rules matching 0.1% of
patients each, on one source. `hub_progress` records each batch's phases.

| Step | What changed | Batch interval | Delivery p50 / p99 | One rule change → ACTIVE |
|---|---|---|---|---|
| 0 | One rule (baseline) | 3.4–4 s | 2.7 / 4.7 s | ~5 s |
| 1 | 1,000 rules as expressions, rebuilt every batch | ~67 s | 155 / 171 s, **falls behind** | — |
| 2 | The rule set is compiled in a background thread on each registry change; batches keep the last one | 5.5 s | 13 / 16 s | 84 s |
| 3 | Each 200-rule chunk is one SQL expression instead of ~15 Column calls per rule | 6.3 s | — | 18 s |
| 4 | Each micro-batch read once into memory, not once per chunk | 5.8 s | — | 13 s |
| 5 | **Simple rules run as data, with an equality index** | **~4 s** | **4.5 / 7.1 s** | **8 s** |
| 5b | Step 5 with 900 data + 100 expression rules | ~4 s | 4.5 / 6.5 s | — |

What each step taught:
- **Step 1:** the cost was per batch, not per record (a batch is a few hundred records). `hub_progress` showed it was the
  compile: checking 1,000 rules and building their Spark expressions took about 65 s, repeated every batch.
- **Step 2:** compiling only when the registry changes, off the batch path, took batches from 67 s to 5.5 s. A change
  still waited for a full recompile, though. A per-rule check cache didn't help: the checks weren't the cost.
- **Step 3:** each PySpark `Column` call is a round trip to the driver, so building expressions was the cost.
  Rule-by-rule `F.when`/`F.struct` cost about 70 ms per rule; one `F.expr` string per chunk compiles 1,000 rules in about
  0.5 s. The string is assembled only from checked parts: the WHERE regenerated from its parsed tree, quoted
  identifiers, and escaped literals. Tests cover attempts to break out of it.
- **Steps 3–4:** smaller chunks were slower (50 rules: 14 s), because each chunk is one more branch over the batch.
  Reading the batch once helped only a little. The remaining ~5 s was planning a plan whose size grows with the rule
  count, and serverless doesn't let you change Spark's codegen settings.
- **Step 5, rules as data:** most rules are a conjunction of a column compared with a literal (`=`, `<>`, `<`, `<=`,
  `>`, `>=`, `BETWEEN`, `[NOT] IN`, `IS [NOT] NULL`). Those become rows in a small rules table.
  - A record's string values are broadcast-joined to the rules that name them: the index is each rule's first string
    `=` or `IN`.
  - One constant expression then checks every clause. The plan is the same size for 1 or 1,000 rules.
  - **A cross join instead of the index was worse:** 45–65 s, because every record met every rule.
  - **Rules that aren't simple keep the expression path:** functions, `OR`, `LIKE`, `NOT (...)`, and rules with no
    string equality (which meet every record). Measured worst case, all 1,000 as expressions (step 4): ~6 s batches,
    p99 about 16 s.
- **Correctness doesn't depend on the path.** For every operator, NULLs included, tests check that both paths match
  `spark.sql`, and that both send byte-identical notifications.

### Dynamic patient lists at the cap (measured 2026-11-16)

The ED monitor alone (2026-11-16, previous engine, demo load of 200 msg/s, 6 ED journeys a minute; five patient
rules edited together per census change, from a separate app; 10–30 minute runs):

| Hub | Census edit → ACTIVE p50 / p99 | Patient record → app p50 / p99 / max | n (edits, records) |
|---|---|---|---|
| One pipeline for all sources, SDP's default 4 s trigger | 6.1 / 8.4 s | 4.4 / 7.7 / 13.3 s | 244, 1,629 |
| One pipeline, 1 s trigger | 4.3–4.5 / 7.0–9.3 s | 5.1–5.3 / 6.9–9.6 s | 140 + 86, 797 + 503 |
| **One pipeline per source, 1 s trigger** | **3.4 / 8.4 s** | **3.6 / 5.8 / 6.6 s** | 94, 455 |

No record was delivered for a patient after their removal went live, in any run. Edit → ACTIVE is the five PUTs
(~1 s once Databricks has compiled the rule's shape: the API reuses that compile for edits that only change literals,
`rules.shape`; a new shape compiles on the warehouse, ~1.4 s per rule), then the hub's next batch, which recompiles
the edit in-batch (0.2–0.5 s).

Where a batch's time went (`hub_progress`, per source, p50 of that setup): ~3 s per batch, of which ~1.1–1.4 s
pass inside Spark's batch call before the hub's function starts (`age_ms`), ~1.1–1.4 s are the hub's collect, match,
and Event Hubs write (`write_ms`), and ~0.6 s are Spark's offsets, commits, and source metrics (`spark_ms`). In one
pipeline, the five sources' batches overlapped 5–8 at a time on one driver and Python process and took ~4–5 s each,
so a shorter trigger alone made delivery slower. What's left is per-batch overhead of `foreachBatch` on serverless;
going well under ~3 s needed a different engine: the current one (below) delivers p99 ~2.5 s.

At scale:

The ED workflow (docs/subscriptions.md, "Dynamic patient rules") at scale: each virtual app watches a census of 2,000
patients with five rules, one per silver source (`examples/benchmarks/patient_lists.py`; 50 of each census's patients
are in the feed, so each rule matches 0.1% of patients, as above). The ED monitor runs alongside as its own app and
measures its edits and deliveries. Realtime hub: one pipeline per source, 1 s trigger. Demo load (200 msg/s); 10
minutes per step; churn is 30 census edits a minute (150 rule revisions) on top of the monitor's own.

| Rules | Index | Churn | Monitor edit → ACTIVE p50 / p99 | Monitor delivery p50 / p99 | Benchmark rules' delivery p50 / p99 | Batch p50 (observations) |
|---|---|---|---|---|---|---|
| 100 | broadcast table | — | 4.8 / 7.8 s | 4.3 / 9.6 s | 3.7 / 12.4 s | 3.6 s |
| 100 | broadcast table | 30/min | 5.4 / 7.6 s | 5.8 / 7.7 s | 5.0 / 7.3 s | 4.8 s |
| 990 | broadcast table | — | 9.5 / 12.4 s | 7.0 / 10.1 s | 5.9 / 9.7 s | 7.3 s |
| 990 | broadcast table | 30/min | 17.5 / 19.7 s | 13.4 / 18.3 s | 12.5 / 17.3 s | 11.9 s |
| 990 | **in-memory lookup** | — | **7.1 / 9.0 s** | **4.9 / 7.4 s** | **4.1 / 6.4 s** | **3.9 s** |
| 990 | **in-memory lookup** | 30/min | **9.1 / 12.0 s** | **7.0 / 10.8 s** | **6.5 / 9.4 s** | **6.3 s** |

No record was delivered after a patient's removal went live, in any step. ~60,000 notifications per 10 minutes at 990
rules.

What it showed:
- **A patient list was never Spark filters,** but the index was a Spark table: a row per (rule, group, listed value).
  At 990 rules that's ~400 k rows per source and ~1.2 M on observations (its rule is labs OR vitals OR radiology, and
  flattening the OR puts the list in each branch). Two costs grew with it:
  - every batch re-shipped the whole table into its broadcast join (observations' write: 2–5.7 s);
  - every edit rebuilt the source's whole table (`compile_ms` 2 s, 5.8 s on observations), and under churn those
    rebuilds ran continuously, competing with the batches.
- **The index became a hash map in the hub's memory** (since replaced by `matching.Matcher`): the hub already collects each batch
  (a few hundred records), looks their values up, and joins only the (record, group) candidates, broadcast, to the
  small groups table. The plan no longer depends on list sizes (`test_the_read_plan_does_not_grow_with_a_patient_list`), and
  notifications are byte-identical to the Spark-table path's.
- **What's left at 990 under churn:**
  - each change still rebuilds the source's whole map and groups table (1.2–2.6 s);
  - batches are ~4.4–6.3 s.

  The next steps are an incremental map (update only the changed rule's entries) and the ~3 s per-batch floor of
  `foreachBatch` on serverless (docs/subscriptions.md, "Measured").
- **A source's first compile after a restart takes ~21–24 s at 990 rules** (sqlglot re-checks every 2,000-ID rule). It
  runs once per start, in the first batch, so a restart at the cap delays delivery by about that long.
- **A benchmark app must be its own app.** With the benchmark's rules in the monitor's app, its `?wait` status waited on
  every benchmark rule (READY means all of an app's rules are live), and edit → ACTIVE read 12 s instead of 5 s.

Not done, and not needed at the cap:
- splitting rule *evaluation* into per-app shards;
- an index for numeric-only rules;
- a separate cap for expression-path rules.

Sharding (below) was the lever past 1,000 rules, or for isolating a heavy tenant. It's now built by business unit, as
hubs (next section); the hash shard below stays a plan.

### Hubs at 50 apps and 2,000 rules

The current engine (`src/hl7rt/engine.py`) comes from two benchmarks, run before it moved into the repo (their code
and resources were kept outside it):
- **The two-app benchmark** (2026-11-19) compared a hub pipeline per app with one shared hub, with two real service
  principals.
- **The 50-app benchmark** (2026-11-20) ran the shared hub at 50 apps and 2,000 rules over a synthetic registry, each
  app with its own topic, on the same live silver.

The engine matches on the driver, has a producer per app, holds an app's notifications as pending when its topic
refuses writes, and records which revisions decided each batch.

| Topology at 50 apps / 2,000 rules | Delivery p99 steady | p99 under churn | Cost (estimated) |
|---|---|---|---|
| **One pipeline, a flow per source** (the default for every hub) | **2.9 s** | 6.5 s | ~$3.80/h |
| One pipeline per source | 3.0 s | 2.8 s | ~$14.20/h |
| Two business-unit pipelines, 25 apps each | 2.8 s | 16.3 s (one unit degraded alone, 13 min) | ~$7.65/h |

- **Matching isn't the cost:** 2,000 rules matched in p99 under 0.1 s per batch; batch p99 2.8–2.9 s steady. Every
  slow batch was the read of the silver batch (10–70 s stalls). The hub's silver reads now carry the 5 s hung-request
  guard, which capped the same stalls on the RTM hops; its effect on the hub isn't measured yet.
- **Cost is per pipeline, not per app or rule:** the two-app benchmark billed 8.2–8.8 DBU/h for a five-flow pipeline whether it served one
  app or two. A pipeline per app would cost ~$3.80/h each, so a dedicated hub is for a business unit
  (`subscriber_hubs`), and the cap is per hub: 2,000 enabled rules per tier.
- **Isolation (two-app benchmark):** with one producer for all apps, a deleted app topic stalled the other app (p99 10.2 s against
  3.0 s, 2,207 duplicates). With a producer per app and late acks handled, the same failure left it at p99 2.8 s, 0
  duplicates. A retried batch decided from its recorded revisions in 20 of 20 tries, though rules had changed.
- **Missed at 50 apps:** the churn target (p99 5 s; one pipeline measured 6.5 s) and edit → ACTIVE p99 3 s (3.0–4.0 s).
  Duplicates came only around restarts (3,886 at one cold restart). Not measured: a mix of simple and expression rules
  at scale, and the real registry at 2,000 rules.

**Past the cap: shard the hub.**
- **How:** the API assigns each rule a `shard` when it's registered, by hash of its subscription ID or by app for tenant
  isolation. N hub pipelines each read the whole silver topic and evaluate only their shard's rules, with their own
  checkpoint and heartbeat, and the cap applies per shard.
- **Gains:** capacity grows with N, and a bad batch on one shard doesn't stall the others.
- **Costs:** each shard reads the full silver stream (N× Event Hubs read) and has its own compute.

The Subscription API scales separately. It's stateless, with 2 fixed instances; Databricks Apps allows up to 5, and
load-based autoscaling isn't available yet. Its load is registration calls and waits, not the data path. Test:
concurrent `PUT` + `GET ?wait` from many SPs at 2 vs 5 instances, against p99 latency and errors.

### Both patterns on dev (2026-11-24)

Demo load, 30 minutes, both patterns at once: app-a on `edp_shared`
and app-b on its own hub `bu_demo` (run as app-b's service principal), each with the same 7 realtime rules across all
five sources: one expression rule (`startswith`), and a 200-patient list edited every 20 s. Delivery is the app-topic
broker time minus the source record's broker time:

| Hub | Notifications | Delivery p50 | p90 | p99 | max | Duplicates | Edit → PLACED p50 / p99 | Edit → ACTIVE p50 / p99 |
|---|---|---|---|---|---|---|---|---|
| `edp_shared` (app-a) | 78,571 | 1.31 s | 1.86 s | 2.48 s | 14.0 s | 0 | 1.15 / 2.79 s | 2.0 / 4.33 s |
| `bu_demo` (app-b) | 78,533 | 1.28 s | 1.83 s | 2.47 s | 13.7 s | 0 | 1.04 / 3.19 s | 1.82 / 3.94 s |

- **Both hubs decided exactly the same records** for every rule (e.g. 24,266 and 24,266 for one rule, 7,379 and 7,379
  for the expression rule), each on its own pipeline, checkpoint, and identity.
- **The expression rule's tail is the simple rules' tail** (p99 2.44 / 2.52 s): it runs in the same read.
- **Batch phases** (p99): the silver read and collect 1.1 s, matching ≤ 5 ms, binding ~40 ms, delivery ~0.5 s. Nothing
  was held as pending.
- **The max:** three minutes had a p99 over 7 s. Two of them (03:12 and 03:21 UTC) hit both hubs at once, so the cause
  is upstream of the hubs; one (03:32) hit only `bu_demo` (12.2 s against 3.5 s). Not traced.
- **Edits:** 105 per app, all ACTIVE; times include the API call (the PUT) and the status poll (every 0.25 s).

### Isolation harness (`examples/benchmarks/isolation.py`; dev run of 2026-11-29)

One broken subscriber must not disturb the others. The harness shows it with measurements, on dev, over the Epic table
source: 40 healthy virtual apps with 40 rules each (1,600 rules; one in ten an expression rule; the apps share the two
dev subscriber topics) and four special apps, each the fault of one scenario. Virtual apps are registered as the API's
first contact would register a real one (`subscription_api.register`, as the owner), and their rules go through the
registry's `subscribe` as the app's role: the trigger, RLS, quota, and cap apply; the warehouse compile is skipped.

| Scenario | Injection (8 min, between a 5-min pre window and a 5-min recovery) | What must hold |
|---|---|---|
| `baseline` | nothing | the reference |
| `bad-rule` | `iso-bad` registers `WHERE CAST(patient_id AS INT) > 0`: compiles, fails on every record (expression path; the hub runs with ANSI on, as the SQL editor does) | FAILED for that rule alone |
| `dead-topic` | `iso-broken`'s Event Hub is deleted, then recreated when the injection ends | only its circuit opens; its rows drain once, completely |
| `slow-consumer` | a consumer reads `iso-slow`'s topic with a 1 s sleep per message | nothing: consumer lag never reaches the hub |
| `churn` | `iso-churn` edits its rules 30 times a minute (census swaps: new revisions) | the healthy tail holds |
| `churn+dead-topic` | both | both |

Measures per window, as the owner: healthy delivery p50/p99/max from `read_kafka` on the healthy topics (the broker
timestamp minus the payload's `source_ts`), deduplicated by `notificationId` with the duplicates counted; the hub's
phases from `hub_progress`; circuit changes (`app_delivery_log`) and parked rows (`pending`) per app; FAILED rules
(`status`); the largest gap between batches. Two caveats are built in: on a table source `source_ts` is the table's
`_ingested_at` (the ingesting pipeline's clock), so windows compare with each other, not with the silver path's
absolute numbers; and the batch that opens a circuit waits `PARK_S` (2 s), so the `steady` figures leave out the 3 s
after each opening (every notification is reported too).

Pass criteria (`verdict`, the injection window against the pre window):

| # | Criterion | Bar |
|---|---|---|
| I1 | healthy delivery p99 (steady) | ≤ pre p99 × 1.2 + 1 s |
| I2 | healthy duplicates (injection + recovery) | 0 |
| I3 | circuits opened | only the scenario's broken app (`dead-topic`: `iso-broken`); none otherwise |
| I4 | apps with parked rows at the end of the injection; rows left after the recovery | only the broken app; none |
| I5 | apps with FAILED rules | exactly `iso-bad` in `bad-rule` (the injected rule must fail); none otherwise |
| I6 | largest gap between batches | ≤ 30 s |
| I7 | the broken app's rows after its topic is back | 0 duplicates, nothing left parked. `source_ts` regressions within a partition are reported next to the healthy topics' (rows within a batch aren't time-sorted: healthy topics show 4 per window, 365 under churn), not judged; the drainer's `seq` order is proven in `tests/test_delivery.py` |

Results (dev, 2026-11-29; 44 apps, 1,642 rules over the Epic table, about 800 notifications/s to the healthy topics;
`age_ms` p50 about 5.9 s of the delivery figure is the table's own commit cadence):

| Scenario | Healthy p99 pre → injection (steady) | Dups | Circuits opened | Parked at end / left | FAILED | Largest batch gap | Verdict |
|---|---|---|---|---|---|---|---|
| `baseline` | 8.00 → 7.74 s | 0 | none | none / none | none | 5.3 → 5.8 s | PASS |
| `churn+dead-topic` | 8.58 → 8.74 s | 0 | `iso-broken` only | none / none | none | 6.5 → 7.1 s | PASS (433 parked rows drained once, 0 duplicates) |
| `bad-rule` | RERUN_BAD_RULE |
| `dead-topic` | RERUN_DEAD_TOPIC |
| `slow-consumer` | RERUN_SLOW_CONSUMER |
| `churn` | RERUN_CHURN |

The first run also taught two things, both fixed before the rerun of the last four rows: the hub pipeline had no ANSI
mode, so the bad rule's `CAST` returned NULL and matched nothing instead of failing (the SQL editor would have raised;
`spark.sql.ansi.enabled` is now set on both hub pipelines); and the harness held one Lakebase connection idle across
its windows, which Lakebase closes (it now reconnects, as the hub's client does). The hub's own phases in every window:
collect p99 about 1 s, match p99 under 0.2 s, bind under 0.1 s, deliver p99 0.7–0.9 s, status 13 ms.

## Test plan

Each test runs against a dedicated environment built by `make up` with a `perf` prefix, never the demo. It reports
p50/p99/max plus resource use, and is repeated twice.

### Security and isolation (must pass before any scale claim)

Run with at least **three real service principals** (A, B, C), each onboarded through `subscriber_apps`. Each check
runs for every ordered pair (X attacks Y):

| # | Attempt by X against Y | Expected | Covered today |
|---|---|---|---|
| S1 | `list_subscriptions` | sees only its own | Postgres test |
| S2 | `unsubscribe` Y's subscription name | NOT_FOUND_OR_INACCESSIBLE; Y unaffected | Postgres test |
| S3 | Direct SQL insert claiming `owner = Y` | row owned by X (trigger) | Postgres test |
| S4 | Direct SQL update of Y's row | 0 rows (RLS) | Postgres test |
| S5 | Same subscription name as Y | separate subscriptions; no conflict (unique per owner) | Postgres test |
| S6 | Change `apps` (its own grants) or write `status` | permission denied | Postgres test |
| S7 | Mint a token from Y's UC credential | PERMISSION_DENIED | live, against the hub credential |
| S8 | Read Y's hub with X's token | TopicAuthorizationException | live, against a silver topic |
| S9 | **Write** to its own hub, or Y's (forge notifications) | denied: app connectors have Receiver only | live (own hub) |
| S10 | Read any silver or hot-path topic | TopicAuthorizationException | live |
| S11 | Filter on a column it isn't granted (oracle) | UNRESOLVED_COLUMN (its view has no such column) | live |
| S12 | Revocation: remove X from `subscriber_apps`, `make up` | subscribe → APP_NOT_ONBOARDED; hub stops X's rules within 1 batch; token mint denied; record time to effect | not yet |
| S13 | Expired or other-workspace token on the Subscription API | 401 | not yet (anonymous → 401 verified) |
| S14 | A user (not an SP) token | registry refuses (no role); the app exits 5 | live (exit 5 path) |

Plus two fuzz tests:
- **Rule fuzzing:** property-based SQL: random filters, unicode, huge literals, deep or wide nesting, wrong types, and
  odd syntax. Every input must give ACCEPTED, Databricks' error, or `SQL_NOT_ALLOWED`, never a 5xx.
- **Differential check (built for each operator):** `tests/test_subscriptions.py` compares the hub with `spark.sql` for
  the same rule over the same records. Extend it to generated rules.

**Concurrency:** two instances of the same app revise one subscription at once (100 rounds). Revisions must be
strictly increasing with no lost update (the final row equals one of the writes), and the hub ends on the latest
revision.

**Must fix before production:**
- **Per-app quota:** max subscriptions and max predicate nodes per app, enforced in the trigger with a QUOTA_EXCEEDED
  error. Today one app could register thousands of rules and slow the hub for everyone.
- **Hub identity:** done for team hubs (their own service principal, Event Hubs identity, and Lakebase role under RLS;
  `hub/README.md`). `edp_shared` still runs as the deploying user, who owns the registry and bypasses RLS: give it the
  same setup.
- **App credentials:** workload identity (Entra federated credentials) for apps in production, instead of
  client secrets in `~/.databrickscfg`.

### Performance

The registry and the hub can be loaded without creating hundreds of service principals. **Virtual apps** are rows in
`apps` with synthetic roles that route to a handful of test hubs, seeded by a platform-only function that the API
can't reach. Real service principals are only needed for the paths that authenticate (P3).

| # | Test | Vary | Measure | Pass bar (proposed) |
|---|---|---|---|---|
| P1 | Hub rule scaling | rules per source 10 → 10,000; match ratio 0.1% / 1% / 10% | batch duration, silver → app latency (`source_ts` vs the app hub's broker time) | p99 delivery < 5 s at 1,000 rules |
| P2 | Event rate | silver 200 → 1,000 → 5,000 msg/s at 1,000 rules | same, plus hub input rows per batch | keeps up (no growing lag) |
| P3 | Many real apps | 1 → 10 → 50 SPs running the Java app at once | Subscription API p99, UC token calls, activation time (subscribe → ACTIVE), Event Hubs connections | activation p99 < 15 s; no 429s |
| P4 | Rule churn | 1 → 100 changes per minute across apps | reload time, activation p99, hub batch time | activation p99 < 15 s |
| P5 | Fan-out | one event matching 1 → 500 apps | hub output rate, Event Hubs ingress, namespace CPU | namespace CPU < 70% |
| P6 | Registry | 10,000 → 1,000,000 subscription rows | `max(generation)` and reload time; Lakebase CPU | poll < 50 ms p99 |
| P7 | Soak | P1 at 1,000 rules for 12 hours | the above, plus memory and duplicate counts | no drift, no growth |

**Correctness at scale:** for every test, recompute the expected matches from the silver Delta tables using each
rule's SQL (`where_sql`), and compare with the delivered notifications after dedup by `notificationId`. The
sets must be equal: no missing match, no extra one, nothing for a cancelled or superseded revision.

**Instrumentation:** the hub writes a row per batch (rules, input rows, deliveries, phase times) to `hub_progress`.
Next: a dashboard tile per test.

### Elasticity and failure

| # | Scenario | Expected |
|---|---|---|
| E1 | Load step ×5 on silver | serverless hub scales up; delivery p99 recovers within 5 min |
| E2 | Lakebase scaled to zero, then the first subscribe | succeeds; cold-start latency recorded |
| E3 | Lakebase min/max CU change under load | no failed calls |
| E4 | Event Hubs PU change under load | no data loss; record the latency blip |
| E5 | Kill the hub mid-batch | replays from its checkpoint; duplicates only, all with known `notificationId`s |
| E6 | Database token expiry (hourly) during a long run | hub reconnects; no gap in heartbeat > 2 min |
| E7 | App crash between poll and commit | replays its uncommitted records; app dedupes |
| E8 | Event Hubs throttling (exceed PU) | hub backs off; the heartbeat keeps advancing; app warns if not |
| E9 | Rebuild (`make up` after a wipe) | E2E 26 checks, 0 failed, on the new environment |

## How elastic scaling works, per component

- **Hub compute:** serverless SDP sizes the pipeline. Past one pipeline, run hub shards (above).
- **Registry:** Lakebase autoscales between min and max CU; size min CU from connection needs (min × 8 caps the
  effective size). Add a read replica for the hubs if reads dominate.
- **Event Hubs:** PUs scale manually (1 to 16; Premium has no auto-inflate). Past one namespace, assign apps to
  namespaces (`subscriber_apps.<app>.namespace`); the hub writes to each through its own credential.
- **App hubs:** partition count per app sets that app's consumer parallelism. Default 4; 1 for low-volume apps.

## Phases

1. **Instrument and quota:** `hub_progress`, the per-app quota, and the hub service principal.
2. **Isolation suite** with three real SPs (S1–S14) and the fuzzers, in CI where possible.
3. **P1 and P6**, then the single-pass hub if P1 misses the bar.
4. **P2–P5 and E1–E9**, then the 12-hour soak (P7).
5. **Results** in `docs/latency.md`, with p50/p99/max and what wasn't verified.

## Implementation plan (agreed, not built yet; the hub items above come first)

**Where it runs:** on the dev environment, not a separate stack, with dedicated perf hubs. Don't run scale tests during
RTM latency soaks.
**Identities:** three real service principals: `sp-hl7-realtime-demo` plus two more (A, B, C).

```
subscription_scale job (platform bundle, serverless, runs as the deployer)
  seed     virtual apps = NOLOGIN Postgres roles perf_NNNN in `subscriber`, onboarded in `apps`, routed to perf hubs.
           Rules are registered by SET ROLE perf_NNNN + subscription_api.subscribe: the real trigger and RLS, no bypass.
  load     optional: an extra hl7-generator task at the scenario's rate, on top of the demo feed (no pipeline restarts)
  churn    optional: revise k rules per minute as their owners (P4)
  measure  after warm-up, over a window [t0, t1]: hub_progress percentiles, delivery latency, correctness vs an oracle
  clean    run_if ALL_DONE: drop the perf subscriptions, apps rows, and roles
results → Delta <catalog>.<schema>.scale_results (run_id, scenario, metric, p50, p99, max, bar, pass), also printed.
          The task exits non-zero if any bar fails.
```

1. **Hub instrumentation**
   - A platform-only `subscription_registry.hub_progress` table: source, batch_id, started_at, rules, input_rows,
     refresh_ms, batch_ms.
   - `Registry.progress()` writes it, under the existing lock.
   - The hub times each batch and counts its input rows.
2. **Per-app quota:** an `apps.max_subscriptions` column (default 100) and a `QUOTA_EXCEEDED` error in `stamp()`.
3. **Perf hubs:** a Terraform variable `perf_hubs` (default 0) creates `<catalog>.subscribers.perf-<k>`, with
   4 partitions each and no app connector. Only the platform reads them. Premium bills per PU, so these add no cost.
4. **`hl7rt.scale`** (unit-tested), with a console script `hl7-scale` (`seed|churn|measure|clean`):
   - **Synthetic rules with an exact match ratio:** patient MRNs are uniform, so `patient_id ends_with "7"`, `"17"`,
     and `"117"` match 10%, 1%, and 0.1%. Each rule combines that with realistic `eq`, `ge`, and `in` clauses.
   - **Scenarios:**

     | Test | Scenarios |
     |---|---|
     | P1 | p1-10 … p1-10000, and p1-1000-m10 |
     | P2 | p2-1000-r1000 and p2-1000-r5000 |
     | P4 | p4-churn-100 |
     | P6 | p6-rows-1m |

   - **Correctness oracle:**
     1. A batch read of the silver topic over the window applies each ACTIVE revision, independent of streaming,
        batching, routing, and redelivery.
     2. It compares the set {(subscriptionId, revision, sourcePartition, sourceOffset)} with the delivered
        notifications, deduplicated by `notificationId`.
     3. A run passes only with 0 missing and 0 extra. It also reports the duplicate rate.
   - **Delivery latency:** the app hub's broker time minus `source_ts`.
   - **Activation time:** `status.observed_at` minus `subscriptions.updated_at`.
5. **Job `resources/jobs/subscription_scale.yml`:** `databricks bundle run subscription_scale --params scenario=p1-1000`.
6. **Semantics tests in CI** (local PostgreSQL + Spark):
   - **Differential:** Postgres `render()` and Spark `compile_predicate` select the same rows.
   - **Fuzzing:** with `hypothesis`, every input gives ACCEPTED or a domain error, never an internal error.
   - **Concurrency:** 100 concurrent revisions with no lost update.
7. **Live isolation suite** (Java, real SPs):
   - `java -jar … --isolation` runs as app X against every other onboarded app, after each has registered an
     `iso-canary`.
   - It covers S1, S2, S5, S7–S10, and S13, and prints a PASS/FAIL table.
   - Looping over the three apps covers all 6 ordered pairs.
   - S12 (revocation) becomes a timed runbook step.
8. **Docs:** a "Run it" section, a Results table filled from the first runs, and AGENTS.md rules.

**Out of scope until a measurement calls for it:** the single-pass or indexed hub (only if P1 misses its bar), a
dedicated hub service principal, workload identity, P5 at 500 apps, and the 12-hour soak (P7).

**Prerequisites (your steps):**
1. Create the two service principals and their secrets. You can do it from the CLI: `databricks service-principals
   create`, then `databricks service-principal-secrets-proxy create <id>`, writing the secret straight into a
   `~/.databrickscfg` profile named after the app.
2. Add both to `subscriber_apps`, set `perf_hubs = 4`, and run `make up`.
