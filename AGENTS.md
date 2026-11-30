# AGENTS.md

Guidance for coding agents (and humans) working in this repo. **Keep this file current:** when a
decision, pattern, or hard-won lesson changes, update it in the same PR.

## What this repo is

A customer-facing reference for **millisecond HL7 v2 processing** on Azure Databricks with Spark
**Real-Time Mode (RTM)**, Lakeflow Spark Declarative Pipelines (SDP), and Azure Event Hubs, reached through a
Unity Catalog service credential. It has to **prove** low latency with measurements, so latency claims require data
(see "Measuring latency").

```
HOT PATH (RTM, Event Hubs topics between every layer)
  raw_hl7 ─► bronze ─► bronze_hl7 ─► silver ─► silver_{messages,encounters,observations,orders,diagnoses,documents} | quarantine_hl7
LAKEHOUSE PATH (SDP micro-batch, off the hot path)
  every topic ─► the Delta streaming table of the same name (audit, replay, BI) + per-record latency telemetry
```

- Layers are **raw → bronze → silver**, each both an RTM Kafka topic and an SDP streaming table. Silver is one topic and
  table per entity. There's no gold layer on the hot path: nothing there needs a join, so silver writes the entity rows
  itself (one hop less). Business views can be built later off the hot path, from the Delta tables.
- **The subscription hub is the product** (README.md): apps register Databricks SQL rules at runtime through the
  Subscription API (a Databricks App; the rules live in a Lakebase registry), the micro-batch hub delivers matches to
  each app's own topic, and the same example client in Python and Java (`examples/subscribers/`) shows the client side.
  Its source is a streaming table a workspace already has (`subscription_tables`) or the silver topics (`silver`).
- **One bundle.** `databricks.yml` + `resources/` deploy the hub (both tiers), the API, the Lakebase registry
  (a bundle resource), the registry init job, and the preflight job on every target; the HL7 demo below is declared
  under `targets.dev` only (`resources/demo/`). An environment is a target block (copy `example`; private values go in
  the gitignored `targets/*.yml`). A team that wants its own hub deploys the bundle to its own target. The Makefile is a
  thin wrapper over `databricks bundle validate|deploy|run -t $(TARGET)` (`PROFILE=` for identity).
  `tests/test_bundle.py` enforces all of this, and that only `docs/ examples/ infra/ resources/ src/ tests/` exist.
- Phases 0–5 were built on an AWS workspace (cross-cloud to Event Hubs); the repo now targets one Azure region end
  to end. New work: one branch + one PR per unit, verified on dev before merging.

## Non-negotiable principles

1. **Everything environment-specific is configurable.** That covers namespace, topic names, service
   credential, catalog/schema, offsets, rates, and sizing. Bundle variables (`databricks.yml`) flow into
   pipeline `configuration:` as `hl7.<key>` and are read with `hl7rt.config.conf(spark, "<key>")`.
   `tests/test_config_wiring.py` enforces this. Never hardcode names in `src/`.
2. **A topic is named after the Delta table it lands in: `<catalog>.<schema>.<table>`.** Bundle topic variables
   default to `${var.catalog}.${var.schema}.<table>`, Terraform (`infra/azure`) names hubs from `catalog`/`schema`/`tables`,
   and the mirror lands each topic in the table of that name. New layers follow the same rule.
   `tests/test_topic_names.py` enforces it. Renaming a hub recreates it (data is dropped), so pipelines then need
   a full refresh (new checkpoints).
3. **No keys or connection strings, anywhere.** Event Hubs auth is Entra ID through the Unity Catalog service credential
   `<catalog>_eventhubs` (the access connector's managed identity, with Event Hubs Data Sender + Receiver). The namespace has SAS
   keys disabled (`local_authentication_enabled = false`). Spark uses the Kafka option `databricks.serviceCredential` and must set
   no `kafka.sasl.*` / `kafka.security.*` options (they replace it). confluent-kafka generators use OAUTHBEARER with tokens from
   `dbutils.credentials.getServiceCredentialsProvider`. `tests/test_no_secrets.py` enforces it.
4. **Native Spark for parsing; no JARs or UDFs on the hot path.** HL7 v2 is delimited text, so use
   `split` / `try_element_at` / `try_to_timestamp`. A full parse costs less than the 16 ms measurement
   resolution.
5. **Delta is never an RTM source or sink.** RTM hops go Kafka → Kafka. Delta tables are written by
   separate non-RTM SDP pipelines that read the topics.
6. **Measure before claiming.** Performance "improvements" must be benchmarked against the original.
   Phase 1's first "improved" silver was 2.4× *slower* until measured and fixed.
7. **Honesty in reporting.** Report p99 *and* max, say what wasn't verified, and correct earlier
   conclusions in the latency notes (`docs/private/latency.md`, local) when evidence changes them.

## Repo layout

```
databricks.yml        the one bundle: variables with defaults; targets dev (the owner's sandbox) and example (copy it)
targets/              (gitignored) private target blocks with a workspace's real values; included by databricks.yml
resources/            everything deployed, the hub first:
  hub/                  subscription_hub.yml (both tiers, one anchor pair; their target schema is the source's: nothing is created)
  apps/                 subscription_api.yml (the Subscription API App)
  registry/             lakebase.yml (the registry project + database), init_job.yml, preflight_job.yml
  demo/                 the HL7 demo, declared under targets.dev only: RTM pipelines, generators, lakehouse mirror,
                        epic_json, the demo schema, the two dashboards, the registry's UC catalog
src/hl7rt/            shared library: pure DataFrame transforms, Event Hubs helpers, generators (unit-tested)
src/pipelines/<name>/ thin SDP sources that call into hl7rt (pipeline root_path = src/)
src/dashboards/       the AI/BI dashboard definitions (.lvdash.json)
src/registry/         the subscription registry: schema, owner trigger, RLS, API functions, grants (registry.sql)
src/subscription_api/ the Subscription API (Databricks App, FastAPI): the integration contract (OpenAPI), caller, shape
                      check, Databricks compiles, store, wait
infra/registry.py     the registry init (the registry_init job; `--target <t>` locally); infra/preflight.py the
                      preflight notebook (the preflight job)
infra/azure/          the owner's dev sandbox: Terraform for the workspace (+ metastore assignment), ADLS, access
                      connector, Event Hubs + hubs, RBAC. tfvars/state gitignored (local state). infra/uc.sh: its UC
                      bootstrap (`make uc`): credentials, external location, catalog
examples/             clients and benchmarks, not part of the platform:
                      subscribers/python/ and subscribers/java/ (the same example subscriber twice: `uv run python ...`
                      from the repo root, or Maven + `java -jar`; both API clients are generated from docs/api/openapi.json;
                      unit-tested by `make test`, not in the bundle sync); subscribers/apps/ (their settings, written by
                      `make demo`, gitignored); benchmarks/ (the isolation harness)
tests/                pytest with local Spark (.venv via uv); test_registry.py uses a throwaway local PostgreSQL
docs/                 integration.md + api/openapi.json (the contract), isolation.md (guarantees, harness numbers,
                      troubleshooting), demo.md (the owner's HL7 demo), examples/criteria.md (existing criteria as
                      rules), diagrams/ (.drawio + PNG). private/ (gitignored): the working notes (latency history,
                      scalability plan and benchmarks, the long subscriptions write-up, Epic JSON, the deck)
```

- Put logic in `src/hl7rt` as functions of DataFrames, so it's testable without a cluster. Keep
  `src/pipelines/*` to decorators + wiring.
- **Keep the repo to what's deployed or tested.** `src/` is the framework only. Clients of it (the example subscribers)
  and benchmarks go to `examples/` with a README. Parked designs, spikes, and throwaway experiments stay outside the
  repo.
- Generators are console scripts in the `hl7rt` wheel. The bundle `artifacts:` block builds it into
  `.build/` (gitignored), and it runs as serverless `python_wheel_task` jobs with
  `environment_version: "3"` (Python 3.12).
- **Terraform owns Azure; the Databricks CLI owns Unity Catalog.** UC objects live in the shared regional metastore and
  outlive a sandbox wipe, so Terraform state for them would go stale. `infra/uc.sh` creates or repoints them
  and recreates a catalog built for an earlier workspace (catalog property `hl7.workspace_id`). It refuses to touch a catalog
  it didn't create. Azure names are deterministic (prefix-based) so a rebuild reuses the same storage URL.
- **Replaying a wipe (verified 2026-11-01, a real sandbox wipe).** `make up` handled stale Terraform state by itself
  (resources seen as deleted, 18 recreated, metastore assignment replaced). Three things needed handling, and
  `tests/test_infra.py` guards each:
  - **The old managed resource group can survive the wipe or a workspace delete.** Azure's default name
    (`databricks-rg-<resource group>`) is fixed and ignores the region, so the westus2 → eastus2 move failed with
    "Resource group already exists in location 'westus2'". The name is `databricks-rg-<prefix>-<location>`. A leftover in
    the *same* region still blocks; deleting the failed workspace (`az databricks workspace delete`) removes its managed
    RG.
  - **An ISOLATED catalog stays bound to the deleted workspace.** The new workspace can't see it, but create says it
    exists. `uc.sh` adds a binding for the new workspace, then drops and recreates the catalog.
  - **A recreated access connector keeps its resource ID but gets a new managed identity.** Unity Catalog fails with
    "storage credential was not found ... access connector may have been deleted or recreated" until the credential is
    updated. `uc.sh` records the connector's principal ID (Terraform output `access_connector_principal_id`) in each
    credential's comment and updates on a mismatch.

## Real-Time Mode rules (GA on SDP; measurements in the local notes, docs/private/latency.md)

- **Use the shared wiring:** every RTM hop uses `hl7rt.rtm` (`read_topic`, `sink_options`, `flow_conf`). Don't hand-roll
  Kafka options per pipeline. `tests/test_rtm_resources.py` enforces continuous, serverless, no cluster spec, the GA
  (`CURRENT`) channel, `maxPartitions` set, and no development-mode targets. Event Hubs client settings follow Microsoft's guidance
  (`eventhubs._JAVA_CLIENT` / `_LIBRDKAFKA`: metadata and idle < 240 s), enforced by `tests/test_eventhubs.py`.
- **Route, don't fork:** a sink created without a `topic` routes each record by its `topic` column. Silver
  writes the silver and quarantine topics from **one** flow (one read, no extra slots), not two flows.
- **Enable it in SDP:** pipeline `continuous: true` + `spark.databricks.streaming.realTimeMode.enabled: "true"`
  in `configuration`, and `@dp.update_flow(target=<kafka sink>, spark_conf={"pipelines.trigger": "RealTime",
  "pipelines.trigger.interval": "5 minutes"})`. Sinks are `dp.create_sink(name, "kafka", {..., "topic": ...})`.
  The topic is static, so use one sink per output topic.
- **One RTM flow per pipeline, one pipeline per cluster.** Flows that share slots contend.
- **Compute: serverless, `CURRENT` channel (GA).** Databricks sizes compute. Flows reach RUNNING within about a minute,
  where classic clusters took ~9 min.
  - On this channel each source's reader task count is fixed, so set `maxPartitions` to the hub's partition count
    (`rtm_max_partitions`).
  - Several RTM flows per pipeline without slot contention, and adaptive source partitioning, exist only on the
    `PREVIEW` channel (Beta). Don't use them until they're GA.
- **Classic compute (phases 0–5; latency history in the local notes)** needed fixed workers, Photon off, and
  slots ≥ tasks across all stages plus ~20% headroom. With exactly as many slots as tasks, the epoch handoff failed with
  `CONCURRENT_SCHEDULER_INSUFFICIENT_SLOT`. It doesn't apply on serverless.
- **Never use bundle `mode: development`** for any target: it turns `continuous` off (the hub and the RTM pipelines).
- **A first non-RTM run leaves a v1 checkpoint** → `CHECKPOINT_FORMAT_V1_NOT_SUPPORTED`. Fix with a
  full refresh.
- **`asyncProgressTrackingEnabled` is rejected on SDP classic** (standard access mode). It isn't needed:
  async progress tracking and async state checkpointing are on by default in DBR 18.3.
- **Supported in RTM pipelines (GA docs, `ldp/real-time`):**
  - Stateless ops, `explode`, tumbling/sliding windows, aggregations, and `dropDuplicates`.
  - `transformWithState` (row API, no event-time timers), broadcast (stream-static) joins, `union`, and `forEach` sinks.
  - Output mode is update only.
- **Not supported:** stream-to-stream joins, Delta source/sink, `foreachBatch`, session windows, `mapPartitions`,
  `flatMapGroupsWithState`, and `transformWithStateInPandas`.
  - "Event A then event B" subscriptions need `transformWithState`, or micro-batch.
- **Epoch boundaries pause by design.** Every `pipelines.trigger.interval` the engine commits offsets, checkpoints, and
  plans the next epoch (driver: `Interbatch latency for batch N`, ~1–1.7 s). The next epoch then opens new Kafka
  consumers. There is no zero-pause mode.
  - On AWS a boundary hit ~0.1% of messages at 5 min.
  - On Azure it delays ~2 s of traffic (~0.7% per 5-minute epoch), enough to push a 12-minute p99 over 200 ms. So the
    interval is **15 minutes** (`rtm_trigger_interval`). Longer means fewer pauses but bigger replays after a failure.
  - We set `kafka.fetch.max.wait.ms=50` on RTM readers (runbook).
- **Hung Event Hubs connections (Azure).** A connection occasionally stops answering until `request.timeout.ms`
  expires; that took 18–77 s with Microsoft's 60 s setting. The RTM hop stalls for the whole time, and executor logs
  show `Cancelled in-flight PRODUCE request ... due to node N being disconnected`. `rtm.HUNG_REQUEST_GUARD` (5 s, RTM
  readers and sinks, and the subscription hub's writes) caps it at ~5 s. Other micro-batch pipelines keep 60 s.
  Without it the hub's write hung for the 2-minute delivery timeout and failed the flow (seen live, Nov 6–7).
- **Entra auth isn't the latency cost.** An A/B on the same path measured new-connection setup with the service
  credential versus SAS: write 285 vs 291 ms, read 1315 vs 1211 ms. The token comes from cache. The logged
  `UnsupportedCallbackException` (`retrieveCustomExtensions`) is harmless.
- **Event Hubs Premium is required.** Standard's multi-tenant tail missed 200 ms p99 on two hops.
  - Size it by namespace CPU (`az monitor metrics` NamespaceCpuUsage). In westus2, 1 PU ran at ~83% and every hop's
    tail grew. 4 PU (the default) also halves the namespace-wide ~300 ms stalls seen at 2 PU.
  - Capacity wasn't the issue for Phase 3's partition stall (client config was), and it doesn't fix hung connections.
- **Workspace, Event Hubs, and storage share one Azure region** (`location` + `metastore_id`, default eastus2 with
  the region's metastore). Phases 0–5 ran AWS us-east-1 → Azure eastus, crossing clouds on every hop (~8 ms
  produce round trip). The latency results were measured in westus2.
  - **A feature available in a region may not be available to every new workspace there.** A fresh westus2 workspace
    had no Lakebase Autoscaling ("Lakebase Autoscaling is not enabled in this region") while older ones did, so the
    repo moved to eastus2. Check the features you need on a fresh workspace before committing to a region.

## Subscription rules (see docs/integration.md and README.md)

- **Identifiers are case-insensitive, as in Databricks.** `rules.parse` normalizes them to lowercase, or the hub's
  case-sensitive grant check would fail a rule Databricks accepted.
- **Rules are Databricks SQL, and Databricks compiles them as the caller.** The Subscription API (`src/subscription_api`,
  a Databricks App with `user_api_scopes: [sql]`) runs `DESCRIBE QUERY` on its warehouse with the token the Apps proxy
  forwards for the caller (`X-Forwarded-Access-Token`; verified on dev for users and service principals, 2026-11-29),
  against the real source table, and passes Databricks' verdict through unchanged: `INSUFFICIENT_PERMISSIONS` is how a
  caller learns it may not read a table. No token forwarded is `401 CALLER_TOKEN_REQUIRED`; a caller without the
  `databricks-sql-access` entitlement or `CAN USE` on the warehouse is `422 CALLER_CANNOT_COMPILE` (the warehouse API
  refuses before any UC check). The compile cache is keyed by (principal, shape), and compiles run before the registry
  transaction opens. The only rule logic of our own is the shape check (`rules.py`): one SELECT of columns, from one
  source, with a WHERE. No joins, subqueries, CTEs, set operations, aggregates, parameters, or functions that reach
  outside the record.
  - **Why the shape check:** the hub evaluates the WHERE with its own permissions. In an early prototype, a `(SELECT ...)` inside
    app SQL ran with the hub's permissions.
  - **Keep it small.** Don't add custom validation that Databricks already does. Joins and cross-event logic become new
    platform-built sources, not app rules.
- **The hub evaluates exactly what the SQL editor would.** It runs the stored WHERE with `F.expr` over the record,
  with **ANSI on** (`spark.sql.ansi.enabled` in both hub pipelines' configuration): a serverless pipeline doesn't have
  it by default, and without it `CAST('MRN1' AS INT)` is NULL, so a rule that should fail on data matched nothing
  (seen in the isolation harness on dev, 2026-11-29). `tests/test_subscriptions.py` compares the hub with `spark.sql`
  for each operator, NULLs included. The hub re-checks each rule (shape plus granted columns) before running it, and a
  rule that fails on data is FAILED alone.
- **Grants live in Unity Catalog, and they are the caller's own.** A group (`subscriber_group`, default
  `hl7-subscribers`) holds SELECT on the sources (plus USE CATALOG/SCHEMA), CAN USE on the App and its warehouse, and the
  `databricks-sql-access` entitlement; entitling an app = its identity joins the group and gets ACCESS on its own
  service credential. The platform keeps nothing per app: no views, templates, or allowed columns (dropped 2026-11-29).
  The hub's granted set for a rule is the source's columns; payload minimization is the rule's SELECT list. Column masks
  and row filters are **not** applied on delivery (the hub reads the source as the platform): say so in the docs.
  `app_viewers` (default `users`) grants CAN USE on the App to every workspace user so the Swagger page (`/` redirects
  to `/docs`; `DESCRIPTION` is the self-service guide) is open to all: safe, because the compile is the caller's.
- **The API is the only way in.**
  - **Identity:** the caller is the `X-Forwarded-Email` the Apps proxy sets: the SP's application ID, or a person's
    email (matched case-insensitively, stored lowercase). The proxy overwrites a forged copy (verified live).
  - **Register on first contact, no onboarding:** `_caller` resolves the principal or calls
    `subscription_api.register(principal, quota)`, a SECURITY DEFINER function owned by the deployer (EXECUTE for
    `subscription_service` only): role `app_<16 hex of sha256(lower(principal))>` NOLOGIN in `subscriber`, granted to
    `subscription_service` WITH SET TRUE, INHERIT FALSE, the `apps` row upserted (hub untouched) under a per-principal
    advisory lock. Verified on Lakebase: `SET LOCAL ROLE` to the new role works in the same transaction. The API's role
    never gets CREATEROLE. `infra/registry.py` must never delete apps it didn't configure.
  - **The destination is the app's, declared once:** `destination {topic, credential}` with the first declare
    (`DESTINATION_REQUIRED`), refused if another app registered the topic (`DESTINATION_TAKEN`, checked in a trigger so
    direct writes are validated too; the platform may seed shared topics, the harness does) or while the app has rules
    (`DESTINATION_IMMUTABLE`: declare `[]` first). The hub takes a rule's topic at placement, so a destination change is
    a new revision, never a generation bump (the owner trigger would refuse it).
  - **Quota:** `apps.max_enabled_rules` (`app_rule_quota`, 200) under the hub's cap: `APP_RULE_LIMIT_REACHED`.
  - **Revocation:** status calls re-check the caller's access at most every `HL7_RECHECK_SECONDS` (600): one
    `DESCRIBE QUERY` per source, as the caller, over the columns its rules use. A Databricks verdict disables that
    source's rules (`subscriptions.disabled_reason = 'ACCESS_REVOKED: <class>'`; status `FAILED`; the hub stops at its
    next refresh); undecided errors (entitlement, transport) revoke nothing. The check runs only while the app calls the
    API: say so.
  - **Registry access:** app roles are NOLOGIN and granted only to `subscription_service` (the API's SP). The API writes
    with `SET LOCAL ROLE <app>`, so the owner trigger and RLS see the app.
  - **No other path:** the Lakebase Data API is off, and old SP login roles are dropped. E2E check 8 and
    `tests/test_registry.py` guard this.
- **Postgres 16+:** the role's creator doesn't get `SET` on it. Even the registry owner can't act as an app without an
  explicit `GRANT <app> TO <me> WITH SET TRUE`, which the perf seeding does and then revokes.
- **The API is stateless and horizontally scaled:** a fixed 2 instances (`app_min_instances` = `app_max_instances`).
  - **Why fixed:** load-based autoscaling (min < max) isn't enabled for this workspace ("Autoscaling is not enabled for
    this workspace").
  - **Updating the count:** instance counts change through the new update API (`databricks apps create-update`), not
    `PATCH`.
- **Each app reads only its own hub, with its own identity.** The hub writes every app's topic with one platform Sender
  credential (`eh_service_credential`; scope its Sender role to the subscriber topics), so the platform needs one access
  connector. How an app reads is Azure's business: *Event Hubs Data Receiver* on its own hub for the identity it runs as
  (a managed identity or an Entra app). An app whose only identity is a Databricks service principal reads through its
  own access connector (Data Receiver on its hub) behind a UC service credential with ACCESS for that principal only:
  the examples do this, and on dev `subscriber_apps` in Terraform creates the topic, connector, and credential and
  `make demo` writes the app's `.properties`. The API never touches credentials: `destination.credential` is stored and
  echoed back for such clients (the owner is considering making it optional, 2026-11-30).
- **One hub per deployment, two tiers** (`resources/hub/subscription_hub.yml`: `subscription_hub`, realtime, and
  `subscription_hub_deferred`, which runs every app's deferred rules). Its name in the registry is `subscription_hub`
  (`edp_shared`; `registry.sql` seeds it, apps register on it); it runs as the deployer (the registry owner, which
  bypasses RLS), so its queries filter by hub.
  - **A team's own hub = the bundle deployed to the team's target:** its own registry project, API, and hubs. To run as a
    service principal, deploy AS it (`PROFILE=`, so it owns the Lakebase project) and pin `run_as` in the target. Bundle
    code deploys under the deployer's home, never `/Workspace/Shared` (every user may write there). The registry's
    team-hub roles and RLS (`hub_<name>`, group `hub`, `apps.hub` routing) remain in `registry.sql`, tested, but no
    deployment uses them since 2026-11-29 (the `hub/` bundle, `subscriber_hubs`, and `make hub` were removed).
  - **Why not a pipeline per app:** an always-on serverless pipeline costs ~$3.80/h whatever it reads (billed in the two-app benchmark:
    8.2–8.8 DBU/h per 5-flow pipeline, flat in apps and rules), so a dedicated hub is for a business unit.
  - **Hub state is keyed by hub:** `status` (PK subscription, hub; a status counts only from the hub that runs the rule),
    `hub_heartbeat` (hub, tier, source), `hub_progress`, and the engine's tables. Every insert names its columns.
- **No silent states in the app.** It exits non-zero on a refused or failed rule, an unconfirmed activation, a stopped
  hub (heartbeat), a non-SP identity (unless `identity=user`: a person, explicitly), or a first declare without a
  destination. It prints only the revisions it just registered.
  - **It never skips a match.** Its consumer group resumes from its last commit, so after time away it works through the
    backlog and reports it as a count ("catching up" / "caught up") before printing live matches. Re-registering an
    identical rule keeps the revision and prints `(unchanged)`.
  - **Running the app as an SP rewrites that SP's subscriptions** to match the code it was built from. Use `--e2e`
    (only `e2e-*` names) or another app for checks while someone is using that SP. Don't rebuild a jar someone is
    running: it crashes with `NoClassDefFoundError`.
  - **Library logs are at WARN** (`simplelogger.properties`), so the demo output stays readable.
- **The platform's integration point is the API contract, not the Java app.** `docs/api/openapi.json` is generated from
  the API, and `tests/test_openapi.py` fails if they differ: regenerate it with `uv run python tests/test_openapi.py`
  after any API change. Every operation has an `operationId` (clients' method names: declare, getStatus,
  putSubscription, cancel, validate, health) and a typed response. The Kafka message is in it too (`Notification`), and
  `tests/test_subscriptions.py` checks the hub writes exactly that schema. Version 1 only adds fields: the schemas carry
  no `additionalProperties`, so generated clients stay plain classes and ignore unknown fields. The proxy-set identity
  header isn't a client parameter. docs/integration.md is the language-neutral guide: handshake, Event Hubs
  token, Kafka settings, notification envelope, and errors. Keep it in step with the API.
- **An app configures its identity, `api.app`, and its destination** (`destination.topic`, `destination.credential`;
  `api.app` is the API's App name: it looks up the URL with `apps.get`, which CAN_USE allows, so a rebuilt workspace
  needs no change). `GET /api/v1/connection` answers the rest, before the first declare too (`registered: false`): the
  Kafka bootstrap servers (from the App's `HL7_EVENTHUBS_NAMESPACE`), the token scope, the hub, the sources and the
  columns the caller can read, its `access` per source (a live `DESCRIBE QUERY` as the caller, cached), and its
  registered destination. Don't add client settings the API can answer.
- **The Java client is deliberately small and contract-driven**, with packages by role so a reader starts at the top:
  - `App` (entry point) and `MySubscriptions` (name → SQL, the file developers edit) at the root;
  - `api/`: `SubscriptionsApi` and `api.model` are **generated** at build time from docs/api/openapi.json
    (openapi-generator, `native` library). `api/Api.java` only wires it: URL, the SP's token per call, reading refusals.
    Never hand-write a request or response class;
  - `notifications/Listener` (the delivery contract, on the generated `Notification`);
  - `platform/EventHubs` (UC token, OAUTHBEARER, consumer settings);
  - `e2e/E2E`.

  Keep logic on the server. Add a package only for a new role, not per class.
- **The Python client mirrors the Java one, module for module** (`examples/subscribers/python`: subscriber, my_subscriptions,
  api, notifications, eventhubs, e2e), with the same output, exit codes, and 26 checks. `build.py` generates its client
  with openapi-python-client into `generated/` (gitignored) whenever the contract is newer; never hand-write a model there
  either. `tests/test_python_subscriber.py` runs the generated client against the real API in-process, so an API change
  that breaks clients fails `make test`. Keep both examples' `MySubscriptions` the same: they declare the SP's whole set.
  - **librdkafka reports a topic it may not read only in the topic's metadata** (subscribing alone stays silent), so
    the E2E read check asks for metadata first. Java's client raises it on subscribe.
- **Lakebase drops connections** (idle close, suspend after 5 idle minutes, compute restarts). A pooled API
  connection whose first statement hits a network error is replaced, and one that failed is never pooled (a dead one
  once made every API call 500 for days); the hub's client reopens and retries its idempotent statement once.
  `tests/test_subscription_api.py` and `tests/test_hub_registry.py` kill the connection to prove it.
- **The hub is micro-batch on the PREVIEW channel** (`foreach_batch_sink`; RTM has no foreachBatch). One pipeline per
  hub and tier, with a flow per silver source sharing one `hl7rt.engine.Engine`; flows run batches on concurrent
  threads. Use pg8000: psycopg[binary] aborted the serverless Python process. Lakebase connections are bounded: batch
  threads share a `registry.Pool` of `hl7.registry.connections`, drainers one more connection (the 50-app benchmark opened one per
  drainer thread and exhausted Lakebase's 225 connections in two minutes, dev hubs included). One engine per hub and
  lane: a second one waits for the session lock, then fails `HUB_ALREADY_RUNNING`.
- **The hub runs at most 2,000 enabled rules per hub and tier** (`hubs.max_enabled_rules`; the trigger serializes the
  count with an advisory lock per (hub, tier), a tier change counts as a new rule for its target, and an upsert of an
  already-enabled name isn't a new rule). The 50-app benchmark measured one pipeline at 50 apps and 2,000 rules: delivery p99 2.9 s
  steady, 6.5 s under churn (the benchmark notes, local). Keep it fast with these rules:
  - **Place rules when they change, never per batch, and only what changed.** The registry client reads only the
    subscriptions whose generation moved, and each new revision is placed alone (`PLACED` from then on; `ACTIVE` once a
    batch decided with it). `hub_progress` records each batch's phases (collect, match, bind, deliver, status): read
    it before optimizing.
  - **A (max, sum, count) of generations, not `max(generation)` alone:** a write that commits out of order (it took its
    number before a later write committed), an app moved to another hub, or a deleted row shows only in the sum or
    count, and the client then reloads everything (`tests/test_hub_registry.py`).
  - **Simple rules are matched on the driver** (`hl7rt.matching`): `OR` flattened to AND groups (DNF, at most
    `MAX_DISJUNCTS`; distribution holds in SQL's three-valued logic too), each indexed in memory on its most selective
    `=`/`IN` (IDs, then `*_cd`, then points of care, then the rest: never the first clause by default, which is usually
    a low-selectivity `msg_type`). A record is delivered for the first group that holds (one notification per record and
    rule). In Spark, a cross join of records and rules was 10× slower than an index, and a broadcast index
    table gave delivery p99 18 s under churn against 11 s for a hash map (benchmark notes).
  - **Payloads are Spark's bytes:** Spark renders each field any rule selects once per record, as its `to_json` member
    (`hl7rt.render`), and the driver joins a rule's members. Never format numbers or timestamps in Python.
  - **Anything not simple runs as a Spark expression in the same read** (an array of the matched rules per chunk of
    `hl7.subscriptions.chunk`, `subscriptions.matches_sql`). Don't build expressions with PySpark `Column` calls per
    rule (a driver round trip each, ~70 ms): build one `F.expr` string per chunk, from checked parts only (the WHERE
    regenerated from its parsed tree, `rules.identifier`, `rules.literal`). Both paths must match `spark.sql` and send
    identical notifications (`tests/test_subscriptions.py`, `tests/test_matching.py`, whose oracle is
    `subscriptions.notifications`, the expression path: keep it).
  - **Patients are SQL.** Dynamic workflows edit a rule's `patient_id IN (...)` list (a new revision, not a new rule:
    no cap slot). Rules may be 200,000 characters (`MAX_SQL`, ~10,000 IDs). Delivery is live from the revision's
    ACTIVE batch: no backfill.
  - **Read each micro-batch once** (one collect; batches are bounded by `maxOffsetsPerTrigger`). Each union branch over
    the source would read it again. A source with no rules on this hub isn't read, but its heartbeat is written.
  - **Bind before publishing.** Each batch records, per app, the revisions that decided it and a digest of its
    notification IDs (`bindings`, keyed by hub, lane, app, source, query ID, and batch ID). A retry (a failed attempt,
    or a restart before the commit) decides from its binding, with the revisions as they ran (`revisions`: the registry
    rewrites a revision's SQL in place), not the latest rules (two-app benchmark: 20 of 20 retries matched, though rules had changed).
  - **Deliver per app** (`hl7rt.delivery`): a producer per app, warmed when the app first has a placed rule, and
    **dropped (flushed) when the app's destination changes or its last placed rule goes** (`Engine._retire`): a producer
    that had written to a since-deleted topic kept it in its librdkafka cache and churned its connection about once a
    batch for hours (Event Hubs' ConnectionsOpened went from ~60 to ~3,000 per 5 min; dev, 2026-11-29), stalling acks
    past `PARK_S` and putting retried requests on the topics twice. Producers are **idempotent**
    (`enable.idempotence`, which Event Hubs supports), so a request retried after a hung or dropped connection is
    appended once, in order. A batch waits for an app **only while it makes progress**: `PARK_S` (2 s) without an ack from it parks what's left, so a
    stuck destination adds at most 2 s to anyone's batch; `PARK_MAX_S` (10 s) is the most a busy one can hold it. Parked
    rows are drained in order, under an advisory lock per app, once the destination answers; a late ack removes the
    parked copy, and one that lands while the batch is still parking is delivered, not parked. Late acks and the
    drainer are serialized on the app lock (`acks.then` before parking, `_flush_late` and the close decision under
    the lock), and the drainer settles (`SETTLE_S` 15 s > message.timeout) before a replay, so an in-flight message is
    never replayed: `tests/test_delivery.py` proves it at the deployed constants (a never-acking app, a busy app, a
    trickling app, the DRAINING-path race). History (dev, 2026-11-29): a wait of 3 × the app's ack p99 (2–10 s) let one
    stuck destination hold every batch 10 s; a flat 2 s then parked twenty healthy apps on the catch-up batch after a
    stall. A delivery callback never touches the database (the two-app benchmark: it killed the drainer). Block mode
    (`on_failure: block`, one app per hub) waits in the batch and never raises: SDP fails the update after more than 2
    flow failures.
  - **A rule that fails on data must be found fast.** When a batch's read raises, the rules placed since the last good
    read are tried first, one job each (a batch fails when a rule arrives far more often than when data changes), then
    one job confirms the rest; only then bisection (`subscriptions.failing`). One job per expression rule held a batch
    39 s with 160 rules, bisection alone 13.5 s, and the backlog of either parked healthy apps (dev, 2026-11-29).
  - **Serverless doesn't allow `persist`/`cache` or Spark codegen settings.** Restructure the plan instead.
  - **A running continuous pipeline doesn't pick up changed source files on deploy** unless its definition changed.
    Restart it (stop + start-update; it resumes from its checkpoint).
- **Tiers are subscription properties** (templates were dropped on 2026-11-29: `Item.template` stays in the contract,
  deprecated and ignored). A tier (`realtime` | `deferred`) picks the pipeline: the app's hub, or `subscription_hub_deferred` on
  `edp_shared` (`registry.runs_on(hub, tier)`; same code, `hl7.subscriptions.tier`, a longer
  `pipelines.trigger.interval`). The deferred pipeline must equal the shared definition except name, tier, and trigger
  (`tests/test_config_wiring.py`).
- **One pipeline per hub, a flow per source, 1 s trigger.** With Spark matching, five sources in one pipeline slowed each
  other (~1.4 s batches alone, ~4–5 s together), so the earlier hub ran a pipeline per source. With driver matching, one
  pipeline carried 50 apps and 2,000 rules at p99 2.9 s (the 50-app benchmark), and on dev `edp_shared` and a team hub each delivered
  p99 2.5 s with 7 rules (2026-11-24), at about a quarter of the cost; one pipeline per source is the option
  for the tightest tail under churn (2.8 s vs 6.5 s, ~3.7× the cost; set `hl7.subscriptions.sources`). Set the hub's
  `pipelines.trigger.interval` explicitly (`hub_trigger_interval_seconds`): SDP's default for streaming flows is 4 s,
  which was most of delivery. The silver reads carry the 5 s hung-request guard (`eventhubs.hub_read_options`): the 50-app benchmark's
  slow batches were all 10–70 s silver reads.
- **The Apps proxy may cut long requests.** Clients poll `?wait` in short calls (≤25 s); the API caps each call at
  60 s.
- **Monitoring reads the registry through Unity Catalog.** On dev the bundle registers the database as
  `<catalog>_registry` (`resources/demo/registry_catalog.yml`, a `postgres_catalogs` resource). The subscriptions dashboard reads the `subscription_monitor` views (platform only;
  nothing granted to `subscriber`). Views there are dropped and recreated: `CREATE OR REPLACE VIEW` can't change a
  column's type. `tests/test_dashboard.py` keeps both dashboards portable.
- **The Databricks SDK lets `DATABRICKS_*` environment variables override a profile.** The app pins
  `auth_type=oauth-m2m` from a service principal's profile and refuses to run as anything else, unless `identity=user`
  (a person's own profile, unpinned, or a notebook's identity; both languages).
- **A streaming table read inside a pipeline is a view: it has no Delta `_metadata`.** The preflight's notebook
  resolved `_metadata.row_id` on our Epic table; the hub pipeline failed on it (`UNRESOLVED_COLUMN`, dev 2026-11-28).
  A table source's offset is a hash of a column unique per row (`subscription_table_offset`, default
  `xxhash64(msg_id)`), which also gives a row the source replays the same notification ID.
- **A Databricks App refuses an env var with an empty `value`** ("Must specify environment variable source using either
  `value` or `valueFrom`", seen when the root bundle redeployed the App with `HL7_SOURCE_TABLES=""`). A setting whose
  natural default is empty gets a word instead: `subscription_tables` defaults to `silver`, which `rules.source_tables`
  reads as "no tables" (both the hub and the API go through it).
- **A notebook's token can't call a Databricks App.** Exchange it at `/oidc/v1/token` (token exchange, `audience` = the
  App's `oauth2_app_client_id`); the Python example does when `DATABRICKS_RUNTIME_VERSION` is set and there's no
  profile (`api.Exchanged`). The exchanged token works for that App only: UC calls keep the notebook's own.
- **Serverless notebooks can start on environment version 1** (Python 3.10, databricks-sdk 0.20, seen on a one-time job
  run): notebooks `%pip install` the SDK they need, pinned to `uv.lock` (`tests/test_subscriber_notebook.py`). The
  subscriber notebook needs Python 3.11+ (its client generator does): environment version 2 or later, 4 recommended.
- **`--e2e` is the acceptance test** (26 live checks, local or as the subscriber bundle's `e2e` job). Add a check there for
  every new guarantee, in both languages (`tests/test_subscriber_examples.py` fails if their lists differ), and update
  the e2e table in the Python example's README by hand. Checks take their fixtures from the app's settings (`e2e.forbidden_credential`,
  `e2e.taken_topic`, `e2e.forbidden_table`, `e2e.own_topic`); an absent setting prints SKIP, never silence. Plans beyond
  one SP: the scalability notes (local). The isolation harness (`examples/benchmarks/isolation.py`) is the scale version: 40 apps
  × 40 rules over a table with a failure injected while the healthy apps are measured. **The harness deletes only the
  Event Hubs it created** (`perf-*`, `own_hubs`): an earlier teardown deleted every topic in its provision record,
  which then included the dev demo's two subscriber hubs (dev, 2026-11-29; Terraform recreated them). Anything that
  deletes must check it created the thing first. While a hub is gone, its app's Receiver role assignment (scoped to the
  hub) is dead too: the app's reads fail with librdkafka `_TRANSPORT ... Failed to get metadata`, not
  `TOPIC_AUTHORIZATION_FAILED`, so e2e check 6 fails with a transport error. Recreating the hub and the assignment fixed
  it (26/26 again).
- **Serverless JAR tasks need environment_version 4+** (`java_dependencies`). Binding a job's `run_as` to an SP needs
  the deployer to have **Service Principal: User** on it, so the app's job is its own bundle (`examples/subscribers/java`):
  in the platform bundle it made every `make demo` fail for deployers without that role.
- **If Maven Central is blocked on your network,** point Maven at your organization's mirror in `~/.m2/settings.xml`.
  Keep mirror settings out of the repo: customers have their own.

## Data contracts

- **Silver is one row per entity** (`hl7rt.silver`):
  - `silver_messages`: one per message;
  - `silver_encounters`: ADT;
  - `silver_observations`: one per OBX, with the LOINC/alternate code;
  - `silver_orders`: ORM;
  - `silver_diagnoses`: one per DG1, with code, system, and type;
  - `silver_documents`: MDM, with type, ID, status, and the text of its OBX lines (also observations).

  Encounters carry the chief complaint (PV2-3), admission type, prior location (transfers), and discharge time and
  disposition; orders and observations carry the order ID and diagnostic service (OBR-24, e.g. `RAD`).

  Every row starts its entity fields with `CONTEXT` (patient, visit, header) and ends with `LINEAGE` (`raw_ts`,
  `bronze_ts`, `raw_partition`, `raw_offset`). So a rule on one entity needs no join: real criteria ("ADT A04 at
  these points of care with this diagnosis") are one filter. Repeating segments carry `position` (1-based), the upsert
  key with the raw coordinates. HL7 set IDs are optional, positions always exist.
- **Column names are the Epic silver contract's** (the names real subscription criteria use, docs/examples/criteria.md).
  The flat "first OBX/OBR" columns are gone: rules run on entity rows. The Epic JSON pipeline (`hl7rt.epic_json`) keeps
  its own 34-column contract. The HL7 field → column mapping is documented at the top of `hl7rt/hl7v2.py`.
- Build HL7 test messages by field number (`hl7rt.generators.hl7v2.segment`), never by hand-counting pipes.
  One hand-written golden message checks the builder.
- **The generator plays coherent ED journeys** (`Journeys`, `generator_journeys_per_minute`) next to random background
  traffic: one patient and visit from registration to discharge or transfer, with radiology and a note for
  respiratory complaints. Journey MRNs are outside the background population, so a patient rule sees only its journey.
- **One silver flow writes every entity topic.** It parses each message once, builds an array of `(topic, value)`, and
  `explode`s it. The sink routes by `topic`. Entity JSON uses `to_json(..., {"ignoreNullFields": "false"})` so every
  record has the full shape subscribers code against. (Spark's default drops null fields.) After going live, change an
  entity schema only additively. The single flow's plan is about the size of the old silver flow's alone
  (`tests/test_silver.py` guards it).
- **Silver tables carry `_meta`** (record_id, source_ts, raw_ts), a stable record identity for downstream consumers.
- Each hot-path record carries the upstream broker timestamps (`raw_ts`, `bronze_ts`, ...). The lakehouse mirror
  (`hl7rt.lakehouse`) turns them into `hop_ms` / `e2e_ms` columns.

## Measuring latency

- Event Hubs stamps every record with **LogAppendTime** (`timestampType = 1`). Each layer carries the
  upstream topic's broker timestamp forward (`raw_ts`, `bronze_ts`, `silver_ts`, `source_ts`), so
  `hop_ms = this_topic.timestamp - upstream_ts` uses broker clocks only, with no client clock skew.
- **The producer → raw hop crosses clocks** (generator host vs broker), so it can read slightly negative.
  Every other hop compares broker timestamps only.
- **Resolution is ±16 ms** (Event Hubs timestamps tick in ~16 ms steps; broker clocks differ by a few
  ms). Readings of 0 ms are real "same tick" results, not bugs. For sub-16 ms precision use RTM's
  `processingLatencyMs`.
- **Telemetry is live:** the mirror's streaming tables carry `hop_ms` / `e2e_ms` per record. Query
  percentiles over them; don't build one-shot probe jobs.
- **Always check the pipeline event log for flow `WARN`/`ERROR` before reading latency.** A crash and
  restart looks exactly like a latency spike.
- **At-least-once, upserted.** The Kafka sink is at-least-once: a pipeline that restarts from its checkpoint
  re-writes records sent since the last commit (Phase 5: ~17k records). Topics may carry repeats; Delta doesn't.
  Every table is an AUTO CDC (SCD 1) upsert keyed by the record's raw-topic coordinates (`lakehouse.KEYS`), so a repeat
  updates its row. Don't key on `msg_control_id`: generators and sources can reuse it.
- **Exclude backlog replay:** after downtime, hops drain backlog at "minutes" of apparent latency.
  Filter on fresh records (`upstream_ts` within the window), or `make clear-data` for demos.
- **Break a bad tail down by Event Hubs partition before blaming Spark.** The mirror tables don't keep the output
  partition, so read the topic directly from SQL with `read_kafka(..., serviceCredential => '<catalog>_eventhubs')` and
  group `timestamp - upstream_ts` by `partition`. In Phase 3 one partition of two freshly recreated hubs had p99
  ~800 ms while the other partitions sat at ~45 ms, with no Azure throttling or errors (`az monitor metrics`:
  ThrottledRequests / ServerErrors). Signature: a slow record is followed, from the *same input partition*, by
  on-time records, so the stall is on the output partition, not the Spark task.
- **Follow Microsoft's Event Hubs Kafka client settings** (`eventhubs._JAVA_CLIENT` / `_LIBRDKAFKA`). With Kafka
  defaults (`metadata.max.age.ms` 300 s, `connections.max.idle.ms` 540 s, both above Azure's 240 s idle close), one
  output partition per hub stalled 0.5–1 s and pushed p99 to ~550–875 ms. With the settings, the same load gives
  35–47 ms. Our first theory (low per-partition rate) was wrong: check client config before blaming the service.
- **Uneven keys are expected and harmless.** Records are keyed by patient MRN (generator default 50,000 patients,
  `--patients`), so partitions differ slightly. A slow partition with *fewer* records isn't overloaded.
- **The target bar:** every hop under 200 ms at **p99**, over a soak that spans at least 2 epoch
  boundaries. Report max separately.

## Operating the demo

- **Targets (TARGET=dev is the default):** `make up` (Azure + `make uc`), `make demo` (`make deploy` plus every demo
  pipeline and both feeds), `make clear-data`, `make stop` (stops compute billing). Elsewhere: `make preflight`,
  `make setup` (first time), `make deploy`, `make stop` with `TARGET=<name>` (README.md). Deploy starts new or changed
  continuous pipelines; `run` starts the rest.
- **The registry is a bundle resource** (`resources/registry/lakebase.yml`: a `postgres_projects` project with
  `prevent_destroy`; its default database `databricks_postgres` is the registry, so no `postgres_databases` resource and
  no owner role to look up; the App's postgres resource references `${resources.postgres_projects.registry_project.project_id}`,
  so the App is created after the project). The schema, roles, and grants come from the `registry_init` job (`infra/registry.py`, every
  value on argv; `--target <t>` locally reads them via `databricks bundle validate -o json`). `make setup` deploys
  twice on a fresh workspace (bluebird's pattern: the second pass settles what the first created). Lessons from the
  first fresh deploy (dev, 2026-11-29): anything that names the project references the project **resource**
  (`${resources.postgres_projects.registry_project.project_id}`), or it is created before the project exists; a serverless python task
  `exec()`s its script without `__file__`, so the job passes `--root=${workspace.file_path}`; a plain CLI command in
  the Makefile needs `-t $(TARGET)` (`DBXT`) to address the target's workspace, or it hits the default profile's.
- **A Unity Catalog pipeline must name a target schema, even one that creates no tables.** The Pipelines API accepts a
  spec with a catalog and no schema (a dry run passes), but the update fails at Unity Catalog initialization: "Target
  schema must be set when targeting catalogs using Default Storage in a pipeline or when using Direct Publishing Mode"
  (a schema-less probe hub on dev, 2026-11-30). An existing pipeline can't unset its schema either ("Cannot unset
  'schema' field once it's defined ... create a new pipeline"). So the hub names an **existing** schema, the source's
  by default (`hub_schema`, default `${var.schema}`; a table source sets it to the table's schema), and creates nothing in
  it: the deployer needs no Unity Catalog grant beyond reading the source (`USE CATALOG`, `USE SCHEMA`, `SELECT`). The
  bundle creates no schema (the earlier `schemas.hub` was unbound from the dev and rehearsal deployments, not dropped).
  Verified with the catalog owner's identity; a least-privilege run (an identity holding only those grants) needs
  `run_as` a service principal, which needs the deployer to hold Service Principal: User on it.
- **`make up`** builds or rebuilds Azure (Terraform plan → you confirm → apply) and then runs `make uc`. After a sandbox
  wipe, rerun `make up`, then `make demo`. The Makefile reads the workspace URL, `catalog`, and `eh_namespace` from
  Terraform outputs (`DATABRICKS_HOST`, `BUNDLE_VAR_*`) for the dev target only and authenticates with the Azure CLI, so
  a new workspace needs no login or config edits. `uc.sh` clears the local bundle cache when it recreates the catalog.
- **`make clear-data <env>`** empties the Delta tables (full refresh of the lakehouse mirror) without touching RTM
  pipelines. Use it after downtime so backlog catch-up doesn't skew the dashboard.
- **Don't restart RTM pipelines between tests.** A restart replays from the checkpoint and skews latency. Change load,
  not pipelines.
- Spark's Kafka source **resumes from its checkpoint, not the consumer group**. `kafka_starting_offsets`
  only applies to a new checkpoint. A full refresh (`databricks bundle run --full-refresh-all`) starts at the live
  edge, for demos only. Production must resume from the checkpoint so no HL7 message is skipped.
- **Dashboard** (`resources/demo/hl7_latency.yml` → `src/dashboards/hl7_latency.lvdash.json`): queries use
  unqualified table names, and the bundle sets `dataset_catalog` / `dataset_schema`. The warehouse is a
  `lookup` by name per target. `tests/test_dashboard.py` enforces portability and that every table it reads is
  produced.
- **Machines that sleep stall background soaks.** Wrap long local waits in `caffeinate -i` (macOS).
- **One environment per `infra/azure/terraform.tfvars`** (gitignored). The repo carries only the `.example`. Your
  sandbox values and a customer's never meet in git.

## Spark patterns and pitfalls

- **Watch for `grows beyond 64 KB` in driver logs** (classic only; serverless has no cluster log delivery). If a projection's whole-stage code exceeds the JVM method
  limit, the failed compile is retried at every RTM epoch boundary (silver: +3 s per boundary, p99 407 → 125 ms
  once fixed). Set `rtm.NO_WHOLE_STAGE_CODEGEN` on that flow. Execution already falls back to non-fused code. This **doesn't
  reproduce on local open-source Spark** (silver compiles fine there), so check the driver logs of every new RTM flow on dev.
- **Diagnose from the topics and the event log.** Serverless pipelines don't deliver driver or executor logs. Read latency
  per minute and per partition with `read_kafka` (see "Measuring latency"), and check the pipeline event log for flow
  WARN/ERROR. The classic investigation used driver logs (latency history).
- **Keep plans small: split once, read many.** Build parsed data in staged projections (`hl7v2.with_segments`):
  split the message into segments once and each needed segment into fields once, then read fields from those
  columns. Spark won't collapse a projection if that would duplicate an expensive expression. Inlining the
  segment split inside every field produced a **379 KB plan with 290 `split()` calls per record**. The RTM
  driver sat in `STARTING` with 55% GC. `tests/test_silver.py::test_silver_plan_splits_the_message_once_and_reads_bronze_json_once` guards it.

- **ANSI is on** (Spark 4 / DBR 18): use `try_to_timestamp`, `try_element_at`, `try_cast`. A single
  malformed value with `to_timestamp` fails the whole stream.
- **Parse JSON once.** The optimizer pushes filters below projections and re-inlines `from_json`
  (seen: 5 parses per row). Wrap the parse in `inline(array(struct(...)))` as a barrier (see
  `epic_json._with_fields`), and verify with the optimized plan.
- **Parse timestamps once.** Pick the format from the value's shape (`rlike`) rather than trying
  formats in sequence (~5× slower).
- `map_from_entries` + `spark.sql.mapKeyDedupPolicy=LAST_WIN` over a reversed array = first occurrence
  wins. That conf is set via the table's `spark_conf` (`epic_json.SPARK_CONF`).
- **Delta stats cover the first 32 columns only.** A `cluster_by` column past #32 fails with
  `DELTA_CLUSTERING_COLUMN_MISSING_STATS`. Set `delta.dataSkippingStatsColumns` (see the silver tables in `mirror.py`).
- Tests run with `TZ=UTC` and `spark.sql.session.timeZone=UTC` (collected timestamps convert to the
  process zone).

## Workflow

- **Branches:** one per phase/unit of work, PR'd with summary / rationale / testing / "not verified".
  Stack PRs when the base isn't merged yet. Never commit to `main` directly.
- **TDD for library code:** write specs first (RED), then implement (GREEN).
- **Before pushing:** `make test`, `make lint`, `make validate`. For pipeline changes, deploy to dev and verify
  against live data (row counts, quarantine reasons, event-log errors, latency), then `make stop`.
- **Infra:** `make up` shows the Terraform plan and applies exactly that plan only after you confirm.
  Never auto-approve. Azure sandbox policy requires an `owner` tag (`var.owner`).
- **Confirm before** creating paid or outward-facing resources (namespaces, tiers, new clusters), destroying
  anything, or forcing destructive bundle deploys (e.g. schema recreation). Don't bypass those prompts.
- Commit messages end with `Co-authored-by: Isaac <no-reply@databricks.com>`.
