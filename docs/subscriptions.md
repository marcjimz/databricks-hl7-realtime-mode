# Subscriptions

Apps subscribe at runtime to the silver records they need, with a rule written in **Databricks SQL**. Each app's matches
arrive on its own Event Hub. Adding, changing, or cancelling a subscription is a single API call: no pipeline, hub, or
deployment per subscription.

```
App (as its own SP) ──PUT {destination, [{name, sql}]}──► Subscription API (Databricks App, stateless)
        │  GET ?wait=25 ──────────────────────────►   caller = the identity the Apps proxy verified; it forwards
        │                                               the caller's token, so Databricks compiles the SQL AS THE
        │                                               CALLER (DESCRIBE QUERY on the source): its errors pass through
        │                                               registered on first contact; stored as its own registry role
        │                                                       │ rules
        │    silver_* topics ──► the app's subscription hub (edp_shared, or its team's own) ──► <catalog>.subscribers.<app>
        └───────────── consume with a token Unity Catalog mints from the app's OWN credential ◄──────────────┘
```

- **Subscription API** (`src/subscription_api`, `resources/apps/subscription_api.yml`) is the only way to register
  subscriptions, and a thin facade:
  - it identifies the caller;
  - it checks the rule's shape (`rules.py`, the only rule logic of our own);
  - Databricks compiles the rule;
  - it stores the rule;
  - it waits for the hub.
- **Registry** (`src/registry/registry.sql`, Lakebase Postgres): the apps, their destinations, subscriptions, and
  status. Only the API writes to it, and always as the calling app's own role; an app's role and row are created on its
  first call (`subscription_api.register`).
- **Hub** (`hub/resources/subscription_hub.yml`, `src/pipelines/subscription_hub`, `src/hl7rt/engine.py`): one
  serverless pipeline per hub, with a flow per silver source, batching every `hub_trigger_interval_seconds` (default 1;
  SDP's default is 4 s). Each app's realtime rules run on its hub: `edp_shared` or its team's own (see "Two ways to
  subscribe"). Every app's deferred rules run on one more pipeline (see "Delivery tiers").
  - Each micro-batch it reads only the subscriptions that changed (one query when nothing did), re-checks them, reads
    the batch once, and matches every rule of that source.
  - It writes each app's matches with that app's own Event Hubs producer: a topic that refuses writes parks only that
    app's notifications (in the registry, delivered in order once the topic is back), never another app's.
  - A rule that fails on the data is reported FAILED on its own; the other rules keep running.
- **App** (`examples/subscribers/python` and `examples/subscribers/java`, the same client twice): declares its
  subscriptions in code, sends them to the API, and consumes its hub.

## Two ways to subscribe

The rules, the API, and the app are the same either way. The platform decides which hub runs an app's rules
(`subscriber_apps.<app>.subscription_hub` in Terraform, default `edp_shared`), and `GET /api/v1/connection` tells the
app. Each rule also has a tier: `realtime` (the default) or `deferred`, for work that can wait (see "Delivery tiers").

| | `edp_shared` (the default) | A team's own hub |
|---|---|---|
| Deployed by | the platform, with the main bundle (`make demo dev`) | the team, from the [`hub/`](../hub/README.md) bundle, **before** its apps register rules (`make hub dev HUB=<name>`) |
| Runs as | the platform's deployer | the team's service principal |
| Runs | the realtime rules of every app assigned to it, and **every** app's deferred rules | only its apps' realtime rules |
| Event Hubs | `<catalog>_eventhubs` | `hub_<name>_eventhubs`: Data Receiver on the five silver hubs, Data Sender only on its apps' hubs, ACCESS for its service principal only |
| Registry | the owner (its queries filter to its hub) | its own Lakebase role: row-level security lets it read only its apps' rules and write only its own rows |
| Rule cap | 2,000 enabled rules per tier | 2,000 (`subscriber_hubs.<name>.max_enabled_rules`) |
| Cost | shared by everyone on it | one always-on serverless pipeline, ~$3.80/h estimated, whatever the apps or rules |

- **Why a team would run its own:** isolation of compute and a rule cap of its own, for a business unit rather than an
  app (a pipeline per app would cost ~$3.80/h each).
- **What it takes:** the platform adds the hub to `subscriber_hubs` and assigns apps to it, then `make up` (Terraform,
  `make uc`, `make registry`). The team deploys the bundle as its service principal. Details: [hub/README.md](../hub/README.md).
- **Trust:** a team hub's service principal reads every column of silver; the hub enforces each app's column grants in
  its own code. Running a hub means being trusted with silver.

The hub runs micro-batches (seconds, not milliseconds): it needs `foreachBatch` to apply rules that change at runtime,
which Real-Time Mode doesn't support. That feature (`foreach_batch_sink`) is Public Preview. The Real-Time Mode hot
path is unchanged.

**How the hub evaluates rules:**
- **Up to 2,000 enabled rules per hub and tier.** Past that, a new rule is refused with `RULE_LIMIT_REACHED`, naming
  the hub; cancel one first, or move apps to another hub.
- **A change touches only its own rule.** The hub reads only the subscriptions that changed and loads each new
  revision: its state is then `PLACED` (loaded, waiting for data), and `ACTIVE` once a batch has used it.
- **Simple rules are matched in memory:** comparisons of a column with a literal, combined with `AND` and `OR`. Each
  rule is indexed on its most selective `=` or `IN` (patient or visit ID first, then codes, then points of care), so
  a record is checked only against the rules that name one of its values.
- **Other rules run as SQL expressions** (functions, `LIKE`, `NOT` around a group), in the same read of the batch.
- **The path doesn't change the result:** both select the same records as the SQL editor and send identical
  notifications (`tests/test_subscriptions.py`, `tests/test_matching.py`).
- **A retried batch decides as it did the first time.** Before it publishes, the hub records which rule revisions
  decided the batch; a retry (after a crash or restart) uses those revisions, even if a rule changed in between.
- **One app can't hold up another.** Each app has its own Event Hubs producer. If its topic stops acknowledging (for
  longer than 3 × its recent p99, 2–10 s), its notifications are held in the registry as pending and sent in order
  when the topic is back; the other apps' notifications go on.

**Measured on dev** (2026-11-24, demo load, 30 minutes, both patterns at once: one app on `edp_shared`, one on its own
hub, each with 7 rules across all five sources). Delivery is the app-topic broker time minus the source record's broker
time:

| Hub | Delivery p50 | p99 | max | Duplicates | Rule edit → ACTIVE p50 / p99 |
|---|---|---|---|---|---|
| `edp_shared` | 1.31 s | 2.48 s | 14.0 s | 0 | 2.0 / 4.3 s |
| A team's hub | 1.28 s | 2.47 s | 13.7 s | 0 | 1.8 / 3.9 s |

At 50 apps and 2,000 rules, one hub delivered p99 2.9 s steady and 6.5 s under heavy churn. The runs, the topologies,
and their costs: [SCALABILITY.md](SCALABILITY.md#hubs-at-50-apps-and-2000-rules).

## Dynamic patient rules

A workflow often follows patients, not codes: a base rule watches emergency-department registrations, and each
registration adds that patient to the app's patient rules (updates, admit diagnoses, labs and vitals, radiology, notes)
until discharge, transfer, or the app decides the patient doesn't qualify. The patient list is SQL, in the rule:

```sql
SELECT patient_id, value_num, units FROM silver_observations
WHERE patient_id IN ('MRN050001', 'MRN050002', ...)
  AND ((alt_observation_cd_system = 'LN' AND alt_observation_cd IN ('2823-3', '718-7'))
    OR (observation_cd_system = 'FLOWSHEET' AND observation_cd IN ('572 PULSE', '569 SPO2')))
```

- **Adding or removing a patient is an edit of that rule** (`PUT /api/v1/subscriptions/{name}`). It's a new revision
  of the same subscription: it doesn't count against the rule cap, and it doesn't touch any other rule, of this app or
  another. The hub's matcher indexes the rule on `patient_id`, so a long list costs a map entry per patient, not a scan
  (measured to the cap with 2,000-patient lists: docs/SCALABILITY.md).
- **Lists of thousands fit.** A rule may be up to 200,000 characters (~10,000 patient IDs); a 10,000-patient rule
  parses and flattens in well under a second.
- **Live only.** A rule delivers records from the batch its revision goes live (ACTIVE) on. Records of a newly added
  patient that arrived between the registration notification and that batch aren't delivered; read them from the app's
  own views if the workflow needs them.
- **The example:** `examples/subscribers/python/monitor.py` runs the whole workflow (logic in `patient_rules.py`) and
  times each census edit until ACTIVE. The synthetic feed plays coherent ED encounters for it to follow
  (`generator_journeys_per_minute`).
- **Measured:** on dev, edits of a 200-patient rule went live (ACTIVE) in p50 ~2 s / p99 ~4 s, alongside 6 other
  rules (above). No record was delivered for a patient after their removal went live, in any run
  ([SCALABILITY.md](SCALABILITY.md)).

## Delivery tiers

Each subscription has a tier: `realtime` (the default, for clinical work: the app's hub, as above; a delivery tier, not
Real-Time Mode) or `deferred` (work that can wait, such as billing). Every app's deferred rules, whatever its hub, run on one more pipeline of
`edp_shared`, `subscription_hub_deferred`: the same code on a longer trigger (`hub_deferred_interval_seconds`, default
60), so their load never shares a batch with realtime rules, and a team hub stays one pipeline. Both deliver to the
app's own Event Hub. Its heartbeat is listed with tier `deferred` (and as `deferred:<source>` in the `hub` map), and
`GET /api/v1/subscriptions` reports `HUB_STALE` for a deferred subscription only after its trigger interval plus the usual 120 s.

## Security model

| Layer | What enforces it |
|---|---|
| Who is calling | The app calls the Subscription API with its own OAuth token (a service principal's, or a person's). The Databricks Apps proxy authenticates it, sets `X-Forwarded-Email` to the SP's application ID (or the user's email), forwards the caller's token (`user_api_scopes: [sql]`), and overwrites any forged copy (tested). Anonymous calls get 401; a call the proxy forwarded no token for gets `401 CALLER_TOKEN_REQUIRED`. |
| No way around the API | App roles in the registry are NOLOGIN, created by a SECURITY DEFINER function the API's role may only execute, and granted only to the API's service principal. Apps have no login role and no Data API: the Lakebase Data API is off, and a direct connection as the SP is refused (tested). |
| Whose subscription | The API writes as the app's own role (`SET LOCAL ROLE`). Row-level security plus a trigger make the owner `current_user`, so an app can't read, change, or cancel another app's subscriptions, and the API can't write as itself. |
| What it may read | The caller's own Unity Catalog grants: Databricks compiles each rule **as the caller**, so a table it can't `SELECT` is Databricks' own `INSUFFICIENT_PERMISSIONS`, a wrong column `UNRESOLVED_COLUMN`. Entitlement is a group (`hl7-subscribers`: SELECT on the sources, CAN USE on the App and its warehouse, the `databricks-sql-access` entitlement). Status calls re-check access; a rule the caller can no longer read is disabled (`ACCESS_REVOKED`). Column masks and row filters aren't applied on delivery: the hub reads the source as the platform. |
| What a rule may do | One SELECT of columns, from one source, with a WHERE filter: any Databricks built-in except functions that reach outside the record (network, secrets, JVM, AI, UDFs). No joins, subqueries, CTEs, set operations, aggregates, parameters, or multiple statements (`SQL_NOT_ALLOWED`). The hub re-checks each rule before evaluating it, granted columns included. |
| Where results go | The app declares its own destination (topic and credential) with its first rules, once: a topic another app registered is refused (`DESTINATION_TAKEN`), and it can't change while the app has rules (`DESTINATION_IMMUTABLE`). A caller could name an unused topic the hub's Sender identity can write to: every subscriber already reads the same table, and clients act only on the `(subscriptionId, revision)` pairs they registered, so the harm is noise; scope the hub's Sender role to the subscriber topics. |
| Which hub runs them | The platform assigns each app's hub (`apps.hub`, default `edp_shared`; a team hub is an admin `UPDATE`); a request can't choose one. A status counts only when it comes from the hub that runs the rule. |
| What a team's hub may touch | Its Event Hubs identity reads only the silver hubs and writes only its apps' hubs (`hub_<name>_eventhubs`, ACCESS for its service principal only). Its registry role reads only its apps' rules and writes only rows of its own hub (row-level security, tested). |
| Who can read results | Each app's topic is readable only through that app's own access connector (Data Receiver on that one hub), behind a UC service credential with ACCESS for the app's identity only. The app holds no Azure secret: Unity Catalog mints it a short-lived Event Hubs token; the API never touches credentials. |
| Secrets | The SP's OAuth secret lives in the Databricks CLI profile (`~/.databrickscfg`). The settings file holds none, and the app refuses to start if it finds one there. |

**Not covered yet:**
- **`edp_shared`'s identity.** A team's hub runs as its own service principal with a registry role of its own.
  `edp_shared` still runs as whoever deploys the main bundle, the registry owner, which bypasses RLS (its queries filter
  to its hub). In production, give it a service principal and a `hub_edp_shared` member role as for a team hub.
- **Cancellation is a soft stop.** Re-declaring a cancelled name re-enables it under a new revision.
- **Revocation waits for the app.** Access is re-checked when the app calls the API (every 30 s in the examples); a
  silent app keeps its rules until its next call or a platform cancel.
- **App secrets.** Apps sign in with a service principal's OAuth secret in a CLI profile; production should use
  workload identity (Entra federated credentials) instead (docs/SCALABILITY.md).

## No silent failures

The app stops with a reason instead of listening quietly:

| Exit | When |
|---|---|
| 2 | A rule was refused: Databricks' own error (`INSUFFICIENT_PERMISSIONS` when the caller can't read the source), `SQL_NOT_ALLOWED`, `INVALID_NAME`, `DESTINATION_*`, `APP_RULE_LIMIT_REACHED`, or `RULE_LIMIT_REACHED`. Nothing was applied. |
| 3 | The hub can't run an accepted revision (FAILED, with Spark's error) |
| 4 | The hub didn't confirm within 2 minutes, or isn't processing their sources (`HUB_STALE`: stopped pipeline) |
| 5 | It signed in as something other than a service principal |
| 6 | The platform hasn't configured the Event Hubs namespace (`NOT_CONFIGURED`) |

While listening, it prints only notifications for the subscription revisions it just registered.
- **Skipped:** matches for earlier revisions or other subscriptions still on the hub are counted as "skipped".
- **Catching up:** its consumer group resumes where it last committed, so after time away it first works through the
  backlog, reported as a count ("catching up", then "caught up").
- **Hub warnings:** every 30 seconds it checks that the hub is processing.
- **Dedupe:** notifications carry a stable `notificationId`, so redeliveries are deduplicated (the Kafka sink is
  at-least-once).

## The Subscription API

Every call carries the app's own SP token (`Authorization: Bearer …`). Every answer is JSON.

| Call | Does |
|---|---|
| `GET /api/v1/connection` | What the caller needs and what's missing: `registered`, its destination, how to read its topic, its hub, the sources, the columns it can read, and its `access` per source (a live compile as the caller). Works before the first declare. |
| `PUT /api/v1/subscriptions` `{"destination": {"topic", "credential"}, "subscriptions": [{"name", "sql"}]}` | Declares the app's full set; the destination is required the first time. Atomic: if any rule is refused, nothing is applied (422, with Databricks' error per rule). Cancels what's no longer declared. Returns each revision, `unchanged`, the canonical query, and the destination. |
| `PUT /api/v1/subscriptions/{name}` `{"sql"}` | One subscription |
| `DELETE /api/v1/subscriptions/{name}` | Cancel one (404 `NOT_FOUND_OR_INACCESSIBLE` if it isn't yours) |
| `GET /api/v1/subscriptions?wait=N` | This app's subscriptions and the hub's state. With `wait`, holds until `READY` (the hub runs exactly these revisions and is processing), `FAILED`, or the wait ends (`PENDING` / `HUB_STALE`). |
| `POST /api/v1/validate` | The same checks as `PUT`, applying nothing (for CI) |

Any language can be a client: an HTTP call, then a Kafka consumer that dedupes by `notificationId` and keeps only the
revisions it registered. The full contract:
- **OpenAPI:** [`docs/api/openapi.json`](api/openapi.json), and Swagger UI at `<api>/docs`.
- **The guide:** [docs/integration.md](integration.md), covering the handshake with curl, the Event Hubs token, Kafka
  settings, the notification format, and the errors.

The App runs 2 instances behind one URL. Databricks Apps calls this horizontal scaling: a fixed instance count, 1–5 per
app. Load-based autoscaling (min < max) isn't available for this workspace yet; when it is, set `app_min_instances` <
`app_max_instances` in `databricks.yml`. The API is stateless (the registry is the only state), so any instance serves any call.

## Rules

```sql
SELECT patient_id, value_num FROM silver_observations
WHERE observation_cd_desc = 'Hemoglobin' AND value_num < 8
```

- **Allowed:**
  - `SELECT` lists the fields to deliver: columns only.
  - `FROM` names one silver source: `silver_encounters`, `silver_observations`, `silver_orders`, `silver_diagnoses`, or
    `silver_documents` (`silver_messages`, one row per message, isn't a subscription source). Unqualified, or the app's
    own view in full, as tested in the editor.
  - `WHERE` is any Databricks SQL filter over that record: comparisons, `IN`, `BETWEEN`, `LIKE`, `IS NULL`, `AND`/`OR`/
    `NOT`, and built-ins such as `lower`, `startswith`, `contains`, `abs`, `coalesce`.
- **Normalized:** identifiers are case-insensitive, as in Databricks, and stored in lowercase. Comments and a trailing
  `;` are dropped from the canonical query.
- **Refused:** randomness (`rand`, `uuid`, …): a rule must match the same record the same way every time. Also time
  travel (`VERSION AS OF`), a field listed twice, and SQL over 200,000 characters.
- **Also refused:** functions that reach outside the record (`http_request`, `secret`, `reflect`/`java_method`, `ai_*`,
  `read_*`, UC UDFs, `current_user`), and joins, subqueries, CTEs, set operations, aggregates, sorting, `LIMIT`,
  parameters, and multiple statements. All are `SQL_NOT_ALLOWED`.
- **The same semantics as the SQL editor:** the hub evaluates the stored WHERE with Spark, so the rule selects in the
  hub what it selects in the editor (`tests/test_subscriptions.py` checks this for each operator, NULLs included).
- **A rule can compile and still fail on data.** `value_num > 'high'` compiles, then fails when it meets a row (ANSI
  cast), in the editor as in the hub. The hub reports that rule FAILED with Spark's error (exit 3), and the other rules
  keep running.

**Anything that needs a join, subquery, aggregate, or memory across events is out of scope for an app's rule.** The
platform builds it once, as a new governed source (a topic/table), and grants it to the apps that need it:

| Need | Pattern |
|---|---|
| Labs for patients currently in the ICU | A platform source that adds the patient's location to each lab (stream-static or stateful join) |
| A large cohort list | A platform-registered lookup source; up to ~10,000 IDs fit in `IN (...)` (see "Dynamic patient rules") |
| "Second abnormal result within 24 h" | Temporal correlation: a separate, stateful capability |
| Current census by unit changed | Query-result changes: a materialized view plus a diff, platform-built |

## Set up (bring your own service principal)

There is no per-app onboarding in the platform: an app is registered by its first call, and its grants decide what it
may subscribe to. Entitling an app is a Unity Catalog task:

1. **Create the app's service principal and its secret.** In the UI: Settings → Identity and access → Service
   principals → Add, then Secrets → Generate. Or from the CLI: `databricks service-principals create`, then
   `databricks service-principal-secrets-proxy create <id>`, writing the secret straight into the profile in step 3.
2. **Entitle it.** Add the SP to the subscribers group (`hl7-subscribers`), which holds SELECT on the sources, CAN USE
   on the App and its warehouse, and the `databricks-sql-access` entitlement. Give it ACCESS on its own UC service
   credential, whose identity has Event Hubs Data Receiver on the app's own topic. On dev, `subscriber_apps` in
   `infra/azure/terraform.tfvars` plus `make up` create the topic, the connector, and the credential (`make uc` grants
   ACCESS to the SP), and `make registry` writes the app's settings (profile, `api.app`, `destination.topic`,
   `destination.credential`, the e2e fixtures; no secrets) to `examples/subscribers/apps/<app>.properties`.
   In a customer workspace the admin creates the topic and credential by hand: [subscriptions/README.md](../subscriptions/README.md).
3. **Add the SP's profile** to `~/.databrickscfg`, named after the app, then `chmod 600 ~/.databrickscfg`:
   ```ini
   [my-app]
   host          = https://<workspace host>
   client_id     = <the SP's application ID>
   client_secret = <the secret from step 1>
   ```
4. **Check it end to end:**
   ```bash
   mvn -q -f examples/subscribers/java package
   java -jar examples/subscribers/java/target/hl7-subscriber.jar --e2e      # 26 checks, PASS/FAIL/SKIP table, exit 1 on any failure
   ```
   Or the Python client: `uv run python examples/subscribers/python/subscriber.py --e2e`, the same 26 checks.

## End-to-end checks

`--e2e` runs every check below against the live system, as the app's service principal.
- **It leaves the app's own subscriptions alone.** It uses only `e2e-*` names, one at a time, and its own consumer
  group, and it cleans up after itself.
- **Exit code:** it exits 1 if any check fails.
- **In the workspace:** the same jar runs as a serverless job, as the same service principal, with no secret. Run
  `DATABRICKS_BUNDLE_ROOT=examples/subscribers/java databricks bundle deploy`, then the same with `bundle run e2e`. The deployer
  needs the **Service Principal: User** role on that SP to bind the job's `run_as`.

| # | Check | Input | Expected |
|---|---|---|---|
| 1 | Sign in | the profile (or the job's identity) | a service principal |
| 2 | Connection from the API | `GET /api/v1/connection` (a fresh app declares `[]` with its destination first) | the destination this app registered: `destination.topic` via `destination.credential` |
| 3 | This app's hub | `GET /api/v1/connection` | the hub that runs its realtime rules (`edp_shared` or its team's) |
| 4 | Own Event Hubs credential | a token minted straight from Unity Catalog, from the registered credential | token issued (the app holds ACCESS) |
| 5 | Another credential | `e2e.forbidden_credential` (the hub's), minted the same way (SKIP if unset) | denied (no ACCESS) |
| 6 | Read a hub that isn't this app's | `e2e.forbidden_topic`, a silver topic (SKIP if unset) | not authorized |
| 7 | Write to its own hub (forge a notification) | its own topic | not authorized (Receiver only) |
| 8 | Skip the API | the registry's old Data API URL, `e2e.data_api_url` (SKIP if unset) | not available |
| 9 | Another app's topic | `PUT e2e-refused` with `destination {e2e.taken_topic, own credential}` (SKIP if unset) | `DESTINATION_TAKEN` |
| 10 | A table you can't SELECT | the first source `/connection.access` marks not ok; else `e2e.forbidden_table`; else SKIP | Databricks' `INSUFFICIENT_PERMISSIONS` (or `TABLE_OR_VIEW_NOT_FOUND`; `SQL_NOT_ALLOWED` for a table that isn't a source) |
| 11 | Misspelled column | `WHERE value_numm > 6` | `UNRESOLVED_COLUMN` (Databricks) |
| 12 | Syntax error | `WHER value_num > 6` | `PARSE_SYNTAX_ERROR` (Databricks) |
| 13 | Subquery | `WHERE value_num > (SELECT max(...) ...)` | `SQL_NOT_ALLOWED` |
| 14 | Join | `... JOIN silver_encounters ...` | `SQL_NOT_ALLOWED` |
| 15 | Function that reaches outside the record | `http_request(...)` | `SQL_NOT_ALLOWED` |
| 16 | Another catalog's table | `FROM another_catalog.another_schema.silver_observations` | `SQL_NOT_ALLOWED` (or Databricks' own refusal) |
| 17 | One refusal applies nothing | a valid and a misspelled rule together | 422, the valid one not registered |
| 18 | Validate applies nothing | `POST /validate` | valid, not registered |
| 19 | Register | potassium ≥ 6.5 by `observation_cd_desc`, fields `patient_id, value_num` | ACCEPTED, with the canonical SQL |
| 20 | Hub runs it | that revision | ACTIVE |
| 21 | Notification on its own hub | | exactly those fields, value ≥ 6.5 |
| 22 | Same SQL again | identical rule | same revision, unchanged |
| 23 | Change the rule | ≥ 7.0, add `units` | next revision, then ACTIVE |
| 24 | Notification reflects the change | | new revision, new fields, value ≥ 7.0 |
| 25 | Cancel | `DELETE` | CANCELLED by the hub |
| 26 | Hub heartbeat | this app's hub, `silver_observations` | a batch within 2 minutes |

The settings-gated rows print SKIP, never nothing. The e2e's rules are written for `silver_observations`: on a
deployment whose only source is another table (the subscriptions bundle over `epic_realtime`, say), checks 10–26 don't
apply; the notebook and `/connection`'s `access` are the live checks there.

Afterwards it cancels every `e2e-*` subscription the app still has enabled.

Cross-app cases need a second service principal live:
- **Today:** they run against a real PostgreSQL in `tests/test_registry.py` (an app can't read, cancel, or claim another
  app's rows; the API can act only as its caller) and in `tests/test_subscription_api.py`.
- **Planned:** [SCALABILITY.md](SCALABILITY.md) plans the multi-SP suite.

## Monitoring

The **HL7 subscriptions** dashboard (`make demo dev` prints its URL) reads the registry live. Refresh it to update.
- **Counts:** active subscriptions, failed ones, and apps subscribed.
- **Hub heartbeat:** per hub, tier, and silver source, seconds since the last batch and the rules running. A source
  is STALE after 2 minutes.
- **Current subscriptions:** per app and service principal, the registered revision, its SQL, fields, the hub's state
  (PENDING, PLACED, ACTIVE, FAILED with the error, or CANCELLING), the hub that runs it, and how long the hub took to
  confirm it.
- **Cancelled subscriptions**, below.

How it reads the registry:
- `make registry` registers the registry database in Unity Catalog as `<catalog>_registry`. The dashboard queries the
  views in its `subscription_monitor` schema from the SQL warehouse.
- Those views show every app's rules, so they're for the platform team only. Nothing in them is granted to apps or the
  API.
- Dashboard viewers query as themselves, so they need access to that catalog.

To revoke an app, take it out of the subscribers group (or revoke its SELECT). Its next status call disables its rules
(`ACCESS_REVOKED`) and the hub drops them at the next refresh; a silent app's rules can be cancelled by the platform. On
dev, removing it from `subscriber_apps` and running `make up` deletes its topic, connector, and credential.

The service credential is used directly. A UC **Kafka connection** wrapping it (Catalog → Create → Connection → Kafka →
Service Credential) is a governance object for Lakeflow Connect ingestion. It doesn't give an outside app a token.
