<div align="center">
  <img src="./docs/images/dbx-banner.jpeg" alt="Databricks" style="width:100%; height:auto;">
</div>

<br>

# HL7 v2 on Spark Real-Time Mode

A Databricks-native framework for **dynamic runtime filtering** of clinical streams. Applications declare the HL7 events
they want in Databricks SQL while everything runs, and receive matches on their own topic within seconds. No pipeline
redeploy, and no code of theirs runs on the platform.

Underneath, raw HL7 v2 is parsed and split into clinical entities in under 100 ms at p99 per layer, and every layer
also lands in Delta. Built on
[Real-Time Mode](https://www.databricks.com/blog/introducing-real-time-mode-apache-sparktm-structured-streaming),
serverless Lakeflow Spark Declarative Pipelines, and Azure Event Hubs, connected through a Unity Catalog service credential, with
no keys or connection strings.

```
REAL-TIME MODE (ms), an Event Hubs topic between every layer
  HL7 ─► raw_hl7 ─► bronze_hl7 ─► silver_messages / silver_encounters / silver_observations / silver_orders /
                                  silver_diagnoses / silver_documents, and quarantine_hl7
STREAMING TABLES (seconds)
  every topic ─► the Delta table of the same name: <catalog>.<schema>.<table>
SUBSCRIPTIONS (seconds)
  silver_* ─► subscription hub (SQL rules registered at runtime via the Subscription API) ─► each app's own topic
```

- **Bronze** is the raw message plus its header envelope. **Silver** parses it once with plain Spark and writes one row
  per entity, each with the message's patient, visit, and header fields: messages, encounters (ADT), observations (one
  per OBX), orders, diagnoses (one per DG1), and documents (MDM). Bad messages go to quarantine. Column names follow
  the Epic silver contract.
- **Epic JSON** is a drop-in pipeline for the existing pre-parsed Epic feed ([docs/epic-json.md](docs/epic-json.md)).
- **Subscriptions** let apps choose silver records at runtime. A **subscription hub**, the pipeline that matches silver
  records to each app's rules, writes each app's matches to the app's own topic
  ([docs/subscriptions.md](docs/subscriptions.md)).

**Deploy:** `make up` (Azure and Unity Catalog), then `make demo dev` (pipelines, feeds, the API, and the shared hub).
Details below in "Set up" and "Run the demo".

**Already have your data?** Deploy only the subscription layer (the registry, the API, and the hub, reading your own
streaming table) from a Git folder in your workspace, with no Terraform: [subscriptions/README.md](subscriptions/README.md).

## Subscribe from any application

The interface for external apps is the **Subscription API** (OpenAPI: [`docs/api/openapi.json`](docs/api/openapi.json),
Swagger at `<api>/docs`, where the App's URL lands: that page is the guide) plus **the app's own Event Hubs topic**.
Any language works. Who may subscribe is decided by Unity Catalog: the app's identity is a member of the subscribers
group (SELECT on the sources, CAN USE on the App and its warehouse) and has ACCESS on its own service credential. The
API compiles every rule **as the caller**, so an app can subscribe to exactly what it can read, and registers it on
first contact. An app configures its identity, the API's App name, and its own destination (its topic and credential):

```
1. GET  <api>/api/v1/connection           → what's missing (access per source), how to read its topic, its hub
2. PUT  <api>/api/v1/subscriptions        {"destination": {"topic": "...", "credential": "..."},
                                           "subscriptions": [{"name": "critical-potassium",
                                            "sql": "SELECT patient_id, value_num FROM silver_observations
                                                    WHERE observation_cd_desc = 'Potassium' AND value_num >= 6.5"}]}
        → ACCEPTED (revision, destination topic), or Databricks' own error and nothing applied
3. GET  <api>/api/v1/subscriptions?wait=25  → repeat until READY (the hub runs exactly these revisions, a few seconds)
4. Read the topic with any Kafka client (OAUTHBEARER, a token Unity Catalog mints from the app's own credential);
   deduplicate on notificationId
```

Change the SQL and declare again: the new filter is live within seconds. The full handshake, notification format, and
errors: [docs/integration.md](docs/integration.md). The example clients in `examples/subscribers/` (Python and Java, both
generated from the contract) aren't part of the platform.

**Two ways to run an app's rules, with the same rules, API, and app code:** the platform's shared hub (`edp_shared`,
the default: nothing for your team to deploy), or a team's own hub, which the team deploys from the
[`hub/`](hub/README.md) bundle before its apps. The platform decides which hub runs an app:
[docs/subscriptions.md](docs/subscriptions.md#two-ways-to-subscribe).

## Results

Measured at full demo load (200 msg/s HL7 plus 200 msg/s Epic JSON), workspace and Event Hubs in one region:

| Hop | p50 | p99 |
|---|---|---|
| raw → bronze (Real-Time Mode, GA) | 7 ms | **86 ms** |
| bronze → silver, full HL7 parse (Real-Time Mode, GA) | 0 ms | **78 ms** |
| silver → an app's topic, through the subscription hub (micro-batch) | 1.3 s | **2.5 s** |

- **The hot path** is under 100 ms at p99 per hop. The max is a few seconds, from checkpoints and occasional Event Hubs
  connection hangs ([docs/latency.md](docs/latency.md), measured in westus2).
- **Subscriptions** are seconds, not milliseconds: the hub runs micro-batches, on `foreach_batch_sink`, a Public
  Preview feature (Real-Time Mode can't apply rules that change at runtime). Measured on dev in eastus2 with 7 rules on
  each of two hubs ([docs/subscriptions.md](docs/subscriptions.md)); at 50 apps and 2,000 rules, p99 2.9 s
  ([docs/SCALABILITY.md](docs/SCALABILITY.md)).

## Set up, and rebuild after a sandbox wipe

Prereqs: Azure CLI (`az login` to the target tenant and subscription), Databricks CLI ≥ 0.285, Terraform ≥ 1.5,
[uv](https://docs.astral.sh/uv/). For the subscriptions demo you also need Java 17+ and Maven 3.9+.

```bash
make install
cp infra/azure/terraform.tfvars.example infra/azure/terraform.tfvars   # once per environment: fill in your values
make up                                                            # plan -> confirm -> apply, then Unity Catalog
```

- `make up` creates:
  - The Databricks workspace, assigned to the region's Unity Catalog metastore.
  - ADLS storage and an access connector.
  - Event Hubs Premium, with one hub per table.
  - A Unity Catalog catalog plus the storage and Event Hubs service credentials.
  - The Lakebase subscription registry, and each subscriber app's hub, identity, and credential.
- **It's safe to rerun.** If the resource group was deleted (a sandbox that's wiped, for example), run `make up` again.
  Terraform recreates what's missing, and the catalog is recreated for the new workspace.
- **Your values stay local:** `terraform.tfvars` holds your subscription, tenant, metastore, and name prefix. It's
  gitignored. For another environment, such as a customer's, use a fresh copy of the example.

## Run the demo

```bash
make demo dev          # deploy, start all pipelines and the HL7 feeds, print the dashboard URL (serverless: ~2 min)
make clear-data dev    # once every hop shows data: drop start-up catch-up from the dashboard
make stop dev          # stop pipelines and feeds (Event Hubs keeps billing until the sandbox is wiped)
make help              # everything else
```

**Demo flow:**
1. Show the source: raw HL7 v2 (ADT, ORU, ORM, MDM) at 200 msg/s.
2. Show the hot path: an Event Hubs topic between each layer. Silver has the Epic silver columns. In Catalog Explorer,
   every topic has a streaming table of the same name.
3. Show the dashboard: p99 per hop (all under 200 ms), p99 by minute, critical labs reaching silver, and quarantine.
   `make demo dev` prints its URL, the workspace URL, and the subscriptions dashboard's URL.
4. Show security: Catalog Explorer → External data → Credentials → `<catalog>_eventhubs`. The pipelines hold no secrets,
   and the Event Hubs namespace has SAS keys disabled.

## Subscriptions demo

An application subscribes at runtime, as its own service principal, to the silver records it needs. A rule is plain
**Databricks SQL**. The app sends it to the **Subscription API** (a Databricks App), Databricks compiles it on the spot,
and the hub applies it at its next micro-batch, with no redeploy. Test a rule in the SQL editor first: the same query
returns the records the hub delivers.

- **The integration contract,** for any language: [docs/integration.md](docs/integration.md), with Swagger at `<api>/docs`.
- **How it works and its security model:** [docs/subscriptions.md](docs/subscriptions.md).
- **The story as an interactive deck:** [docs/story.html](docs/story.html).

This walkthrough uses the **Java example** (`examples/subscribers/java`, prerequisites in its
[README](examples/subscribers/java/README.md#prerequisites)) to drive that contract. The **Python example** does the same
from the repo root with no Java or Maven ([README](examples/subscribers/python/README.md)): same output and exit codes,
and the same 26 checks.

```bash
uv run python examples/subscribers/python/subscriber.py --e2e     # the 26 checks
uv run python examples/subscribers/python/subscriber.py           # declare my_subscriptions.py, then listen
```

### Before you start

1. **Tools:** Java 17+ and Maven 3.9+ (`java -version`, `mvn -v`). If your network blocks Maven Central, point Maven
   at a mirror in `~/.m2/settings.xml`.
2. **An entitled app:** a service principal in the subscribers group (SELECT on silver, CAN USE on the App and the
   warehouse), with its own topic and credential. On dev, `subscriber_apps` in `infra/azure/terraform.tfvars` plus
   `make up` create the topic, the connector, and the credential, and `make registry` writes its settings (profile,
   `api.app`, `destination.*`; no secrets) to `examples/subscribers/apps/<app>.properties`. Setup:
   [docs/subscriptions.md](docs/subscriptions.md#set-up-bring-your-own-service-principal).
3. **Its profile:** `[<app>]` in `~/.databrickscfg` with the SP's `client_id` and `client_secret`.
4. **Everything running:** `make demo dev`, which includes the subscription hub and the Subscription API.

Run every command below from the repo root.

### 0. Check everything end to end

```
$ mvn -q -f examples/subscribers/java package && java -jar examples/subscribers/java/target/hl7-subscriber.jar examples/subscribers/apps/<app>.properties --e2e
…
| 1 | Sign in | profile <app> | a service principal | <application id> | PASS |
| 2 | Connection from the API | GET /api/v1/connection | this app's own topic and credential | <catalog>.subscribers.<app> via sub_<app>_eventhubs @ <namespace>.servicebus.windows.net:9093 | PASS |
| 3 | This app's hub | GET /api/v1/connection | the hub that runs its realtime rules | edp_shared | PASS |
| 8 | Skip the API (the registry's Data API) | list_subscriptions via https://… | not available | refused 503 | PASS |
| 9 | Column not granted | SELECT patient_id FROM silver_observations WHERE msg_sending_facility = 'NORTH' | UNRESOLVED_COLUMN | UNRESOLVED_COLUMN.WITH_SUGGESTION: … | PASS |
| 13 | Subquery | SELECT patient_id FROM silver_observations WHERE value_num > (SELECT max(…) …) | SQL_NOT_ALLOWED | SQL_NOT_ALLOWED: a subquery isn't allowed … | PASS |
…
| 25 | Cancel | DELETE e2e-potassium | CANCELLED by the hub | CANCELLED | PASS |
| 26 | Hub heartbeat | edp_shared: silver_observations | a batch within 2 minutes | 2026-11-24T02:49:25… | PASS |

26 checks, 0 failed, 1 skipped
```

The 26 checks cover:
- sign-in, the app's hub, and credential and topic isolation;
- no way around the API;
- Databricks' own compile errors, and the shapes the hub won't run;
- one refusal applying nothing;
- register → active → notified → changed → cancelled.

[The list](docs/subscriptions.md#end-to-end-checks). The run takes about 2 minutes and exits 1 if any check fails. A check without its fixture is SKIP: check 10 needs a table the app can't read (`e2e.forbidden_table`). Run
it first: if it passes, the steps below will work.

### 1. Run the app

It declares what `examples/subscribers/java/src/main/java/com/databricks/hl7/subscriber/MySubscriptions.java` holds, waits for the
hub to confirm, and prints matches as they arrive:

```java
rules.put("critical-potassium", """
        SELECT patient_id, value_num, units FROM silver_observations
        WHERE observation_cd_desc = 'Potassium' AND value_num >= 6.5""");
```

```
$ java -jar examples/subscribers/java/target/hl7-subscriber.jar
signed in   as sp-hl7-realtime-demo (<application id>)
subscribed  critical-potassium     revision 1 ACCEPTED
            SELECT patient_id, value_num, units FROM silver_observations WHERE observation_cd_desc = 'Potassium' AND value_num >= 6.5
hub         critical-potassium     revision 1 ACTIVE
listening   on hl7_rtm_demo.subscribers.sp-hl7-realtime-demo as consumer group sp-hl7-realtime-demo (Ctrl-C to stop)
2026-11-05T05:02:15.775Z  critical-potassium     rev 1  {"patient_id":"MRN021417","units":"mmol/L","value_num":6.7}
2026-11-05T05:02:15.838Z  critical-potassium     rev 1  {"patient_id":"MRN037740","units":"mmol/L","value_num":7.1}
…
```

- **`ACCEPTED`** means Databricks compiled the rule as this app in that call. **`ACTIVE`** means the
  hub is running exactly that revision. The query shown is the canonical form that's stored. The timestamp is when the
  source record was produced.
- **Test it in the SQL editor,** as the app's identity: `SELECT patient_id, value_num, units FROM hl7_rtm_demo.hl7_realtime.silver_observations
  WHERE observation_cd_desc = 'Potassium' AND value_num >= 6.5`. Those are the records the hub delivers (live, not
  historical).
- **Revision numbers count every change** to that subscription. Running an identical rule again keeps its revision and
  says `(unchanged)`.
- **After time away, the app catches up first.** Its consumer group resumes where it last stopped and never skips, so
  the backlog is reported as a count (`catching up` … `caught up`). Matches for other subscriptions or earlier revisions
  are counted as `skipped` (not printed); nothing you registered is dropped.

### 2. Add a subscription (and change one)

Stop the app with Ctrl-C first: rebuilding replaces the jar a running app loads its classes from, and it would crash.
Raise the threshold, drop `units`, and add a second subscription:

```java
rules.put("critical-potassium", """
        SELECT patient_id, value_num FROM silver_observations
        WHERE observation_cd_desc = 'Potassium' AND value_num >= 7.0""");
rules.put("low-hemoglobin", """
        SELECT patient_id, value_num, abnormal_flag FROM silver_observations
        WHERE observation_cd_desc = 'Hemoglobin' AND value_num < 8""");
```

```
$ mvn -q -f examples/subscribers/java package && java -jar examples/subscribers/java/target/hl7-subscriber.jar
signed in   as sp-hl7-realtime-demo (<application id>)
subscribed  critical-potassium     revision 2 ACCEPTED
            SELECT patient_id, value_num FROM silver_observations WHERE observation_cd_desc = 'Potassium' AND value_num >= 7.0
subscribed  low-hemoglobin         revision 1 ACCEPTED
            SELECT patient_id, value_num, abnormal_flag FROM silver_observations WHERE observation_cd_desc = 'Hemoglobin' AND value_num < 8
hub         critical-potassium     revision 2 ACTIVE
hub         low-hemoglobin         revision 1 ACTIVE
listening   on hl7_rtm_demo.subscribers.sp-hl7-realtime-demo as consumer group sp-hl7-realtime-demo (Ctrl-C to stop)
2026-11-05T05:07:07.691Z  critical-potassium     rev 2  {"patient_id":"MRN037433","value_num":7.1}
2026-11-05T05:07:07.770Z  low-hemoglobin         rev 1  {"abnormal_flag":"LL","patient_id":"MRN018101","value_num":7.9}
…
```

Potassium now arrives without `units`, and only at 7.0 or above, and `low-hemoglobin` matches arrive too.

### 3. Remove a subscription

Delete `low-hemoglobin` from `MySubscriptions` (or `git checkout` the file, which also puts potassium back to 6.5), then
rebuild and run. The code is the source of truth, so the API cancels what it no longer declares:

```
$ mvn -q -f examples/subscribers/java package && java -jar examples/subscribers/java/target/hl7-subscriber.jar
signed in   as sp-hl7-realtime-demo (<application id>)
subscribed  critical-potassium     revision 3 ACCEPTED
            SELECT patient_id, value_num, units FROM silver_observations WHERE observation_cd_desc = 'Potassium' AND value_num >= 6.5
cancelled   low-hemoglobin         (no longer in MySubscriptions)
hub         critical-potassium     revision 3 ACTIVE
listening   on hl7_rtm_demo.subscribers.sp-hl7-realtime-demo as consumer group sp-hl7-realtime-demo (Ctrl-C to stop)
…
```

The hub stops `low-hemoglobin` at its next batch (CANCELLED on the dashboard), and any of its matches still on the hub
are counted as `skipped`, not printed.

### 4. Ask for something you aren't allowed

Add a misspelled column, a column this app isn't granted, and a subquery. Databricks' own errors come back in the same
call, nothing is applied, and the app exits with code 2:

```java
rules.put("typo", "SELECT patient_id FROM silver_observations WHERE value_numm > 6");
rules.put("by-facility", "SELECT patient_id FROM silver_observations WHERE msg_sending_facility = 'NORTH'");
rules.put("with-labs", "SELECT patient_id FROM silver_observations WHERE patient_id IN (SELECT patient_id FROM silver_encounters)");
```

```
$ mvn -q -f examples/subscribers/java package && java -jar examples/subscribers/java/target/hl7-subscriber.jar
signed in   as sp-hl7-realtime-demo (<application id>)
refused     typo                   UNRESOLVED_COLUMN.WITH_SUGGESTION: [UNRESOLVED_COLUMN.WITH_SUGGESTION] A column, variable, or function parameter with name `value_numm` cannot be resolved. Did you mean one of the following? [`value_num`, `value`, `units`, `visit_id`, `patient_id`]. …
refused     by-facility            UNRESOLVED_COLUMN.WITH_SUGGESTION: … with name `msg_sending_facility` cannot be resolved. …
refused     with-labs              SQL_NOT_ALLOWED: a subquery isn't allowed: a rule is SELECT <columns> FROM <source> WHERE <filter>
ERROR       3 subscription(s) refused; fix MySubscriptions.java
```

- **Databricks' suggestions are the source's columns,** because it compiled the rule as this app against the source.
- **Why a subquery is refused:** the hub runs the rule with its own permissions, so a rule is one filter over one
  record. Joins, subqueries, and functions that reach outside the record are refused. Remove the three lines before the
  next step.
- **The hub's rule cap:** a hub runs at most 2,000 enabled rules per tier (`RULE_LIMIT_REACHED` past that; cancel one
  first). It's a platform limit per hub, in `subscription_registry.hubs`.

### 5. Stop the hub

The app doesn't listen silently to a stopped hub. Stop `edp_shared`'s realtime pipeline (it runs every app on it):

```bash
(export DATABRICKS_HOST=$(terraform -chdir=infra/azure output -raw workspace_url) DATABRICKS_AUTH_TYPE=azure-cli
 databricks pipelines stop $(databricks pipelines list-pipelines --filter "name LIKE 'hl7rt-dev-hub-edp_shared'" \
   -o json | python3 -c 'import json,sys; print(json.load(sys.stdin)[0]["pipeline_id"])') >/dev/null)
```

Wait two minutes, then run the app. The API waits up to two more minutes for the hub, then the app exits with code 4:

```
$ java -jar examples/subscribers/java/target/hl7-subscriber.jar
…
hub         critical-potassium     revision 3 ACTIVE
ERROR       HUB_STALE: [the hub hasn't processed silver_observations for 120 s] (are the subscription hub pipelines running? make demo dev)
```

An app that's already listening when the hub stops keeps running and prints `WARNING … the hub hasn't processed …`
every 30 s until the hub is back.

Start the hub again with `make demo dev`. It resumes from its checkpoint, so no record is skipped: the next run
of the app catches up on the matches from the stopped period first.

### Watch it on the dashboard

The **HL7 subscriptions** dashboard (`make demo dev` prints its URL) shows each app's subscriptions, their SQL, and the
hub's state, read live from the registry. Refresh it after each step above to see revisions, cancellations, and the
hub's heartbeat change ([details](docs/subscriptions.md#monitoring)).

### Clean up

- `git checkout examples/subscribers/java/src/main/java/com/databricks/hl7/subscriber/MySubscriptions.java` restores the
  original rule.
- `make stop dev` stops the pipelines, the feeds, and the Subscription API.

### In the workspace

The same jar runs the E2E checks as a serverless job, as the app's service principal, with no secret. Binding the job
to the SP needs the **Service Principal: User** role on it (Settings → Identity and access → Service principals →
Permissions). Then:

```bash
export DATABRICKS_HOST=$(terraform -chdir=infra/azure output -raw workspace_url) DATABRICKS_AUTH_TYPE=azure-cli
DATABRICKS_BUNDLE_ROOT=examples/subscribers/java databricks bundle deploy
DATABRICKS_BUNDLE_ROOT=examples/subscribers/java databricks bundle run e2e
```

## Live Power BI dashboard (optional)

A Power BI report of the same metrics (latency, clinical activity, subscriptions) that re-queries Databricks every 5 s
while it's open, with DirectQuery on views in `<catalog>.powerbi`, on its own Fabric capacity in any tenant:

```bash
make fabric-up     # the Fabric capacity (infra/fabric/terraform.tfvars; plan -> you confirm -> apply; F2 bills while running)
make powerbi       # views, the read-only service principal's grants, and the Power BI model + report (prints the URLs)
make fabric-pause  # stop Fabric billing (make fabric-resume to start again)
```

Two steps are in the Power BI UI, once: the model's data source credentials, and the capacity's minimum page-refresh
interval (5 minutes on a new capacity). Setup, cost, and what's verified: [docs/powerbi.md](docs/powerbi.md).

## Configure

| What | Where |
|---|---|
| Subscription, tenant, region, metastore, name prefix, catalog, Event Hubs capacity | `infra/azure/terraform.tfvars` |
| Topic names, cluster size, feed rate, checkpoint interval, warehouse, registry project | `databricks.yml` |
| Who may subscribe (the group), who may open the App, the per-app rule quota | `subscriber_group`, `app_viewers`, `app_rule_quota` in `databricks.yml` |
| Subscriber apps on dev (their topic, connector, credential, `.properties`) | `subscriber_apps` in `infra/azure/terraform.tfvars` |
| Team hubs (name, service principal, rule cap) | `subscriber_hubs` in `infra/azure/terraform.tfvars`; deploy with `make hub dev HUB=<name>` |
| Fabric tenant, subscription, capacity size and admins (Power BI dashboard) | `infra/fabric/terraform.tfvars` |

## Repo

```
infra/azure/     Terraform: workspace, storage, access connector, Event Hubs
infra/uc.sh      Unity Catalog bootstrap (make uc)
infra/registry.py  Lakebase subscription registry bootstrap (make registry)
infra/fabric/    Terraform: the Fabric capacity for the live Power BI dashboard
infra/powerbi.py  Power BI dashboard deploy: views, grants, model, report (make powerbi)
databricks.yml   bundle variables and targets; resources/ has the pipelines, jobs, and dashboards
hub/             the subscription hub's pipeline definition, and the bundle a team deploys to run its own hub
src/dashboards/  the AI/BI dashboards, and powerbi/ (views + the Power BI model and report as data)
src/hl7rt/       the logic: HL7 parsing, silver entities, Event Hubs wiring, generators
src/pipelines/   thin pipeline definitions (including the subscription hub)
src/registry/    the subscription registry's schema, owner trigger, RLS, and API (Lakebase Postgres)
src/subscription_api/  the Subscription API (Databricks App): the integration contract; Swagger at <api>/docs
tests/           unit tests (local Spark)
docs/            integration guide + api/openapi.json (the contract), latency, subscriptions, Power BI, scalability plan,
                 Epic JSON notes, story.html (deck); diagrams/ (draw.io + PNG)
examples/        clients, not part of the platform: subscribers/python/ and subscribers/java/ (the same example
                 subscriber twice; API clients generated from the contract), and benchmarks/
```

Contributors and coding agents: see [AGENTS.md](AGENTS.md).
