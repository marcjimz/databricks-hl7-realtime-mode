![Databricks](docs/images/dbx-banner.jpeg)

# Subscribe to a streaming table with SQL

An application writes a rule in Databricks SQL and receives every matching record on its own Azure Event Hub within
seconds. No pipeline, deployment, or ticket per subscription: a **Subscription API** (a Databricks App) compiles the rule
as the caller, a **subscription hub** (a serverless Lakeflow pipeline) matches each micro-batch of the source against
every rule, and a **Lakebase registry** keeps the rules and their status. Who may subscribe is decided by Unity Catalog:
a caller can subscribe to exactly what it can `SELECT`.

```
app ── PUT /api/v1/subscriptions {destination, [{name, sql}]} ──► Subscription API ── DESCRIBE QUERY, as the caller
 ▲                                                                       │
 │  its own topic, read with its own credential                 registry (Lakebase): rules, status
 │                                                                       ▼
 └──────── one notification per match ◄──────── hub (micro-batch, 1 s) ◄── the source: a streaming table, or topics
```

It was built on an **HL7 v2** feed processed with Spark **Real-Time Mode**, and that feed ships as the demo: raw HL7
messages land on Event Hubs, two Real-Time Mode hops parse them into silver entity topics and tables, and apps
subscribe to the result. The subscription layer also deploys on its own, over a streaming table you already have.

## Subscribe from any application

Open the Subscription API's URL: its Swagger page is the guide. Four calls, any language:

```
0. GET  /api/v1/connection          → what's missing (your access per source), how to read your topic, your hub
1. PUT  /api/v1/subscriptions       {"destination": {"topic": "...", "credential": "..."},
                                     "subscriptions": [{"name": "critical-potassium",
                                      "sql": "SELECT patient_id, value_num FROM silver_observations
                                              WHERE observation_cd_desc = 'Potassium' AND value_num >= 6.5"}]}
                                    → ACCEPTED (revision), or Databricks' own error and nothing applied
2. GET  /api/v1/subscriptions?wait=25 → repeat until READY: the hub runs exactly these revisions
3. read your topic (Kafka, OAUTHBEARER) with a token Unity Catalog mints from your own credential
```

- **What you need:** your identity in the subscribers group (`SELECT` on the source, `CAN USE` on the App and its
  warehouse), and `ACCESS` on your own service credential (Receiver on your own topic). Nothing is configured per app.
- **The contract:** [`docs/api/openapi.json`](docs/api/openapi.json); the guide: [docs/integration.md](docs/integration.md).
- **The same client twice:** [`examples/subscribers/python`](examples/subscribers/python) and
  [`examples/subscribers/java`](examples/subscribers/java), generated from the contract, with 26 live checks (`--e2e`).
  Real-style criteria written as rules: [docs/examples/criteria.md](docs/examples/criteria.md).
- **One app can't disturb another:** a rule that fails on data fails alone; a dead or slow topic parks only its app
  (a batch waits at most 2 s for anyone); edit storms don't slow the others. Shown by a harness, not asserted:
  [`examples/benchmarks`](examples/benchmarks) and the evidence table in [subscriptions/README.md](subscriptions/README.md).

## Deploy it over your own table

Two deployment patterns, same rules, API, and app code either way:
- **Shared hub** (the default): the platform runs one hub, `edp_shared`, for every app.
- **An app's own hub:** a team deploys the same hub from the [`hub/`](hub/README.md) bundle, as its own service
  principal, serving only its apps. Pick it when a team wants its own compute, cost line, and blast radius.

[subscriptions/README.md](subscriptions/README.md): one page. Prerequisites (a group, per app, the platform once), three
deploy steps from a Git folder of this repo (configure, deploy the bundle, run the setup notebook), subscribe from a
notebook, verify, operate. Nothing is created in Azure: your Event Hubs namespace, topics, and credentials already
exist and are only named. The whole model on one picture: [docs/diagrams/subscriptions-model.png](docs/diagrams/subscriptions-model.png).

## The HL7 Real-Time Mode demo

```
HOT PATH (Real-Time Mode, Event Hubs topics between every layer)
  raw_hl7 ─► bronze ─► bronze_hl7 ─► silver ─► silver_{messages,encounters,observations,orders,diagnoses,documents} | quarantine_hl7
LAKEHOUSE (micro-batch, off the hot path)
  every topic ─► the Delta streaming table of the same name (audit, replay, BI) + per-record latency telemetry
```

- **Bronze** keeps the raw message with its header. **Silver** parses HL7 v2 with native Spark (no JARs or UDFs) into
  one row per entity, with the message's patient, visit, and header on every row, so a rule needs no join.
- **Measured** (serverless, GA channel, 200 msg/s): raw→bronze p99 86 ms, bronze→silver p99 78 ms, every hop under
  100 ms. Subscriptions from the silver topics: p99 2.5 s (2.9 s at 50 apps and 2,000 rules); over a Delta table,
  the table's commit cadence adds to that (p99 7.9 s on a table that commits every 4 s). Rule edit → live: p99 ~4 s.
- **Everything is Entra ID through Unity Catalog service credentials:** no keys or connection strings anywhere.
- An **Epic JSON** pipeline (`src/pipelines/epic_json`) is a drop-in for a pre-parsed Epic feed.

### Run it

```
make up          # Azure (Terraform plan → you confirm → apply) and Unity Catalog; idempotent, survives a sandbox wipe
make demo dev    # deploy, start every pipeline and both feeds, the Subscription API, and the shared hub; prints URLs
make stop dev    # stop everything that bills
```

Then run an example as a subscriber: `uv run python examples/subscribers/python/subscriber.py --e2e` (or the Java
jar) for the 26 checks, then without `--e2e` to watch matches arrive. Each example's README walks through registering,
changing, and cancelling a rule.

Prerequisites: an Azure subscription and a Databricks workspace region with serverless, Lakebase, and Databricks Apps;
`terraform`, `az`, `databricks`, `uv` (Python 3.12), and for the Java example Java 17 + Maven. Copy
`infra/azure/terraform.tfvars.example` to `terraform.tfvars` (gitignored): that file is your environment.

## Configure

| What | Where |
|---|---|
| Subscription, tenant, region, metastore, name prefix, catalog, Event Hubs capacity | `infra/azure/terraform.tfvars` |
| Topic names, feed rate, checkpoint interval, warehouse, registry project | `databricks.yml` |
| Who may subscribe (the group), who may open the App, the per-app rule quota | `subscriber_group`, `app_viewers`, `app_rule_quota` in `databricks.yml` |
| Subscriber apps on dev (their topic, connector, credential, `.properties`) | `subscriber_apps` in `infra/azure/terraform.tfvars` |
| Team hubs (name, service principal, rule cap) | `subscriber_hubs` in `infra/azure/terraform.tfvars`; `make hub dev HUB=<name>` ([hub/README.md](hub/README.md)) |
| A customer deployment over an existing table | `subscriptions/targets/<env>.yml` ([subscriptions/README.md](subscriptions/README.md)) |

## Repo

```
databricks.yml, resources/   the demo bundle: pipelines, jobs, dashboards, the Subscription API App
subscriptions/               the subscription layer on its own: bundle, preflight + setup notebooks, one-page guide
hub/                         the hub pipeline definition, and the bundle a team deploys to run its own hub
src/hl7rt/                   the library: HL7 parsing, Real-Time Mode wiring, the hub engine (unit-tested, local Spark)
src/pipelines/               thin pipeline sources; src/registry/ the registry schema; src/subscription_api/ the API
examples/subscribers/        the Python and Java example subscribers; examples/benchmarks/ the isolation harness
infra/                       Terraform for Azure; Unity Catalog and registry bootstrap scripts
docs/                        the API contract and guide, rule examples, diagrams
AGENTS.md                    the rules and lessons for anyone (or any agent) changing this repo
```

`make test` runs the unit tests (local Spark, a throwaway PostgreSQL for the registry) and the Java tests; `make lint`
runs ruff and `terraform fmt`.
