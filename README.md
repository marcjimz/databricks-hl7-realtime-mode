![Databricks](docs/images/dbx-banner.jpeg)

# The subscription hub

An application writes a rule in Databricks SQL and receives every matching record on its own Azure Event Hubs topic
within seconds. Who may subscribe is decided by Unity Catalog: the Subscription API compiles each rule **as the
caller**, so an app subscribes to exactly what it can `SELECT`. The source is a streaming table you already have, or
Kafka topics (Event Hubs).

![The model](docs/diagrams/subscriptions-model.png)

One bundle, three parts, all under `resources/`: the **hub** (a serverless Lakeflow pipeline: each micro-batch of the
source against every app's rules, each match to the app's topic), the **Subscription API** (a Databricks App; its root
URL is the Swagger guide), and the **registry** (Lakebase: rules, status, each app's topic). Nothing is deployed per
subscription; an app's first `PUT` registers it and binds its topic to its identity.

## Prerequisites: what the workspace admin sets up

**Azure**
1. An Event Hubs namespace for subscribers, separate from ingest. One topic (event hub) per app.
2. A Databricks **access connector** (managed identity) with *Azure Event Hubs Data Sender* on that namespace: the hub
   writes every app's topic with it.
3. Per app: an access connector with *Azure Event Hubs Data Receiver* on the app's topic only.

**Databricks** (a workspace with serverless compute, Lakebase, and Databricks Apps; the Unity Catalog metastore it already has)
4. **UC service credentials** wrapping those connectors: the hub's (`ACCESS` to the deployer) and one per app (`ACCESS`
   to the app's service principal). Credentials are Entra identities: no keys or connection strings anywhere.
5. A group **`hl7-subscribers`**: `SELECT` on the source table(s) (+ `USE CATALOG`, `USE SCHEMA`), `CAN USE` on a
   serverless SQL warehouse, the `databricks-sql-access` entitlement. Each app's service principal joins it. The bundle
   grants the group `CAN USE` on the App.
6. The deployer: `USE CATALOG` and `CREATE SCHEMA` on the catalog, `SELECT` on the source, `ACCESS` on the hub's
   credential, `CAN MANAGE` on the warehouse, and the right to create a Lakebase project and an App.

`make preflight` checks 4–6 and the source table, read-only, and suggests the table settings below. The deploy prints
the admin `GRANT`s for 5 as copy-paste SQL.

## Configure

Copy the `example` target in [`databricks.yml`](databricks.yml), name it, and fill it in (or keep it out of git in
`targets/<name>.yml`, which is gitignored). Everything else keeps its default.

| Variable | Value |
|---|---|
| `workspace.host` | the workspace URL |
| `catalog` | the catalog for the hub's working schema (`hl7_subscriptions`, created by the bundle) |
| `subscription_tables` | **a streaming table:** `<catalog>.<schema>.<table>` (a comma list for several; rules say `FROM <table>`). **Kafka topics:** `silver`, and name the five `hl7_silver_*_topic` Event Hubs |
| `subscription_table_offset`, `subscription_table_ts` | the row ID (`xxhash64(<unique column>)`) and timestamp the preflight suggests (table source only) |
| `eh_namespace`, `eh_service_credential` | the subscribers' namespace and the hub's UC service credential |
| `warehouse` | the serverless SQL warehouse, by name |
| `registry_owner_role` | your Lakebase role ID (`databricks postgres list-roles projects/<project>/branches/production`; a user's is `firstname-lastname`) |
| `registry_project`, `subscription_api_app`, `hub_schema` | names, unique per target in a workspace (the schema: per target in a catalog) |
| `subscriber_group` | `hl7-subscribers`, or your group's name |

## Deploy

Identity is the Databricks CLI's default profile, or `PROFILE=<name>`.

```
make preflight TARGET=<name>   # read-only checks; read the job run's output
make setup     TARGET=<name>   # first time: registry, App, hub; then the same as deploy
make deploy    TARGET=<name>   # afterwards: validate, deploy, init the registry (idempotent), start the App and the hubs
make stop      TARGET=<name>   # stop the hubs and the App (stops billing)
```

A team that wants its own hub deploys the same bundle to its own target (its own registry, API, and hubs). To run it
as a service principal, deploy as that principal (`PROFILE=`) and pin `run_as` in the target.

## Run the example

The same subscriber twice, Python and Java, generated from the API contract; each runs 26 live checks with `--e2e`,
then prints matches without it. Its settings are the service principal's profile, `api.app`, `destination.topic`, and
`destination.credential` ([examples/subscribers/python](examples/subscribers/python),
[examples/subscribers/java](examples/subscribers/java)).

```
uv run python examples/subscribers/python/subscriber.py --e2e
mvn -q -f examples/subscribers/java/pom.xml package && java -jar examples/subscribers/java/target/hl7-subscriber.jar --e2e
```

From a notebook as yourself: `examples/subscribers/python/notebook` on serverless, with `api_app`,
`destination_topic`, `destination_credential`, and `source` set; edit `RULES`, Run all. Any language: open the App's
URL, the Swagger page is the guide (`PUT /api/v1/subscriptions`, `GET ?wait`, then read your topic);
[docs/integration.md](docs/integration.md) is the long form.

## Operate

Change rules with another `PUT` (unchanged rules keep their revision); remove an app by taking it out of the group
(its next status call disables its rules). Quotas: 200 enabled rules per app, 2,000 per hub. One app can't disturb
another: a rule that fails on data fails alone, a dead or slow topic parks only its app, edit storms don't slow the
others, 0 duplicates. Measured at 44 apps and 1,642 rules over an Epic streaming table: p99 8–9 s from the table's
commit to the app's topic, of which about 6 s is the table's own commit cadence; 2.5 s over topics.
[docs/isolation.md](docs/isolation.md) has the guarantees, the harness, and the numbers; [docs/demo.md](docs/demo.md)
the owner's HL7 Real-Time Mode demo that feeds the dev sandbox; [AGENTS.md](AGENTS.md) the rules for changing the repo.
