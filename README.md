![Databricks](docs/images/dbx-banner.jpeg)

# The subscription hub

Apps subscribe to a streaming table (or Kafka topics) with Databricks SQL and receive every matching record on their
own Event Hubs topic within seconds. Unity Catalog decides who may subscribe: the API compiles each rule as the caller.

![The model](docs/diagrams/subscriptions-model.png)

- **Hub** — a serverless Lakeflow pipeline: each micro-batch of the source against every app's rules, each match to the app's topic.
- **Subscription API** — a Databricks App; its root URL is the Swagger guide; rules compile as the caller.
- **Registry** — Lakebase: rules, status, each app's topic.
- One bundle: `databricks.yml` + `resources/`. Nothing is deployed per subscription; an app's first `PUT` registers it.

## Pre-requisites

Azure
- An Event Hubs namespace for subscribers, separate from ingest (`eh_namespace`)
  - one topic (event hub) per app
- An **access connector** (managed identity) for the hub
  - *Azure Event Hubs Data Sender* on that namespace
- An access connector per app
  - *Azure Event Hubs Data Receiver* on the app's topic only

Databricks (serverless compute, Lakebase, and Databricks Apps enabled)
- **UC service credentials** wrapping those connectors — no keys anywhere
  - the hub's (`eh_service_credential`): `ACCESS` to the deployer
  - each app's: `ACCESS` to the app's service principal
- Group **`hl7-subscribers`** (`subscriber_group`); each app's service principal joins it
  - `SELECT` on the source table, `USE CATALOG`, `USE SCHEMA`
  - `CAN USE` on a serverless SQL warehouse (`warehouse`)
  - the `databricks-sql-access` entitlement
- The deployer
  - `USE CATALOG` and `CREATE SCHEMA` on the catalog
  - `SELECT` on the source
  - `ACCESS` on the hub's credential
  - `CAN MANAGE` on the warehouse
  - may create a Lakebase project and a Databricks App

Every name above is a bundle variable (in parentheses), set per target in `databricks.yml`, never in the code; the
bundle grants the group `CAN USE` on the App and lets every workspace user open it (`app_viewers`).
`make preflight` checks these, read-only; `make deploy` prints the `GRANT`s for the group as copy-paste SQL.

## Configure

Copy the `example` target in [`databricks.yml`](databricks.yml), name it, fill it in. Real values can live in `targets/<name>.yml` (gitignored).

| Variable | Value |
|---|---|
| `workspace.host` | the workspace URL |
| `catalog` | catalog for the hub's working schema |
| `subscription_tables` | the streaming table, `<catalog>.<schema>.<table>` (comma list for several) |
| | or `silver` for Kafka topics, with the `hl7_silver_*_topic` names |
| `subscription_table_offset`, `subscription_table_ts` | row ID and timestamp (the preflight suggests them; table source only) |
| `eh_namespace` | the subscribers' namespace |
| `eh_service_credential` | the hub's UC service credential |
| `warehouse` | serverless SQL warehouse, by name |
| `registry_owner_role` | your Lakebase role ID (`databricks postgres list-roles projects/<project>/branches/production`) |
| `registry_project`, `subscription_api_app`, `hub_schema` | names; unique per target |
| `subscriber_group` | `hl7-subscribers`, or yours |

## Deploy

```
make preflight TARGET=<name>   # read-only checks; read the run's output
make setup     TARGET=<name>   # first time: registry, App, hubs
make deploy    TARGET=<name>   # afterwards: validate, deploy, init, start
make stop      TARGET=<name>   # stop the hubs and the App
```

- Identity: the CLI's default profile, or `PROFILE=<name>`
- A team's own hub: the same bundle, its own target
  - to run as a service principal: deploy as it (`PROFILE=`) and pin `run_as`

## Run the example

- Python: `uv run python examples/subscribers/python/subscriber.py --e2e`
  - 26 live checks; without `--e2e` it prints matches
- Java: `mvn -q -f examples/subscribers/java/pom.xml package && java -jar examples/subscribers/java/target/hl7-subscriber.jar --e2e`
- Settings for both ([python](examples/subscribers/python), [java](examples/subscribers/java))
  - the service principal's profile
  - `api.app`, `destination.topic`, `destination.credential`
- Notebook, as yourself: `examples/subscribers/python/notebook` on serverless
  - widgets `api_app`, `destination_topic`, `destination_credential`, `source`
  - edit `RULES`, Run all
- Any language: the App's `/docs` page, or [docs/integration.md](docs/integration.md)

## Operate

- Change rules with another `PUT`; unchanged rules keep their revision
- Remove an app: take it out of the group
- Quotas: 200 enabled rules per app, 2,000 per hub
- One app can't disturb another
  - a failing rule fails alone
  - a dead or slow topic parks only its app
  - edit storms don't slow the others
  - 0 duplicates
- Measured (44 apps, 1,642 rules, an Epic streaming table)
  - p99 8–9 s table → topic, ~6 s of it the table's own commit cadence
  - p99 2.5 s over topics
- More: [docs/isolation.md](docs/isolation.md) (guarantees, harness, numbers), [docs/demo.md](docs/demo.md) (the HL7 demo on the dev sandbox), [AGENTS.md](AGENTS.md) (rules for changing the repo)
