![Databricks](docs/images/dbx-banner.jpeg)

# Subscription hub for dynamic application runtimes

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
  - one topic (event hub) per app: the hub writes it, the app reads it with its own Azure identity (*Data Receiver* on it)
- An **access connector** (managed identity) for the hub
  - *Azure Event Hubs Data Sender* on that namespace

Databricks (serverless compute, Lakebase, and Databricks Apps enabled)
- A **UC service credential** wrapping that connector (`eh_service_credential`): `ACCESS` to the deployer; no keys anywhere
  - an app whose only identity is a Databricks service principal reads its topic the same way: its own connector with
    *Data Receiver* on its topic, behind a service credential it holds `ACCESS` on (the examples do this)
- Group **`hl7-subscribers`** (`subscriber_group`); each app's service principal joins it
  - `SELECT` on the source table, `USE CATALOG`, `USE SCHEMA`
  - `CAN USE` on a serverless SQL warehouse (`warehouse`)
  - the `databricks-sql-access` entitlement
- The deployer
  - `USE CATALOG` on the catalog, `USE SCHEMA` and `SELECT` on the source: nothing is created in Unity Catalog
    - a pipeline must name a target schema, so the hub names the source's (`hub_schema`) and creates nothing in it
  - `ACCESS` on the hub's credential
  - `CAN MANAGE` on the warehouse
  - will create a Lakebase project and a Databricks App, so it needs the right to create both

Every name in parentheses is a bundle variable: set it per target in `databricks.yml`, never in the code.
- `make preflight` checks all of the above, read-only
- `make deploy` prints the `GRANT` statements for the group, ready to paste into a SQL editor
- The bundle grants the group `CAN USE` on the App, and lets every workspace user open the App's guide (`app_viewers`)
  - opening the App is not subscribing: every rule compiles with the caller's own grants, so a caller outside the group
    gets Databricks' refusal (`CALLER_CANNOT_COMPILE` without the entitlement, `INSUFFICIENT_PERMISSIONS` without `SELECT`)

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
| `hub_schema` | the source table's schema (an existing one; the hub creates nothing in it) |
| `registry_project`, `subscription_api_app` | names; unique per target |
| `subscriber_group` | `hl7-subscribers`, or yours |

### Table source

Two SQL expressions over the table's columns, evaluated by the hub for each new row (`make preflight` suggests both):
- `subscription_table_offset`: a 64-bit integer unique per row, e.g. `xxhash64(msg_id)`
  - the row's offset, and what its notification ID is built from: a row the table replays gets the same ID
- `subscription_table_ts`: a timestamp, when the row entered the table, e.g. `_ingested_at`
  - the notification's `source_ts`, and the start of every delivery-latency measurement
- `subscription_table_partition` (an integer, default `0`) and `subscription_table_max_files` (new files per micro-batch,
  default `100`) rarely change

## Deploy

```
make preflight TARGET=<name>   # read-only checks; read the run's output
make setup     TARGET=<name>   # first time: registry, App, hubs
make deploy    TARGET=<name>   # afterwards: validate, deploy, init, start
make stop      TARGET=<name>   # stop the hubs and the App
```

- Identity: the CLI's default profile, or `PROFILE=<name>`
  - as a service principal: its profile, and `run_as` in the target

## Examples

The same app twice, [Python](examples/subscribers/python) and [Java](examples/subscribers/java): each declares the rules
in its `my_subscriptions` file as the app's service principal, then listens on the app's topic. Settings for both: the
service principal's profile, `api.app`, `destination.topic`, `destination.credential`.

### Python

```
uv run python examples/subscribers/python/subscriber.py
```
```
signed in   as sp-my-app (<application id>)
subscribed  critical-potassium     revision 3 ACCEPTED
hub         critical-potassium     revision 3 ACTIVE
listening   on my-catalog.subscribers.sp-my-app as consumer group sp-my-app-python (Ctrl-C to stop)
2026-11-29T22:41:07.512Z  critical-potassium     rev 3  {"patient_id": "MRN0042817", "value_num": 6.8, "units": "mmol/L"}
2026-11-29T22:41:12.104Z  critical-potassium     rev 3  {"patient_id": "MRN0013350", "value_num": 7.1, "units": "mmol/L"}
```

Edit `my_subscriptions.py` and run again: an unchanged rule keeps its revision (`ACCEPTED (unchanged)`), a deleted one is
cancelled, and a refused one exits non-zero with Databricks' own error.

### The 26 end-to-end checks

```
uv run python examples/subscribers/python/subscriber.py --e2e
```
```
signed in   as sp-my-app (<application id>)
PASS  Sign in
PASS  Connection from the API
PASS  This app's hub
PASS  Own Event Hubs credential
PASS  Another credential
PASS  Read a hub that isn't this app's
PASS  Write to its own hub (forge a notification)
...
PASS  Cancel
PASS  Hub heartbeat

| # | Check | Input | Expected | Actual | Result |
|---|---|---|---|---|---|
| 1 | Sign in | profile sp-my-app | a service principal | <application id> | PASS |
...

26 checks, 0 failed
```

The checks use `e2e-*` names and their own consumer group, so they run beside the app itself. The list is in the
[Python example's README](examples/subscribers/python/README.md).

### Java

```
mvn -q -f examples/subscribers/java/pom.xml package
java -jar examples/subscribers/java/target/hl7-subscriber.jar
java -jar examples/subscribers/java/target/hl7-subscriber.jar --e2e
```

Same settings, same output, same exit codes as the Python example.

### Notebook, as yourself

`examples/subscribers/python/notebook` on serverless compute (environment version 4): set the widgets `api_app`,
`destination_topic`, `destination_credential`, and `source`, edit `RULES`, Run all.

```
signed in   as <your name> (<you@example.com>) as a user
subscribed  ed-arrivals            revision 1 ACCEPTED
hub         ed-arrivals            revision 1 ACTIVE
listening   on my-catalog.subscribers.my-team as consumer group <you>-notebook (Ctrl-C to stop)
2026-11-29T22:52:30.088Z  ed-arrivals            rev 1  {"msg_type": "ADT^A04", "patient_id": "MRN0007714", "point_of_care": "ED"}
done        ran for 300 s
```

### Any language

The App's `/docs` page is the guide; [docs/integration.md](docs/integration.md) has the handshake, the Event Hubs token,
and the notification envelope.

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
