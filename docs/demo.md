# The HL7 Real-Time Mode demo (the owner's dev sandbox)

The subscription hub was built on an **HL7 v2** feed processed with Spark **Real-Time Mode**, and that feed is the dev
sandbox's demo: raw HL7 messages land on Event Hubs, two Real-Time Mode hops parse them into silver entity topics and
tables, and apps subscribe to the result. It deploys on the `dev` target only (`resources/demo/`, declared under
`targets.dev`); a customer target never sees it.

```
HOT PATH (Real-Time Mode, Event Hubs topics between every layer)
  raw_hl7 ─► bronze ─► bronze_hl7 ─► silver ─► silver_{messages,encounters,observations,orders,diagnoses,documents} | quarantine_hl7
LAKEHOUSE (micro-batch, off the hot path)
  every topic ─► the Delta streaming table of the same name (audit, replay, BI) + per-record latency telemetry
```

- **Bronze** keeps the raw message with its header. **Silver** parses HL7 v2 with native Spark (no JARs or UDFs) into
  one row per entity, with the message's patient, visit, and header on every row, so a rule needs no join.
- **Measured** (serverless, GA channel, 200 msg/s): raw→bronze p99 86 ms, bronze→silver p99 78 ms, every hop under
  100 ms. Subscriptions from the silver topics: p99 2.5 s (2.9 s at 50 apps and 2,000 rules); over a Delta table, the
  table's commit cadence adds to that (p99 7.9 s on a table that commits every 4 s). Rule edit → live: p99 ~4 s.
- **Everything is Entra ID through Unity Catalog service credentials:** no keys or connection strings anywhere.
- An **Epic JSON** pipeline (`src/pipelines/epic_json`) is a drop-in for a pre-parsed Epic feed.
- Two **AI/BI dashboards**: hop latency (`hl7_latency`) and the subscriptions monitor (`hl7_subscriptions`, over the
  registry registered in Unity Catalog as `<catalog>_registry`).

## Run it

```
make up          # Azure (Terraform plan → you confirm → apply) and Unity Catalog; idempotent, survives a sandbox wipe
make demo        # deploy the hub and the demo, start every pipeline and both feeds; print the dashboard URLs
make stop        # stop everything that bills
make clear-data  # empty the Delta tables and refill from live data (RTM keeps running)
```

`make demo` also writes the example apps' settings (`examples/subscribers/apps/<app>.properties`, gitignored) from
Terraform's `subscriber_apps`, so `uv run python examples/subscribers/python/subscriber.py --e2e` (or the Java jar) runs
the 26 checks against the sandbox.

The sandbox has no `hl7-subscribers` account group, so each example service principal gets the group's grants directly,
once, by hand: the `databricks-sql-access` entitlement (Settings > Identity and access, or a SCIM `PATCH` whose
operation is `{"op": "add", "value": {"entitlements": [{"value": "databricks-sql-access"}]}}`; the `path` form is
rejected), `USE CATALOG` on the catalog, and `USE SCHEMA` + `SELECT` on the silver schema. (`CAN USE` on the warehouse
and the App come with `users`.) Without them its rules fail to compile (`CALLER_CANNOT_COMPILE`) and the e2e fails
checks 9, 11, and 12.

Prerequisites: an Azure subscription and a Databricks workspace region with serverless, Lakebase, and Databricks Apps;
`terraform`, `az`, `databricks`, `uv` (Python 3.12), and for the Java example Java 17 + Maven. Copy
`infra/azure/terraform.tfvars.example` to `terraform.tfvars` (gitignored): that file is the sandbox.

| What | Where |
|---|---|
| Subscription, tenant, region, metastore, name prefix, catalog, Event Hubs capacity | `infra/azure/terraform.tfvars` |
| Example subscriber apps (their topic, connector, credential, `.properties`) | `subscriber_apps` in `infra/azure/terraform.tfvars` |
| Topic names, feed rate, checkpoint interval | the `dev` target's variables in `databricks.yml` |

The Makefile reads the workspace URL, `catalog`, and `eh_namespace` from Terraform outputs for the `dev` target and
authenticates with the Azure CLI, so a rebuilt workspace needs no login or config edits. The latency history and the
benchmark notes live outside the repo (the owner's working notes).
