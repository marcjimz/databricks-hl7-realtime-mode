# Subscriptions on your own table: deploy, subscribe, operate

Apps subscribe to records of a streaming table you already have (such as an Epic `epic_realtime` table) with Databricks
SQL, and receive matches on their own Event Hub within seconds. This folder deploys the three parts that make it work
and nothing else: the **Subscription API** (a Databricks App), the **hub** (a serverless pipeline that matches rules
and delivers), and the **registry** (Lakebase). It creates no Event Hubs, topics, credentials, or Terraform; your
environment's values live in one gitignored file.

```
                      hl7-subscribers (group): SELECT on the table, CAN USE on the App + warehouse
app (SP or you) ──── PUT /subscriptions {destination, rules} ───► Subscription API (App) ── compiles the rule AS YOU
   │                                                                      │ (DESCRIBE QUERY on the warehouse)
   │  reads its own topic with ITS credential                     registry (Lakebase): rules, status
   ▼                                                                      ▼
your topic (Event Hub) ◄── one notification per match ── hub (pipeline) ◄── your table, read as a stream
```

**Who may subscribe is decided by Unity Catalog, not by this repo.** The API compiles every rule as the caller, so a
caller can subscribe to exactly what it can `SELECT`. There is no onboarding step: the first declare registers the app.

![The model: table, hub, the subscribers' Event Hubs namespace, apps, and who is granted what](../docs/diagrams/subscriptions-model.png)

The diagram (`docs/diagrams/subscriptions-model.drawio`, editable) is the whole model: ingest keeps its own Event Hubs
namespace; the subscribers' namespace holds one topic per app, bound to the app's identity when it registers; the hub
writes with one platform credential, each app reads its topic with its own; an app brings one service principal in the
group.

## Prerequisites

1. **A group, `hl7-subscribers`** (your admin creates it once): `SELECT` on the source table and `USE CATALOG` /
   `USE SCHEMA` on its parents; `CAN USE` on the SQL warehouse (serverless); the `databricks-sql-access` entitlement.
   The bundle gives the group `CAN USE` on the App. Every workspace user may open the App (`app_viewers: users`): its
   Swagger page is the developer guide, and it can't do anything for a caller without `SELECT`.
2. **Per app:** add its service principal (or you, for a notebook) to the group; give it `ACCESS` on its own UC service
   credential, whose identity has *Event Hubs Data Receiver* on the app's own topic only.
3. **Platform, once:** whoever deploys the hub needs `SELECT` on the table, `ACCESS` on the hub's UC service credential
   (*Data Sender* on the subscriber topics), the right to create a Lakebase project and an App, and `CAN MANAGE` on the
   warehouse (adding it to the App needs it). Serverless compute, Lakebase, Databricks Apps, and PyPI reachable.

`subscriptions/preflight` checks all of this for you (read-only, no row values).

## Deploy (from a Git folder of this repo, in the workspace)

1. **Configure.** Copy `subscriptions/target.example.yml` to `subscriptions/targets/<env>.yml` (gitignored) and fill it:
   the host, the catalog, `subscription_tables` (your table's full name; rules say `FROM <table name>`), the Event Hubs
   namespace and the hub's credential, the warehouse, the group. Run `subscriptions/preflight` on serverless: its
   verdict suggests the row-ID and timestamp settings.
2. **Deploy the bundle.** Open `subscriptions/databricks.yml` → Deployments → target `<env>` → Deploy. It creates the App
   (with `user_api_scopes: [sql]` and `CAN USE` for the viewers group) and the hub pipeline. Then start the App.
3. **Set up the registry.** `subscriptions/setup` (target widget): cell 2 before the deploy (Lakebase project, registry
   schema, hub schema), cell 4 after it (the App's registry role, and the admin GRANTs printed as copy-paste SQL). The
   Status cell shows the App and the pipeline RUNNING and the hub's heartbeat.

## Subscribe

- **From a notebook, as yourself:** open `examples/subscribers/python/notebook` on serverless (environment 4), set
  `api_app`, `destination_topic`, `destination_credential`, `source`, edit `RULES`, Run all. It declares, waits for
  READY, prints each notification for `seconds`, and its last cell cancels your rules.
- **From an application:** open the App's URL. The Swagger page is the guide: four calls, with `curl`. The same client
  in Python and Java is under `examples/subscribers/`; its settings are `api.app`, `destination.topic`,
  `destination.credential`.
- **Try a rule first** in the SQL editor, as yourself, against the table: it returns what you'll receive.

## Verify

- `GET /api/v1/connection` as the caller: `access` is `ok` for your source, `registered` true after the first declare.
- `uv run python examples/subscribers/python/subscriber.py --e2e` (or the Java jar): 26 live checks, including the
  refusals (another app's topic, a table you can't read, another credential).
- `setup` → Status: hub heartbeat a few seconds old; `GET ?wait` answers READY.

## Operate

- **Change rules:** declare again; unchanged rules keep their revision. Edit → ACTIVE takes a few seconds.
- **Change an app's topic:** declare `{"subscriptions": []}`, then declare with the new destination.
- **Remove an app:** take it out of the group. Its next status call disables its rules (`ACCESS_REVOKED`); or cancel
  them for it with `DELETE` as the platform.
- **Quotas:** 200 enabled rules per app (`app_rule_quota`), 2,000 per hub.
- **Stop:** `setup` → set `stop` to `yes` → Stop everything (the pipeline and the App). Redeploy or start to resume;
  the hub resumes from its checkpoint and never re-sends what it delivered.
- **Latency:** the table's commit delay plus the hub's micro-batch. Measured on dev over an Epic table that commits
  every 4 s: p50 6.9 s, p99 7.9 s from `_ingested_at` to the app's topic, 0 duplicates.

## One app can't disturb another

| Guarantee | How | Proven by |
|---|---|---|
| A rule that fails on data fails alone | the hub removes it and reports `FAILED`; the batch is re-read without it | `tests/test_hub_engine.py`, harness scenario `bad-rule` |
| A dead or slow topic parks only its app | a batch waits at most 2 s for any app; what hasn't acked is parked in `pending` and drained in order, once, when the topic answers | `tests/test_delivery.py` (production timings), harness `dead-topic`, `slow-consumer` |
| An app sees only its own rules and status | a Lakebase role per app, row-level security, the API acts as the caller's role | `tests/test_registry.py` |
| An app reads only its own topic | its credential's identity has Receiver on that topic only; the API never touches credentials | e2e checks 5 and 7 |
| A caller subscribes only to what it can read | Databricks compiles each rule as the caller; access is re-checked on status calls | `tests/test_subscription_api.py`, e2e check 10 |
| Edit storms don't slow the others | rules are placed when they change, never per batch | harness `churn` |

Harness: `examples/benchmarks/isolation.py` (40 apps × 40 rules over the table, with each failure injected while
healthy apps are measured; its README has the scenarios and pass bars). Measured on dev, 2026-11-29 (44 virtual apps,
1,642 rules over an Epic table, ~800 notifications/s; healthy p99 is pre → injection): a rule that fails on every
record is FAILED alone and the others don't notice (13.0 → 8.8 s, 0 duplicates); a deleted topic opens only its app's
circuit, and its 409 parked rows drain once when it's back (5.9 → 6.7 s); a consumer that can't keep up changes
nothing for anyone (8.5 → 6.7 s); 240 rule edits in 8 minutes don't slow the others (9.8 → 10.1 s). In the no-fault
baseline, one healthy app's own topic stalled once for 2 s: its 208 notifications were parked and drained within 6 s,
0 duplicates, nothing else moved (9.2 → 8.9 s). Dups were 0 in every window. (The deleted-topic, slow-consumer, and
edit-storm runs had the healthy apps sharing two topics; the baseline and bad-rule runs give each app its own.)

## Troubleshooting

| You see | Means | Do |
|---|---|---|
| `INSUFFICIENT_PERMISSIONS` in `access` or on declare | your identity can't `SELECT` the table (or `USE` its catalog/schema) | ask for membership of `hl7-subscribers` |
| `CALLER_CANNOT_COMPILE` | no `databricks-sql-access` entitlement, or no `CAN USE` on the warehouse | both come with the group; check its grants |
| `CALLER_TOKEN_REQUIRED` (401) | the App isn't forwarding your token | the App needs `user_api_scopes: [sql]` (the bundle sets it) |
| `DESTINATION_REQUIRED` | your first declare named no topic | add `destination` |
| `DESTINATION_TAKEN` | another app registered that topic | use your own topic |
| `HUB_STALE` | the hub isn't beating: the pipeline stopped or failed | start it; read its event log |
| the topic read fails with authorization errors | no `ACCESS` on your credential, or its identity lacks Receiver on your topic | your admin's step |
| `ACCESS_REVOKED` | you lost `SELECT`; the rule is disabled, not deleted | regain access, declare again |

Changed rows (MERGE, UPDATE) aren't re-notified: the hub reads the table's appends. A new checkpoint starts at the
table's latest version, so a first start doesn't replay its history.
