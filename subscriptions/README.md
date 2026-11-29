# The subscription layer on its own, in a workspace that already has its data

This folder deploys only the subscription layer:

- the Lakebase registry;
- the Subscription API (a Databricks App);
- the `edp_shared` subscription hub.

It sits over a streaming table you already have, such as an Epic JSON `epic_realtime` table. **It creates no
infrastructure:** no Terraform, no Azure resources. The Event Hubs namespace, the topics, and the Unity Catalog service
credentials already exist; you only name them. Nothing else from this repo is deployed: no Real-Time Mode pipelines and
no generators.

Everything runs inside the workspace, from a Git folder of this repo: notebooks, plus the bundle deployed from the Git
folder's Deployments panel. Your environment's values (host, catalog, tables, credentials, people) live in one
gitignored file, so they never reach git.

```
your streaming table  <catalog>.<schema>.epic_realtime
        │  read as a stream (appends only)
        ▼
edp_shared hub ──── each app's rules ──── Lakebase registry ◄── Subscription API (App) ◄── apps register SQL rules
(serverless pipeline, micro-batch)                                    ▲
        │  a match = one notification                                 │ GET /connection, PUT /subscriptions, GET ?wait
        ▼                                                             │
each app's own Event Hub (topic) ──────────────► the app (a notebook, the Python or Java example)
```

An app writes rules in Databricks SQL against its own view of the table, for example:

```sql
SELECT patient_id, msg_type FROM epic_realtime WHERE msg_type LIKE 'ADT^A04%'
```

The API compiles the rule with Databricks and stores it. The hub applies it at its next micro-batch, with no redeploy.
Each match lands on the app's own topic, carrying only the fields its rule selects. The contract (API, notification,
errors) is the same as everywhere else in this repo: [docs/integration.md](../docs/integration.md).

## What runs, and as whom

| What | Runs as | Uses |
|---|---|---|
| **The Subscription API** (a Databricks App) | the App's own service principal, created with the App | the registry (Lakebase, an App resource), a SQL warehouse to compile rules (an App resource), SELECT on the apps' views, and **ACCESS on each app's service credential**, to issue the app its topic token (setup grants both) |
| **The hub** (`hl7rt-<target>-hub-edp_shared`, a serverless pipeline) | whoever deploys the bundle (you, in phase 1) | SELECT on your table; the registry (as its owner); ACCESS on the hub's service credential, to send to the apps' topics |
| **An app** (a notebook, or the Python or Java example) | its principal: you in phase 1, a service principal later | **CAN USE on the App, and nothing else.** It reads its topic with the token the API issues |

- **The caller.** The API knows who's calling from the Apps proxy, which signs every request in with the caller's own
  Databricks identity. No secrets are involved.
- **The registry.** An app never touches the registry or the table: the API is the only way in.
- **Reading.** The API issues each app a short-lived token from that app's own UC service credential (`POST
  /api/v1/connection/token`), whose managed identity has Receiver on that app's topic only. Apps need no permission on
  any credential.

**Cost while running.**

| Resource | What it is | Cost |
|---|---|---|
| the hub pipeline | continuous serverless (PREVIEW channel), one flow per source table | about $3.80/h, flat in apps and rules |
| the App (`subscription_api_app`) | FastAPI; 1 instance is enough for a test | App compute, per instance |
| a Lakebase project (`registry_project`) | the registry: rules, status, the hub's state | small; it suspends after 5 idle minutes |
| `<catalog>.sub_<app>` schemas and `<catalog>.<hub_schema>` | each app's views over the table (its granted columns); the pipeline's target (no tables) | none |

Stop the pipeline and the App when you're not testing (Step 7). Rules and status stay in the registry. Rules run on
the realtime tier: the deferred tier's pipeline isn't deployed here.

## Requirements (check these first)

The preflight notebook (Step 1) checks most of them for you.

**Workspace**

- [ ] Serverless compute for notebooks, jobs, and pipelines.
- [ ] Lakebase Autoscaling. A feature available in a region isn't always on for every workspace there; the preflight
  tries it.
- [ ] Databricks Apps.
- [ ] A SQL warehouse (serverless is fine). The API compiles each rule on it with `DESCRIBE QUERY`.
- [ ] PyPI reachable from serverless (or a mirror). The App, the hub, and the notebooks install their Python packages
  from it.

**You (phase 1: you deploy, own the registry, run the hub, and are the first subscriber)**

- [ ] SELECT on the source table, and USE on its catalog and schema.
- [ ] CREATE SCHEMA on the catalog where the subscription objects go (`catalog`), or ask for the schemas
  `sub_<app>` and `<hub_schema>` to be created for you.
- [ ] Permission to create a Lakebase project and a Databricks App.
- [ ] CAN MANAGE on the SQL warehouse. Adding a warehouse to an App needs it; the App itself gets CAN USE.
- [ ] ACCESS on the hub's UC service credential (to send).
- [ ] The right to grant ACCESS on each app's service credential (its owner, MANAGE on it, or a metastore admin), so
  setup can grant it to the App. Without it, setup prints the exact `GRANT ACCESS ON SERVICE CREDENTIAL ...` for your
  admin to run.

**Already in place (nothing to create; you name them in Step 2)**

Access is Entra ID through Unity Catalog service credentials (Kafka OAUTHBEARER on port 9093), with no keys or
connection strings.

- [ ] An Event Hubs namespace, and one Event Hub (topic) per subscriber app.
- [ ] The hub's UC service credential (`eh_service_credential`). Its managed identity has **Azure Event Hubs Data
  Sender** on the app topics, and you have ACCESS on it.
- [ ] Each app's UC service credential. Its managed identity has **Azure Event Hubs Data Receiver** on that app's topic
  only. Nobody but the Subscription API's service principal needs ACCESS on it (setup grants that).
  For a first test, one credential with both roles on one topic is fine. Split them before more than one app
  subscribes: an app's credential is what keeps it from reading another app's topic.
- [ ] Network: serverless reaches `<namespace>.servicebus.windows.net:9093`. The preflight tests it.

## Step 1. Preflight (read-only)

1. In the workspace, create a Git folder from this repository: Workspace → Create → Git folder. Use this branch.
2. Open `subscriptions/preflight` on serverless.
3. Set `source_table`, for example `<catalog>.<schema>.epic_realtime`. Optionally set the Event Hubs namespace and a
   service credential, to test the network path and your ACCESS.
4. Run all.

It prints PASS, WARN, or FAIL per check, then a summary table and a JSON block. It prints no row values: only schema,
metadata, counts, rates, null percentages, and (optionally) the count per `msg_type` code.

The **verdict** at the bottom suggests the three values the hub needs from the table (Step 2):

| Value | What the hub uses it for | Typical |
|---|---|---|
| `subscription_table_offset` | a stable 64-bit ID per row. Notification IDs derive from it, so a retried batch, or a row the source replays, sends the same ID and apps drop the repeat | `xxhash64(msg_id)`: a hash of a column that's unique per row, or an integer ID column as is |
| `subscription_table_partition` | an integer that, with the offset, identifies a row | `0` |
| `subscription_table_ts` | the row's time, sent as each notification's `source_ts` | `_ingested_at` |

## Step 2. Configure: one target file

Copy `subscriptions/target.example.yml` to `subscriptions/targets/<env>.yml`. In a Git folder: right-click →
Duplicate, then move it. `targets/` is gitignored, so this file stays in your Git folder and is never committed.

Fill it in from the preflight's output. Every value is commented in the example. The ones you always set:

| Variable | What |
|---|---|
| `workspace.host` | this workspace's URL |
| `catalog` | where the subscription objects go: the `sub_<app>` view schemas and the hub's schema |
| `subscription_tables` | the source table(s), comma-separated FQNs. A rule names a table by its last part: `FROM epic_realtime` |
| `subscription_table_offset`, `_partition`, `_ts` | from the preflight's verdict |
| `eh_namespace` | the Event Hubs namespace name (without `.servicebus.windows.net`) |
| `eh_service_credential` | the hub's UC service credential (Sender on the app topics) |
| `registry_project`, `subscription_api_app` | the Lakebase project and the App's name |
| `warehouse` | the SQL warehouse's name |
| `subscriber_apps` | who may subscribe, to what (below) |

Each subscriber app is an entry in `subscriber_apps`:

```yaml
subscriber_apps:
  notebook-test:
    principal: you@example.com           # phase 1: your email. Later: the app's service principal (application ID)
    topic: <catalog>.subscribers.notebook-test   # its Event Hub
    eventhubs_credential: <credential>   # Receiver on that topic; setup grants the App ACCESS on it
    sources: [epic_realtime]
    fields: [patient_id, msg_type, patient_point_of_care]   # the columns its rules may select or filter on; ["*"] = all
```

An app can filter and select only its `fields`: filtering on a column is reading it. The API refuses anything else
with Databricks' own error (`UNRESOLVED_COLUMN`).

## Step 3. Set up the registry (before the first deploy)

Open `subscriptions/setup`, set `target` to `<env>`, and run **1. Your target** and **2. Before you deploy the
bundle**. This:

- creates the Lakebase project and the registry schema;
- seeds `edp_shared`;
- onboards each app: its registry role, its row, and its views `<catalog>.sub_<app>.<table>` over the granted columns;
- creates the hub's schema.

It's idempotent: run it again whenever you change the target file.

## Step 4. Deploy the bundle (from the Git folder)

1. Open `subscriptions/databricks.yml`.
2. **Deployments** panel → target `<env>` → **Deploy**. This creates the App and the hub pipeline; the pipeline
   start on their own.
3. Start the App: in the Deployments panel, run `subscription_api`, or open the App and click Deploy. Wait until it's
   Running.

## Step 5. Grant the App (after the deploy)

In `subscriptions/setup`, run **4. After you deploy the bundle and start the App**. It grants the App's service
principal its registry role and SELECT on the apps' views, and gives each app's principal CAN USE on the App. Then run
**Status**: the App and the pipeline should be RUNNING, and the hub beating (heartbeats a few seconds old).

## Step 6. Subscribe from a notebook, as yourself

1. Open `examples/subscribers/python/notebook` on serverless, with environment version 2 or later (4 recommended): its
   API client needs Python 3.11+.
2. Set `api_app` (the App's name). Edit `RULES` if you like: one rule per name, written against your view.
3. Run all. It:
   - installs its packages;
   - declares your rules (the API compiles each one, or prints Databricks' error);
   - waits until the hub runs them (READY);
   - prints each notification as it arrives, for `seconds`.
4. The last cell cancels your rules.

Try a rule in the SQL editor first, against your own view (`SELECT ... FROM <catalog>.sub_notebook_test.epic_realtime
WHERE ...`): it returns the records the hub will deliver.

From a notebook, the example exchanges the notebook's token for one the App accepts (a Databricks App takes OAuth
tokens with its own audience). Reading the topic uses a token Unity Catalog issues from your app's service credential.

## Is it working?

- **The notebook** prints `READY`, then `notification ...` lines. A rule edit prints `ACTIVE` within seconds.
- **The hub:** the pipeline RUNNING, with no WARN or ERROR in its event log.
- **The registry:** `setup` → **Status** shows heartbeats per hub and tier.
- **Latency:** delivery time is the table's commit delay plus the hub's micro-batch. Measured on dev
  (2026-11-28) over an Epic table that commits every 4 s: p50 6.9 s, p99 7.9 s from each row's `_ingested_at` to its
  app's topic, 0 duplicates. Each notification's `source_ts` against the topic's broker timestamp is that figure.

## Moving to service principals

Phase 1 runs everything as you. To give an app its own identity:

| Principal | Needs | Doesn't need |
|---|---|---|
| each app's service principal | CAN USE on the API App (setup grants it); its own topic | Lakebase, the tables, or any credential: the API is the only way in |
| the API App's service principal | created with the App; setup grants it the registry, the views, and ACCESS on each app's credential | the source table: the views carry the owner's rights |
| the hub (today: the deployer) | SELECT on the source table; ACCESS on the Sender credential; the registry | — |

Change the app's `principal` to the service principal's application ID, rerun **2.** and **4.** in `setup`, and run
the app as that service principal. The Python and Java examples (`examples/subscribers/`) sign in with its OAuth M2M
profile. Its rules, topic, and status carry over. Revoke your own grants by hand.

## Step 7. Stop it

`subscriptions/setup` → set the **stop** widget to `yes` and run **Stop everything**: it stops the pipeline and the
App. (Run all never stops anything.) Deploying again, or starting the
pipelines and the App, resumes. The hub resumes from its checkpoint, so it never re-sends what it already delivered.

## Troubleshooting

| You see | Means | Do |
|---|---|---|
| `APP_NOT_ONBOARDED` (403) | your principal isn't in `subscriber_apps`, or setup hasn't run since | add it, rerun setup 2 and 4 |
| `HUB_STALE` | the hub isn't beating: a pipeline stopped or failed | start it; read its event log |
| `SQL_NOT_ALLOWED` | the rule names a table that isn't in `subscription_tables`, or isn't one simple SELECT | fix the rule |
| `UNRESOLVED_COLUMN` | the column isn't in your granted `fields` | grant it, or don't use it |
| the notebook gets 401 or 403 from the App | you lack CAN USE on it, or `api_app` names another App | rerun setup 4; set `api_app` |
| `TOKEN_UNAVAILABLE` (503) | the App has no ACCESS on your app's credential | run the GRANT setup printed (your admin) |
| the topic read fails with authorization errors | your credential's identity lacks Receiver on your topic | your admin's step |
| the hub fails reading the table | no SELECT for the hub's identity, or the offset expression doesn't resolve | rerun the preflight; check `subscription_table_offset` |

Changed rows (MERGE, UPDATE) aren't re-notified: the hub reads the table's appends (`skipChangeCommits`). A new
checkpoint starts at the table's latest version, so a first start doesn't replay its history.
