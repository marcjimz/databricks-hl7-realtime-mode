# Example subscriber (Python)

The same app as the [Java example](../java/README.md), run from the repo root with the repo's `uv` environment and a
Databricks CLI profile. It isn't part of the platform: any language can do the same through the contract
([docs/integration.md](../../../docs/integration.md)). It subscribes to records at runtime with Databricks SQL, then
consumes its own Event Hub, signing in as its Databricks service principal (or, explicitly, as you: see
[Run as yourself](#run-as-yourself)).

**The API client is generated from the contract.** `build.py` runs openapi-python-client on
[`docs/api/openapi.json`](../../../docs/api/openapi.json) whenever the client is missing or the contract is newer. That
produces `hl7_subscriptions_client.api` (one function per operation: `declare`, `get_status`, `put_subscription`,
`cancel`, `validate`, `get_connection`) and `.models` (one class per request, response, and the `Notification` message)
in `generated/` (gitignored). The app's code uses only those, so it can't drift from the API. `make python-client`
regenerates it on demand.

## Prerequisites

Self-service: the platform configures nothing per app. The app's own identity needs:

| # | What | Where it comes from |
|---|---|---|
| 1 | **A Databricks service principal** (the app's identity): host, client ID, OAuth secret in profile `[<app>]` of `~/.databrickscfg` (`databricks.profile`) | The app's team creates it. The secret stays in the profile, never in a settings file. |
| 2 | **Membership of the subscribers group** (`hl7-subscribers` by default): SELECT on the source tables, CAN USE on the Subscription API's App and its SQL warehouse, the `databricks-sql-access` entitlement. Every rule is compiled **as the app**, so it can subscribe to exactly what it can read. | The platform team adds the service principal to the group. |
| 3 | **Its own Event Hub and a UC service credential** whose identity has Event Hubs Data Receiver on it, with **ACCESS** granted to the service principal (`destination.topic`, `destination.credential`) | The platform team creates them (on dev: `subscriber_apps` in Terraform, then `make up`). |
| 4 | **The Subscription API's app name** (the app looks up its URL) | `api.app` (or `api.url`) |

The first declare carries the destination and registers the app; from then on the API keeps it, so both destination
settings may be left out (never just one). Everything else comes from the API: `get_connection` gives the registered
destination, the Kafka bootstrap servers, the token scope, the hub that runs its rules (`hub`), the sources, the columns
it can read (`fields`), and per source whether `SELECT` compiles as the app (`access`). The app mints its own Kafka token
from its own credential. On dev, `make registry` writes the settings to `examples/subscribers/apps/<app>.properties`,
shared with the Java example. You also need `uv sync` (it installs confluent-kafka and openapi-python-client).

## Which hub runs your rules

The app's code and settings are the same either way. The platform assigns the hub, and `get_connection` names it.

- **The shared hub, `edp_shared` (the default).** There's nothing to deploy: a new app lands there.
- **Your own hub**, for a team that wants compute of its own. It's one always-on pipeline, however many apps it serves.
  1. The platform team adds the hub to Terraform (`subscriber_hubs`, with the service principal that runs it) and runs
     `make up`, then assigns the app to it in the registry (`UPDATE subscription_registry.apps SET hub = '<hub>'`).
  2. Deploy the hub bundle **first**: `make hub dev HUB=<hub>` on dev. Elsewhere, run `databricks bundle deploy` in
     `hub/` with `--var subscription_hub=<hub> --var hub_principal=<the SP's application ID>`.
  3. Run the app unchanged. The e2e check "This app's hub" shows `<hub>`, and the heartbeat check reads that hub's.

  Rules with `tier: "deferred"` still run on `edp_shared`'s deferred hub and arrive on the same topic.

## Run (from the repo root)

```bash
uv run python examples/subscribers/python/subscriber.py --e2e          # the 26 end-to-end checks (~2 min)
uv run python examples/subscribers/python/subscriber.py                # declare my_subscriptions.py, then listen
uv run python examples/subscribers/python/subscriber.py --duration=40  # listen for 40 s (or PT40S), then exit 0
uv run python examples/subscribers/python/monitor.py --duration=600    # dynamic patient monitoring (Python only)
```

- **Edit `my_subscriptions.py`**, then run again. No build: the API compiles the SQL as the app, and the hub applies it
  at its next micro-batch.
- **Exit codes and output match the Java example:** 2 refused (a rule, or the destination: `DESTINATION_REQUIRED`,
  `DESTINATION_TAKEN`, `DESTINATION_IMMUTABLE`), 3 the hub can't run a rule, 4 not confirmed or the hub stopped, 5 not
  the identity the settings name (a service principal unless `identity=user`), 6 not set up as a subscriber (no CAN USE
  on the App, the API not configured, or no ACCESS on its own credential).
- **Same service principal, same rules.** An app declares its service principal's whole set. This example starts with
  the same rule as the Java one, so either can run as the same service principal and they agree (`(unchanged)`). If you
  change one, the other's next run puts its own set back.
- **Its own consumer group** (`<profile>-python` by default; `consumer.group=...` to change it), so it can run beside the
  Java example and each gets every notification.
- With more than one file in `examples/subscribers/apps/`, name the app:
  `uv run python examples/subscribers/python/subscriber.py examples/subscribers/apps/<app>.properties`.

## Run as yourself

By default the app must sign in as a service principal (exit 5 otherwise). To run it as yourself, say so with
`identity=user`, and use your own Databricks CLI profile (`databricks auth login`; it isn't pinned to OAuth M2M) or none
for the ambient identity. You need the same as an app: membership of the subscribers group, your own Event Hub, and
ACCESS on your own credential.

```bash
uv run python examples/subscribers/python/subscriber.py identity=user databricks.profile=<yours> api.app=<the API's app> \
    destination.topic=<your Event Hub> destination.credential=<your credential>
```

`--e2e` stays a service principal's: as a person, its first check fails and the run stops.

## From a Databricks notebook

[`notebook.py`](notebook.py) runs the same app as you from a serverless notebook. Open it from a Git folder of this repo.
Its first cells check for Python 3.11 or later (pick Environment version 4) and install the example's packages at the
versions in `uv.lock`. Its widgets name the Subscription API's App and your destination (`destination_topic`,
`destination_credential`: needed the first time; blank once the API has them). It then declares its own `RULES`
(`subscriber.main(argv, rules=...)`) and listens for `seconds`; its last cell cancels them. A notebook's token can't
call a Databricks App, so there the app exchanges it for one whose audience is the API's App (`api.Exchanged`); Unity
Catalog calls (your Kafka token) keep the notebook's own token. That's why the notebook names the App (`api.app`), not
only its URL. Its first cell lists what you need.

| File | Role (the Java example's class) |
|---|---|
| `subscriber.py` | Entry point: settings, sign-in, declare (with the destination), wait, connection, listen (`App`) |
| `my_subscriptions.py` | Name → Databricks SQL: the file you edit (`MySubscriptions`) |
| `api.py` | Wires the generated client: URL, the SP's token per call, the declare body, refusals (`api/Api`) |
| `notifications.py` | The delivery contract: dedupe, current revisions, catch-up (`notifications/Listener`) |
| `eventhubs.py` | The app's own token from its own credential, OAUTHBEARER, Event Hubs client settings (`platform/EventHubs`) |
| `e2e.py` | The 26 live checks (`e2e/E2E`) |
| `build.py` | Generates the client from the contract with openapi-python-client (the Java build's openapi-generator step, for Python) |
| `monitor.py` | Dynamic patient monitoring: follows ED registrations and edits the patient rules per census change (no Java version) |
| `patient_rules.py` | The monitor's rules and census logic, with no I/O |
| `notebook.py` | Run as yourself from a Databricks notebook, with your own rules (no Java version) |

Unit tests (run by `make test`):
- `tests/test_python_subscriber.py`. Among them, the generated client runs the whole handshake against the real
  Subscription API in-process (a fresh app registers with its destination; Databricks compiles as the caller).
- `tests/test_subscriber_examples.py`. It checks that both examples run the same checks in the same order, take the
  same destination settings, mint from their own credential, and that the monitor exits from its main thread.
- `tests/test_monitor_example.py`.
- `tests/test_subscriber_notebook.py`. The notebook's token exchange, its pins against `uv.lock`, and its cells.

## The 26 end-to-end checks (`--e2e`)

The same list, in the same order, in the Java example (`tests/test_subscriber_examples.py` keeps them identical).
Each run uses only `e2e-*` names and its own consumer group, cleans up after itself, and exits 1 if any check fails.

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
