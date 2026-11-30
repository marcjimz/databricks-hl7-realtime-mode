# Integrating an application

Applications meet the platform at two points, in any language:
1. **The Subscription API** (HTTPS and JSON): declare rules in Databricks SQL and wait until they run.
2. **The app's own topic** (the Kafka protocol on Azure Event Hubs): receive the matches.

**The contract:** [`api/openapi.json`](api/openapi.json), generated from the API (`tests/test_openapi.py` keeps them
equal). The App's own page (`<api>/docs`, Swagger UI; the App's URL redirects there) carries the same guide as this
file, so a developer with CAN USE on the App needs nothing else to start. Generate a client from the contract in any
language.

## What an app needs

Nothing is configured for an app by the platform. Its own grants decide:

1. **Membership of the subscribers group** (`hl7-subscribers` by default; the platform team adds your identity). The
   group holds `SELECT` on the source tables (and `USE CATALOG`/`USE SCHEMA`), `CAN USE` on the API's Databricks App
   and on its SQL warehouse, and the `databricks-sql-access` entitlement. Every rule is compiled **as you**, so you can
   subscribe to exactly what you can read: if `SELECT ... FROM <source>` works for you in the SQL editor, it works here.
2. **`ACCESS` on your own Unity Catalog service credential**, whose identity has *Azure Event Hubs Data Receiver* on
   your own Event Hub (your topic). Only you read your topic; the hub writes it. Your admin creates both.
3. **The API's app name** (a Databricks App, e.g. `hl7-subscriptions-dev`). Its URL changes when a workspace is rebuilt,
   so look it up: `GET $WS/api/2.0/apps/<name>` returns `url` to any caller with CAN USE on it.

Identity is a service principal for an application (workspace URL, client ID, OAuth secret: the app's own), or a
person for a first test (see "As a person, or from a notebook"). Network: HTTPS to the workspace and the API, and port
9093 to the bootstrap servers.

## The handshake

`$WS` is the workspace URL, `$API` the App's URL. The examples use `curl` and `jq`.

```bash
# 1. The service principal's token (OAuth M2M; any Databricks SDK can do this), and the API's URL
TOKEN=$(curl -s -u "$CLIENT_ID:$CLIENT_SECRET" "$WS/oidc/v1/token" \
  -d grant_type=client_credentials -d scope=all-apis | jq -r .access_token)
API=$(curl -s "$WS/api/2.0/apps/hl7-subscriptions-dev" -H "Authorization: Bearer $TOKEN" | jq -r .url)

# 2. What's missing, if anything (works before you've declared anything)
curl -s "$API/api/v1/connection" -H "Authorization: Bearer $TOKEN"
#   → {"registered", "topic", "credential",            your destination (null until your first declare)
#      "bootstrapServers", "tokenScope", "hub",        how to read your topic, and the hub that runs your rules
#      "sources", "fields",                            what you may subscribe to, and the columns you can read
#      "access": {"<source>": "ok" | "<Databricks error class>"}, "problems": [...]}
#   INSUFFICIENT_PERMISSIONS in access = ask for membership of the subscribers group.

# 3. Declare the whole set, with your destination the first time. Atomic: all accepted, or nothing applied.
curl -s -X PUT "$API/api/v1/subscriptions" -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" -d '{
  "destination": {"topic": "<your Event Hub>", "credential": "<your UC service credential>"},
  "subscriptions": [{"name": "critical-potassium",
                     "sql": "SELECT patient_id, value_num FROM silver_observations WHERE value_num >= 6.5"}]}'
#   200 → {"applied": true, "accepted": [{"subscriptionId", "revision", "query", "destination", "unchanged"}], "cancelled": [...]}
#   422 → {"applied": false, "refused": [{"name", "code", "message"}]}   (code: Databricks' error class, or ours)
#   Undeclared rules are cancelled. Your topic can't change while you have rules: declare {"subscriptions": []} first.

# 4. Wait, in short calls, until the hub runs exactly these revisions
curl -s "$API/api/v1/subscriptions?wait=25" -H "Authorization: Bearer $TOKEN"
#   state: READY (start reading) | PENDING (poll again) | FAILED (see problems) | HUB_STALE (the hub is stopped)
#   each subscription: state PENDING | PLACED (in the hub's matcher) | ACTIVE (decided a batch) | FAILED | CANCELLED,
#   disabledReason (e.g. "ACCESS_REVOKED: INSUFFICIENT_PERMISSIONS"), and the hub that runs it;
#   heartbeats: [{hub, tier, source, lastBatchAt, batchId, rules}] for the hubs that run yours.
#   Each call also re-checks, now and then, that you can still read what your rules use.

# 5. A Kafka token for your topic, from YOUR credential (credential and tokenScope from step 2)
curl -s -X POST "$WS/api/2.1/unity-catalog/temporary-service-credentials" -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"credential_name": "<credential>", "azure_options": {"resources": ["<tokenScope>"]}}'
#   → {"azure_aad": {"aad_token"}, "expiration_time"}   (refresh before it expires)
```

Test a rule in the SQL editor first, as yourself, against the source (`<catalog>.<schema>.<source>`): it returns the
records you'll receive. `POST /api/v1/validate` runs every check without applying anything.

### As a person, or from a notebook

A person can subscribe the same way: membership of the group, ACCESS on a credential, and their own OAuth token
(`databricks auth token`, or U2M in any SDK) in step 1. From a Databricks notebook, the notebook's own token isn't one a
Databricks App accepts; exchange it for a token whose audience is the App (`oauth2_app_client_id` from
`GET $WS/api/2.0/apps/<name>`):

```bash
curl -s "$WS/oidc/v1/token" -d grant_type=urn:ietf:params:oauth:grant-type:token-exchange \
  -d subject_token="$NOTEBOOK_TOKEN" -d subject_token_type=urn:databricks:params:oauth:token-type:personal-access-token \
  -d requested_token_type=urn:ietf:params:oauth:token-type:access_token -d scope=all-apis \
  -d audience="$APP_CLIENT_ID" | jq -r .access_token
```

The exchanged token works only for that App; step 5 uses the notebook's own token. The Python example does both
(`examples/subscribers/python/notebook.py`). In a browser, Databricks asks your consent once for the App to compile as
you (the `sql` scope).

## Reading the topic

Use any Kafka client on your topic (`topic` from the connection; each accepted rule's `destination` is the same topic).
Settings:
- `bootstrap.servers`: `bootstrapServers` from the connection
- `security.protocol`: `SASL_SSL`, with `sasl.mechanism` `OAUTHBEARER` (the token is `aad_token`)
- **one stable `group.id` per app**, so it resumes where it stopped
- `enable.auto.commit`: `false`; commit after handling
- `metadata.max.age.ms` and `connections.max.idle.ms`: `180000`

Each message is keyed by patient ID. The value is JSON:

```json
{"notificationId": "4b0e…", "subscriptionId": "6f1c…", "subscription": "critical-potassium", "revision": 1,
 "source": "silver_observations", "sourcePartition": 3, "sourceOffset": 1048211, "source_ts": "2026-11-05T05:02:15.775Z",
 "payload": {"patient_id": "MRN021417", "value_num": 6.7}}
```

- **Delivery is at least once:** deduplicate on `notificationId`.
- **`source_ts`** (the source record's time) is snake_case, unlike the other fields; it's part of version 1 of the
  contract, so it stays.
- **Act only on the `(subscriptionId, revision)` pairs your last declare returned.** Anything else is backlog from an
  earlier revision, or noise.
- **`payload`** holds exactly the columns the rule selects, nulls included. Column masks and row filters on the source
  are not applied on delivery: the hub reads the source as the platform.

## Errors

| HTTP | `code` |
|---|---|
| 401 | `UNAUTHENTICATED`: no valid token. `CALLER_TOKEN_REQUIRED`: the proxy forwarded no token for you (the App needs `user_api_scopes: [sql]`) |
| 422 | Databricks' error class (`INSUFFICIENT_PERMISSIONS`, `UNRESOLVED_COLUMN…`, `PARSE_SYNTAX_ERROR`, …), `CALLER_CANNOT_COMPILE` (you lack the `databricks-sql-access` entitlement or `CAN USE` on the warehouse), `SQL_NOT_ALLOWED` (not one filter over one record), `INVALID_NAME`, `DUPLICATE_NAME`, `DESTINATION_REQUIRED`, `DESTINATION_TAKEN` (another app's topic), `DESTINATION_IMMUTABLE` (you have rules), `APP_RULE_LIMIT_REACHED` (your quota, 200 enabled rules by default), `RULE_LIMIT_REACHED` (the hub's cap, 2,000 per tier). Nothing applied. |
| 404 | `NOT_FOUND_OR_INACCESSIBLE`: `DELETE` of a name with no active subscription |
| 503 | `NOT_CONFIGURED`: the platform hasn't set the Event Hubs namespace |

A rule you can no longer read is disabled, not deleted: status `FAILED` with `ACCESS_REVOKED: <error class>` in
`problems` and `disabledReason`. Declaring it again re-enables it once you can read it.

## The example clients

Both are generated from `api/openapi.json` and do the same steps, with the same output and exit codes:
`examples/subscribers/python` (run from the repo root with `uv`, or from a notebook; its README maps each module to
these steps) and `examples/subscribers/java`, which maps one class to each step:
- `MySubscriptions`: the rules;
- `App`: steps 1–4 (settings `api.app`, `destination.topic`, `destination.credential`);
- `api/`: the client generated from `api/openapi.json` (`SubscriptionsApi` and its models);
- `platform/EventHubs`: step 5 and the Kafka settings;
- `notifications/Listener`: dedupe and current revisions;
- `e2e/E2E`: 26 live checks.
