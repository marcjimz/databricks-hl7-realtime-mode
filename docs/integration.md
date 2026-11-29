# Integrating an application

Applications meet the platform at two points, in any language:
1. **The Subscription API** (HTTPS and JSON): declare rules in Databricks SQL and wait until they run.
2. **The app's own topic** (the Kafka protocol on Azure Event Hubs): receive the matches.

**The contract:** [`api/openapi.json`](api/openapi.json), generated from the API (`tests/test_openapi.py` keeps them
equal), with Swagger UI at `<api>/docs`. Generate a client from it in any language.

## What an app needs

Two things to configure:
1. **A Databricks service principal** (workspace URL, client ID, OAuth secret). It's the app's identity, and the
   secret is the app's own. (A person can be onboarded too, for a first test: see "As a person, or from a notebook".)
2. **The Subscription API's app name** (a Databricks App, e.g. `hl7-subscriptions-dev`). Its URL changes when the
   workspace is rebuilt, so look it up: `GET $WS/api/2.0/apps/<name>` returns `url` to any caller with CAN_USE on it.

Everything else comes from the API: `GET /api/v1/connection` gives the app's topic, the Kafka bootstrap servers, the
hub that runs its rules, and what it's granted, and `POST /api/v1/connection/token` gives its Kafka token. The only
permission an app needs is **CAN USE** on the API's App: none on any Unity Catalog credential.
- **Onboarding first:** the platform team onboards the app: the sources and columns it may read, and its hub
  (docs/subscriptions.md, "Set up" and "Two ways to subscribe").
- **Network:** HTTPS to the workspace and the API, and port 9093 to the bootstrap servers.
- **One code path:** the app's code is the same whichever hub runs its rules.

The handshake below uses `curl` and `jq`.

## The handshake

`$WS` is the workspace URL.

```bash
# 1. The service principal's token (OAuth M2M; any Databricks SDK can do this), and the API's URL
TOKEN=$(curl -s -u "$CLIENT_ID:$CLIENT_SECRET" "$WS/oidc/v1/token" \
  -d grant_type=client_credentials -d scope=all-apis | jq -r .access_token)
API=$(curl -s "$WS/api/2.0/apps/hl7-subscriptions-dev" -H "Authorization: Bearer $TOKEN" | jq -r .url)

# 2. Where to read (once; it doesn't change while the app is onboarded)
curl -s "$API/api/v1/connection" -H "Authorization: Bearer $TOKEN"
#   → {"topic", "bootstrapServers", "credential", "tokenScope", "hub", "sources", "fields"}
#     hub: the hub that runs its realtime rules (edp_shared, or its team's own); sources/fields: what it's granted

# 3. Declare the whole set. Atomic: all accepted, or nothing applied. Undeclared rules are cancelled.
curl -s -X PUT "$API/api/v1/subscriptions" -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" \
  -d '{"subscriptions": [{"name": "critical-potassium", "sql": "SELECT patient_id, value_num FROM silver_observations WHERE value_num >= 6.5"}]}'
#   200 → {"applied": true, "accepted": [{"subscriptionId", "revision", "query", "destination", "unchanged"}], "cancelled": [...]}
#   422 → {"applied": false, "refused": [{"name", "code", "message"}]}   (code: Databricks' error class, or ours)

# 4. Wait, in short calls, until the hub runs exactly these revisions
curl -s "$API/api/v1/subscriptions?wait=25" -H "Authorization: Bearer $TOKEN"
#   state: READY (start reading) | PENDING (poll again) | FAILED (see problems) | HUB_STALE (the hub is stopped)
#   each subscription: state PENDING | PLACED (in the hub's matcher) | ACTIVE (decided a batch) | FAILED | CANCELLED,
#   and the hub that runs it; heartbeats: [{hub, tier, source, lastBatchAt, batchId, rules}] for the hubs that run yours

# 5. A Kafka token for the topic, issued by the API from the app's credential: the app needs no permission on it
curl -s -X POST "$API/api/v1/connection/token" -H "Authorization: Bearer $TOKEN"
#   → {"token", "expiresAt"}   (ask again a few minutes before expiresAt)
#   503 TOKEN_UNAVAILABLE: the API can't issue it yet; the message names the GRANT the platform hasn't made
```

A principal with ACCESS on the credential may still mint the token itself, with `credential` and `tokenScope` from
step 2 (`POST $WS/api/2.1/unity-catalog/temporary-service-credentials`); an app doesn't need to.

Test a rule in the SQL editor first, against `<catalog>.sub_<app>.<source>`: it returns the records the app will
receive. `POST /api/v1/validate` runs every check without applying anything.

### As a person, or from a notebook

An app's identity is usually a service principal, but the platform can onboard a person: their email is the app's
principal ([subscriptions/README.md](../subscriptions/README.md), phase 1). Two things differ:
- **Step 1's token** is the person's OAuth token (`databricks auth token`, or U2M in any SDK) instead of M2M.
- **From a Databricks notebook**, the notebook's own token isn't one a Databricks App accepts. Exchange it for a token
  whose audience is the App (`oauth2_app_client_id` from `GET $WS/api/2.0/apps/<name>`):

```bash
curl -s "$WS/oidc/v1/token" -d grant_type=urn:ietf:params:oauth:grant-type:token-exchange \
  -d subject_token="$NOTEBOOK_TOKEN" -d subject_token_type=urn:databricks:params:oauth:token-type:personal-access-token \
  -d requested_token_type=urn:ietf:params:oauth:token-type:access_token -d scope=all-apis \
  -d audience="$APP_CLIENT_ID" | jq -r .access_token
```

The exchanged token works only for that App, and that's all an app calls: the Kafka token (step 5) is an API call too.
The Python example does this in a notebook (`examples/subscribers/python/notebook.py`).

## Reading the topic

Use any Kafka client on the app's topic (`topic` from the connection; each accepted rule's `destination` is the same topic). Settings:
- `bootstrap.servers`: `bootstrapServers` from the connection
- `security.protocol`: `SASL_SSL`, with `sasl.mechanism` `OAUTHBEARER` (the token is `token` from step 5)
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
- **`source_ts`** (the source record's broker time) is snake_case, unlike the other fields; it's part of version 1 of
  the contract, so it stays.
- **Act only on the `(subscriptionId, revision)` pairs your last declare returned.** Anything else is backlog from an
  earlier revision.
- **`payload`** holds exactly the columns the rule selects, nulls included.

## Errors

| HTTP | `code` |
|---|---|
| 401 | `UNAUTHENTICATED`: no valid token |
| 403 | `APP_NOT_ONBOARDED`: the caller (service principal or person) isn't a subscriber app |
| 422 | Databricks' error class (`UNRESOLVED_COLUMN…`, `PARSE_SYNTAX_ERROR`, …), `SQL_NOT_ALLOWED` (not one filter over one record), `INVALID_NAME`, `DUPLICATE_NAME`, `TEMPLATE_DENIED`, `RULE_LIMIT_REACHED` (the hub's cap, 2,000 rules per tier by default). Nothing applied. |
| 404 | `NOT_FOUND_OR_INACCESSIBLE`: `DELETE` of a name with no active subscription |
| 503 | `NOT_CONFIGURED`: `GET /api/v1/connection` or `POST /api/v1/connection/token` before the platform has finished onboarding the app (its topic or credential isn't set). `TOKEN_UNAVAILABLE`: `POST /api/v1/connection/token` when the API can't issue the app's token; the message names the missing GRANT. |

## The example clients

Both are generated from `api/openapi.json` and do the same steps, with the same output and exit codes:
`examples/subscribers/python` (run from the repo root with `uv`; its README maps each module to these steps) and
`examples/subscribers/java`, which maps one class to each step:
- `MySubscriptions`: the rules;
- `App`: steps 1–4;
- `api/`: the client generated from `api/openapi.json` (`SubscriptionsApi` and its models);
- `platform/EventHubs`: step 5 and the Kafka settings;
- `notifications/Listener`: dedupe and current revisions;
- `e2e/E2E`: 26 live checks.
