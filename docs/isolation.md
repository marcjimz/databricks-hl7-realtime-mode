# One app can't disturb another: the guarantees, and what proves them

| Guarantee | How | Proven by |
|---|---|---|
| A rule that fails on data fails alone | the hub removes it and reports `FAILED`; the batch is re-read without it | `tests/test_hub_engine.py`, harness scenario `bad-rule` |
| A dead or slow topic parks only its app | a batch waits at most 2 s for any app; what hasn't acked is parked in the registry and drained in order, once, when the topic answers | `tests/test_delivery.py` (production timings), harness `dead-topic`, `slow-consumer` |
| An app sees only its own rules and status | a Lakebase role per app, row-level security, the API acts as the caller's role | `tests/test_registry.py` |
| An app reads only its own topic | its credential's identity has Receiver on that topic only; the API never touches credentials | e2e checks 5 and 7 |
| A caller subscribes only to what it can read | Databricks compiles each rule as the caller; access is re-checked on status calls | `tests/test_subscription_api.py`, e2e check 10 |
| Edit storms don't slow the others | rules are placed when they change, never per batch | harness `churn` |
| A producer follows its app | an app's producer is dropped when its topic changes or its last rule goes; producers are idempotent, so a retried request lands once | `tests/test_hub_engine.py`, `tests/test_delivery.py` |

## The harness

`examples/benchmarks/isolation.py`: 40 virtual apps with 40 rules each (plus four special apps, one per fault) over a
streaming table, each fault injected while the healthy apps are measured for 8 minutes between a 5-minute pre window
and a 5-minute recovery. Pass bars (its README): the healthy p99 within 1.2× + 1 s of the pre window, 0 duplicates,
circuits opened and rows parked only for the scenario's app, FAILED only for the injected rule, no batch gap over 30 s.

Measured on dev, 2026-11-29 (44 apps, 1,642 rules over an Epic streaming table, ~800 notifications/s; healthy p99 is
pre → injection):

| Scenario | Healthy p99 | Duplicates | Circuits opened | FAILED | Verdict |
|---|---|---|---|---|---|
| `bad-rule` (a rule that fails on every record) | 13.0 → 8.8 s | 0 | none | `iso-bad` only | PASS |
| `dead-topic` (an app's topic deleted, then recreated) | 5.9 → 6.7 s | 0 | `iso-broken` only; its 409 rows drained once | none | PASS |
| `slow-consumer` (a reader that can't keep up) | 8.5 → 6.7 s | 0 | none | none | PASS |
| `churn` (240 rule edits in 8 minutes) | 9.8 → 10.1 s | 0 | none | none | PASS |
| `churn+dead-topic` | 8.6 → 8.7 s | 0 | `iso-broken` only | none | PASS |
| `baseline` (nothing injected) | 9.2 → 8.9 s | 0 | one healthy app's own topic stalled 2 s once: 208 rows parked, drained within 6 s, nothing else moved | none | 7 of 8 bars, reported as measured |

Latency over a table is dominated by the table's own commit cadence (about 6 s of the 8–9 s here); the hub adds 1–3 s.
Over the silver topics the same hub delivers at p99 2.5 s.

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
