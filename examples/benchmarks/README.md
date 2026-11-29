# Benchmarks

Load tests for the subscription hub, run against a deployed dev environment. Not part of the platform: they write
benchmark rules into the registry as virtual apps, measure, and remove them. A virtual app is registered as the API's
first contact would register a real one (`subscription_api.register`, as the owner), so no service principal is created;
its rules go through the registry's own `subscribe` as its role (the real trigger, RLS, quota, and cap), with the
warehouse compile skipped. `results/` (gitignored) holds one run's environment and results.

- `patient_lists.py`: one app with many large patient lists, at the hub's rule cap.
- `isolation.py`: many apps, one of them broken in turn; the others must not notice.

## patient_lists.py: dynamic patient rules at scale

Many apps, each following its own census of patients with the ED monitor's five rules (one per silver source), while
the ED monitor itself measures how fast an edit goes live and how fast its records arrive. Results and method:
the benchmark notes (kept locally).

Prerequisites:
- `make demo dev`, with the generator running;
- `make registry`, with the `sp-hl7-ed-monitor` app onboarded;
- Azure CLI login as the deployer.

```bash
export DATABRICKS_HOST=$(terraform -chdir=infra/azure output -raw workspace_url) DATABRICKS_AUTH_TYPE=azure-cli
B="uv run python examples/benchmarks/patient_lists.py"

$B seed 990                 # 198 censuses x 5 rules x 2,000 patients (the cap is 2,000 rules per hub and tier)
$B status                   # wait for [['ACTIVE', 990]]
uv run python examples/subscribers/python/monitor.py examples/subscribers/apps/sp-hl7-ed-monitor.properties \
  --duration=600            # static step: edit -> ACTIVE and delivery
$B churn 30 --minutes=10 &  # churn step: 30 census edits a minute, with the monitor again
$B clean                    # cancel; then, once status shows CANCELLED:
$B offboard                 # remove the virtual app and its role
```

While a step runs, read the hub's side from `<catalog>_registry.subscription_registry.hub_progress`. It has one row per
batch and source:
- `collect_ms`, `match_ms`, `bind_ms`, `deliver_ms`, `status_ms`: the hub's phases (read, match, record the batch's
  revisions, write to the apps' topics, report);
- `age_ms`: the newest record's age when the batch function started;
- `rows`, `delivered`, `parked`: records read, notifications sent, and notifications held as pending;
- `spark_ms`: Spark's own split of the batch.

Benchmark rules' delivery is on the monitor app's topic (subscription names `perf-*`): compare each record's
`source_ts` with its broker timestamp, using `read_kafka`.

Notes:
- **The benchmark rules belong to their own app, `perf-bench`.** In the monitor's app, the monitor's status would wait
  on every benchmark rule.
- **Rules are written through the registry's own `subscribe` function,** as the app's role. The owner trigger, RLS,
  the app's quota, and the rule cap all apply. The canonical SQL comes from the API's parser, but the warehouse compile
  is skipped.

## isolation.py: one broken subscriber among many

Forty healthy virtual apps with forty rules each (1,600 rules, room under the 2,000 cap for churn) over the Epic table,
and four special ones: `iso-bad` (a rule that compiles but fails on every record), `iso-broken` (its own throwaway
Event Hub, deleted mid-run), `iso-slow` (its own throwaway hub, read by a consumer that can't keep up), and `iso-churn`
(thirty rule edits a minute). Each scenario runs a pre window, an injection window, and a recovery window, measures all
three, and holds the injection to the pre window. Scenarios, measures, and pass criteria: the benchmark notes,
"Isolation harness"; the module docstring has the exact commands.

Prerequisites:
- the hub (`edp_shared`), the Subscription API, and the Epic feed running over the table;
- Azure CLI login as the deployer, with rights to create and delete Event Hubs in the namespace;
- the hub's identity holds Data Sender on the namespace (Terraform's default), so the throwaway hubs need no RBAC;
- for `slow-consumer`: a UC service credential with Data Receiver on `perf-iso-slow` (`--consumer-credential`).

```bash
export DATABRICKS_HOST=$(terraform -chdir=infra/azure output -raw workspace_url) DATABRICKS_AUTH_TYPE=azure-cli
H="uv run python examples/benchmarks/isolation.py"

$H preflight --table <catalog>.<schema>.<table> --warehouse <name> \
             --namespace <ns> --resource-group <rg> --credential <the hub's UC service credential>
$H hubs create --yes            # one Event Hub per virtual app, perf-<name> (no cost at Premium)
$H provision                    # 40 apps x 40 rules, the special apps; wait for ACTIVE (status is printed)
for s in baseline bad-rule dead-topic slow-consumer churn churn+dead-topic; do
  caffeinate -i $H run $s --yes --consumer-credential <credential>     # ~30 min each; results/<scenario>.json
done
$H teardown --yes               # cancel, drop the virtual apps and roles, delete the throwaway hubs
```

Notes:
- **Measure windows against each other.** On a table source, `source_ts` is the table's `_ingested_at` (the
  ingesting pipeline's clock), so the latencies aren't the silver path's absolute numbers.
- **The batch that opens a circuit waits `PARK_S` (2 s)** for the stuck app; the next batch's records are that much
  older. The `steady` figures leave out the 3 s after each opening, and the verdict judges those; every notification is
  reported too.
- **Destructive steps prompt** (creating or deleting a hub, teardown) unless `--yes`. **Teardown deletes only the hubs
  the harness created** (`perf-*`, never a shared one): an earlier version deleted every topic in its provision record,
  which then included two platform-owned subscriber hubs (dev, 2026-11-29).
- **Every virtual app has its own Event Hub**, as a real app does: two shared topics made a 2 s Event Hubs stall on one
  topic look like the scenario's doing (every app on it parked, dev 2026-11-29). Deleting those shared topics under
  the hub's producers is also what made every producer churn its connection for hours (the engine now drops a producer
  whose topic changed or whose app has no rule left).
