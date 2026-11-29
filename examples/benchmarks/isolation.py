"""Isolation harness: one broken subscriber must not disturb the others, shown on dev with measurements, not asserted.
Run from the repo root as the deployer (the registry owner), with the hub, the Subscription API, and the Epic feed up:

    H="uv run python examples/benchmarks/isolation.py"
    $H preflight --table <catalog>.<schema>.<table> --warehouse <name> \
                 --namespace <ns> --resource-group <rg> --credential <the hub's UC service credential>
    $H hubs create [--yes]            # the two throwaway Event Hubs perf-iso-broken and perf-iso-slow (free at Premium)
    $H provision [--apps 40 --rules 40 --census 5]
    $H run <scenario> [--pre 10 --injection 10 --recovery 10] [--consumer-credential <UC credential>]
    $H measure --from <iso> --to <iso> [--out results/x.json]
    $H verdict <scenario> [--baseline results/baseline.json]
    $H teardown [--yes]               # cancel the rules, drop the virtual apps and roles, delete the throwaway hubs

The flags of `preflight` are remembered in results/env.json (gitignored); later commands read it, and a flag given
again overrides it.

Scenarios (each is a pre window, the injection window, and a recovery window; results/<scenario>.json + a markdown
table; the verdict holds the injection window to the scenario's own pre window):
    baseline          nothing injected: the reference
    bad-rule          iso-bad registers a rule that compiles but fails on the data (CAST(patient_id AS INT): the
                      expression path), then cancels it
    dead-topic        iso-broken's Event Hub is deleted, then recreated when the injection ends
    slow-consumer     a consumer reads iso-slow's topic with a sleep per message (consumer lag; the hub can't notice)
    churn             iso-churn edits its rules 30 times a minute (census swaps: new revisions)
    churn+dead-topic  both

The load: `--apps` healthy virtual apps (iso-h00, ...) with `--rules` rules each over the Epic table source, every rule
a census of `--census` patients from the generator's MRN00001-MRN00500 population and a message-type filter, one in ten
an expression rule; every app has its own Event Hub, perf-<name>, as real apps do). The special apps are iso-bad
(shares topic A), iso-broken (perf-iso-broken), iso-slow (perf-iso-slow), and iso-churn (topic B). Apps are seeded as
the registry owner through the registry's own functions (subscription_api.register, then as the app's role
set_destination and subscribe: the real trigger, RLS, quota, and cap; the warehouse compile is skipped, the API path
is the e2e's job), so no service principal is created. Each app's destination goes through set_destination
refuses a topic another app holds (DESTINATION_TAKEN); the platform may share one.

Measures, as the owner, per window: healthy delivery p50/p99/max from `read_kafka` on the healthy topics (the broker
timestamp minus the payload's source_ts), deduplicated by notificationId with the duplicates counted, twice: over
every notification, and `steady`, excluding EXCLUDE_AFTER_OPEN_S after each circuit opening (the batch that opens a
circuit waits PARK_S, so the next batch's records are that much older); the hub's phases from hub_progress; circuit
changes (app_delivery_log) and parked rows (pending) per app; FAILED rules (status); the largest gap between batches.
Caveat: on a table source, source_ts is the table's `_ingested_at` (the ingesting pipeline's clock, not a broker's), so
latencies compare one window with another, never with the silver path's absolute numbers.
"""

import argparse
import contextlib
import hashlib
import json
import random
import ssl
import subprocess
import sys
import threading
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))

from subscription_api.rules import parse  # noqa: E402

RESULTS = Path(__file__).resolve().parent / "results"  # gitignored
ENV = RESULTS / "env.json"
DATABASE = "databricks_postgres"
HUB, TIER = "edp_shared", "realtime"
POPULATION = 500  # the Epic generator's patients: MRN00001 ... MRN00500 (hl7rt.generators.epic_json)
MESSAGE_TYPES = ["ADT^A04", "ORU^R01", "ORM^O01", "MDM^T02"]
HEALTHY = "iso-h{:02d}"
BAD, BROKEN, SLOW, CHURN = "iso-bad", "iso-broken", "iso-slow", "iso-churn"
HUB_PREFIX = "perf-"  # every Event Hub the harness creates (and the only ones it may delete)
BROKEN_HUB, SLOW_HUB = "perf-iso-broken", "perf-iso-slow"  # the throwaway Event Hubs (hubs create|delete)
INJECTIONS = {
    "baseline": set(),
    "bad-rule": {"bad-rule"},
    "dead-topic": {"dead-topic"},
    "slow-consumer": {"slow-consumer"},
    "churn": {"churn"},
    "churn+dead-topic": {"churn", "dead-topic"},
}
EXPECTED_OPEN = {"dead-topic": {BROKEN}, "churn+dead-topic": {BROKEN}}  # apps whose circuit may open, per scenario
EXPECTED_FAILED = {"bad-rule": {BAD}}  # apps whose rules may be FAILED, per scenario
PARK_S = 2.0  # hl7rt.delivery.PARK_S: what one stuck destination may add to a batch
EXCLUDE_AFTER_OPEN_S = 3.0  # the batch after a circuit opening carries that wait: left out of `steady`
P99_FACTOR, P99_MARGIN_MS, GAP_BOUND_S = 1.2, 1000, 30.0  # the pass bars (the harness README, "Isolation harness")


# -- the load (pure) -------------------------------------------------------------------------------------------------
def app_key(principal: str) -> str:
    """The registry's key for a principal: the first 16 hex of sha256(lowercase principal), injective and short."""
    return hashlib.sha256(principal.strip().lower().encode()).hexdigest()[:16]


def app_role(principal: str) -> str:
    return f"app_{app_key(principal)}"


def census(app_i: int, rule_i: int, size: int) -> list[str]:
    """Rule (app_i, rule_i)'s patients: `size` IDs from the generator's population, deterministic per rule."""
    rng = random.Random(app_i * 1_000 + rule_i)
    return sorted(f"MRN{p:05d}" for p in rng.sample(range(1, POPULATION + 1), size))


def swap(patients: list[str], rng: random.Random) -> list[str]:
    """One admission and one discharge: a patient replaced by another from the population (the census stays sorted)."""
    out = set(patients)
    out.discard(rng.choice(patients))
    while len(out) < len(patients):
        out.add(f"MRN{rng.randint(1, POPULATION):05d}")
    return sorted(out)


def _list(values) -> str:
    return ", ".join("'" + v.replace("'", "''") + "'" for v in values)


def rule_sql(source: str, patients: list[str], rule_i: int) -> str:
    """A census rule: patient list and a message type (simple: matched on the driver, indexed on patient_id); every
    tenth rule reads the type through a function instead, so it runs as a Spark expression in the same read."""
    msg_type = MESSAGE_TYPES[rule_i % len(MESSAGE_TYPES)]
    if rule_i % 10 == 9:
        return (f"SELECT patient_id, msg_type, patient_facility FROM {source} "
                f"WHERE patient_id IN ({_list(patients)}) AND lower(msg_type) = '{msg_type.lower()}'")  # fmt: skip
    return (f"SELECT patient_id, msg_type, patient_point_of_care, visit_id FROM {source} "
            f"WHERE patient_id IN ({_list(patients)}) AND msg_type = '{msg_type}'")  # fmt: skip


def bad_rule_sql(source: str) -> str:
    """Compiles (Databricks casts strings to INT) and fails on every record (an MRN isn't a number; ANSI is on): the
    hub must fail it alone, on the expression path."""
    return f"SELECT patient_id, msg_type FROM {source} WHERE CAST(patient_id AS INT) > 0"


def rule_name(app: str, rule_i: int) -> str:
    return f"{app}-r{rule_i:02d}"


def rules_for(app: str, app_i: int, n: int, source: str, census_size: int, lists=None) -> dict[str, object]:
    """App `app`'s n rules: name -> parsed rule (canonical query, WHERE, fields), as the API would store them. `lists`
    overrides a rule's census (churn)."""
    schema = ".".join(source.split(".")[:2]) if source.count(".") == 2 else source
    name = source.split(".")[-1].lower()
    out = {}
    for i in range(n):
        patients = (lists or {}).get(i) or census(app_i, i, census_size)
        out[rule_name(app, i)] = parse(rule_sql(name, patients, i), {name}, schema)
    return out


def expected_rate(apps: int, rules: int, census_size: int, events_per_s: float) -> float:
    """Notifications a second the healthy load produces, roughly: each rule matches its share of patients and types."""
    return apps * rules * (census_size / POPULATION) * (1 / len(MESSAGE_TYPES)) * events_per_s


# -- the scenario clock (pure) ---------------------------------------------------------------------------------------
def windows(start: datetime, pre_min: float, injection_min: float, recovery_min: float) -> dict[str, tuple]:
    """Three windows back to back: the reference, the injection, and the recovery after it."""
    t1 = start + timedelta(minutes=pre_min)
    t2 = t1 + timedelta(minutes=injection_min)
    return {"pre": (start, t1), "injection": (t1, t2), "recovery": (t2, t2 + timedelta(minutes=recovery_min))}


def iso(t: datetime) -> str:
    return t.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_iso(s: str) -> datetime:
    return datetime.fromisoformat(s.replace("Z", "+00:00")).astimezone(UTC)


# -- SQL text (pure) -------------------------------------------------------------------------------------------------
def delivery_sql(namespace: str, credential: str, topics: list[str], frm: datetime, to: datetime,
                 exclude: list[tuple[datetime, datetime]] = ()) -> str:  # fmt: skip
    """Delivery on `topics` over the window, on a warehouse: the broker timestamp minus the payload's source_ts, p50/p99
    /max over every notification and over the `steady` ones (outside `exclude`), duplicates by notificationId, and
    order violations (source_ts going back within a partition: a replay out of order)."""

    def ts(t):
        return f"TIMESTAMP '{t.astimezone(UTC).strftime('%Y-%m-%d %H:%M:%S')}'"

    steady = " AND ".join(f"NOT (delivered_at >= {ts(a)} AND delivered_at < {ts(b)})" for a, b in exclude) or "true"
    ms = lambda col: f"percentile({col}, 0.5), percentile({col}, 0.99), max({col})"  # noqa: E731
    return f"""
WITH n AS (
  SELECT timestamp AS delivered_at, partition, offset,
         get_json_object(CAST(value AS STRING), '$.notificationId') AS nid,
         to_timestamp(get_json_object(CAST(value AS STRING), '$.source_ts')) AS source_ts
  FROM read_kafka(
    bootstrapServers => '{namespace}.servicebus.windows.net:9093',
    subscribe => '{",".join(topics)}',
    serviceCredential => '{credential}',
    startingTimestamp => '{int(frm.timestamp() * 1000)}',
    endingTimestamp => '{int(to.timestamp() * 1000)}')
  WHERE timestamp >= {ts(frm)} AND timestamp < {ts(to)}
), m AS (
  SELECT nid, unix_millis(delivered_at) - unix_millis(source_ts) AS ms, ({steady}) AS steady,
         CASE WHEN source_ts < lag(source_ts) OVER (PARTITION BY partition ORDER BY offset) THEN 1 ELSE 0 END AS back
  FROM n
)
SELECT count(*) AS notifications, count(DISTINCT nid) AS unique_notifications,
       {ms("ms")},
       count(CASE WHEN steady THEN 1 END) AS steady_notifications,
       {ms("CASE WHEN steady THEN ms END")},
       sum(back) AS order_violations
FROM m
"""


def uniqueness_sql(table: str, column: str, hours: float = 1.0) -> str:
    """Rows minus distinct `column` over the last `hours` of the table: the hub's offset comes from it, so it must be
    unique."""
    q = ".".join(f"`{p}`" for p in table.split("."))
    return (f"SELECT count(*) AS rows, count(*) - count(DISTINCT `{column}`) AS repeats FROM {q} "
            f"WHERE _ingested_at > current_timestamp() - INTERVAL {int(hours * 60)} MINUTES")  # fmt: skip


PROGRESS_SQL = """
SELECT count(*), coalesce(sum(rows), 0), coalesce(sum(delivered), 0), coalesce(sum(parked), 0),
       {phases}
FROM subscription_registry.hub_progress WHERE hub = :h AND tier = :tier AND at >= :f AND at < :t
"""
PHASES = ("collect_ms", "match_ms", "bind_ms", "deliver_ms", "status_ms", "age_ms")
GAP_SQL = """
SELECT coalesce(max(extract(epoch FROM gap)), 0) FROM (
  SELECT at - lag(at) OVER (PARTITION BY source ORDER BY at) AS gap FROM subscription_registry.hub_progress
  WHERE hub = :h AND tier = :tier AND at >= :f AND at < :t) g
"""
DELIVERY_LOG_SQL = """
SELECT app, state, count(*), min(at) FROM subscription_registry.app_delivery_log
WHERE hub = :h AND at >= :f AND at < :t GROUP BY app, state ORDER BY app, state
"""
OPENINGS_SQL = """
SELECT at FROM subscription_registry.app_delivery_log WHERE hub = :h AND state = 'OPEN' AND at >= :f AND at < :t
ORDER BY at
"""
PENDING_SQL = "SELECT app, count(*) FROM subscription_registry.pending WHERE hub = :h GROUP BY app ORDER BY app"
FAILED_SQL = """
SELECT s.owner, s.name, st.error FROM subscription_registry.status st
JOIN subscription_registry.subscriptions s USING (subscription_id) WHERE st.hub = :h AND st.state = 'FAILED'
ORDER BY s.owner, s.name
"""


def progress_sql() -> str:
    phases = ", ".join(
        f"percentile_cont(0.5) WITHIN GROUP (ORDER BY {p}), percentile_cont(0.99) WITHIN GROUP (ORDER BY {p}), max({p})"
        for p in PHASES
    )
    return PROGRESS_SQL.format(phases=phases)


# -- the verdict (pure) ----------------------------------------------------------------------------------------------
def verdict(scenario: str, baseline: dict, injection: dict, recovery: dict | None, apps: dict) -> list[dict]:
    """The pass criteria over one run's measurements (measure()): `baseline` is the reference window, `injection` the
    one with the fault, `recovery` the one after it. `apps`: role -> name. Each criterion: name, baseline, injection,
    bar, pass (None: not applicable to this scenario)."""

    def name(role):
        return apps.get(role, role)

    may_open, may_fail = EXPECTED_OPEN.get(scenario, set()), EXPECTED_FAILED.get(scenario, set())
    out = []

    b, i = baseline["healthy"], injection["healthy"]
    bar = round(b["p99_ms"] * P99_FACTOR + P99_MARGIN_MS) if b.get("p99_ms") is not None else None
    ok = bar is not None and i.get("steady_p99_ms") is not None and i["steady_p99_ms"] <= bar
    out.append({"criterion": "healthy delivery p99 (steady)", "baseline": b.get("p99_ms"),
                "injection": i.get("steady_p99_ms"), "bar": f"<= {bar} ms (x{P99_FACTOR} + {P99_MARGIN_MS} ms)",
                "pass": ok})  # fmt: skip
    out.append({"criterion": "healthy delivery p99 (every notification)", "baseline": b.get("p99_ms"),
                "injection": i.get("p99_ms"), "bar": "reported", "pass": None})  # fmt: skip

    dups = [w["healthy"].get("duplicates", 0) for w in (injection, recovery) if w]
    out.append({"criterion": "healthy duplicates (notificationId)", "baseline": b.get("duplicates", 0),
                "injection": sum(dups), "bar": "= 0", "pass": sum(dups) == 0})  # fmt: skip

    def opened(*ws):
        return {name(app) for w in ws if w for app, states in w.get("delivery_log", {}).items()
                if any(s in ("OPEN", "DRAINING") for s in states)}  # fmt: skip

    out.append({"criterion": "circuits opened", "baseline": sorted(opened(baseline)),
                "injection": sorted(opened(injection, recovery)), "bar": f"subset of {sorted(may_open)}",
                "pass": opened(injection, recovery) <= may_open})  # fmt: skip

    parked = {name(a) for a, n in injection.get("pending", {}).items() if n}
    out.append({"criterion": "apps with parked rows at the end of the injection", "baseline": sorted(
        name(a) for a, n in baseline.get("pending", {}).items() if n), "injection": sorted(parked),
        "bar": f"subset of {sorted(may_open)}", "pass": parked <= may_open})  # fmt: skip
    if recovery is not None:
        left = {name(a): n for a, n in recovery.get("pending", {}).items() if n}
        out.append({"criterion": "parked rows left after the recovery", "baseline": None, "injection": left,
                    "bar": "none", "pass": not left})  # fmt: skip

    failed = {name(f["owner"]) for w in (injection, recovery) if w for f in w.get("failed", [])}
    out.append({"criterion": "apps with FAILED rules", "baseline": sorted(name(f["owner"]) for f in baseline.get(
        "failed", [])), "injection": sorted(failed), "bar": f"= {sorted(may_fail)}" if may_fail else "none",
        "pass": failed == may_fail})  # the injected bad rule must fail, and nothing else may  # fmt: skip

    gap = injection.get("progress", {}).get("largest_gap_s")
    out.append({"criterion": "largest gap between batches", "baseline": baseline.get("progress", {}).get(
        "largest_gap_s"), "injection": gap, "bar": f"<= {GAP_BOUND_S:g} s",
        "pass": gap is not None and gap <= GAP_BOUND_S})  # fmt: skip

    if may_open and recovery is not None:
        # Drained once and completely: 0 duplicates, nothing left parked. source_ts order on the topic isn't the
        # production order (healthy topics show a few regressions per window, hundreds under churn: rows within a
        # batch aren't time-sorted), so the broken topic's regressions are reported next to the healthy topics', not
        # judged; the drainer's seq order is proven in tests/test_delivery.py.
        br, hv = recovery.get("broken") or {}, (recovery.get("healthy") or {}).get("order_violations")
        once = br.get("duplicates") == 0 and not left.get(BROKEN)
        out.append({"criterion": f"{BROKEN}'s parked rows drained once, completely", "baseline": None,
                    "injection": {**{k: br.get(k) for k in ("notifications", "duplicates", "order_violations")},
                                  "healthy_order_violations": hv},
                    "bar": "0 duplicates, nothing left parked (source_ts regressions reported)",
                    "pass": bool(once)})  # fmt: skip
    return out


def markdown(rows: list[dict]) -> str:
    out = ["| Criterion | Baseline | Injection | Bar | Verdict |", "|---|---|---|---|---|"]
    for r in rows:
        v = "n/a" if r["pass"] is None else ("PASS" if r["pass"] else "FAIL")
        out.append(f"| {r['criterion']} | {r['baseline']} | {r['injection']} | {r['bar']} | {v} |")
    return "\n".join(out)


def passed(rows: list[dict]) -> bool:
    return all(r["pass"] is not False for r in rows)


# -- I/O: the registry, as the owner --------------------------------------------------------------------------------
class Registry:
    """The registry as the owner, acting as each virtual app with SET LOCAL ROLE (Postgres 16+: SET on the role is
    granted here and revoked at close)."""

    def __init__(self, env: dict):
        from databricks.sdk import WorkspaceClient

        self.w = WorkspaceClient()  # DATABRICKS_HOST + DATABRICKS_AUTH_TYPE=azure-cli, as make sets them
        self.endpoint = f"projects/{env['project']}/branches/production/endpoints/primary"
        self.me = self.w.current_user.me().user_name
        self.db = self._connect()
        self.granted: set[str] = set()

    def _connect(self):
        import pg8000.native

        return pg8000.native.Connection(
            self.me, host=self.w.postgres.get_endpoint(name=self.endpoint).status.hosts.host, database=DATABASE,
            password=self.w.postgres.generate_database_credential(endpoint=self.endpoint).token,
            ssl_context=ssl.create_default_context(),
        )  # fmt: skip

    def query(self, sql: str, **params):
        """A read outside any transaction. Lakebase drops idle connections (and a sleeping laptop drops them all): a
        network error reopens the connection and asks once more, as the hub's client does."""
        from pg8000.exceptions import InterfaceError

        try:
            return self.db.run(sql, **params)
        except InterfaceError:
            self.db = self._connect()
            return self.db.run(sql, **params)

    def register(self, principal: str, quota: int) -> str:
        """The app's role and row, as the API's first contact does (subscription_api.register, SECURITY DEFINER)."""
        self.db.run("SELECT subscription_api.register(:p, :q)", p=principal, q=quota)
        role = app_role(principal)
        self._grant(role)
        return role

    def _grant(self, role: str):
        if role not in self.granted:
            self.db.run(f'GRANT "{role}" TO "{self.me}" WITH SET TRUE')
            self.granted.add(role)

    def destination(self, role: str, topic: str, credential: str | None, shared: bool):
        """Where the app's notifications go. Its own topic through set_destination, as the app (DESTINATION_TAKEN if
        another holds it); a topic shared with other virtual apps directly, as the platform may."""
        if shared:
            self.db.run("UPDATE subscription_registry.apps SET destination_topic = :t, eventhubs_credential = :c "
                        "WHERE app_role = :r", t=topic, c=credential, r=role)  # fmt: skip
            return
        self.db.run("BEGIN")
        try:
            self.db.run(f'SET LOCAL ROLE "{role}"')
            self.db.run("SELECT subscription_api.set_destination(:t, :c)", t=topic, c=credential)
            self.db.run("COMMIT")
        except Exception:
            self.db.run("ROLLBACK")
            raise

    def put(self, role: str, rules: dict):
        """Register or revise rules as the app (named notation: subscribe keeps its defaults for the rest)."""
        self._grant(role)
        self.db.run("BEGIN")
        self.db.run(f'SET LOCAL ROLE "{role}"')
        for name, r in rules.items():
            self.db.run("SELECT subscription_api.subscribe(p_name => :n, p_source => :s, p_query => :q, "
                        "p_where => :w, p_fields => CAST(:f AS text[]))",
                        n=name, s=r.source, q=r.query, w=r.where, f=list(r.fields))  # fmt: skip
        self.db.run("COMMIT")

    def cancel(self, role: str, names: list[str] | None = None) -> int:
        self._grant(role)
        self.db.run("BEGIN")
        self.db.run(f'SET LOCAL ROLE "{role}"')
        if names is None:
            names = [n for (n,) in self.db.run("SELECT name FROM subscription_registry.subscriptions "
                                               "WHERE owner = current_user AND enabled")]  # fmt: skip
        for n in names:
            self.db.run("SELECT subscription_api.unsubscribe(:n)", n=n)
        self.db.run("COMMIT")
        return len(names)

    def remove(self, role: str):
        """Drop the virtual app: its rows and its role (after cancel, once the hub reported them CANCELLED)."""
        self.db.run("DELETE FROM subscription_registry.subscriptions WHERE owner = :r", r=role)
        self.db.run("DELETE FROM subscription_registry.apps WHERE app_role = :r", r=role)
        if self.db.run("SELECT 1 FROM pg_roles WHERE rolname = :r", r=role):
            self.db.run(f'REVOKE "{role}" FROM "{self.me}"')
            self.db.run(f'DROP ROLE "{role}"')
        self.granted.discard(role)

    def states(self, roles: list[str]):
        return self.query(
            "SELECT s.owner, CASE WHEN st.revision = s.revision THEN st.state WHEN s.enabled THEN 'PENDING' ELSE "
            "'CANCELLING' END AS state, count(*) FROM subscription_registry.subscriptions s LEFT JOIN "
            "subscription_registry.status st ON st.subscription_id = s.subscription_id AND st.hub = :h "
            "WHERE s.owner = ANY(CAST(:r AS text[])) GROUP BY 1, 2 ORDER BY 1, 2", h=HUB, r=roles,
        )  # fmt: skip

    def hub_alive(self, source: str):
        return self.db.run("SELECT source, seconds_since_last_batch, rules FROM subscription_monitor.hub "
                           "WHERE hub = :h AND tier = :tier AND source = :s", h=HUB, tier=TIER, s=source)  # fmt: skip

    def headroom(self) -> tuple[int, int]:
        ((enabled,),) = self.db.run("SELECT subscription_registry.enabled_rules(:h, :tier)", h=HUB, tier=TIER)
        ((cap,),) = self.db.run("SELECT subscription_registry.rule_cap(:h)", h=HUB)
        return int(enabled), int(cap)

    def measure(self, frm: datetime, to: datetime) -> dict:
        """The hub's side of a window: hub_progress phases and totals, the largest gap between batches, circuit changes
        and openings, parked rows now, and FAILED rules now."""
        win = {"h": HUB, "tier": TIER, "f": frm, "t": to}
        row = self.query(progress_sql(), **win)[0]
        progress = {"batches": int(row[0]), "rows": int(row[1]), "delivered": int(row[2]), "parked": int(row[3]),
                    "phases": {}}  # fmt: skip
        for k, p in enumerate(PHASES):
            p50, p99, mx = row[4 + 3 * k : 7 + 3 * k]
            progress["phases"][p] = {"p50": _num(p50), "p99": _num(p99), "max": _num(mx)}
        progress["largest_gap_s"] = _num(self.query(GAP_SQL, **win)[0][0])
        log: dict[str, dict[str, int]] = {}
        for app, state, n, _ in self.query(DELIVERY_LOG_SQL, h=HUB, f=frm, t=to):
            log.setdefault(app, {})[state] = int(n)
        return {
            "progress": progress,
            "delivery_log": log,
            "openings": [iso(at) for (at,) in self.query(OPENINGS_SQL, h=HUB, f=frm, t=to)],
            "pending": {app: int(n) for app, n in self.query(PENDING_SQL, h=HUB)},
            "failed": [{"owner": o, "name": n, "error": (e or "")[:200]} for o, n, e in self.query(FAILED_SQL, h=HUB)],
        }

    def close(self):
        for role in list(self.granted):
            if self.query("SELECT 1 FROM pg_roles WHERE rolname = :r", r=role):
                self.query(f'REVOKE "{role}" FROM "{self.me}"')
        with contextlib.suppress(Exception):  # already gone (Lakebase closed it, or the laptop slept)
            self.db.close()


def _num(x):
    return None if x is None else round(float(x), 1)


# -- I/O: the warehouse ----------------------------------------------------------------------------------------------
class Warehouse:
    def __init__(self, w, name: str):
        self.w = w
        self.id = next((x.id for x in w.warehouses.list() if x.name == name), None)
        if not self.id:
            sys.exit(f"error: no SQL warehouse named {name!r}")

    def query(self, statement: str) -> list[list]:
        r = self.w.statement_execution.execute_statement(warehouse_id=self.id, statement=statement, wait_timeout="50s")
        while r.status.state.value in ("PENDING", "RUNNING"):
            time.sleep(2)
            r = self.w.statement_execution.get_statement(r.statement_id)
        if r.status.state.value != "SUCCEEDED":
            raise RuntimeError(f"{statement[:60]}...: {r.status.error.message if r.status.error else r.status.state}")
        return r.result.data_array or []

    def delivery(self, env: dict, topics: list[str], frm: datetime, to: datetime, exclude) -> dict | None:
        """One topic set's delivery over the window (delivery_sql); None when the topic can't be read (deleted)."""
        try:
            (row,) = self.query(delivery_sql(env["namespace"], env["credential"], topics, frm, to, exclude))
        except RuntimeError as e:
            print(f"warning     {','.join(topics)}: {str(e)[:160]}", file=sys.stderr)
            return None
        n, uniq = int(row[0]), int(row[1])
        return {
            "topics": topics, "notifications": n, "unique": uniq, "duplicates": n - uniq,
            "p50_ms": _num(row[2]), "p99_ms": _num(row[3]), "max_ms": _num(row[4]),
            "steady_notifications": int(row[5]),
            "steady_p50_ms": _num(row[6]), "steady_p99_ms": _num(row[7]), "steady_max_ms": _num(row[8]),
            "order_violations": int(row[9] or 0),
        }  # fmt: skip


# -- I/O: Azure (the throwaway hubs) ---------------------------------------------------------------------------------
class Az:
    def __init__(self, env: dict, yes: bool):
        self.ns, self.rg, self.yes = env["namespace"], env["resource_group"], yes

    def _run(self, *args, check=True):
        cmd = ["az", "eventhubs", "eventhub", *args, "--namespace-name", self.ns, "--resource-group", self.rg]
        r = subprocess.run(cmd, capture_output=True, text=True)
        if check and r.returncode != 0:
            sys.exit(f"error: {' '.join(cmd[:4])}: {r.stderr.strip()[:300]}")
        return r

    def exists(self, hub: str) -> bool:
        return self._run("show", "--name", hub, check=False).returncode == 0

    def partitions(self, hub: str) -> int | None:
        r = self._run("show", "--name", hub, check=False)
        return json.loads(r.stdout).get("partitionCount") if r.returncode == 0 else None

    def create(self, hub: str, partitions: int = 2):
        if self.exists(hub):
            print(f"ok          hub {hub} exists")
            return
        confirm(f"create Event Hub {hub} in {self.ns}", self.yes)
        self._run("create", "--name", hub, "--partition-count", str(partitions))
        print(f"created     hub {hub} ({partitions} partitions)")

    def delete(self, hub: str):
        if not self.exists(hub):
            print(f"ok          hub {hub} is already gone")
            return
        confirm(f"delete Event Hub {hub} in {self.ns} (its data is dropped)", self.yes)
        self._run("delete", "--name", hub)
        print(f"deleted     hub {hub}")


def confirm(what: str, yes: bool):
    if yes:
        return
    if input(f"{what}? [y/N] ").strip().lower() not in ("y", "yes"):
        sys.exit("aborted")


# -- I/O: the injections that run for the window ----------------------------------------------------------------------
class SlowConsumer(threading.Thread):
    """Reads a topic with a sleep per message, as a subscriber that can't keep up would (consumer lag: the hub produces
    regardless). OAUTHBEARER with a token from the given UC service credential, as the Python example does."""

    def __init__(self, w, env: dict, topic: str, credential: str, sleep_s: float, stop: threading.Event):
        super().__init__(daemon=True, name="slow-consumer")
        self.w, self.ns, self.topic, self.credential = w, env["namespace"], topic, credential
        self.sleep_s, self.stop, self.consumed = sleep_s, stop, 0

    def _token(self, _config):
        from databricks.sdk.service.catalog import GenerateTemporaryServiceCredentialAzureOptions

        c = self.w.credentials.generate_temporary_service_credential(
            credential_name=self.credential,
            azure_options=GenerateTemporaryServiceCredentialAzureOptions(
                resources=[f"https://{self.ns}.servicebus.windows.net/.default"]),
        )  # fmt: skip
        return c.azure_aad.aad_token, c.expiration_time / 1000

    def run(self):
        from confluent_kafka import Consumer

        c = Consumer({
            "bootstrap.servers": f"{self.ns}.servicebus.windows.net:9093", "security.protocol": "SASL_SSL",
            "sasl.mechanism": "OAUTHBEARER", "oauth_cb": self._token, "group.id": f"{SLOW}-{int(time.time())}",
            "auto.offset.reset": "latest", "enable.auto.commit": True, "session.timeout.ms": 30_000,
            "metadata.max.age.ms": 180_000, "connections.max.idle.ms": 180_000, "socket.keepalive.enable": True,
            "log_level": 3,
        })  # fmt: skip
        c.subscribe([self.topic])
        try:
            while not self.stop.is_set():
                m = c.poll(1.0)
                if m is None or m.error():
                    continue
                self.consumed += 1
                time.sleep(self.sleep_s)
        finally:
            c.close()


class Churn(threading.Thread):
    """Edits an app's census rules at a steady rate: each edit swaps one patient of one rule and re-registers it (a new
    revision of that rule, nothing else)."""

    def __init__(self, reg: Registry, role: str, app: str, app_i: int, n_rules: int, source: str, census_size: int,
                 per_minute: float, stop: threading.Event):  # fmt: skip
        super().__init__(daemon=True, name="churn")
        self.reg, self.role, self.app, self.app_i, self.n, self.source = reg, role, app, app_i, n_rules, source
        self.census_size, self.per_minute, self.stop, self.edits = census_size, per_minute, stop, 0
        self.lists: dict[int, list[str]] = {}

    def run(self):
        rng = random.Random(7)
        while not self.stop.is_set():
            t = time.monotonic()
            i = rng.randrange(self.n)
            self.lists[i] = swap(self.lists.get(i) or census(self.app_i, i, self.census_size), rng)
            rules = rules_for(self.app, self.app_i, self.n, self.source, self.census_size, self.lists)
            self.reg.put(self.role, {rule_name(self.app, i): rules[rule_name(self.app, i)]})
            self.edits += 1
            self.stop.wait(max(0.0, 60 / self.per_minute - (time.monotonic() - t)))


# -- the commands ------------------------------------------------------------------------------------------------------
ENV_FLAGS = ("table", "warehouse", "namespace", "resource_group", "credential", "project")


def load_env(a) -> dict:
    env = json.loads(ENV.read_text()) if ENV.exists() else {}
    for k in ENV_FLAGS:
        if getattr(a, k, None):
            env[k] = getattr(a, k)
    missing = [k for k in ENV_FLAGS if not env.get(k)]
    if missing:
        sys.exit(f"error: missing --{' --'.join(m.replace('_', '-') for m in missing)} (or results/env.json)")
    env["source"] = env["table"].split(".")[-1].lower()
    return env


def save(path: Path, data: dict):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=2, default=str) + "\n")
    print(f"wrote       {path.relative_to(ROOT) if path.is_relative_to(ROOT) else path}")


def app_list(n_apps: int, env: dict | None = None) -> list[dict]:
    """Every virtual app: name, principal, role, and its own topic (perf-<name>), as each real app has its own. Sharing
    two topics among the healthy apps was cheaper but confounded the verdict: a 2 s Event Hubs stall on one topic
    parked every app on it, which looked like the scenario's doing (dev, 2026-11-29)."""
    apps = [{"name": HEALTHY.format(i), "index": i} for i in range(n_apps)]
    apps += [{"name": BAD, "index": n_apps}, {"name": BROKEN, "index": n_apps + 1}, {"name": SLOW, "index": n_apps + 2},
             {"name": CHURN, "index": n_apps + 3}]  # fmt: skip
    for x in apps:
        x["topic"], x["shared"] = f"{HUB_PREFIX}{x['name']}", False
    for x in apps:
        x["principal"] = f"perf-{x['name']}"  # a virtual principal: no service principal exists for it
        x["role"] = app_role(x["principal"])
    return apps


def preflight(a):
    from databricks.sdk import WorkspaceClient

    env = load_env(a)
    save(ENV, {k: env[k] for k in ENV_FLAGS})
    reg, w = Registry(env), WorkspaceClient()
    try:
        beat = reg.hub_alive(env["source"])
        print(f"{'ok' if beat and beat[0][1] < 60 else 'FAIL':<11} hub {HUB} on {env['source']}: "
              f"{beat[0][1] if beat else 'no heartbeat'} s since its last batch")  # fmt: skip
        enabled, cap = reg.headroom()
        need = a.apps * a.rules + a.rules + 2  # the healthy apps, iso-churn's, iso-broken's and iso-slow's rules
        print(f"{'ok' if enabled + need <= cap else 'FAIL':<11} rule cap: {enabled} enabled + {need} to seed <= {cap}")
        rows, repeats = Warehouse(w, env["warehouse"]).query(uniqueness_sql(env["table"], a.offset_column))[0]
        print(f"{'ok' if int(repeats) == 0 else 'FAIL':<11} {a.offset_column} unique over the last hour of "
              f"{env['table']}: {repeats} repeats in {rows} rows")  # fmt: skip
        az = Az(env, True)
        for hub in [x["topic"] for x in app_list(a.apps if getattr(a, "apps", None) else 40)]:
            print(f"info        hub {hub}: {az.partitions(hub) or 'missing'} partitions")
        print(f"info        expected healthy load at 50 events/s: ~{expected_rate(a.apps, a.rules, a.census, 50):.0f} "
              f"notifications/s over {a.apps} apps x {a.rules} rules")  # fmt: skip
    finally:
        reg.close()


def provision(a):
    env = load_env(a)
    apps = app_list(a.apps, env)
    reg = Registry(env)
    try:
        started = time.monotonic()
        for x in apps:
            reg.register(x["principal"], a.quota)
            # virtual apps never read their topic: the platform's credential stands in (set_destination needs one)
            reg.destination(x["role"], x["topic"], env["credential"], x["shared"])
        print(f"registered  {len(apps)} virtual apps in {time.monotonic() - started:.0f} s")
        started, n = time.monotonic(), 0
        for x in apps:
            # iso-bad's only rule is the injection; iso-broken and iso-slow need one rule each to have deliveries
            count = 0 if x["name"] == BAD else 1 if x["name"] in (BROKEN, SLOW) else a.rules
            if count:
                reg.put(x["role"], rules_for(x["name"], x["index"], count, env["source"], a.census))
                n += count
        print(f"seeded      {n} rules in {time.monotonic() - started:.0f} s")
        save(RESULTS / "provision.json", {"apps": apps, "rules": a.rules, "census": a.census, "quota": a.quota})
        print("status     ", reg.states([x["role"] for x in apps]))
    finally:
        reg.close()


def provisioned() -> dict:
    p = RESULTS / "provision.json"
    if not p.exists():
        sys.exit("error: nothing provisioned (isolation.py provision)")
    return json.loads(p.read_text())


def measure(env: dict, reg: Registry, wh: Warehouse, frm: datetime, to: datetime) -> dict:
    out = {"window": {"from": iso(frm), "to": iso(to)}, **reg.measure(frm, to)}
    exclude = [(parse_iso(t), parse_iso(t) + timedelta(seconds=EXCLUDE_AFTER_OPEN_S)) for t in out["openings"]]
    healthy = [x["topic"] for x in provisioned()["apps"] if x["name"].startswith(HEALTHY[: HEALTHY.index("{")])]
    out["healthy"] = wh.delivery(env, healthy, frm, to, exclude) or {}
    out["broken"] = wh.delivery(env, [BROKEN_HUB], frm, to, [])
    out["caveat"] = ("source_ts is the table's _ingested_at (the ingesting pipeline's clock): compare windows with "
                     "each other, not with absolute silver-path latencies")  # fmt: skip
    return out


def measure_cmd(a):
    from databricks.sdk import WorkspaceClient

    env = load_env(a)
    reg = Registry(env)
    try:
        m = measure(env, reg, Warehouse(WorkspaceClient(), env["warehouse"]), parse_iso(a.frm), parse_iso(a.to))
    finally:
        reg.close()
    print(json.dumps(m, indent=2, default=str))
    if a.out:
        save(Path(a.out), m)


def wait_until(t: datetime, what: str):
    left = (t - datetime.now(UTC)).total_seconds()
    if left > 0:
        print(f"waiting     {left / 60:.1f} min for the {what} window to end ({iso(t)})", flush=True)
        time.sleep(left)


def run(a):
    from databricks.sdk import WorkspaceClient

    env, prov = load_env(a), provisioned()
    inject = INJECTIONS[a.scenario]
    apps = {x["name"]: x for x in prov["apps"]}
    reg, w = Registry(env), WorkspaceClient()
    az = Az(env, a.yes)
    if "slow-consumer" in inject and not a.consumer_credential:
        sys.exit("error: slow-consumer needs --consumer-credential (a UC service credential with Receiver on "
                 f"{SLOW_HUB})")  # fmt: skip
    win = windows(datetime.now(UTC), a.pre, a.injection, a.recovery)
    result = {"scenario": a.scenario, "injections": sorted(inject),
              "windows": {k: {"from": iso(f), "to": iso(t)} for k, (f, t) in win.items()}}  # fmt: skip
    print(f"scenario    {a.scenario}: {result['windows']}")
    stop, threads = threading.Event(), []
    try:
        wait_until(win["pre"][1], "pre")
        if "bad-rule" in inject:
            bad = parse(bad_rule_sql(env["source"]), {env["source"]}, env["table"].rsplit(".", 1)[0])
            reg.put(apps[BAD]["role"], {rule_name(BAD, 99): bad})
            print(f"injected    {BAD}: {bad.query}")
        if "dead-topic" in inject:
            az.delete(BROKEN_HUB)
        if "slow-consumer" in inject:
            threads.append(SlowConsumer(w, env, SLOW_HUB, a.consumer_credential, a.slow_sleep, stop))
        if "churn" in inject:
            threads.append(Churn(reg, apps[CHURN]["role"], CHURN, apps[CHURN]["index"], prov["rules"], env["source"],
                                 prov["census"], a.edits_per_minute, stop))  # fmt: skip
        for t in threads:
            t.start()
        wait_until(win["injection"][1], "injection")
        stop.set()
        for t in threads:
            t.join(30)
            result[t.name] = getattr(t, "consumed", None) if t.name == "slow-consumer" else getattr(t, "edits", None)
        wh = Warehouse(w, env["warehouse"])
        for k in ("pre", "injection"):  # measured before anything heals: FAILED rules and parked rows are still there
            result[k] = measure(env, reg, wh, *win[k])
        if "bad-rule" in inject:
            reg.cancel(apps[BAD]["role"], [rule_name(BAD, 99)])
        if "dead-topic" in inject:
            az.create(BROKEN_HUB)
        wait_until(win["recovery"][1], "recovery")
        result["recovery"] = measure(env, reg, wh, *win["recovery"])
    finally:
        stop.set()
        reg.close()
    result["verdict"] = verdict(a.scenario, result["pre"], result["injection"], result["recovery"], apps_by_role(prov))
    save(RESULTS / f"{a.scenario}.json", result)
    print(markdown(result["verdict"]))
    sys.exit(0 if passed(result["verdict"]) else 1)


def apps_by_role(prov: dict) -> dict:
    return {x["role"]: x["name"] for x in prov["apps"]}


def verdict_cmd(a):
    result = json.loads((RESULTS / f"{a.scenario}.json").read_text())
    baseline = json.loads(Path(a.baseline).read_text())["injection"] if a.baseline else result["pre"]
    rows = verdict(a.scenario, baseline, result["injection"], result.get("recovery"), apps_by_role(provisioned()))
    print(markdown(rows))
    sys.exit(0 if passed(rows) else 1)


def own_hubs(apps: list[dict]) -> list[str]:
    """The Event Hubs the harness itself created: `perf-*`, not shared. Only those may be deleted. An earlier teardown
    deleted every topic in its provision record, and the record's healthy apps then pointed at the dev demo's two
    subscriber hubs (shared), which it dropped (dev, 2026-11-29): the hub's producers kept the deleted topics in their
    caches and every connection churned for hours."""
    return sorted({x["topic"] for x in apps if x["topic"].startswith(HUB_PREFIX) and not x.get("shared")})


def teardown(a):
    env, prov = load_env(a), provisioned()
    hubs_to_delete = own_hubs(prov["apps"])
    kept = sorted({x["topic"] for x in prov["apps"]} - set(hubs_to_delete))
    confirm(f"cancel every rule of {len(prov['apps'])} virtual apps, drop their rows and roles, and delete the "
            f"{len(hubs_to_delete)} Event Hubs the harness created" + (f" (kept, not ours: {kept})" if kept else ""),
            a.yes)  # fmt: skip
    reg = Registry(env)
    try:
        n = sum(reg.cancel(x["role"]) for x in prov["apps"])
        print(f"cancelled   {n} rules")
        for x in prov["apps"]:
            reg.remove(x["role"])
        print(f"removed     {len(prov['apps'])} virtual apps")
    finally:
        reg.close()
    az = Az(env, True)
    for hub in hubs_to_delete:
        az.delete(hub)
    for hub in kept:
        print(f"kept        hub {hub} (not created by the harness)")
    (RESULTS / "provision.json").unlink()


def hubs(a):
    """Every virtual app's Event Hub (2 partitions each; Premium bills per PU, so they cost nothing extra)."""
    env = load_env(a)
    az = Az(env, a.yes)
    for x in app_list(a.apps):
        az.create(x["topic"]) if a.action == "create" else az.delete(x["topic"])


def parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--table", help="the Epic Delta table rules subscribe to (<catalog>.<schema>.<table>)")
    common.add_argument("--warehouse", help="SQL warehouse name, for read_kafka and the table checks")
    common.add_argument("--namespace", help="Event Hubs namespace name")
    common.add_argument("--resource-group", dest="resource_group", help="its Azure resource group")
    common.add_argument("--credential", help="the hub's UC service credential (Sender; read_kafka reads with it)")
    common.add_argument("--project", help="the registry's Lakebase project (default hl7-subscriptions)")
    common.add_argument("--yes", action="store_true", help="don't prompt before creating or deleting anything")
    sub = p.add_subparsers(dest="command", required=True)
    s = sub.add_parser("preflight", parents=[common], help="the hub is alive, the cap has room, msg_id is unique")
    s.add_argument("--apps", type=int, default=40)
    s.add_argument("--rules", type=int, default=40)
    s.add_argument("--census", type=int, default=5)
    s.add_argument("--offset-column", dest="offset_column", default="msg_id")
    s.set_defaults(fn=preflight)
    s = sub.add_parser("hubs", parents=[common], help="create or delete the virtual apps' Event Hubs")
    s.add_argument("action", choices=["create", "delete"])
    s.add_argument("--apps", type=int, default=40, help="healthy apps (one hub each)")
    s.set_defaults(fn=hubs)
    s = sub.add_parser("provision", parents=[common], help="seed the virtual apps and their rules")
    s.add_argument("--apps", type=int, default=40, help="healthy apps")
    s.add_argument("--rules", type=int, default=40, help="rules per healthy app (and iso-churn)")
    s.add_argument("--census", type=int, default=5, help="patients per rule, of the 500")
    s.add_argument("--quota", type=int, default=200, help="each app's max_enabled_rules")
    s.set_defaults(fn=provision)
    s = sub.add_parser("run", parents=[common], help="a scenario: pre, injection, recovery; measure; verdict")
    s.add_argument("scenario", choices=sorted(INJECTIONS))
    s.add_argument("--pre", type=float, default=10, help="minutes")
    s.add_argument("--injection", type=float, default=10, help="minutes")
    s.add_argument("--recovery", type=float, default=10, help="minutes")
    s.add_argument("--consumer-credential", dest="consumer_credential",
                   help=f"slow-consumer: a UC service credential with Receiver on {SLOW_HUB}")  # fmt: skip
    s.add_argument("--slow-sleep", dest="slow_sleep", type=float, default=1.0, help="seconds per consumed message")
    s.add_argument("--edits-per-minute", dest="edits_per_minute", type=float, default=30)
    s.set_defaults(fn=run)
    s = sub.add_parser("measure", parents=[common], help="measure one window")
    s.add_argument("--from", dest="frm", required=True, help="ISO 8601, e.g. 2026-11-30T14:00:00Z")
    s.add_argument("--to", required=True)
    s.add_argument("--out", help="write the JSON here too")
    s.set_defaults(fn=measure_cmd)
    s = sub.add_parser("verdict", parents=[common], help="the pass criteria over a run's results")
    s.add_argument("scenario", choices=sorted(INJECTIONS))
    s.add_argument("--baseline", help="another run's results to hold the injection to (default: the run's pre window)")
    s.set_defaults(fn=verdict_cmd)
    s = sub.add_parser("teardown", parents=[common], help="remove everything the harness created")
    s.set_defaults(fn=teardown)
    return p


def main(argv=None):
    a = parser().parse_args(argv)
    a.fn(a)


if __name__ == "__main__":
    main()
