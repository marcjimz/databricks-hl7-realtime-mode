"""The isolation harness (examples/benchmarks/isolation.py), the parts that need no cluster or registry: the load it
seeds (censuses, rules as the API stores them, simple and expression paths), the scenario windows, the SQL it runs, the
verdict over synthetic measurements, and its command line."""

import random
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "examples/benchmarks"))
import isolation as iso  # noqa: E402

from hl7rt import matching, subscriptions  # noqa: E402
from hl7rt.subscriptions import Rule  # noqa: E402
from subscription_api.rules import RuleError, disjuncts  # noqa: E402

TABLE = "cat.hl7.epic_near_realtime_table_from_json"
SOURCE = "epic_near_realtime_table_from_json"
T0 = datetime(2026, 11, 30, 14, 0, tzinfo=UTC)


@pytest.fixture
def epic():
    """The Epic table registered as a source, with the columns the rules use (as the hub does at startup)."""
    from pyspark.sql.types import StringType, StructField, StructType

    cols = ["patient_id", "msg_type", "patient_point_of_care", "visit_id", "patient_facility", "msg_id"]
    subscriptions.add_table_source(SOURCE, StructType([StructField(c, StringType()) for c in cols]))
    yield
    subscriptions.reset_sources()


# -- the load ---------------------------------------------------------------------------------------------------------
def test_an_apps_role_is_the_registrys_key_of_its_principal():
    assert iso.app_role("perf-iso-h00") == "app_" + iso.app_key("PERF-ISO-H00  ")  # case-insensitive, trimmed
    assert len(iso.app_key("x")) == 16 and all(c in "0123456789abcdef" for c in iso.app_key("x"))
    assert len(iso.app_role("a" * 300)) <= 63  # a Postgres identifier
    assert iso.app_key("perf-iso-h00") != iso.app_key("perf-iso-h01")


def test_a_census_is_from_the_generators_population_deterministic_and_distinct_per_rule():
    c = iso.census(3, 7, 5)
    assert len(c) == len(set(c)) == 5 and c == sorted(c)
    assert all(p.startswith("MRN") and 1 <= int(p[3:]) <= iso.POPULATION and len(p) == 8 for p in c)  # MRN%05d
    assert iso.census(3, 7, 5) == c and iso.census(3, 8, 5) != c and iso.census(4, 7, 5) != c


def test_a_swap_replaces_one_patient_and_keeps_the_census_size():
    c = iso.census(0, 0, 5)
    s = iso.swap(c, random.Random(1))
    assert len(s) == 5 and len(set(c) & set(s)) == 4 and s == sorted(s)


def test_an_apps_rules_are_simple_and_indexed_on_patients_but_every_tenth_is_an_expression(epic):
    rules = iso.rules_for("iso-h03", 3, 40, TABLE, 5)
    assert sorted(rules) == [f"iso-h03-r{i:02d}" for i in range(40)]
    everything = frozenset(f.name for f in subscriptions.SOURCES[SOURCE])
    kinds = subscriptions.kinds(SOURCE)
    for i, (name, r) in enumerate(sorted(rules.items())):
        assert r.source == SOURCE and "patient_id" in r.fields and "patient_id IN (" in r.where
        rule = Rule(name, name, 1, r.source, r.where, list(r.fields), "t", everything)
        if i % 10 == 9:
            assert disjuncts(r.where, kinds) is None, f"{name}: lower(msg_type) runs as a Spark expression"
            continue
        m = matching.Matcher()
        m.place(subscriptions.runnable([rule])[0][0], "app")
        assert not m._scan and set(m._columns) == {"patient_id"} and m.index_size() == 5, name


def test_churn_overrides_one_rules_census(epic):
    before = iso.rules_for("iso-churn", 44, 2, TABLE, 5)
    swapped = iso.swap(iso.census(44, 1, 5), random.Random(2))
    after = iso.rules_for("iso-churn", 44, 2, TABLE, 5, {1: swapped})
    assert after["iso-churn-r00"] == before["iso-churn-r00"] and after["iso-churn-r01"] != before["iso-churn-r01"]
    assert all(p in after["iso-churn-r01"].where for p in swapped)


def test_the_bad_rule_passes_the_shape_check_and_runs_as_an_expression(epic):
    from subscription_api.rules import parse

    r = parse(iso.bad_rule_sql(SOURCE), {SOURCE}, "cat.hl7")
    assert r.where.upper().startswith("CAST(PATIENT_ID AS INT) > 0") and r.fields == ("patient_id", "msg_type")
    assert disjuncts(r.where, subscriptions.kinds(SOURCE)) is None  # not simple: the expression path
    with pytest.raises(RuleError):
        parse("SELECT patient_id FROM other_table WHERE 1 = 1", {SOURCE}, "cat.hl7")


def test_the_expected_rate_scales_with_apps_rules_and_census():
    assert iso.expected_rate(40, 40, 5, 50) == pytest.approx(40 * 40 * (5 / 500) * 0.25 * 50)
    assert iso.expected_rate(40, 40, 10, 50) == 2 * iso.expected_rate(40, 40, 5, 50)


def test_every_virtual_app_has_its_own_topic_as_a_real_app_does():
    """Two shared topics confounded the verdict: a 2 s Event Hubs stall on one parked every app on it (dev,
    2026-11-29)."""
    apps = iso.app_list(4)
    names = [a["name"] for a in apps]
    assert names == ["iso-h00", "iso-h01", "iso-h02", "iso-h03", iso.BAD, iso.BROKEN, iso.SLOW, iso.CHURN]
    assert [a["topic"] for a in apps] == [f"perf-{n}" for n in names] and not any(a["shared"] for a in apps)
    by = {a["name"]: a for a in apps}
    assert by[iso.BROKEN]["topic"] == iso.BROKEN_HUB and by[iso.SLOW]["topic"] == iso.SLOW_HUB
    assert all(a["role"] == iso.app_role(a["principal"]) and a["principal"] == f"perf-{a['name']}" for a in apps)
    assert len({a["index"] for a in apps}) == len(apps)  # distinct censuses per app


def test_teardown_deletes_only_the_hubs_the_harness_created():
    """An earlier provision record pointed the healthy apps at two shared, platform-owned topics, and teardown deleted
    every topic in the record (dev, 2026-11-29). Only `perf-*` topics that aren't shared are the harness's to delete."""
    old = [{"name": "iso-h00", "topic": "cat.subscribers.sp-demo", "shared": True},
           {"name": "iso-h01", "topic": "cat.subscribers.sp-demo", "shared": True},
           {"name": iso.BROKEN, "topic": iso.BROKEN_HUB, "shared": False}]  # fmt: skip
    assert iso.own_hubs(old) == [iso.BROKEN_HUB]
    apps = iso.app_list(3)
    assert iso.own_hubs(apps) == sorted(a["topic"] for a in apps)
    assert iso.own_hubs([{"topic": "perf-x", "shared": True}, {"topic": "cat.hl7.silver_messages"}]) == []
    assert iso.HUB_PREFIX == "perf-" and iso.BROKEN_HUB.startswith(iso.HUB_PREFIX)


# -- the scenario clock -----------------------------------------------------------------------------------------------
def test_windows_are_back_to_back_pre_injection_recovery():
    w = iso.windows(T0, 10, 5, 7)
    assert list(w) == ["pre", "injection", "recovery"]
    assert w["pre"] == (T0, T0 + timedelta(minutes=10))
    assert w["injection"] == (w["pre"][1], T0 + timedelta(minutes=15))
    assert w["recovery"] == (w["injection"][1], T0 + timedelta(minutes=22))
    assert iso.parse_iso(iso.iso(T0)) == T0 and iso.iso(T0) == "2026-11-30T14:00:00Z"


def test_every_scenario_is_a_known_set_of_injections():
    known = {"bad-rule", "dead-topic", "slow-consumer", "churn"}
    assert all(v <= known for v in iso.INJECTIONS.values()) and iso.INJECTIONS["baseline"] == set()
    assert iso.INJECTIONS["churn+dead-topic"] == iso.INJECTIONS["churn"] | iso.INJECTIONS["dead-topic"]
    assert set(iso.EXPECTED_OPEN) <= set(iso.INJECTIONS) and set(iso.EXPECTED_FAILED) <= set(iso.INJECTIONS)
    assert all("dead-topic" in iso.INJECTIONS[s] for s in iso.EXPECTED_OPEN)
    assert all("bad-rule" in iso.INJECTIONS[s] for s in iso.EXPECTED_FAILED)


# -- the SQL ----------------------------------------------------------------------------------------------------------
def test_the_delivery_query_reads_the_topics_over_the_window_with_the_hubs_credential_and_excludes_openings():
    t_open = T0 + timedelta(minutes=2)
    sql = iso.delivery_sql("ns", "cat_eventhubs", ["cat.subscribers.app-a", "cat.subscribers.app-b"], T0,
                           T0 + timedelta(minutes=10), [(t_open, t_open + timedelta(seconds=3))])  # fmt: skip
    assert "read_kafka(" in sql and "bootstrapServers => 'ns.servicebus.windows.net:9093'" in sql
    assert "subscribe => 'cat.subscribers.app-a,cat.subscribers.app-b'" in sql
    assert "serviceCredential => 'cat_eventhubs'" in sql
    assert f"startingTimestamp => '{int(T0.timestamp() * 1000)}'" in sql
    assert "TIMESTAMP '2026-11-30 14:00:00'" in sql and "TIMESTAMP '2026-11-30 14:10:00'" in sql
    assert (
        "NOT (delivered_at >= TIMESTAMP '2026-11-30 14:02:00' AND delivered_at < TIMESTAMP '2026-11-30 14:02:03')"
        in sql
    )
    assert "'$.notificationId'" in sql and "'$.source_ts'" in sql and "count(DISTINCT nid)" in sql
    assert "percentile(ms, 0.99)" in sql and "lag(source_ts) OVER (PARTITION BY partition ORDER BY offset)" in sql
    assert not any(w in sql.lower() for w in ("password", "sasl.jaas", "sharedaccesskey"))
    assert "({})".format("true") in iso.delivery_sql("ns", "c", ["t"], T0, T0 + timedelta(minutes=1))  # no exclusions


def test_the_registry_queries_are_scoped_to_the_hub_and_the_window():
    for sql in (iso.progress_sql(), iso.GAP_SQL, iso.DELIVERY_LOG_SQL, iso.OPENINGS_SQL):
        assert "hub = :h" in sql and "at >= :f AND at < :t" in sql, sql
    assert "tier = :tier" in iso.progress_sql() and "tier = :tier" in iso.GAP_SQL
    for p in iso.PHASES:
        assert f"percentile_cont(0.99) WITHIN GROUP (ORDER BY {p})" in iso.progress_sql()
    assert "subscription_registry.pending" in iso.PENDING_SQL and "hub = :h" in iso.PENDING_SQL
    assert "st.state = 'FAILED'" in iso.FAILED_SQL and "hub = :h" in iso.FAILED_SQL
    assert iso.uniqueness_sql(TABLE, "msg_id") == (
        "SELECT count(*) AS rows, count(*) - count(DISTINCT `msg_id`) AS repeats "
        "FROM `cat`.`hl7`.`epic_near_realtime_table_from_json` "
        "WHERE _ingested_at > current_timestamp() - INTERVAL 60 MINUTES"
    )


# -- the verdict ------------------------------------------------------------------------------------------------------
APPS = {iso.app_role(f"perf-{n}"): n for n in ["iso-h00", "iso-h01", iso.BAD, iso.BROKEN, iso.SLOW, iso.CHURN]}
ROLE = {n: r for r, n in APPS.items()}


def window(p99=2500, steady_p99=None, dups=0, log=None, pending=None, failed=(), gap=4.0, broken=None):
    healthy = {"notifications": 10_000, "unique": 10_000 - dups, "duplicates": dups, "p50_ms": 1300, "p99_ms": p99,
               "max_ms": 9000, "steady_p99_ms": p99 if steady_p99 is None else steady_p99}  # fmt: skip
    return {"healthy": healthy, "delivery_log": log or {}, "pending": pending or {}, "failed": list(failed),
            "progress": {"largest_gap_s": gap}, "broken": broken}  # fmt: skip


def by(rows):
    return {r["criterion"]: r["pass"] for r in rows}


def test_a_quiet_injection_passes_every_criterion():
    rows = iso.verdict("baseline", window(), window(), window(), APPS)
    assert all(r["pass"] in (True, None) for r in rows) and iso.passed(rows)
    assert "| PASS |" in iso.markdown(rows) and "| n/a |" in iso.markdown(rows)


def test_the_healthy_p99_is_held_to_the_baselines_within_a_fifth_and_a_second():
    assert by(iso.verdict("churn", window(p99=2500), window(p99=4000), None, APPS))["healthy delivery p99 (steady)"]
    rows = iso.verdict("churn", window(p99=2500), window(p99=4001), None, APPS)
    assert by(rows)["healthy delivery p99 (steady)"] is False and not iso.passed(rows)
    assert "<= 4000 ms" in next(r["bar"] for r in rows if r["criterion"] == "healthy delivery p99 (steady)")
    steady = iso.verdict("dead-topic", window(p99=2500), window(p99=9000, steady_p99=3000), None, APPS)
    assert by(steady)["healthy delivery p99 (steady)"], "the batch after an opening is left out"
    assert by(steady)["healthy delivery p99 (every notification)"] is None, "reported, not judged"


def test_duplicates_on_a_healthy_topic_fail_in_the_injection_or_the_recovery():
    assert (
        by(iso.verdict("churn", window(), window(dups=1), window(), APPS))["healthy duplicates (notificationId)"]
        is False
    )
    assert (
        by(iso.verdict("churn", window(), window(), window(dups=2), APPS))["healthy duplicates (notificationId)"]
        is False
    )


def test_only_the_broken_apps_circuit_may_open_and_only_it_may_hold_parked_rows():
    broken_open = {ROLE[iso.BROKEN]: {"OPEN": 1, "DRAINING": 1, "CLOSED": 1}}
    ok = iso.verdict("dead-topic", window(), window(log=broken_open, pending={ROLE[iso.BROKEN]: 120}), window(), APPS)
    assert by(ok)["circuits opened"] and by(ok)["apps with parked rows at the end of the injection"]
    assert by(ok)["parked rows left after the recovery"]
    healthy_open = {ROLE["iso-h01"]: {"OPEN": 1}}
    bad = iso.verdict("dead-topic", window(), window(log=healthy_open, pending={ROLE["iso-h01"]: 3}), window(), APPS)
    assert by(bad)["circuits opened"] is False and by(bad)["apps with parked rows at the end of the injection"] is False
    assert by(iso.verdict("churn", window(), window(log=broken_open), window(), APPS))["circuits opened"] is False
    left = iso.verdict("dead-topic", window(), window(), window(pending={ROLE[iso.BROKEN]: 7}), APPS)
    assert by(left)["parked rows left after the recovery"] is False
    closed_only = {ROLE["iso-h00"]: {"CLOSED": 1}}
    assert by(iso.verdict("churn", window(), window(log=closed_only), window(), APPS))["circuits opened"]


def test_only_the_bad_apps_rule_may_be_failed():
    bad = [{"owner": ROLE[iso.BAD], "name": "iso-bad-r99", "error": "CAST_INVALID_INPUT"}]
    assert by(iso.verdict("bad-rule", window(), window(failed=bad), window(), APPS))["apps with FAILED rules"]
    assert by(iso.verdict("churn", window(), window(failed=bad), window(), APPS))["apps with FAILED rules"] is False
    healthy = [{"owner": ROLE["iso-h00"], "name": "iso-h00-r01", "error": "x"}]
    assert (
        by(iso.verdict("bad-rule", window(), window(failed=healthy), window(), APPS))["apps with FAILED rules"] is False
    )


def test_the_heartbeat_gap_is_bounded():
    assert by(iso.verdict("churn", window(), window(gap=iso.GAP_BOUND_S), None, APPS))["largest gap between batches"]
    assert (
        by(iso.verdict("churn", window(), window(gap=iso.GAP_BOUND_S + 1), None, APPS))["largest gap between batches"]
        is False
    )
    assert by(iso.verdict("churn", window(), window(gap=None), None, APPS))["largest gap between batches"] is False


def test_the_broken_apps_rows_must_drain_once_and_completely_when_its_topic_is_back():
    """source_ts regressions on the topic are reported, not judged: rows within a batch aren't time-sorted, so healthy
    topics show them too (dev, 2026-11-29: 4 per window, 365 under churn, with no circuit opened)."""
    name = f"{iso.BROKEN}'s parked rows drained once, completely"
    good = {"notifications": 500, "duplicates": 0, "order_violations": 0}
    rows = iso.verdict("dead-topic", window(), window(), window(broken=good), APPS)
    assert by(rows)[name]
    dup = iso.verdict("dead-topic", window(), window(), window(broken={**good, "duplicates": 1}), APPS)
    assert by(dup)[name] is False
    disorder = iso.verdict("churn+dead-topic", window(), window(), window(broken={**good, "order_violations": 8}), APPS)
    assert by(disorder)[name] is True, "source_ts order isn't the production order"
    row = next(r for r in disorder if r["criterion"] == name)
    assert row["injection"]["order_violations"] == 8 and "healthy_order_violations" in row["injection"]
    left = iso.verdict("dead-topic", window(), window(), window(broken=good, pending={ROLE[iso.BROKEN]: 1}), APPS)
    assert by(left)[name] is False
    assert name not in by(iso.verdict("churn", window(), window(), window(broken=good), APPS)), "no topic was deleted"
    assert name not in by(iso.verdict("dead-topic", window(), window(), None, APPS)), "no recovery window yet"


def test_a_baseline_without_healthy_deliveries_cannot_pass_the_latency_bar():
    empty = window()
    empty["healthy"] = {}
    rows = iso.verdict("churn", empty, window(), None, APPS)
    assert by(rows)["healthy delivery p99 (steady)"] is False and "None" in str(rows[0]["bar"])


# -- the command line -------------------------------------------------------------------------------------------------
def test_the_command_line_has_every_step_with_the_documented_defaults():
    p = iso.parser()
    a = p.parse_args(["provision", "--table", TABLE])
    assert (a.command, a.apps, a.rules, a.census, a.quota, a.yes) == ("provision", 40, 40, 5, 200, False)
    a = p.parse_args(["run", "churn+dead-topic", "--yes", "--pre", "5"])
    assert (a.scenario, a.pre, a.injection, a.recovery, a.edits_per_minute, a.slow_sleep, a.yes) == (
        "churn+dead-topic", 5.0, 10, 10, 30, 1.0, True)  # fmt: skip
    assert p.parse_args(["hubs", "delete"]).action == "delete"
    a = p.parse_args(["measure", "--from", "2026-11-30T14:00:00Z", "--to", "2026-11-30T14:10:00Z", "--out", "x.json"])
    assert (a.frm, a.to, a.out) == ("2026-11-30T14:00:00Z", "2026-11-30T14:10:00Z", "x.json")
    assert p.parse_args(["verdict", "baseline"]).baseline is None
    assert p.parse_args(["preflight", "--offset-column", "msg_control_id"]).offset_column == "msg_control_id"
    assert p.parse_args(["teardown", "--yes"]).yes
    for bad in (["run", "meltdown"], ["hubs", "recreate"], [], ["measure", "--from", "x"]):
        with pytest.raises(SystemExit):
            p.parse_args(bad)
    for sub in ("preflight", "hubs", "provision", "run", "measure", "verdict", "teardown"):
        assert sub in iso.__doc__, f"{sub} is documented"
    for scenario in iso.INJECTIONS:
        assert scenario in iso.__doc__, f"{scenario} is documented"


def test_the_environment_comes_from_flags_or_the_saved_file_and_names_the_source(tmp_path, monkeypatch):
    monkeypatch.setattr(iso, "ENV", tmp_path / "env.json")
    a = iso.parser().parse_args(["preflight", "--table", TABLE, "--warehouse", "wh",
                                 "--namespace", "ns", "--resource-group", "rg", "--credential", "cred",
                                 "--project", "hl7-subscriptions"])  # fmt: skip
    env = iso.load_env(a)
    assert env["source"] == SOURCE and "topics" not in iso.ENV_FLAGS
    iso.save(iso.ENV, {k: env[k] for k in iso.ENV_FLAGS})
    again = iso.load_env(iso.parser().parse_args(["verdict", "baseline", "--warehouse", "other"]))
    assert again["warehouse"] == "other" and again["table"] == TABLE
    iso.ENV.unlink()
    with pytest.raises(SystemExit, match="missing --table"):
        iso.load_env(iso.parser().parse_args(["teardown"]))
