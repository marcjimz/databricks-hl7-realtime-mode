"""The two example subscribers (examples/subscribers/python and java) are one app in two languages: the same e2e checks
in the same order (a check whose setting isn't given is a SKIP row in both, never silence), the same destination
settings, their own Event Hubs token from their own credential, cleanup of every e2e-* rule, and the app's own hub's
heartbeat. The patient monitor exits from its main thread when the hub can't run a census edit."""

import re
import sys
import threading
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

pytest.importorskip("confluent_kafka")

ROOT = Path(__file__).resolve().parents[1]
PY = ROOT / "examples/subscribers/python"
JAVA = ROOT / "examples/subscribers/java"
sys.path.insert(0, str(PY))

import build  # noqa: E402

build.ensure()

import e2e  # noqa: E402
import monitor  # noqa: E402

from hl7rt import subscriptions  # noqa: E402
from subscription_api.rules import columns, parse  # noqa: E402


def _check_names(path: Path) -> list[str]:
    """The checks a source file records, in order (a check recorded on two branches counts once; "run", the row for
    an aborted run, is left out)."""
    found = re.findall(r"\b(?:record|refused|skip)\(\s*\"([^\"]+)\"", path.read_text())
    return [n for n in dict.fromkeys(found) if n != "run"]


JAVA_SRC = JAVA / "src/main/java/com/databricks/hl7/subscriber"
JAVA_E2E = JAVA_SRC / "e2e/E2E.java"
# The checks a run can't make without a setting: a SKIP row (naming the setting), never silence.
GATED = {"Another credential", "Read a hub that isn't this app's", "Skip the API (the registry's Data API)",
         "Another app's topic", "A table you can't SELECT"}  # fmt: skip


def test_both_examples_run_the_same_checks_in_the_same_order():
    checks = _check_names(PY / "e2e.py")
    assert checks == _check_names(JAVA_E2E)
    assert len(checks) == 26 and checks[-1] == "Hub heartbeat"
    assert checks[1:5] == ["Connection from the API", "This app's hub", "Own Event Hubs credential",
                           "Another credential"]  # fmt: skip
    assert checks[8:10] == ["Another app's topic", "A table you can't SELECT"], "self-service: UC and the registry"
    assert checks[15] == "Another catalog's table"
    for readme in (PY / "README.md", JAVA / "README.md"):
        text = readme.read_text()
        assert re.search(r"\b26\b", text) and not re.search(r"\b25 (live )?checks\b", text), readme


def test_every_gated_check_is_a_skip_row_in_both_examples():
    for path in (PY / "e2e.py", JAVA_E2E):
        skipped = set(re.findall(r"\bskip\(\s*\"([^\"]+)\"", path.read_text()))
        assert skipped == GATED, f"{path.name}: {skipped ^ GATED}"
    for setting in ("e2e.forbidden_credential", "e2e.forbidden_topic", "e2e.data_api_url", "e2e.taken_topic",
                    "e2e.forbidden_table", "e2e.own_topic"):  # fmt: skip
        assert setting in (PY / "e2e.py").read_text() and setting in JAVA_E2E.read_text(), setting
    files = [*PY.glob("*.py"), *(JAVA / "src").rglob("*.java"), JAVA / "databricks.yml",
             JAVA / "subscriber.properties.example", PY / "README.md", JAVA / "README.md"]  # fmt: skip
    for stale in ("e2e.base_schema", "getTopicToken", "get_topic_token", "useApi", "from_api", "TOKEN_UNAVAILABLE",
                  "APP_NOT_ONBOARDED", "onboard", "template"):  # fmt: skip
        hits = [str(f.relative_to(ROOT)) for f in files if stale in f.read_text()]
        assert not hits, f"{stale}: {hits}"


def test_apps_mint_their_own_token_from_their_own_credential():
    """Both examples read their topic with a token Unity Catalog issues from the credential they declared (their own
    ACCESS), once the API confirmed the rules: declare, wait READY, /connection, mint, read. The e2e's "Another
    credential" check mints a credential the app has no ACCESS on, to show that is refused."""
    for f, mint, order in (
        (PY / "subscriber.py", "topic_tokens(workspace, connection)",
         ("api.declared(", "StatusState.READY", "connect(client)")),
        (PY / "monitor.py", "topic_tokens(workspace, connection)", ("m.put(", "wait_active(base)", "connect(client)")),
        (PY / "e2e.py", "eventhubs.tokens_for(self.workspace, conn.credential, scope)", ()),
        (JAVA_SRC / "App.java", "topicTokens(workspace, connection)",
         ("api.declare(", "StateEnum.READY", "connect(api)")),
        (JAVA_E2E, "EventHubs.useCredential(workspace, connection.getCredential(), scope)", ()),
    ):  # fmt: skip
        text = f.read_text()
        assert mint in text, f"{f}: mints from the registered credential"
        steps = [text.index(step) for step in (*order, mint)]
        assert steps == sorted(steps), f"{f}: declare, READY, /connection, then the token"
    for f, own, other in ((PY / "e2e.py", "conn.credential", "forbidden_credential"),
                          (JAVA_E2E, "connection.getCredential()", "forbiddenCredential")):  # fmt: skip
        mints = re.findall(r"\b(?:eventhubs|EventHubs)\.mint\(\s*(?:self\.)?workspace,\s*([\w.()]+),", f.read_text())
        assert mints == [own, other], f"{f}: its own credential (check 4), then one it has no ACCESS on (check 5)"
    assert "class Refused" not in (JAVA_SRC / "platform/EventHubs.java").read_text()


def test_both_examples_declare_the_destination_from_the_same_settings():
    """destination.topic and destination.credential, both or neither, sent with the first declare (declared(rules,
    destination)); the API keeps them, so a registered app may leave them out."""
    import subscriber

    java_app = (JAVA_SRC / "App.java").read_text()
    for key in subscriber.DESTINATION_SETTINGS:
        assert f'"{key}"' in java_app, key
        assert key in (JAVA / "subscriber.properties.example").read_text(), key
    notebook = (PY / "notebook.py").read_text()
    assert "destination.topic=" in notebook and "destination.credential=" in notebook
    java_api = (JAVA_SRC / "api/Api.java").read_text()
    assert "declared(Map<String, String> subscriptions, Destination destination)" in java_api
    assert "def declared(subscriptions: dict[str, str], destination: dict[str, str] | None = None)" in (
        PY / "api.py").read_text()  # fmt: skip


def test_both_examples_take_the_same_identity_setting():
    """A person runs either one only with identity=user: the same key and values (exit 5 and its messages are pinned
    by each example's own tests)."""
    import subscriber

    java = (JAVA / "src/main/java/com/databricks/hl7/subscriber/App.java").read_text()
    values = re.search(r"IDENTITIES = List\.of\(([^)]*)\)", java)
    assert values and tuple(re.findall(r'"([^"]+)"', values.group(1))) == subscriber.IDENTITIES
    assert 'getProperty("identity"' in java and subscriber.IDENTITIES[0] == "service_principal", "the default"


def test_the_table_you_cant_select_is_the_first_the_connection_says_so_about():
    """/connection compiles SELECT FROM each source as the caller: the first that doesn't is the check's input, with
    Databricks' class as its expectation; when every source compiles, the e2e.forbidden_table setting, else SKIP."""
    from types import SimpleNamespace as NS

    access = {"silver_observations": "ok", "silver_orders": "INSUFFICIENT_PERMISSIONS",
              "silver_documents": "TABLE_OR_VIEW_NOT_FOUND"}  # fmt: skip
    assert e2e.ungranted_source(access) == ("silver_documents", "TABLE_OR_VIEW_NOT_FOUND"), "the first, by name"
    assert e2e.ungranted_source(NS(to_dict=lambda: access)) == ("silver_documents", "TABLE_OR_VIEW_NOT_FOUND")
    assert e2e.ungranted_source({"silver_observations": "ok"}) is None and e2e.ungranted_source(None) is None
    assert e2e.DATABRICKS_DENIES == ("INSUFFICIENT_PERMISSIONS", "TABLE_OR_VIEW_NOT_FOUND")


def test_the_e2e_rule_is_one_the_api_accepts_and_the_same_in_both_languages():
    good, changed = e2e.potassium()
    for sql in (good, changed):
        r = parse(sql, set(subscriptions.SOURCES), "cat.hl7_realtime")
        assert r.source == "silver_observations" and {"patient_id", "value_num"} <= set(r.fields) | columns(r.where)
    assert "units" in changed and "units" not in good
    assert good == ("SELECT patient_id, value_num FROM silver_observations WHERE observation_cd_desc = 'Potassium' "
                    "AND value_num >= 6.5")  # fmt: skip
    java = JAVA_E2E.read_text()
    assert "observation_cd_desc = 'Potassium'" in java and "alt_observation_cd" not in java, (
        "no variant per grant: the app reads the source as itself"
    )
    assert '"SELECT patient_id FROM " + OTHER_CATALOG' in java and f'"{e2e.OTHER_CATALOG}"' in java, "the same table"


def test_cleanup_cancels_every_e2e_rule_left_enabled(monkeypatch):
    subs = [SimpleNamespace(name="e2e-refused", enabled=True), SimpleNamespace(name="e2e-potassium", enabled=False),
            SimpleNamespace(name="critical-k", enabled=True), SimpleNamespace(name="e2e-ok", enabled=True)]  # fmt: skip
    assert e2e.leftovers(subs) == ["e2e-ok", "e2e-refused"], "the app's own rules are left alone"

    cancelled = []

    def call(operation, client, **kw):
        if operation is e2e.get_status:
            return SimpleNamespace(subscriptions=subs)
        cancelled.append(kw["name"])

    monkeypatch.setattr(e2e.api, "call", call)
    e2e.cleanup(None)
    assert cancelled == ["e2e-ok", "e2e-refused"]

    def unreachable(operation, client, **kw):
        if operation is e2e.get_status:
            raise RuntimeError("API down")
        cancelled.append(kw["name"])

    cancelled.clear()
    monkeypatch.setattr(e2e.api, "call", unreachable)
    e2e.cleanup(None)
    assert cancelled == list(e2e.NAMES), "status unreachable: cancel every name the checks use"


def test_the_heartbeat_is_the_apps_own_hubs():
    beats = [SimpleNamespace(hub="edp_shared", tier="realtime", source="silver_observations",
                             last_batch_at="2026-11-05T12:00:00Z"),
             SimpleNamespace(hub="bu_demo", tier="deferred", source="silver_observations",
                             last_batch_at="2026-11-05T12:00:09Z"),
             SimpleNamespace(hub="bu_demo", tier="realtime", source="silver_observations",
                             last_batch_at="2026-11-05T12:00:05Z")]  # fmt: skip
    assert e2e.heartbeat(beats, "bu_demo", "silver_observations") == "2026-11-05T12:00:05Z"
    assert e2e.heartbeat(beats, "edp_shared", "silver_observations") == "2026-11-05T12:00:00Z"
    assert e2e.heartbeat(beats, "edp_shared", "silver_orders") is None
    assert e2e.heartbeat(None, "bu_demo", "silver_observations") is None


def test_a_skipped_check_is_reported_and_doesnt_fail_the_run(capsys):
    t = e2e.E2E(None, None, {})
    t.record("Sign in", "profile x", "a service principal", "sp", True)
    t.skip("Another app's topic", "another app's topic as this app's destination", "refused (DESTINATION_TAKEN)",
           "set e2e.taken_topic")  # fmt: skip
    t.print()
    out = capsys.readouterr().out
    assert "| 2 | Another app's topic | another app's topic as this app's destination | refused (DESTINATION_TAKEN) " \
           "| set e2e.taken_topic | SKIP |" in out  # fmt: skip
    assert "2 checks, 0 failed, 1 skipped" in out and t.ok()
    t.record("Cancel", "-", "CANCELLED", "PENDING", False)
    assert not t.ok()


def test_the_e2e_run_as_a_person_fails_its_first_check_and_stops(capsys):
    """identity=user lets a person sign in, but the checks are a service principal's: check 1 fails and says so, and
    nothing else runs (no client or connection is touched)."""
    me = SimpleNamespace(user_name="someone@example.com")
    t = e2e.E2E(SimpleNamespace(current_user=SimpleNamespace(me=lambda: me)), None, {"identity": "user"})
    t.all()
    ((name, _, expected, actual, result),) = t.checks
    assert (name, expected, result) == ("Sign in", "a service principal", "FAIL")
    assert actual == "someone@example.com: a user (--e2e runs as a service principal)"
    assert not t.ok()
    assert e2e.E2E(None, None, {}).signed_in("00000000-0000-4000-8000-000000000001") is True


def test_the_e2e_registers_a_new_app_with_its_destination_then_reads_the_connection(monkeypatch):
    """A caller with no destination on file has no rules, so declaring an empty set with it cancels nothing; a
    registered one is read as is; without settings there is nothing to register with."""
    calls, topic = [], [None]

    def call(operation, client, **kw):
        calls.append((operation.__name__.rsplit(".", 1)[-1], kw))
        if operation is e2e.declare:
            topic[0] = kw["body"].destination.topic
        return SimpleNamespace(topic=topic[0], credential="c" if topic[0] else None)

    monkeypatch.setattr(e2e.api, "call", call)
    t = e2e.E2E(None, None, {})
    dest = {"topic": "cat.subscribers.me", "credential": "sub_me_eventhubs"}
    assert t.connect(dest).topic == "cat.subscribers.me"
    assert [c[0] for c in calls] == ["get_connection", "declare", "get_connection"]
    assert calls[1][1]["body"].subscriptions == [] and calls[1][1]["body"].destination.credential == "sub_me_eventhubs"
    calls.clear()
    assert t.connect(dest).topic == "cat.subscribers.me" and [c[0] for c in calls] == ["get_connection"], "registered"
    calls.clear()
    topic[0] = None
    assert t.connect(None).topic is None and [c[0] for c in calls] == ["get_connection"], "no settings: nothing to do"


# --- The patient monitor (monitor.py) ---------------------------------------------------------------------------------
class _Quiet:
    """A consumer with nothing to read."""

    def consume(self, num_messages, timeout):
        time.sleep(min(timeout, 0.05))
        return []


def test_a_hub_failure_during_a_census_edit_ends_the_run_with_exit_3(monkeypatch):
    calls = []

    def call(operation, client, **kw):
        calls.append((operation, kw.get("name")))
        if operation is monitor.put_subscription:
            return SimpleNamespace(subscription_id=f"id-{kw['name']}", revision=2)
        if operation is monitor.get_status:
            return SimpleNamespace(state="FAILED", problems=["ed-patient-results: Spark said no"], subscriptions=[])
        return None  # cancel

    monkeypatch.setattr(monitor.api, "call", call)
    m = monitor.Monitor(None, None)
    with pytest.raises(monitor.HubCantRun):
        m.wait_active({"ed-patient-results": 2})

    m.census.registered({"patient_id": "MRN000001", "visit_id": "V1"}, 0.0)  # census v1: one edit per patient rule
    stop = threading.Event()
    threading.Thread(target=m.apply_loop, args=(stop,), daemon=True).start()  # as main() runs it
    started = time.monotonic()
    monitor.listen(m, _Quiet(), stop, time.time() + 30)
    assert time.monotonic() - started < 10, "the main thread stops listening once the apply thread fails"
    assert m.failure == (3, "the hub can't run ['ed-patient-results: Spark said no']")

    code, message = monitor.finish(m)
    assert (code, message) == m.failure, "exit 3 from the main thread, not a silently ended apply thread"
    cancelled = {name for op, name in calls if op is monitor.cancel}
    assert cancelled == set(monitor.patient_rules.PATIENT_RULES) | set(monitor.patient_rules.BASE), "nothing left"


def test_the_monitor_sends_its_destination_with_its_first_rule_only(monkeypatch):
    """Self-service as subscriber.py: the destination settings register the app on its first put; the API keeps them."""
    bodies = []

    def call(operation, client, **kw):
        bodies.append(kw["body"])
        return SimpleNamespace(subscription_id=f"id-{kw['name']}", revision=1)

    monkeypatch.setattr(monitor.api, "call", call)
    m = monitor.Monitor(None, {"topic": "cat.subscribers.ed", "credential": "sub_ed_eventhubs"})
    m.put("ed-registrations", "SELECT patient_id FROM silver_encounters WHERE msg_type = 'ADT^A04'")
    m.put("ed-patient-notes", "SELECT patient_id FROM silver_documents WHERE patient_id IN ('MRN1')")
    assert (bodies[0].destination.topic, bodies[0].destination.credential) == ("cat.subscribers.ed", "sub_ed_eventhubs")
    assert bodies[1].destination is type(bodies[1])(sql="x").destination, "the second put: the API has it (unset)"
    assert "template" not in monitor.Monitor.__init__.__code__.co_varnames


def test_an_api_error_during_a_census_edit_ends_the_run_too(monkeypatch):
    def call(operation, client, **kw):
        if operation is monitor.put_subscription:
            raise monitor.api.ApiError(500, None, b'{"code": "INTERNAL", "message": "registry unavailable"}')
        return None

    monkeypatch.setattr(monitor.api, "call", call)
    m = monitor.Monitor(None, None)
    m.census.registered({"patient_id": "MRN000001", "visit_id": "V1"}, 0.0)
    stop = threading.Event()
    m.apply_loop(stop)
    assert stop.is_set() and m.failure[0] == 3 and "registry unavailable" in m.failure[1]
