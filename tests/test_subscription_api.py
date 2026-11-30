"""The Subscription API (src/subscription_api/app.py) against the throwaway PostgreSQL registry.

Databricks' compile step (DESCRIBE QUERY on a SQL warehouse, as the caller) is stubbed with a tiny fake that knows which
tables each caller's token may read and their columns; the identity and token headers are what the Databricks Apps
proxy sets (and overwrites if a client forges them).
"""

import os
import re
import subprocess
import sys
from pathlib import Path

import pytest

pytest.importorskip("fastapi")
from fastapi.testclient import TestClient  # noqa: E402

from subscription_api import app as api  # noqa: E402
from subscription_api import rules  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
# The real tables (as HL7_CATALOG.HL7_SCHEMA names the silver ones, HL7_SOURCE_TABLES a Delta table) and their columns.
TABLE_COLUMNS = {
    "cat.hl7_realtime.silver_observations": {"patient_id", "value_num", "observation_cd_desc", "units"},
    "cat.hl7_realtime.silver_encounters": {"patient_id", "msg_type"},
    "cat.hl7_realtime.silver_orders": {"patient_id", "order_id"},
    "cat.epic.epic_realtime": {"patient_id", "msg_type", "observation_cd"},
}
# What each caller's token may SELECT (its own Unity Catalog grants, through the subscribers group): the fake's verdict.
READS = {
    "tok-a": {"cat.hl7_realtime.silver_observations", "cat.hl7_realtime.silver_encounters", "cat.epic.epic_realtime"},
    "tok-b": {"cat.hl7_realtime.silver_observations", "cat.hl7_realtime.silver_encounters"},
    "tok-c": {"cat.hl7_realtime.silver_observations", "cat.epic.epic_realtime"},
    "tok-new": {"cat.hl7_realtime.silver_observations"},
    "tok-denied": set(),  # not in the group: Databricks says INSUFFICIENT_PERMISSIONS
}
NO_ENTITLEMENT = "tok-no-sql"  # a caller the statement API refuses outright (no databricks-sql-access entitlement)
POTASSIUM = (
    "SELECT patient_id, value_num FROM silver_observations WHERE observation_cd_desc = 'Potassium' AND value_num > 6"
)
DEST_NEW = {"topic": "cat.subscribers.app-new", "credential": "sub_app_new_eventhubs"}


def fake_databricks(sql, source, token):
    """Stands in for DESCRIBE QUERY as the caller: (None, columns) or (Databricks' error, [])."""
    if token == NO_ENTITLEMENT:
        return {"code": "CALLER_CANNOT_COMPILE", "message": "Databricks won't run SQL as you: PERMISSION_DENIED: This "
                "API is disabled for users without the databricks-sql-access or workspace-consume "
                "entitlements"}, []  # fmt: skip
    star = re.fullmatch(r"SELECT \* FROM `?(\w+)`?", sql)
    if star:
        name, columns = star.group(1), None
    else:
        try:
            r = rules.parse(sql, set(rules.SOURCES) | {"epic_realtime"}, api.TABLES)
        except Exception:  # noqa: BLE001
            return {"code": "PARSE_SYNTAX_ERROR", "message": "[PARSE_SYNTAX_ERROR] Syntax error"}, []
        name, columns = r.source, set(r.fields) | rules.columns(r.where)
    table = api.TABLES.get(name) or f"{api.CATALOG}.{api.SCHEMA}.{name}"
    if table not in TABLE_COLUMNS:
        return {"code": "TABLE_OR_VIEW_NOT_FOUND", "message": f"[TABLE_OR_VIEW_NOT_FOUND] {table}"}, []
    if table not in READS.get(token, set()):
        return {"code": "INSUFFICIENT_PERMISSIONS", "message": f"[INSUFFICIENT_PERMISSIONS] User does not have "
                f"SELECT on Table '{table}'"}, []  # fmt: skip
    missing = (columns or set()) - TABLE_COLUMNS[table]
    if missing:
        return {"code": "UNRESOLVED_COLUMN.WITH_SUGGESTION", "message": f"[UNRESOLVED_COLUMN] {sorted(missing)[0]}"}, []
    return None, sorted(TABLE_COLUMNS[table])


@pytest.fixture
def client(pg, monkeypatch):
    monkeypatch.setattr(api, "pool", api.Pool(lambda: pg("api")))
    monkeypatch.setattr(api, "CATALOG", "cat")
    monkeypatch.setattr(api, "TABLES", api.configured_tables("", "cat", "hl7_realtime"))
    monkeypatch.setattr(api, "SOURCES", frozenset(api.TABLES))
    monkeypatch.setattr(api, "EVENTHUBS_NAMESPACE", "ns1")
    for cache in ("_COMPILED", "_ACCESS", "_RECHECKED"):  # each test sees Databricks compile its own shapes
        monkeypatch.setattr(api, cache, {})
    described = []

    def fake(sql, source, token):
        described.append((sql, source, token))
        return fake_databricks(sql, source, token)

    monkeypatch.setattr(api, "describe_with_databricks", fake)
    c = TestClient(api.app)
    c.described = described
    return c


def compiled(client) -> list[str]:
    """The SQL Databricks was asked to compile so far."""
    return [sql for sql, _, _ in client.described]


def who(sp, token=None):
    """The headers the Apps proxy sets: the verified caller, and (with user_api_scopes [sql]) its own token."""
    return {"X-Forwarded-Email": sp, "X-Forwarded-Access-Token": token or f"tok-{sp.removeprefix('sp-')}"}


A, B, C = who("sp-a"), who("sp-b"), who("sp-c")  # app-c: on a team's own hub (bu_demo)
NEW = who("sp-new")  # never seen: registered on first contact


def declare(client, items, headers=A, destination=None):
    body = {"subscriptions": [{"name": n, "sql": s} for n, s in items]}
    if destination:
        body["destination"] = destination
    return client.put("/api/v1/subscriptions", json=body, headers=headers)


def verdicts(owner, app_role, state="ACTIVE"):
    """The hub that runs each of the app's enabled rules records `state` for its current revision."""
    owner.run("INSERT INTO subscription_registry.status (subscription_id, hub, revision, state) "
              "SELECT subscription_id, subscription_registry.executing_hub(owner, tier), revision, :st "
              "FROM subscription_registry.subscriptions WHERE owner = :o AND enabled "
              "ON CONFLICT (subscription_id, hub) DO UPDATE SET revision = excluded.revision, state = excluded.state",
              o=app_role, st=state)  # fmt: skip


def beat(owner, hub="edp_shared", tier="realtime", source="silver_observations"):
    owner.run("INSERT INTO subscription_registry.hub_heartbeat (hub, tier, source, last_batch_at, batch_id, rules) "
              "VALUES (:h, :t, :s, now(), 1, 1) ON CONFLICT (hub, tier, source) DO UPDATE SET last_batch_at = now()",
              h=hub, t=tier, s=source)  # fmt: skip


def stop(owner, hub, tier="realtime", source="silver_observations"):
    owner.run("DELETE FROM subscription_registry.hub_heartbeat WHERE hub = :h AND tier = :t AND source = :s",
              h=hub, t=tier, s=source)  # fmt: skip


def forget(owner, principal):
    """Undo a registration made through the API (tests only)."""
    rows = owner.run("SELECT app_role FROM subscription_registry.apps WHERE service_principal = lower(:p)", p=principal)
    for (role,) in rows:
        owner.run("DELETE FROM subscription_registry.subscriptions WHERE owner = :r", r=role)
        owner.run("DELETE FROM subscription_registry.apps WHERE app_role = :r", r=role)
        owner.run(f'DROP ROLE IF EXISTS "{role}"')


def test_declaring_registers_the_canonical_sql_and_says_what_changed(client):
    r = declare(client, [("critical-k", POTASSIUM)])
    assert r.status_code == 200 and r.json()["applied"]
    got = r.json()["accepted"][0]
    assert got["state"] == "ACCEPTED" and got["destination"] == "cat.subscribers.app-a" and not got["unchanged"]
    assert got["query"] == POTASSIUM

    again = declare(client, [("critical-k", POTASSIUM)]).json()["accepted"][0]
    assert again["unchanged"] and again["revision"] == got["revision"]
    assert compiled(client).count(POTASSIUM) == 1, "an unchanged rule isn't compiled again"


def test_databricks_errors_pass_through_and_nothing_is_applied(client):
    r = declare(
        client,
        [
            ("good", POTASSIUM.replace("> 6", "> 7")),
            ("typo", "SELECT patient_id FROM silver_observations WHERE value_numm > 6"),
            ("not-mine", "SELECT patient_id FROM silver_orders"),
        ],
    )  # a table this caller can't SELECT
    assert r.status_code == 422 and r.json()["applied"] is False
    codes = {x["name"]: x["code"] for x in r.json()["refused"]}
    assert codes == {"typo": "UNRESOLVED_COLUMN.WITH_SUGGESTION", "not-mine": "INSUFFICIENT_PERMISSIONS"}
    assert "SELECT on Table 'cat.hl7_realtime.silver_orders'" in r.json()["refused"][1]["message"], "Databricks' words"
    names = [s["name"] for s in client.get("/api/v1/subscriptions", headers=A).json()["subscriptions"]]
    assert "good" not in names, "atomic: one refusal applies nothing"


def test_shapes_the_hub_wont_run_are_refused_before_databricks_sees_them(client):
    r = declare(
        client,
        [
            (
                "sub",
                "SELECT patient_id FROM silver_observations WHERE value_num > "
                "(SELECT max(value_num) FROM silver_observations)",
            ),
            ("net", "SELECT patient_id FROM silver_observations WHERE http_request('GET', 'x') IS NULL"),
        ],
    )
    assert {x["code"] for x in r.json()["refused"]} == {"SQL_NOT_ALLOWED"}
    assert not any("http_request" in s for s in compiled(client))


def test_declaring_cancels_what_the_code_no_longer_declares(client):
    declare(client, [("keep", POTASSIUM), ("drop-me", POTASSIUM.replace("> 6", "> 8"))])
    r = declare(client, [("keep", POTASSIUM)]).json()
    assert [c["name"] for c in r["cancelled"]] == ["drop-me"]


def test_validate_applies_nothing(client):
    r = client.post("/api/v1/validate", json={"subscriptions": [{"name": "dry", "sql": POTASSIUM}]}, headers=A).json()
    assert r["valid"] and r["accepted"][0]["query"] == POTASSIUM
    assert "dry" not in [s["name"] for s in client.get("/api/v1/subscriptions", headers=A).json()["subscriptions"]]


# -- Who is calling: the proxy's identity, registered on first contact; its token, which Databricks compiles with -----
def test_the_caller_is_the_verified_identity_and_is_registered_on_first_contact(client, pg):
    assert client.get("/api/v1/subscriptions").status_code == 401
    owner = pg()
    try:
        r = client.get("/api/v1/subscriptions", headers=NEW)
        assert r.status_code == 200 and r.json()["app"] == "sp-new" and r.json()["subscriptions"] == []
        (role, hub, quota) = owner.run("SELECT app_role, hub, max_enabled_rules FROM subscription_registry.apps "
                                       "WHERE service_principal = 'sp-new'")[0]  # fmt: skip
        assert role.startswith("app_") and len(role) == 20 and hub == "edp_shared" and quota == api.RULE_QUOTA
        assert owner.run("SELECT rolcanlogin FROM pg_roles WHERE rolname = :r", r=role) == [[False]]
        assert client.get("/api/v1/subscriptions", headers=who("SP-NEW", "tok-new")).json()["app"] == "sp-new", (
            "the same app, whatever the case the proxy sends"
        )
        assert owner.run("SELECT count(*) FROM subscription_registry.apps WHERE lower(service_principal) = 'sp-new'"
                         )[0][0] == 1  # fmt: skip
    finally:
        forget(owner, "sp-new")


def test_a_person_is_a_caller_too_matched_whatever_the_case_of_the_email(client, pg):
    assert client.get("/api/v1/subscriptions", headers=who("SP-A", "tok-a")).json()["app"] == "app-a"
    owner = pg()
    try:
        r = client.get("/api/v1/subscriptions", headers=who("Dana@Example.com", "tok-a"))
        assert r.status_code == 200 and r.json()["app"] == "dana@example.com"
        assert client.get("/api/v1/subscriptions", headers=who("DANA@EXAMPLE.COM", "tok-a")).json()["app"] == (
            "dana@example.com"
        )
    finally:
        forget(owner, "dana@example.com")


def fresh(n: int) -> str:
    """A rule no earlier test registered (the registry outlives a test), so Databricks is asked to compile it."""
    return POTASSIUM.replace("> 6", f"> {n}")


ROUTES = {
    "declare": lambda c, h: declare(c, [("route-declare", fresh(101))], headers=h),
    "putSubscription": lambda c, h: c.put("/api/v1/subscriptions/route-put", json={"sql": fresh(102)}, headers=h),
    "validate": lambda c, h: c.post(
        "/api/v1/validate", json={"subscriptions": [{"name": "route-validate", "sql": fresh(103)}]}, headers=h
    ),  # fmt: skip
    "getStatus": lambda c, h: c.get("/api/v1/subscriptions?wait=1", headers=h),
    "getConnection": lambda c, h: c.get("/api/v1/connection", headers=h),
}


@pytest.mark.parametrize("route", sorted(ROUTES))
def test_every_route_that_compiles_does_so_with_the_callers_own_token(client, route):
    """Databricks compiles as the caller: the token the Apps proxy forwarded, never this App's identity."""
    if route == "getStatus":
        declare(client, [("route-status", fresh(104))])  # something to re-check
        client.described.clear()
        api._RECHECKED.clear()
    r = ROUTES[route](client, A)
    assert r.status_code == 200, r.text
    assert client.described and {d[2] for d in client.described} == {"tok-a"}, route
    assert all(d[1] in api.SOURCES for d in client.described), "compiled in the source's own catalog and schema"
    client.described.clear()
    r = ROUTES[route](client, {"X-Forwarded-Email": "sp-a"})  # the proxy forwarded no token
    assert r.status_code == 401 and r.json()["code"] == "CALLER_TOKEN_REQUIRED", route
    assert "user_api_scopes" in r.json()["message"] and not client.described


def test_the_api_never_compiles_as_its_own_identity():
    """No bare WorkspaceClient(): every Databricks call carries the caller's token (the one place it comes from)."""
    text = (ROOT / "src/subscription_api/app.py").read_text()
    assert "WorkspaceClient()" not in text
    assert text.count("WorkspaceClient(") == 1 and "token=token" in text
    assert text.count("def caller_token(") == 1


def test_a_caller_databricks_wont_run_sql_for_is_told_so(client):
    """No databricks-sql-access entitlement, or no CAN USE on the warehouse: the statement API refuses before any
    Unity Catalog check. One clear code, with Databricks' words."""
    r = declare(client, [("no-sql", fresh(111))], headers=who("sp-a", NO_ENTITLEMENT))
    assert r.status_code == 422 and r.json()["applied"] is False
    (refusal,) = r.json()["refused"]
    assert refusal["code"] == "CALLER_CANNOT_COMPILE" and "databricks-sql-access" in refusal["message"]
    v = client.post("/api/v1/validate", json={"subscriptions": [{"name": "no-sql", "sql": fresh(111)}]},
                    headers=who("sp-a", NO_ENTITLEMENT)).json()  # fmt: skip
    assert not v["valid"] and v["refused"][0]["code"] == "CALLER_CANNOT_COMPILE"
    c = client.get("/api/v1/connection", headers=who("sp-a", NO_ENTITLEMENT)).json()
    assert set(c["access"].values()) == {"CALLER_CANNOT_COMPILE"} and c["fields"] == []
    assert len(c["problems"]) == 1 and "databricks-sql-access" in c["problems"][0], "said once, not per source"


def test_compiled_shapes_are_remembered_per_caller(client):
    declare(client, [("shape-a", fresh(121))])
    declare(client, [("shape-b", fresh(122))], headers=B)  # the same shape, another caller
    assert len([q for q in compiled(client) if "Potassium" in q]) == 2, "B's grants aren't A's: compiled again as B"
    client.put("/api/v1/subscriptions/shape-a2", json={"sql": fresh(123)}, headers=A)
    assert len([q for q in compiled(client) if "Potassium" in q]) == 2, "A's shape, within the TTL: not again"


def test_rules_are_compiled_outside_any_registry_transaction(client, pg, monkeypatch):
    """A warehouse call can take seconds; no registry connection sits in a transaction while it runs."""
    seen = []
    real = api.describe_with_databricks

    def watching(sql, source, token):
        seen.append(pg().run("SELECT count(*) FROM pg_stat_activity WHERE usename = 'api' AND state LIKE 'idle in "
                             "transaction%'")[0][0])  # fmt: skip
        return real(sql, source, token)

    monkeypatch.setattr(api, "describe_with_databricks", watching)
    assert declare(client, [("k", POTASSIUM)]).status_code == 200
    assert client.put("/api/v1/subscriptions/k2", json={"sql": POTASSIUM.replace("> 6", "> 7")},
                      headers=A).status_code == 200  # fmt: skip
    assert seen and set(seen) == {0}


# -- The destination: part of the first declare -----------------------------------------------------------------------
def test_the_first_declare_names_the_destination_which_then_stays_while_rules_exist(client, pg):
    owner = pg()
    try:
        r = declare(client, [("k", POTASSIUM)], headers=NEW)
        assert r.status_code == 422 and r.json()["applied"] is False
        assert r.json()["refused"][0]["code"] == "DESTINATION_REQUIRED" and not client.described, "before compiling"
        r = client.put("/api/v1/subscriptions/k", json={"sql": POTASSIUM}, headers=NEW)
        assert r.status_code == 422 and r.json()["refused"][0]["code"] == "DESTINATION_REQUIRED"

        taken = {"topic": "cat.subscribers.app-a", "credential": "sub_app_new_eventhubs"}
        r = declare(client, [("k", POTASSIUM)], headers=NEW, destination=taken)
        assert r.status_code == 422 and r.json()["refused"][0]["code"] == "DESTINATION_TAKEN"
        assert owner.run("SELECT destination_topic FROM subscription_registry.apps WHERE service_principal = 'sp-new'"
                         ) == [[None]], "refused: nothing applied, the destination included"  # fmt: skip

        r = declare(client, [("k", POTASSIUM)], headers=NEW, destination=DEST_NEW)
        assert r.status_code == 200 and r.json()["accepted"][0]["destination"] == DEST_NEW["topic"]
        c = client.get("/api/v1/connection", headers=NEW).json()
        assert (c["registered"], c["topic"], c["credential"]) == (True, DEST_NEW["topic"], DEST_NEW["credential"])
        assert declare(client, [("k", POTASSIUM)], headers=NEW).status_code == 200, "on file: optional from now on"
        assert declare(client, [("k", POTASSIUM)], headers=NEW, destination=DEST_NEW).status_code == 200, "the same"

        moved = DEST_NEW | {"topic": "cat.subscribers.app-new-2"}
        r = declare(client, [("k", POTASSIUM)], headers=NEW, destination=moved)
        assert r.status_code == 422 and r.json()["refused"][0]["code"] == "DESTINATION_IMMUTABLE"
        r = client.put("/api/v1/subscriptions/k", json={"sql": POTASSIUM, "destination": moved}, headers=NEW)
        assert r.status_code == 422 and r.json()["refused"][0]["code"] == "DESTINATION_IMMUTABLE"
        assert declare(client, [], headers=NEW).json()["cancelled"][0]["name"] == "k"
        r = declare(client, [("k", POTASSIUM)], headers=NEW, destination=moved)
        assert r.status_code == 200 and r.json()["accepted"][0]["destination"] == moved["topic"]
        r = client.put("/api/v1/subscriptions/k", json={"sql": POTASSIUM, "destination": moved |
                       {"credential": "sub_app_new_v2"}}, headers=NEW)  # fmt: skip
        assert r.status_code == 200 and client.get("/api/v1/connection", headers=NEW).json()["credential"] == (
            "sub_app_new_v2"
        ), "only the app reads with its credential: it may change"
    finally:
        forget(owner, "sp-new")


# -- The platform's part: the sources (and nothing per app) -----------------------------------------------------------
EPIC_RULE = "SELECT patient_id, msg_type FROM epic_realtime WHERE msg_type = 'ORU^R01'"


def test_rules_name_the_delta_tables_the_hub_reads_when_it_reads_tables(client, monkeypatch):
    """HL7_SOURCE_TABLES (= the hub's hl7.subscriptions.tables): rules say FROM <table>, bare or in full, and not a
    silver source; Databricks compiles them in the table's own catalog and schema."""

    def check(*items):
        r = client.post("/api/v1/validate", json={"subscriptions": [{"name": n, "sql": s} for n, s in items]},
                        headers=A).json()  # fmt: skip
        return [a["name"] for a in r["accepted"]], {x["name"]: x["code"] for x in r["refused"]}

    assert api.SOURCES == rules.SOURCES, "unset: the silver sources"
    assert check(("table", EPIC_RULE), ("silver", POTASSIUM)) == (["silver"], {"table": "SQL_NOT_ALLOWED"})
    monkeypatch.setattr(api, "TABLES", api.configured_tables("cat.epic.epic_realtime", "cat", "hl7_realtime"))
    monkeypatch.setattr(api, "SOURCES", frozenset(api.TABLES))
    assert check(("table", EPIC_RULE), ("silver", POTASSIUM)) == (["table"], {"silver": "SQL_NOT_ALLOWED"})
    assert check(("full", EPIC_RULE.replace("FROM epic_realtime", "FROM cat.epic.epic_realtime"))) == (["full"], {})
    assert check(("elsewhere", EPIC_RULE.replace("FROM epic_realtime", "FROM other.epic.epic_realtime"))) == (
        [], {"elsewhere": "SQL_NOT_ALLOWED"})  # fmt: skip
    assert {d[1] for d in client.described} == {"epic_realtime", "silver_observations"}
    r = client.put("/api/v1/subscriptions/table", json={"sql": EPIC_RULE}, headers=C)
    assert r.status_code == 200 and r.json()["query"] == EPIC_RULE
    c = client.get("/api/v1/connection", headers=C).json()
    assert c["sources"] == ["epic_realtime"] and c["fields"] == ["msg_type", "observation_cd", "patient_id"]


def test_the_apps_sources_come_from_hl7_source_tables():
    out = subprocess.run(
        [sys.executable, "-c", "from subscription_api import app; print(sorted(app.SOURCES), app.TABLES)"],
        env={**os.environ, "PYTHONPATH": str(ROOT / "src"), "HL7_SOURCE_TABLES": "cat.epic.epic_realtime"},
        capture_output=True, text=True, check=True,
    )  # fmt: skip
    assert out.stdout.strip() == "['epic_realtime'] {'epic_realtime': 'cat.epic.epic_realtime'}"
    out = subprocess.run(
        [sys.executable, "-c", "from subscription_api import app; print(app.TABLES['silver_orders'])"],
        env={**os.environ, "PYTHONPATH": str(ROOT / "src"), "HL7_SOURCE_TABLES": "", "HL7_CATALOG": "c",
             "HL7_SCHEMA": "s"},
        capture_output=True, text=True, check=True,
    )  # fmt: skip
    assert out.stdout.strip() == "c.s.silver_orders", "silver mode: the platform's own tables"


def test_the_guide_and_the_quota_come_from_the_apps_environment():
    out = subprocess.run(
        [sys.executable, "-c", "from subscription_api import app; print(app.RULE_QUOTA, app.RECHECK_SECONDS); "
         "print(app.SUBSCRIBER_GROUP in app.DESCRIPTION, app.DESCRIPTION.count(app.SUBSCRIBER_GROUP))"],
        env={**os.environ, "PYTHONPATH": str(ROOT / "src"), "HL7_SUBSCRIBER_GROUP": "my-subscribers",
             "HL7_APP_RULE_QUOTA": "7", "HL7_RECHECK_SECONDS": "30"},
        capture_output=True, text=True, check=True,
    )  # fmt: skip
    assert out.stdout.split("\n")[:2] == ["7 30", "True 2"]
    assert (api.RULE_QUOTA, api.RECHECK_SECONDS, api.SUBSCRIBER_GROUP) == (200, 600, "hl7-subscribers"), "defaults"
    for word in (
        "ACCESS",
        "service credential",
        "curl",
        "temporary-service-credentials",
        "DESTINATION_REQUIRED",
        "DESTINATION_TAKEN",
        "DESTINATION_IMMUTABLE",
        "APP_RULE_LIMIT_REACHED",
        "ACCESS_REVOKED",
        "CALLER_TOKEN_REQUIRED",
        "CALLER_CANNOT_COMPILE",
        "databricks-sql-access",
        "notificationId",
    ):
        assert word in api.DESCRIPTION, word


def test_an_apps_quota_follows_the_apps_setting(client, pg, monkeypatch):
    owner = pg()
    monkeypatch.setattr(api, "RULE_QUOTA", 1)
    try:
        declare(client, [("k", POTASSIUM)], headers=NEW, destination=DEST_NEW)
        assert owner.run("SELECT max_enabled_rules FROM subscription_registry.apps WHERE service_principal = 'sp-new'"
                         ) == [[1]]  # fmt: skip
        r = client.put("/api/v1/subscriptions/k2", json={"sql": POTASSIUM.replace("> 6", "> 7")}, headers=NEW)
        assert r.status_code == 422 and r.json()["refused"][0]["code"] == "APP_RULE_LIMIT_REACHED"
        assert "sp-new runs at most 1 rules" in r.json()["refused"][0]["message"]
        assert client.get("/api/v1/subscriptions", headers=A).status_code == 200
        assert owner.run("SELECT max_enabled_rules FROM subscription_registry.apps WHERE app_role = 'app_a'") == [
            [1]
        ], "an existing app's quota is brought to the App's setting on its next call"
    finally:
        forget(owner, "sp-new")
        owner.run("UPDATE subscription_registry.apps SET max_enabled_rules = 200 WHERE app_role = 'app_a'")


def test_a_dropped_registry_connection_is_replaced_not_reused(client, pg):
    """Lakebase closes idle connections (and suspends when idle): the next call must open a new one, not fail on the
    dead one, and a connection that failed must never go back to the pool."""
    assert declare(client, [("critical-k", POTASSIUM)]).status_code == 200
    pg().run("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename = 'api'")

    for _ in range(3):
        assert client.get("/api/v1/subscriptions", headers=A).status_code == 200
        assert client.get("/api/v1/connection", headers=A).status_code == 200
    assert declare(client, [("critical-k", POTASSIUM)]).json()["accepted"][0]["unchanged"]


# -- /connection: what you have and what's missing, for any caller ---------------------------------------------------
def test_the_connection_is_everything_an_app_needs_to_read_its_own_topic(client):
    """An app configures only its service principal and the API: its topic and Kafka connection come from here."""
    a = client.get("/api/v1/connection", headers=A).json()
    assert a == {
        "app": "app-a",
        "principal": "sp-a",
        "registered": True,
        "topic": "cat.subscribers.app-a",
        "credential": "sub_app_a_eventhubs",
        "bootstrapServers": "ns1.servicebus.windows.net:9093",
        "tokenScope": "https://ns1.servicebus.windows.net/.default",
        "hub": "edp_shared",
        "sources": sorted(rules.SOURCES),
        "fields": ["msg_type", "observation_cd_desc", "patient_id", "units", "value_num"],
        "access": {"silver_diagnoses": "TABLE_OR_VIEW_NOT_FOUND", "silver_documents": "TABLE_OR_VIEW_NOT_FOUND",
                   "silver_encounters": "ok", "silver_observations": "ok", "silver_orders": "INSUFFICIENT_PERMISSIONS"},
        "problems": ["silver_diagnoses: [TABLE_OR_VIEW_NOT_FOUND] cat.hl7_realtime.silver_diagnoses",
                     "silver_documents: [TABLE_OR_VIEW_NOT_FOUND] cat.hl7_realtime.silver_documents",
                     "silver_orders: [INSUFFICIENT_PERMISSIONS] User does not have SELECT on Table "
                     "'cat.hl7_realtime.silver_orders'"],
    }  # fmt: skip
    b = client.get("/api/v1/connection", headers=B).json()
    assert (b["topic"], b["credential"]) == ("cat.subscribers.app-b", "sub_app_b_eventhubs"), "each app its own"
    assert b["fields"] == ["msg_type", "observation_cd_desc", "patient_id", "units", "value_num"]
    c = client.get("/api/v1/connection", headers=C).json()
    assert (c["hub"], c["topic"]) == ("bu_demo", "cat.subscribers.app-c"), "an app on a team's hub: same contract"
    assert c["access"]["silver_encounters"] == "INSUFFICIENT_PERMISSIONS" and "msg_type" not in c["fields"]
    assert declare(client, [("k", POTASSIUM)]).json()["accepted"][0]["destination"] == a["topic"], "= declare's topic"
    assert client.get("/api/v1/connection").status_code == 401
    assert client.post("/api/v1/connection/token", headers=A).status_code in (404, 405), "apps mint their own token"


def test_the_connection_tells_an_unregistered_or_denied_caller_what_is_missing(client, pg):
    """Anyone with CAN USE on the App may ask: not registered yet, no destination yet, and per source whether SELECT
    compiles as them (INSUFFICIENT_PERMISSIONS: ask for membership of the group). Looking doesn't register."""
    owner = pg()
    try:
        r = client.get("/api/v1/connection", headers=NEW)
        assert r.status_code == 200
        c = r.json()
        assert (c["app"], c["principal"], c["registered"], c["topic"], c["credential"]) == (
            "sp-new", "sp-new", False, None, None)  # fmt: skip
        assert c["hub"] == "edp_shared", "where a new app lands"
        assert c["access"]["silver_observations"] == "ok" and c["access"]["silver_encounters"] == (
            "INSUFFICIENT_PERMISSIONS"
        )
        assert c["fields"] == ["observation_cd_desc", "patient_id", "units", "value_num"]
        assert owner.run("SELECT count(*) FROM subscription_registry.apps WHERE service_principal = 'sp-new'"
                         )[0][0] == 0, "a look doesn't register"  # fmt: skip
        d = client.get("/api/v1/connection", headers=who("sp-denied")).json()
        assert (
            set(d["access"].values()) == {"INSUFFICIENT_PERMISSIONS", "TABLE_OR_VIEW_NOT_FOUND"} and d["fields"] == []
        )
        assert any("SELECT on Table" in p for p in d["problems"])
    finally:
        forget(owner, "sp-new")


def test_a_callers_access_is_remembered_only_when_clean(client, monkeypatch):
    """An all-clear is kept RECHECK_SECONDS (the warehouse isn't asked on every look); a denial isn't, so a grant shows
    at once."""
    monkeypatch.setitem(READS, "tok-ok", set(TABLE_COLUMNS) - {"cat.epic.epic_realtime"})
    for key in ("cat.hl7_realtime.silver_diagnoses", "cat.hl7_realtime.silver_documents"):
        monkeypatch.setitem(TABLE_COLUMNS, key, {"patient_id"})
        READS["tok-ok"].add(key)
    ok = who("sp-a", "tok-ok")
    assert set(client.get("/api/v1/connection", headers=ok).json()["access"].values()) == {"ok"}
    n = len(client.described)
    client.get("/api/v1/connection", headers=ok)
    assert len(client.described) == n, "remembered"
    client.get("/api/v1/connection", headers=who("sp-denied"))
    m = len(client.described)
    client.get("/api/v1/connection", headers=who("sp-denied"))
    assert len(client.described) > m, "a denial is asked again"


def test_the_connection_says_so_when_the_platform_set_no_namespace(client, monkeypatch):
    monkeypatch.setattr(api, "EVENTHUBS_NAMESPACE", "")
    r = client.get("/api/v1/connection", headers=A)
    assert r.status_code == 503 and r.json()["code"] == "NOT_CONFIGURED"


def test_the_root_is_the_guide(client):
    r = client.get("/", follow_redirects=False)
    assert r.status_code in (302, 307) and r.headers["location"] == "/docs"
    assert client.get("/docs").status_code == 200
    assert "/" not in api.app.openapi()["paths"]


# -- Keep checking: a rule the caller can no longer compile is revoked ------------------------------------------------
def test_access_lost_later_revokes_the_rules_on_that_source_and_the_hub_stops_them(client, pg, monkeypatch):
    from hl7rt.registry import Pool, Registry

    declare(client, [("k", POTASSIUM), ("adt", "SELECT patient_id FROM silver_encounters WHERE msg_type = 'ADT^A04'")])
    owner = pg()
    verdicts(owner, "app_a")
    beat(owner)
    beat(owner, source="silver_encounters")
    assert client.get("/api/v1/subscriptions", headers=A).json()["state"] == "READY"
    hub = Registry(Pool(lambda: pg("owner"), 1), "edp_shared", "realtime", sources=["silver_observations"])
    try:
        placed = {row.rule.name: row for row in hub.refresh()[0]}
        assert placed["k"].enabled
        monkeypatch.setitem(READS, "tok-a", READS["tok-a"] - {"cat.hl7_realtime.silver_observations"})  # SELECT revoked
        api._RECHECKED.clear()
        n = len(client.described)
        r = client.get("/api/v1/subscriptions?wait=5", headers=A).json()
        assert r["state"] == "FAILED" and r["problems"] == ["k: ACCESS_REVOKED: INSUFFICIENT_PERMISSIONS"]
        listed = {s["name"]: s for s in r["subscriptions"]}
        assert (listed["k"]["enabled"], listed["k"]["disabledReason"]) == (
            False,
            "ACCESS_REVOKED: INSUFFICIENT_PERMISSIONS",
        )
        assert listed["adt"]["enabled"] and listed["adt"]["disabledReason"] is None, "another source: untouched"
        rechecked = client.described[n:]
        assert sorted(d[1] for d in rechecked) == ["silver_encounters", "silver_observations"], "one per source"
        assert any("`observation_cd_desc`, `patient_id`, `value_num`" in d[0] for d in rechecked), "its rules' columns"
        changed = {row.rule.name: row for row in hub.refresh()[0]}
        assert not changed["k"].enabled, "the hub reports it CANCELLED at its next refresh"
        n = len(client.described)
        client.get("/api/v1/subscriptions", headers=A)
        assert len(client.described) == n, "checked again only after RECHECK_SECONDS"
        assert client.get("/api/v1/subscriptions", headers=A).json()["state"] == "FAILED", "until the app acts"
        monkeypatch.setitem(READS, "tok-a", READS["tok-a"] | {"cat.hl7_realtime.silver_observations"})  # granted back
        back = declare(client, [("k", POTASSIUM), ("adt", "SELECT patient_id FROM silver_encounters WHERE msg_type = "
                                                            "'ADT^A04'")]).json()  # fmt: skip
        assert {a["name"]: a["unchanged"] for a in back["accepted"]} == {"k": False, "adt": True}
        verdicts(owner, "app_a")
        s = client.get("/api/v1/subscriptions", headers=A).json()
        assert s["state"] == "READY" and {x["name"]: x["disabledReason"] for x in s["subscriptions"]}["k"] is None
    finally:
        hub.close()


def test_a_revoked_rule_the_app_no_longer_declares_is_cancelled_like_any_other(client, pg):
    declare(client, [("k", POTASSIUM)])
    api._RECHECKED.clear()
    pg("app_a").run("SELECT subscription_api.revoke('ACCESS_REVOKED: x', 'silver_observations')")
    assert client.get("/api/v1/subscriptions", headers=A).json()["state"] == "FAILED"
    r = declare(client, []).json()
    assert [c["name"] for c in r["cancelled"]] == ["k"]
    assert client.get("/api/v1/subscriptions", headers=A).json()["state"] == "READY"


def test_a_check_that_reached_no_verdict_revokes_nothing(client, monkeypatch):
    """The warehouse down, the network, or the caller's entitlement gone: not Databricks' word on the caller's grants.
    Nothing is revoked; the check runs again next time."""
    declare(client, [("undecided", fresh(131))])
    api._RECHECKED.clear()
    r = client.get("/api/v1/subscriptions", headers=who("sp-a", NO_ENTITLEMENT)).json()
    assert {s["name"]: s["enabled"] for s in r["subscriptions"]}["undecided"]
    api._RECHECKED.clear()

    def down(sql, source, token):
        raise TimeoutError("warehouse")

    monkeypatch.setattr(api, "describe_with_databricks", down)
    r = client.get("/api/v1/subscriptions", headers=A).json()
    assert {s["name"]: s["enabled"] for s in r["subscriptions"]}["undecided"] and r["state"] != "FAILED"
    assert "sp-a" not in api._RECHECKED, "tried again next time"


# -- The hub's side of the contract, unchanged ------------------------------------------------------------------------
def test_apps_only_see_and_cancel_their_own(client):
    declare(client, [("mine", POTASSIUM)])
    assert "mine" not in [s["name"] for s in client.get("/api/v1/subscriptions", headers=B).json()["subscriptions"]]
    r = client.delete("/api/v1/subscriptions/mine", headers=B)
    assert r.status_code == 404 and r.json()["code"] == "NOT_FOUND_OR_INACCESSIBLE"


def test_wait_reports_pending_then_ready_once_the_hub_runs_the_revision(client, pg):
    sid = declare(client, [("wait-me", POTASSIUM)]).json()["accepted"][0]["subscriptionId"]
    assert client.get("/api/v1/subscriptions", headers=A).json()["state"] == "PENDING"
    owner = pg()
    assert sid
    verdicts(owner, "app_a")
    beat(owner)
    beat(owner, tier="deferred")
    ready = client.get("/api/v1/subscriptions?wait=5", headers=A).json()
    assert ready["state"] == "READY" and ready["hubName"] == "edp_shared"
    assert {(h["hub"], h["tier"], h["source"]) for h in ready["heartbeats"]} >= {
        ("edp_shared", "realtime", "silver_observations")}  # fmt: skip
    assert {s["hub"] for s in ready["subscriptions"] if s["enabled"] and s["tier"] == "realtime"} == {"edp_shared"}


def test_a_placed_revision_is_ready(client, pg):
    """PLACED: the hub has the revision in its matcher, so it decides every record from now on (ACTIVE comes with the
    first batch it decides)."""
    declare(client, [("placed-k", POTASSIUM)], headers=C)
    owner = pg()
    verdicts(owner, "app_c", "PLACED")
    beat(owner, hub="bu_demo")
    got = client.get("/api/v1/subscriptions?wait=2", headers=C).json()
    assert got["state"] == "READY"
    assert {s["name"]: s for s in got["subscriptions"]}["placed-k"]["state"] == "PLACED"


def test_a_team_hub_app_is_stale_when_its_own_hub_stops_whoever_else_runs(client, pg):
    declare(client, [("team-k", POTASSIUM)], headers=C)
    owner = pg()
    verdicts(owner, "app_c")
    beat(owner, hub="edp_shared")  # the shared hub is fine: that's not where app-c's rules run
    stop(owner, "bu_demo")
    stale = client.get("/api/v1/subscriptions", headers=C).json()
    assert stale["state"] == "HUB_STALE" and "silver_observations" in stale["problems"][0]
    assert stale["hubName"] == "bu_demo" and "silver_observations" not in stale["hub"]
    beat(owner, hub="bu_demo")
    assert client.get("/api/v1/subscriptions", headers=C).json()["state"] == "READY"


def test_a_verdict_from_another_hub_doesnt_count(client, pg):
    declare(client, [("elsewhere-k", POTASSIUM.replace("> 6", "> 5"))], headers=C)
    owner = pg()
    owner.run(
        "INSERT INTO subscription_registry.status (subscription_id, hub, revision, state) "
        "SELECT subscription_id, 'edp_shared', revision, 'ACTIVE' FROM subscription_registry.subscriptions "
        "WHERE owner = 'app_c' AND name = 'elsewhere-k' ON CONFLICT (subscription_id, hub) DO NOTHING"
    )
    beat(owner, hub="bu_demo")
    got = {s["name"]: s for s in client.get("/api/v1/subscriptions", headers=C).json()["subscriptions"]}
    assert got["elsewhere-k"]["state"] == "PENDING"


def test_a_team_hub_apps_deferred_rule_waits_for_the_shared_deferred_hub(client, pg):
    r = client.put("/api/v1/subscriptions/team-billing", headers=C, json={"sql": POTASSIUM, "tier": "deferred"})
    assert r.status_code == 200 and r.json()["hub"] == "edp_shared"
    owner = pg()
    verdicts(owner, "app_c")
    beat(owner, hub="bu_demo")
    stop(owner, "edp_shared", tier="deferred")
    stale = client.get("/api/v1/subscriptions", headers=C).json()
    assert stale["state"] == "HUB_STALE" and "deferred:silver_observations" in stale["problems"][0]
    beat(owner, hub="edp_shared", tier="deferred")
    assert client.get("/api/v1/subscriptions", headers=C).json()["state"] == "READY"
    client.delete("/api/v1/subscriptions/team-billing", headers=C)


def test_the_rule_cap_is_a_refusal_and_applies_nothing(client, pg):
    owner = pg()
    enabled = owner.run("SELECT subscription_registry.enabled_rules('edp_shared', 'realtime')")[0][0]
    owner.run("UPDATE subscription_registry.hubs SET max_enabled_rules = :v WHERE name = 'edp_shared'", v=enabled + 1)
    try:
        r = declare(client, [("cap-a", POTASSIUM), ("cap-b", POTASSIUM.replace("> 6", "> 9"))])
        assert r.status_code == 422 and r.json()["applied"] is False
        assert r.json()["refused"][0]["code"] == "RULE_LIMIT_REACHED" and "edp_shared" in r.json()["refused"][0][
            "message"]  # fmt: skip
        names = [s["name"] for s in client.get("/api/v1/subscriptions", headers=A).json()["subscriptions"]]
        assert "cap-a" not in names, "atomic: the first rule fit, but nothing was applied"
    finally:
        owner.run("UPDATE subscription_registry.hubs SET max_enabled_rules = 2000 WHERE name = 'edp_shared'")


def test_names_are_checked_before_anything_else(client):
    r = declare(client, [("Bad Name!", POTASSIUM)])
    assert r.status_code == 422 and r.json()["refused"][0]["code"] == "INVALID_NAME"
    r = declare(client, [("same", POTASSIUM), ("same", POTASSIUM)])
    assert r.status_code == 422 and r.json()["code"] == "DUPLICATE_NAME"
    assert not compiled(client), "nothing reached Databricks"


def test_declaring_nothing_cancels_everything(client):
    declare(client, [("gone-1", POTASSIUM), ("gone-2", POTASSIUM.replace("> 6", "> 8"))])
    r = declare(client, []).json()
    assert r["applied"] and {c["name"] for c in r["cancelled"]} >= {"gone-1", "gone-2"}
    assert client.get("/api/v1/subscriptions", headers=A).json()["state"] == "READY", "nothing left to wait for"


def test_a_case_insensitive_rule_is_stored_in_canonical_form(client):
    r = declare(client, [("upper", "SELECT PATIENT_ID FROM SILVER_OBSERVATIONS WHERE VALUE_NUM > 6")])
    assert r.json()["accepted"][0]["query"] == "SELECT patient_id FROM silver_observations WHERE value_num > 6"


def test_a_template_is_accepted_and_ignored(client):
    """Kept in the contract (version 1 only adds): what a rule may read is the caller's own grants now."""
    r = client.put("/api/v1/subscriptions/tpl-k", headers=A, json={"sql": POTASSIUM, "template": "lab-values"})
    assert r.status_code == 200 and r.json()["template"] is None
    listed = {s["name"]: s for s in client.get("/api/v1/subscriptions", headers=A).json()["subscriptions"]}
    assert listed["tpl-k"]["template"] is None
    assert api.app.openapi()["components"]["schemas"]["Item"]["properties"]["template"]["deprecated"] is True


def test_a_deferred_subscription_waits_for_the_deferred_hub(client, pg):
    r = client.put("/api/v1/subscriptions/billing-k", headers=A, json={"sql": POTASSIUM, "tier": "deferred"})
    assert r.status_code == 200 and r.json()["tier"] == "deferred"
    listed = {s["name"]: s for s in client.get("/api/v1/subscriptions", headers=A).json()["subscriptions"]}
    assert listed["billing-k"]["tier"] == "deferred"
    owner = pg()
    verdicts(owner, "app_a")
    beat(owner)
    stop(owner, "edp_shared", tier="deferred")
    stale = client.get("/api/v1/subscriptions", headers=A).json()
    assert stale["state"] == "HUB_STALE" and "deferred:silver_observations" in stale["problems"][0]
    beat(owner, tier="deferred")
    assert client.get("/api/v1/subscriptions", headers=A).json()["state"] == "READY"


def test_editing_a_rules_literals_reuses_databricks_compile_of_its_shape(client):
    """A patient-list edit changes only literals: Databricks compiled that shape already, so the edit skips the
    warehouse (and the hub check still runs on every revision)."""

    def sql(ids):
        return (f"SELECT patient_id, value_num FROM silver_observations WHERE patient_id IN ({ids}) "
                "AND observation_cd_desc = 'Potassium'")  # fmt: skip

    for ids in ("'P1'", "'P1', 'P2'", "'P2', 'P3', 'P4'"):
        r = client.put("/api/v1/subscriptions/census", headers=A, json={"sql": sql(ids)})
        assert r.status_code == 200, r.text
    assert sum("IN ('P" in q for q in compiled(client)) == 1, "one compile per shape"
    typo = client.put(
        "/api/v1/subscriptions/census",
        headers=A,
        json={"sql": sql("'P9'").replace("value_num", "units").replace("units FROM", "unitz FROM")},
    )
    assert typo.status_code == 422, "a new shape is compiled (and refused) as before"
