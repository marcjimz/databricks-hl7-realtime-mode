"""The registry init seeds the hub's row and sweeps the old direct-access roles, against a real PostgreSQL with
src/registry/registry.sql applied. Apps aren't onboarded: they register themselves through the API."""

import importlib.util
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture(scope="module")
def registry():
    spec = importlib.util.spec_from_file_location("registry_bootstrap", ROOT / "infra/registry.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def db(pg):
    conn = pg()
    yield conn
    conn.close()


def _config(registry, **overrides):
    values = {
        "catalog": "cat", "schema": "hl7_realtime", "hub_schema": "hl7_subscriptions", "project": "p",
        "endpoint": "projects/p/branches/production/endpoints/primary", "database": "databricks_postgres",
        "warehouse_id": "wh", "api_app": "hl7-subscriptions-dev", "hub_credential": "cat_eventhubs",
        "tables": {"silver_orders": "cat.hl7_realtime.silver_orders"},
    }  # fmt: skip
    return registry.Config(**{**values, **overrides})


def _hubs(db):
    rows = db.run("SELECT name, principal, eventhubs_credential, max_enabled_rules, runs_deferred "
                  "FROM subscription_registry.hubs")  # fmt: skip
    return {r[0]: tuple(r[1:]) for r in rows}


def _app_hubs(db):
    return dict(db.run("SELECT app_name, hub FROM subscription_registry.apps"))


def _member(db, role, of):
    return bool(db.run("SELECT pg_has_role(:r, :g, 'MEMBER')", r=role, g=of)[0][0])


def test_the_hub_is_seeded_as_the_deployer_and_apps_stay_where_the_registry_put_them(registry, db):
    """conftest's app-c sits on a team hub (the platform's UPDATE); seeding edp_shared moves no app."""
    before = (_hubs(db), _app_hubs(db))
    registry.seed_hub(db, _config(registry), "owner")
    assert _hubs(db)["edp_shared"] == ("owner", "cat_eventhubs", 2000, True), "runs as the deployer, runs deferred"
    assert _app_hubs(db) == before[1] == {"app-a": "edp_shared", "app-b": "edp_shared", "app-c": "bu_demo"}
    assert {k: v for k, v in _hubs(db).items() if k != "edp_shared"} == {k: v for k, v in before[0].items()
                                                                          if k != "edp_shared"}  # fmt: skip


def test_seeding_again_changes_nothing_but_the_credential_it_is_given(registry, db):
    registry.seed_hub(db, _config(registry, hub_credential="lab_hub_eh"), "owner")
    assert _hubs(db)["edp_shared"] == ("owner", "lab_hub_eh", 2000, True), "the target's eh_service_credential"
    before = (_hubs(db), _app_hubs(db))
    registry.seed_hub(db, _config(registry, hub_credential="lab_hub_eh"), "owner")
    assert (_hubs(db), _app_hubs(db)) == before


def test_the_registry_keeps_the_apps_own_roles_when_the_init_sweeps_old_ones(registry, db):
    """The API's register() creates app_<16 hex> roles in `subscriber`; the init's sweep of the old direct-access roles
    (SP-named, from the Data API design) spares anything named app_*, so a registered app keeps its role."""
    db.run("SELECT subscription_api.register('sp-registered', 200)")
    (role,) = db.run("SELECT app_role FROM subscription_registry.apps WHERE service_principal = 'sp-registered'")[0]
    assert role.startswith("app_") and len(role) == 20 and _member(db, role, "subscriber")
    sweep = (ROOT / "infra/registry.py").read_text()
    assert "r.rolname !~ '^app_'" in sweep, "the sweep spares the apps' roles"
    db.run('CREATE ROLE "00000000-0000-4000-8000-00000000abcd" LOGIN IN ROLE subscriber')  # an old direct-access role
    members = ("SELECT r.rolname FROM pg_auth_members m JOIN pg_roles r ON r.oid = m.member "
               "JOIN pg_roles g ON g.oid = m.roleid WHERE g.rolname = 'subscriber' AND r.rolname !~ '^app_' "
               "AND r.rolname <> 'owner'")  # fmt: skip
    swept = {r for (r,) in db.run(members)}
    assert "00000000-0000-4000-8000-00000000abcd" in swept and role not in swept
    db.run("DELETE FROM subscription_registry.apps WHERE app_role = :r", r=role)
    db.run(f"DROP ROLE {role}")
    db.run('DROP ROLE "00000000-0000-4000-8000-00000000abcd"')
