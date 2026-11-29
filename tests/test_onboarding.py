"""`make registry` onboards the subscription hubs, against a real PostgreSQL with src/registry/registry.sql applied:
edp_shared and each team hub of terraform var subscriber_hubs, with the team hub's own login role, so its pipeline
reads the registry as itself, not as the owner. Apps aren't onboarded: they register themselves through the API, and the
platform moves one to a team hub with an UPDATE; a hub gone from the config sends its apps back to edp_shared first."""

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


def _hub(app_id, cap=2000):
    return {"application_id": app_id, "max_enabled_rules": cap}


def _hubs(db):
    rows = db.run("SELECT name, principal, eventhubs_credential, max_enabled_rules, runs_deferred "
                  "FROM subscription_registry.hubs")  # fmt: skip
    return {r[0]: tuple(r[1:]) for r in rows}


def _app_hubs(db):
    return dict(db.run("SELECT app_name, hub FROM subscription_registry.apps"))


def _member(db, role, of):
    return bool(db.run("SELECT pg_has_role(:r, :g, 'MEMBER')", r=role, g=of)[0][0])


def _role_exists(db, role):
    return bool(db.run("SELECT 1 FROM pg_roles WHERE rolname = :r", r=role))


def test_a_team_hub_is_registered_with_its_own_login_and_apps_stay_where_the_registry_put_them(registry, db):
    """conftest's app-c is on bu_demo (the platform's UPDATE); onboarding the hubs doesn't move any app."""
    before = _app_hubs(db)
    registry.onboard_hubs(db, {"bu_demo": _hub("sp-hub", 500)}, "owner", "cat")
    assert _hubs(db) == {
        "edp_shared": ("owner", "cat_eventhubs", 2000, True),  # the platform's: runs as the deployer, runs deferred
        "bu_demo": ("sp-hub", "hub_bu_demo_eventhubs", 500, False),
    }
    assert _app_hubs(db) == before == {"app-a": "edp_shared", "app-b": "edp_shared", "app-c": "bu_demo"}
    assert _member(db, "sp-hub", "hub_bu_demo") and _member(db, "hub_bu_demo", "hub")
    assert not _member(db, "sp-hub", "subscriber") and not _member(db, "sp-hub", "subscription_service")


def test_onboarding_again_changes_nothing(registry, db):
    before = (_hubs(db), _app_hubs(db))
    assert registry.onboard_hubs(db, {"bu_demo": _hub("sp-hub", 500)}, "owner", "cat") == [
        "ok       hub bu_demo runs as sp-hub (hub_bu_demo, hub_bu_demo_eventhubs)"
    ]
    assert (_hubs(db), _app_hubs(db)) == before


def test_a_new_service_principal_for_a_hub_replaces_the_old_one(registry, db):
    registry.onboard_hubs(db, {"bu_demo": _hub("sp-hub-2", 500)}, "owner", "cat")
    assert _hubs(db)["bu_demo"][0] == "sp-hub-2"
    assert _member(db, "sp-hub-2", "hub_bu_demo") and not _member(db, "sp-hub", "hub_bu_demo")


def test_edp_shared_writes_with_the_credential_it_is_given(registry, db):
    """The subscription layer's bundle names edp_shared's credential (its target's eh_service_credential)."""
    registry.onboard_hubs(db, {"bu_demo": _hub("sp-hub-2", 500)}, "owner", "cat", "lab_hub_eh")
    assert _hubs(db)["edp_shared"] == ("owner", "lab_hub_eh", 2000, True)


def test_a_hub_removed_from_terraform_sends_its_apps_back_to_edp_shared_then_is_deleted(registry, db):
    done = registry.onboard_hubs(db, {}, "owner", "cat")
    assert done == ["moved    app app-c to hub edp_shared (hub bu_demo is gone)",
                    "removed  hub bu_demo (no longer in subscriber_hubs)"]  # fmt: skip
    assert set(_hubs(db)) == {"edp_shared"}
    assert _app_hubs(db) == {"app-a": "edp_shared", "app-b": "edp_shared", "app-c": "edp_shared"}
    assert not _role_exists(db, "hub_bu_demo")


def test_the_registry_keeps_the_apps_own_roles_when_the_bootstrap_sweeps_old_ones(registry, db):
    """The API's register() creates app_<16 hex> roles in `subscriber`; the bootstrap's sweep of the old direct-access
    roles (SP-named, from the Data API design) spares anything named app_*, so a registered app keeps its role."""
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
