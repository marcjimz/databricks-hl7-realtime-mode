"""infra/registry.py's input, the bundle's variables (the init job's argv, or `--target` through the CLI), and the pure
parts of what it produces: nothing per app (apps register themselves), the admin grants it prints, and the example apps'
settings on dev."""

import importlib.util
import json
import subprocess
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
SP = "0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d"


@pytest.fixture(scope="module")
def registry():
    spec = importlib.util.spec_from_file_location("registry_bootstrap", ROOT / "infra/registry.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


VALUES = {
    "catalog": "lab", "schema": "hl7_realtime", "hub_schema": "hl7_subscriptions",
    "subscription_tables": "main.clinical.epic_realtime, `main`.clinical.adt_events",
    "registry_project": "hl7-subscriptions-lab", "registry_database": "databricks_postgres",
    "registry_endpoint": "projects/hl7-subscriptions-lab/branches/production/endpoints/primary", "warehouse_id": "wh1",
    "subscriber_group": "hl7-subscribers", "api_app": "hl7-subscriptions-lab", "hub_credential": "lab_hub_eh",
    "hub": "edp_shared",
}  # fmt: skip


# ---------------------------------------------------------------------------------------------------------------------
# The job's arguments.


def test_the_job_arguments_configure_the_registry(registry):
    config = registry.Config.from_values(VALUES)
    assert (config.project, config.endpoint, config.branch, config.database) == (
        "hl7-subscriptions-lab", "projects/hl7-subscriptions-lab/branches/production/endpoints/primary",
        "projects/hl7-subscriptions-lab/branches/production", "databricks_postgres",
    )  # fmt: skip
    assert (config.api_app, config.warehouse_id, config.hub, config.hub_credential) == (
        "hl7-subscriptions-lab", "wh1", "edp_shared", "lab_hub_eh")  # fmt: skip
    assert config.tables == {"epic_realtime": "main.clinical.epic_realtime", "adt_events": "`main`.clinical.adt_events"}
    assert config.subscriber_group == "hl7-subscribers" and config.target is None and config.examples == {}
    assert not hasattr(config, "apps") and not hasattr(config, "hubs"), "nothing per app or per team hub"


def test_a_missing_argument_says_which(registry):
    with pytest.raises(registry.ConfigError, match="--warehouse_id"):
        registry.Config.from_values({**VALUES, "warehouse_id": ""})


@pytest.mark.parametrize("tables", ["main.clinical.Epic_Realtime", "clinical.epic_realtime", "a.b.c, x.y.c"])
def test_a_source_is_a_tables_lowercase_name_once(registry, tables):
    """Rules name their source in lowercase (identifiers are case-insensitive), as Unity Catalog stores table names."""
    with pytest.raises(registry.ConfigError, match="subscription_tables"):
        registry.Config.from_values({**VALUES, "subscription_tables": tables})


def test_silver_means_the_platforms_silver_tables(registry):
    """`silver` (the bundle's default) is no table of your own: the hub reads the silver topics, and the grants name
    the silver tables as the Subscription API resolves them (rules.tables_in)."""
    from subscription_api import rules

    config = registry.Config.from_values({**VALUES, "subscription_tables": "silver", "schema": "silver"})
    assert config.tables == rules.tables_in("lab.silver", rules.SOURCES)
    assert config.tables["silver_orders"] == "lab.silver.silver_orders" and len(config.tables) == 5
    assert registry.source_tables("silver") == {} and registry.source_tables(" silver ") == {}


def test_the_dev_paths_tables_are_the_apis_silver_tables(registry):
    from subscription_api import rules

    assert registry.silver_tables("cat", "s") == rules.tables_in("cat.s", rules.SOURCES)


# ---------------------------------------------------------------------------------------------------------------------
# --target: the bundle's resolved variables, as `databricks bundle validate -o json` prints them.


def _validate_output(registry, values: dict, host="https://h", profile=None) -> str:
    variables = {registry.ARGS[arg]: {"value": v} for arg, v in values.items()}
    return json.dumps({"variables": variables, "workspace": {"host": host, "profile": profile}})


def test_a_target_is_read_through_the_cli(registry, monkeypatch):
    calls = []

    def run(cmd, **kw):
        calls.append(cmd)
        return subprocess.CompletedProcess(cmd, 0, stdout=_validate_output(registry, VALUES, profile="lab"), stderr="")

    monkeypatch.setattr(registry.subprocess, "run", run)
    config = registry.Config.from_target("lab")
    assert calls == [["databricks", "bundle", "validate", "-t", "lab", "-o", "json"]]
    assert config.target == "lab" and config.workspace == {"host": "https://h", "profile": "lab"}
    assert config.tables["epic_realtime"] == "main.clinical.epic_realtime" and config.warehouse_id == "wh1"


def test_a_target_the_cli_refuses_says_so(registry, monkeypatch):
    monkeypatch.setattr(registry.subprocess, "run", lambda cmd, **kw: subprocess.CompletedProcess(
        cmd, 1, stdout="", stderr="Error: no value assigned to required variable catalog"))  # fmt: skip
    with pytest.raises(registry.ConfigError, match="required variable catalog"):
        registry.Config.from_target("lab")


def test_the_arguments_match_the_bundles_variables(registry):
    declared = yaml.safe_load((ROOT / "databricks.yml").read_text())["variables"]
    assert set(registry.ARGS.values()) <= set(declared), sorted(set(registry.ARGS.values()) - set(declared))
    assert registry.ARGS["hub"] == "subscription_hub" and registry.ARGS["api_app"] == "subscription_api_app"


# ---------------------------------------------------------------------------------------------------------------------
# What the init produces: the admin grants (printed, never run) and the example apps' settings. Pure functions.


def _config(registry, **overrides):
    values = {
        "catalog": "lab", "schema": "hl7_realtime", "hub_schema": "hl7_subscriptions", "project": "p",
        "endpoint": "projects/p/branches/production/endpoints/primary", "database": "databricks_postgres",
        "warehouse_id": "wh1", "api_app": "hl7-subscriptions-lab", "hub_credential": "lab_hub_eh",
        "tables": {"epic_realtime": "main.clinical.epic_realtime", "adt_events": "main.clinical.adt_events"},
        "subscriber_group": "hl7-subscribers",
    }  # fmt: skip
    return registry.Config(**{**values, **overrides})


def test_the_admin_grants_give_the_group_select_and_the_hub_its_access(registry):
    lines = registry.admin_grants(_config(registry), "wh1", "owner@example.com")
    sql = [x for x in lines if not x.startswith(("--", "databricks "))]
    assert sql == [
        "GRANT USE CATALOG ON CATALOG main TO `hl7-subscribers`;",
        "GRANT USE SCHEMA ON SCHEMA main.clinical TO `hl7-subscribers`;",
        "GRANT SELECT ON TABLE main.clinical.adt_events TO `hl7-subscribers`;",
        "GRANT SELECT ON TABLE main.clinical.epic_realtime TO `hl7-subscribers`;",
        "GRANT SELECT ON TABLE main.clinical.adt_events TO `owner@example.com`;",
        "GRANT SELECT ON TABLE main.clinical.epic_realtime TO `owner@example.com`;",
    ], "the group reads the configured tables; the hub's identity too"
    cli = [x for x in lines if x.startswith("databricks ")]
    assert cli[0] == (
        'databricks permissions update warehouses wh1 --json \'{"access_control_list": [{"group_name": '
        '"hl7-subscribers", "permission_level": "CAN_USE"}]}\''
    ), "CAN USE on the warehouse"
    assert cli[-1] == (
        'databricks grants update credential lab_hub_eh --json \'{"changes": [{"principal": '
        '"owner@example.com", "add": ["ACCESS"]}]}\''
    ), "the hub's ACCESS on the Sender credential"
    assert any("databricks-sql-access" in x or "Databricks SQL access" in x for x in lines), "the entitlement"
    assert not any("sub_" in x or "app_" in x for x in lines), "nothing per app"
    assert all(len(x) < 400 for x in lines)


def test_the_admin_grants_span_every_catalog_and_schema_once(registry):
    tables = {"a": "c1.s1.a", "b": "c1.s2.b", "c": "c2.s1.c"}
    lines = registry.admin_grants(_config(registry, tables=tables, subscriber_group="g"), "wh", "me")
    assert [x for x in lines if "USE CATALOG" in x] == ["GRANT USE CATALOG ON CATALOG c1 TO `g`;",
                                                       "GRANT USE CATALOG ON CATALOG c2 TO `g`;"]  # fmt: skip
    assert [x for x in lines if "USE SCHEMA" in x] == ["GRANT USE SCHEMA ON SCHEMA c1.s1 TO `g`;",
                                                      "GRANT USE SCHEMA ON SCHEMA c1.s2 TO `g`;",
                                                      "GRANT USE SCHEMA ON SCHEMA c2.s1 TO `g`;"]  # fmt: skip


def test_the_example_settings_carry_the_destination_and_the_e2es_refusals(registry, tmp_path):
    examples = {"app-a": {"principal": SP, "topic": "cat.subscribers.app-a"},
                "app-b": {"principal": "sp-b", "topic": "cat.subscribers.app-b"}}  # fmt: skip
    config = _config(registry, catalog="cat", schema="hl7_realtime", hub_credential="cat_eventhubs",
                     api_app="hl7-subscriptions-dev", workspace_id="1234", examples=examples,
                     tables=registry.silver_tables("cat", "hl7_realtime"))  # fmt: skip
    (tmp_path / "examples/subscribers/java").mkdir(parents=True)
    registry.write_example_settings(config, "lakebase.example", root=tmp_path)
    text = (tmp_path / "examples/subscribers/apps/app-a.properties").read_text()
    settings = dict(line.split("=", 1) for line in text.splitlines() if line and not line.startswith("#"))
    settings = {k.strip(): v.strip() for k, v in settings.items()}
    assert settings == {
        "databricks.profile": "app-a", "api.app": "hl7-subscriptions-dev",
        "destination.topic": "cat.subscribers.app-a", "destination.credential": "sub_app_a_eventhubs",
        "e2e.forbidden_credential": "cat_eventhubs", "e2e.forbidden_topic": "cat.hl7_realtime.silver_observations",
        "e2e.taken_topic": "cat.subscribers.app-b", "e2e.forbidden_table": "cat.hl7_realtime.bronze_hl7",
        "e2e.own_topic": "cat.subscribers.app-a",
        "e2e.data_api_url": "https://lakebase.example/api/2.0/workspace/1234/rest/databricks_postgres",
    }  # fmt: skip
    assert "hl7-subscribers" in text and "ACCESS" in text, "the comment says what the SP needs"
    assert "sources" not in text and "template" not in text and "views" not in text
    b = (tmp_path / "examples/subscribers/apps/app-b.properties").read_text()
    assert "e2e.taken_topic          = cat.subscribers.app-a" in b, "another app's topic"
    overrides = json.loads((tmp_path / "examples/subscribers/java/.databricks/bundle/dev/variable-overrides.json")
                           .read_text())  # fmt: skip
    assert overrides == {
        "app": "app-a", "app_id": SP, "api_app": "hl7-subscriptions-dev",
        "destination_topic": "cat.subscribers.app-a", "destination_credential": "sub_app_a_eventhubs",
        "forbidden_credential": "cat_eventhubs", "forbidden_topic": "cat.hl7_realtime.silver_observations",
        "taken_topic": "cat.subscribers.app-b", "forbidden_table": "cat.hl7_realtime.bronze_hl7",
        "data_api_url": "https://lakebase.example/api/2.0/workspace/1234/rest/databricks_postgres",
    }  # fmt: skip
    declared = yaml.safe_load((ROOT / "examples/subscribers/java/databricks.yml").read_text())["variables"]
    assert set(overrides) == set(declared), "every variable the subscriber bundle declares, and nothing else"


def test_one_example_app_alone_skips_the_taken_topic(registry, tmp_path):
    config = _config(registry, catalog="cat", schema="s", workspace_id="1",
                     examples={"only": {"principal": SP, "topic": "cat.subscribers.only"}})  # fmt: skip
    (tmp_path / "examples/subscribers/java").mkdir(parents=True)
    registry.write_example_settings(config, "h", root=tmp_path)
    assert "e2e.taken_topic" not in (tmp_path / "examples/subscribers/apps/only.properties").read_text()
    overrides = json.loads((tmp_path / "examples/subscribers/java/.databricks/bundle/dev/variable-overrides.json")
                           .read_text())  # fmt: skip
    assert overrides["taken_topic"] == "", "the e2e prints SKIP for it"


def test_nothing_in_the_init_is_per_app_or_per_team_hub(registry):
    """The platform configures nothing per app (apps register themselves) and no longer onboards team hubs (a team
    deploys the bundle to its own target instead)."""
    for gone in ("onboard_apps", "onboard_hubs", "grant_hub_workspace", "hub_role", "hub_credential", "read_target",
                 "resolve_variables", "before_deploy", "after_deploy", "view_sql", "grant_credential",
                 "_registry_catalog"):  # fmt: skip
        assert not hasattr(registry, gone), gone
    text = (ROOT / "infra/registry.py").read_text()
    for word in ("allowed_sources", "allowed_fields", "templates", "update_permissions", "CREATE OR REPLACE VIEW",
                 "AppAccessControlRequest", "subscriber_hubs", "postgres/projects\""):  # fmt: skip
        assert word not in text, word
    assert "GRANT SELECT ON TABLE" not in text.replace(
        text[text.index("def admin_grants") : text.index("def bootstrap")], ""
    ), "SELECT is only ever printed"
