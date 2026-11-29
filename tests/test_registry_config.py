"""infra/registry.py's two inputs: Terraform's outputs (the platform's dev environment, `make registry`) or a target
file of the subscription layer's bundle (subscriptions/targets/<env>.yml, read as the Databricks CLI reads it), and the
pure parts of what it then produces: nothing per app (apps register themselves), the admin grants it prints, and the
example apps' settings on dev."""

import importlib.util
import json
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


# ---------------------------------------------------------------------------------------------------------------------
# Resolving variables as the CLI does: ${var.<name>} and ${bundle.target}, nothing else.


def test_references_resolve_through_each_other_and_the_target(registry):
    values = {"catalog": "c", "schema": "s", "topic": "${var.catalog}.${var.schema}.t", "app": "api-${bundle.target}",
              "credential": "${var.other}", "other": "${var.catalog}_eventhubs"}  # fmt: skip
    assert registry.resolve_variables(values, "prod") == {
        "catalog": "c", "schema": "s", "topic": "c.s.t", "app": "api-prod", "credential": "c_eventhubs",
        "other": "c_eventhubs",
    }  # fmt: skip


def test_a_whole_reference_keeps_its_type_and_complex_values_resolve_inside(registry):
    values = {"n": 2, "count": "${var.n}", "label": "x${var.n}", "on": True, "flag": "is ${var.on}",
              "hubs": {"a": {"topic": "${var.catalog}.a", "fields": ["${var.catalog}"]}}, "catalog": "c",
              "copy": "${var.hubs}", "first": "${var.hubs.a.topic}"}  # fmt: skip
    got = registry.resolve_variables(values, "t")
    assert got["count"] == 2 and got["label"] == "x2" and got["flag"] == "is true"
    assert got["hubs"] == {"a": {"topic": "c.a", "fields": ["c"]}} == got["copy"]
    assert got["first"] == "c.a"


def test_other_references_are_left_for_the_cli(registry):
    values = {"root": "/Users/${workspace.current_user.userName}/x", "id": "${resources.pipelines.p.id}"}
    assert registry.resolve_variables(values, "t") == values


def test_a_reference_to_an_undeclared_variable_or_a_cycle_is_refused(registry):
    with pytest.raises(registry.ConfigError, match="catlog"):
        registry.resolve_variables({"topic": "${var.catlog}.x"}, "t")
    with pytest.raises(registry.ConfigError, match="cycle"):
        registry.resolve_variables({"a": "${var.b}", "b": "${var.a}"}, "t")


def _bundle(tmp_path: Path, variables: dict, target_variables: dict, env="lab", file=None) -> Path:
    bundle = tmp_path / "subscriptions"
    (bundle / "targets").mkdir(parents=True)
    (bundle / "databricks.yml").write_text(yaml.safe_dump({"bundle": {"name": "b"}, "variables": variables}))
    target = {"targets": {env: {"workspace": {"host": "https://h"}, "variables": target_variables}}}
    (bundle / "targets" / f"{file or env}.yml").write_text(yaml.safe_dump(target))
    return bundle


DECLARED = {
    "catalog": {"description": "required"},
    "app": {"default": "api-${bundle.target}"},
    "credential": {"default": "${var.catalog}_eventhubs"},
    "warehouse": {"default": "Starter"},
    "warehouse_id": {"lookup": {"warehouse": "${var.warehouse}"}},
    "hubs": {"type": "complex", "default": {}},
}


def test_a_target_overrides_the_defaults_in_either_form_and_lookups_are_left_out(registry, tmp_path):
    bundle = _bundle(tmp_path, DECLARED, {"catalog": {"default": "c"}, "warehouse": "Mine",
                                          "hubs": {"a": {"application_id": SP}}})  # fmt: skip
    variables, workspace = registry.read_target("lab", bundle)
    assert variables == {"catalog": "c", "app": "api-lab", "credential": "c_eventhubs", "warehouse": "Mine",
                         "hubs": {"a": {"application_id": SP}}}  # fmt: skip
    assert workspace == {"host": "https://h"}


def test_a_target_that_sets_the_lookup_variable_itself_is_used(registry, tmp_path):
    bundle = _bundle(tmp_path, DECLARED, {"catalog": "c", "warehouse_id": "abc"})
    assert registry.read_target("lab", bundle)[0]["warehouse_id"] == "abc"


def test_a_target_file_that_cant_be_used_says_what_to_fix(registry, tmp_path):
    with pytest.raises(registry.ConfigError, match="target.example.yml"):
        registry.read_target("missing", _bundle(tmp_path / "1", DECLARED, {"catalog": "c"}))
    with pytest.raises(registry.ConfigError, match="no target lab"):
        registry.read_target("lab", _bundle(tmp_path / "2", DECLARED, {"catalog": "c"}, env="other", file="lab"))
    with pytest.raises(registry.ConfigError, match="catalog"):
        registry.read_target("lab", _bundle(tmp_path / "3", DECLARED, {}))
    with pytest.raises(registry.ConfigError, match="undeclared"):
        registry.read_target("lab", _bundle(tmp_path / "4", DECLARED, {"catalog": "c", "undeclared": 1}))


# ---------------------------------------------------------------------------------------------------------------------
# Config from a target file of the subscriptions bundle.

BUNDLE = yaml.safe_load((ROOT / "subscriptions/databricks.yml").read_text())["variables"]


def _target(tmp_path, registry, **overrides):
    variables = {"catalog": "lab", "eh_namespace": "ns", "eh_service_credential": "lab_hub_eh",
                 "subscription_tables": "main.clinical.epic_realtime, `main`.clinical.adt_events"}  # fmt: skip
    variables.update(overrides)
    return registry.Config.from_target("lab", _bundle(tmp_path, BUNDLE, variables))


def test_a_target_configures_the_registry_from_the_bundles_own_variables(registry, tmp_path):
    config = _target(tmp_path, registry)
    assert (config.project, config.endpoint, config.branch, config.database) == (
        "hl7-subscriptions", "projects/hl7-subscriptions/branches/production/endpoints/primary",
        "projects/hl7-subscriptions/branches/production", "databricks_postgres",
    )  # fmt: skip
    assert config.api_app == "hl7-subscriptions-lab" and config.warehouse == "Serverless Starter Warehouse"
    assert (config.catalog, config.hub_schema, config.hub_credential) == ("lab", "hl7_subscriptions", "lab_hub_eh")
    assert config.registry_catalog == "" and config.hubs == {} and config.workspace == {"host": "https://h"}
    assert config.tables == {"epic_realtime": "main.clinical.epic_realtime", "adt_events": "`main`.clinical.adt_events"}
    assert config.subscriber_group == "hl7-subscribers", "the bundle's default: the API's guide names the same group"
    assert config.examples == {} and not hasattr(config, "apps"), "nothing per app: apps register themselves"


def test_the_group_is_the_targets_when_it_names_one(registry, tmp_path):
    assert _target(tmp_path / "1", registry, subscriber_group="clinical-apps").subscriber_group == "clinical-apps"
    assert _target(tmp_path / "2", registry, subscriber_group="").subscriber_group == "hl7-subscribers", "the default"


@pytest.mark.parametrize("tables", ["main.clinical.Epic_Realtime", "clinical.epic_realtime", "a.b.c, x.y.c"])
def test_a_source_is_a_tables_lowercase_name_once(registry, tmp_path, tables):
    """Rules name their source in lowercase (identifiers are case-insensitive), as Unity Catalog stores table names."""
    with pytest.raises(registry.ConfigError, match="subscription_tables"):
        _target(tmp_path, registry, subscription_tables=tables)


def test_this_bundle_deploys_edp_shared_only(registry, tmp_path):
    with pytest.raises(registry.ConfigError, match="edp_shared"):
        _target(tmp_path, registry, subscription_hub="bu_lab")


def test_without_tables_the_sources_are_the_platforms_silver_tables(registry, tmp_path):
    """As the Subscription API resolves them (rules.tables_in), so the printed grants name the tables rules compile
    against."""
    from subscription_api import rules

    config = _target(tmp_path, registry, subscription_tables="", schema="silver")
    assert config.tables == rules.tables_in("lab.silver", rules.SOURCES)
    assert config.tables["silver_orders"] == "lab.silver.silver_orders" and len(config.tables) == 5


def test_a_target_may_name_team_hubs(registry, tmp_path):
    hubs = {"bu_lab": {"application_id": SP, "max_enabled_rules": 500}}
    assert _target(tmp_path, registry, subscriber_hubs=hubs).hubs == hubs


# ---------------------------------------------------------------------------------------------------------------------
# The dev path: Terraform's outputs, as before (its example apps are a dev convenience: settings files, no platform
# state).

TF = {
    "catalog": "cat",
    "schema": "hl7_realtime",
    "workspace_id": 1234,
    "subscriber_hubs": {"bu_demo": {"application_id": "sp-hub", "max_enabled_rules": 500}},
    "subscriber_apps": {
        "app-a": {"application_id": SP, "hub": "cat.subscribers.app-a", "sources": ["silver_orders"],
                  "fields": ["patient_id"], "templates": {}, "subscription_hub": "bu_demo"},
        "app-b": {"application_id": "0b1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d", "hub": "cat.subscribers.app-b",
                  "sources": [], "fields": [], "templates": {}, "subscription_hub": "edp_shared"},
    },
}  # fmt: skip


def test_the_dev_path_still_reads_terraform(registry, monkeypatch):
    monkeypatch.setattr(registry, "tf_output", TF.__getitem__)
    monkeypatch.delenv("HL7_API_APP", raising=False)
    monkeypatch.delenv("HL7_SUBSCRIBER_GROUP", raising=False)
    config = registry.Config.from_terraform("hl7-subscriptions")
    assert config.target is None and config.workspace_id == "1234"
    assert (config.catalog, config.schema, config.hub_schema) == ("cat", "hl7_realtime", None)
    assert config.endpoint == "projects/hl7-subscriptions/branches/production/endpoints/primary"
    assert (config.api_app, config.warehouse) == ("hl7-subscriptions-dev", "Serverless Starter Warehouse")
    assert (config.hub_credential, config.registry_catalog) == ("cat_eventhubs", "cat_registry")
    assert config.tables["silver_orders"] == "cat.hl7_realtime.silver_orders" and len(config.tables) == 5
    assert config.hubs == TF["subscriber_hubs"] and config.subscriber_group == "hl7-subscribers"
    assert config.examples == {
        "app-a": {"principal": SP, "topic": "cat.subscribers.app-a"},
        "app-b": {"principal": TF["subscriber_apps"]["app-b"]["application_id"], "topic": "cat.subscribers.app-b"},
    }, "only what the settings files need"  # fmt: skip
    assert not hasattr(config, "apps"), "Terraform's sources, fields, and templates aren't platform state any more"


def test_the_dev_path_names_the_api_app_and_the_group_from_the_environment(registry, monkeypatch):
    monkeypatch.setattr(registry, "tf_output", TF.__getitem__)
    monkeypatch.setenv("HL7_API_APP", "hl7-subscriptions-qa")
    monkeypatch.setenv("HL7_SUBSCRIBER_GROUP", "qa-subscribers")
    config = registry.Config.from_terraform("p")
    assert (config.api_app, config.subscriber_group) == ("hl7-subscriptions-qa", "qa-subscribers")


def test_the_dev_paths_tables_are_the_apis_silver_tables(registry):
    from subscription_api import rules

    assert registry.silver_tables("cat", "s") == rules.tables_in("cat.s", rules.SOURCES)
    assert set(registry.silver_tables("cat", "s")) == set(rules.SOURCES)


# ---------------------------------------------------------------------------------------------------------------------
# What the bootstrap produces: the admin grants (printed, never run) and the example apps' settings. Pure functions.


def _config(registry, **overrides):
    values = {
        "target": "lab", "project": "p", "endpoint": "projects/p/branches/production/endpoints/primary",
        "database": "databricks_postgres", "api_app": "hl7-subscriptions-lab", "warehouse": "Starter", "catalog": "lab",
        "schema": None, "hub_schema": "hl7_subscriptions", "hub_credential": "lab_hub_eh", "registry_catalog": "",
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
    config = _config(registry, target=None, catalog="cat", schema="hl7_realtime", hub_credential="cat_eventhubs",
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
    config = _config(registry, target=None, catalog="cat", schema="s", workspace_id="1",
                     examples={"only": {"principal": SP, "topic": "cat.subscribers.only"}})  # fmt: skip
    (tmp_path / "examples/subscribers/java").mkdir(parents=True)
    registry.write_example_settings(config, "h", root=tmp_path)
    assert "e2e.taken_topic" not in (tmp_path / "examples/subscribers/apps/only.properties").read_text()
    overrides = json.loads((tmp_path / "examples/subscribers/java/.databricks/bundle/dev/variable-overrides.json")
                           .read_text())  # fmt: skip
    assert overrides["taken_topic"] == "", "the e2e prints SKIP for it"


def test_nothing_in_the_bootstrap_is_per_app(registry):
    """The platform configures nothing per app: no onboarding, views, templates, grants, or API access by app."""
    for gone in ("onboard_apps", "view_sql", "granted", "grant_credential", "can_use", "silver_columns",
                 "table_columns", "stored_principal", "_views", "_with_grants", "_target_app", "role"):  # fmt: skip
        assert not hasattr(registry, gone), gone
    text = (ROOT / "infra/registry.py").read_text()
    for word in ("allowed_sources", "allowed_fields", "templates", "update_permissions", "CREATE OR REPLACE VIEW",
                 "AppAccessControlRequest"):  # fmt: skip
        assert word not in text, word
