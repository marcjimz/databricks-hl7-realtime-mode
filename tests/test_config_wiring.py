"""Durable guard: every config key a pipeline needs is supplied by its bundle resource.

Pipelines read settings via hl7rt.config.conf(spark, "<key>"[, default]). A key read without a
default (in the pipeline's sources or any hl7rt module they import, transitively) must be set under
`configuration:` as `hl7.<key>` in the pipeline's resource (resources/hub/subscription_hub.yml, or the demo's
resources/demo/*.yml), so nothing environment-specific can be hardcoded or silently missing.
"""

import ast
import re
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
HUB_DEFINITION = ROOT / "resources/hub/subscription_hub.yml"  # both hub pipelines (realtime and deferred)


def _tree(path: Path) -> ast.AST:
    return ast.parse(path.read_text())


def _required_keys(path: Path) -> set[str]:
    keys = set()
    for node in ast.walk(_tree(path)):
        if (
            isinstance(node, ast.Call)
            and getattr(node.func, "id", getattr(node.func, "attr", None)) == "conf"
            and len(node.args) == 2
            and isinstance(node.args[1], ast.Constant)
        ):
            keys.add(node.args[1].value)
    return keys


def _hl7rt_imports(path: Path) -> set[Path]:
    """hl7rt module files imported by `path` (`from hl7rt import x` / `from hl7rt.x import y`)."""
    out = set()
    for node in ast.walk(_tree(path)):
        if isinstance(node, ast.ImportFrom) and node.module and node.module.split(".")[0] == "hl7rt":
            if node.module == "hl7rt":
                out |= {SRC / "hl7rt" / f"{a.name}.py" for a in node.names}
            else:
                out.add(SRC / Path(*node.module.split(".")).with_suffix(".py"))
    return {p for p in out if p.exists()}


def _keys_for(sources: list[Path]) -> set[str]:
    seen, todo, keys = set(), list(sources), set()
    while todo:
        p = todo.pop()
        if p in seen:
            continue
        seen.add(p)
        keys |= _required_keys(p)
        todo += list(_hl7rt_imports(p))
    return keys


def _yaml(path: str):
    return yaml.safe_load((ROOT / path).read_text())


def _pipeline_resources():
    """Every pipeline the bundle deploys: the demo's (dev only, under targets.dev) and the hub's."""
    for f in sorted((ROOT / "resources" / "demo").glob("*.yml")):
        for name, spec in _yaml(str(f.relative_to(ROOT)))["targets"]["dev"]["resources"].get("pipelines", {}).items():
            yield f, name, spec
    for name, spec in _hubs().items():
        yield HUB_DEFINITION, name, spec


def _source_dir(spec) -> str:
    """The src/pipelines/<dir> a resource runs (from its libraries glob)."""
    (lib,) = spec["libraries"]
    return lib["glob"]["include"].split("/pipelines/")[1].split("/")[0]


def test_every_pipeline_has_resource():
    used = {_source_dir(spec) for _, _, spec in _pipeline_resources()}
    sources = {p.name for p in (SRC / "pipelines").iterdir() if p.is_dir() and not p.name.startswith("_")}
    assert sources <= used, f"pipeline source dirs without a bundle resource: {sorted(sources - used)}"


def test_required_config_keys_are_wired():
    for f, name, spec in _pipeline_resources():
        configured = {k.removeprefix("hl7.") for k in spec.get("configuration", {}) if k.startswith("hl7.")}
        needed = _keys_for(sorted((SRC / "pipelines" / _source_dir(spec)).rglob("*.py")))
        missing = needed - configured
        assert not missing, f"{f.name}:{name} is missing configuration for: {sorted('hl7.' + k for k in missing)}"


# The subscription hub's settings, read in its sources by name (the engine); every hub pipeline sets each of them.
HUB_KEYS = {
    "hl7.subscriptions.hub", "hl7.subscriptions.tier", "hl7.subscriptions.on_failure", "hl7.subscriptions.chunk",
    "hl7.subscriptions.max_records_per_batch", "hl7.eh.namespace", "hl7.eh.service_credential",
    "hl7.registry.endpoint", "hl7.registry.database", "hl7.registry.connections", "pipelines.trigger.interval",
}  # fmt: skip


def _hubs():
    """Both hub pipelines, from the one definition."""
    return dict(_yaml("resources/hub/subscription_hub.yml")["resources"]["pipelines"])


def test_every_hub_sets_its_settings_and_a_topic_for_every_source():
    """The hub reads `topics.<source>` in a loop over its sources, which the literal-key check above can't see."""
    from hl7rt import subscriptions

    for name, hub in _hubs().items():
        needed = HUB_KEYS | {f"hl7.topics.{s}" for s in subscriptions.SILVER}
        assert needed <= set(hub["configuration"]), f"{name} lacks {sorted(needed - set(hub['configuration']))}"


# Streaming tables instead of the silver topics (hub key -> bundle variable): which tables, and how a row gets the
# coordinates notifications carry (partition, offset, source_ts) and the batch bound.
TABLE_KEYS = {
    "hl7.subscriptions.tables": "subscription_tables",
    "hl7.subscriptions.table_partition": "subscription_table_partition",
    "hl7.subscriptions.table_offset": "subscription_table_offset",
    "hl7.subscriptions.table_ts": "subscription_table_ts",
    "hl7.subscriptions.table_max_files": "subscription_table_max_files",
}


def _variables() -> dict:
    return _yaml("databricks.yml")["variables"]


def test_every_hub_can_read_streaming_tables_instead_of_the_silver_topics():
    for name, hub in _hubs().items():
        for key, var in TABLE_KEYS.items():
            assert hub["configuration"].get(key) == f"${{var.{var}}}", f"{name}: {key}"
    assert {var: _variables()[var]["default"] for var in TABLE_KEYS.values()} == {
        "subscription_tables": "silver",  # the silver topics, as before
        "subscription_table_partition": "0",
        "subscription_table_offset": "xxhash64(msg_id)",
        "subscription_table_ts": "_ingested_at",
        "subscription_table_max_files": "100",
    }
    env = {e["name"]: e.get("value") for e in _api()["config"]["env"]}
    assert env["HL7_SOURCE_TABLES"] == "${var.subscription_tables}", "the API accepts the sources the hub reads"


def test_the_hub_is_one_definition_with_a_pipeline_per_tier():
    """One file, one anchor pair, two pipelines: realtime (1 s) and deferred (a longer trigger). The hub writes no
    tables; its target schema is the bundle's."""
    hubs = _hubs()
    assert set(hubs) == {"subscription_hub", "subscription_hub_deferred"}
    shared, deferred = hubs["subscription_hub"], hubs["subscription_hub_deferred"]
    conf = shared["configuration"]
    assert "${var.subscription_hub}" in shared["name"] and conf["hl7.subscriptions.hub"] == "${var.subscription_hub}"
    assert conf["hl7.subscriptions.tier"] == "realtime"
    assert "hl7.subscriptions.sources" not in conf, "one pipeline serves every source (the benchmark notes)"
    assert conf["pipelines.trigger.interval"] == "${var.hub_trigger_interval_seconds} seconds"
    assert shared["schema"] == "${resources.schemas.hub.name}", "the bundle creates the schema"
    assert conf["hl7.eh.service_credential"] == "${var.hub_service_credential}"
    assert deferred["configuration"].pop("hl7.subscriptions.tier") == "deferred"
    shared["configuration"].pop("hl7.subscriptions.tier")
    assert deferred["configuration"].pop("pipelines.trigger.interval") == "${var.hub_deferred_interval_seconds} seconds"
    shared["configuration"].pop("pipelines.trigger.interval")
    assert {k: v for k, v in deferred.items() if k != "name"} == {k: v for k, v in shared.items() if k != "name"}
    (schema,) = _yaml("resources/hub/schema.yml")["resources"]["schemas"].values()
    assert (schema["catalog_name"], schema["name"]) == ("${var.catalog}", "${var.hub_schema}")
    assert _variables()["hub_schema"]["default"] == "hl7_subscriptions"


def test_the_bundle_declares_every_variable_the_hub_definition_uses():
    used = set(re.findall(r"\$\{var\.(\w+)\}", HUB_DEFINITION.read_text()))
    missing = used - set(_variables())
    assert not missing, f"databricks.yml lacks variables the hub definition uses: {sorted(missing)}"


# Self-service subscriptions: the API compiles every rule as the caller (the Apps proxy forwards its token), so the
# App's own identity needs no grant on any table or credential, and anyone may open the App (its page is the guide).
APP_VARS = {"subscriber_group": "hl7-subscribers", "app_viewers": "users", "app_rule_quota": "200",
            "app_recheck_seconds": "600"}  # fmt: skip
APP_ENV = {"HL7_SUBSCRIBER_GROUP": "subscriber_group", "HL7_APP_RULE_QUOTA": "app_rule_quota",
           "HL7_RECHECK_SECONDS": "app_recheck_seconds", "HL7_SCHEMA": "schema", "HL7_CATALOG": "catalog",
           "HL7_SOURCE_TABLES": "subscription_tables"}  # fmt: skip


def _api():
    (api,) = _yaml("resources/apps/subscription_api.yml")["resources"]["apps"].values()
    return api


def test_the_api_compiles_as_the_caller_and_anyone_may_open_it():
    api = _api()
    assert api["user_api_scopes"] == ["sql"], "exactly the scope that forwards the caller's token for SQL"
    assert api["permissions"] == [{"group_name": "${var.app_viewers}", "level": "CAN_USE"}]
    env = {e["name"]: e.get("value") for e in api["config"]["env"]}
    for name, var in APP_ENV.items():
        assert env[name] == f"${{var.{var}}}", name
    assert {r["name"] for r in api["resources"]} == {"sql-warehouse", "registry"}, "no credential is an App resource"
    v = _variables()
    for var, default in APP_VARS.items():
        assert v[var]["default"] == default, var


GRANTS_ACCESS = re.compile(r"GRANT\s+ACCESS\s+ON\s+SERVICE\s+CREDENTIAL|grant_credential|SecurableType\.CREDENTIAL",
                           re.I)  # fmt: skip


def test_nothing_grants_the_api_access_to_any_service_credential():
    """Apps mint their own Event Hubs token from their own credential; the App holds ACCESS on none (it would otherwise
    issue tokens for topics the caller may not read). The owner's Terraform/uc.sh grant each example app's credential to
    the app's own service principal, which stays."""
    hits = []
    for top in ("src", "infra", "resources"):
        for f in (ROOT / top).rglob("*"):
            if (
                f.suffix in (".py", ".sql", ".yml", ".yaml", ".ipynb")
                and f.is_file()
                and GRANTS_ACCESS.search(f.read_text(errors="ignore"))
            ):
                hits.append(str(f.relative_to(ROOT)))
    assert not hits, f"a grant of ACCESS on a service credential to the API's identity in: {hits}"


def test_edp_shared_is_the_same_hub_in_the_registry_terraform_and_the_bundle():
    assert _variables()["subscription_hub"]["default"] == "edp_shared"
    assert "'edp_shared'" in (ROOT / "src/registry/registry.sql").read_text(), "the registry seeds the shared hub"
    assert '"edp_shared"' in (ROOT / "infra/azure/variables.tf").read_text()
    assert re.search(r'^SHARED_HUB = "edp_shared"', (ROOT / "infra/registry.py").read_text(), re.M)


def test_make_starts_and_stops_every_hub():
    hubs = re.search(r"^HUBS\s*:=(.*)$", (ROOT / "Makefile").read_text(), re.M).group(1).split()
    assert set(hubs) == set(_hubs())


def test_the_hub_pipelines_run_with_ansi_on_as_the_sql_editor_does():
    """Without ANSI, CAST('MRN1' AS INT) is NULL: a rule that should fail on data matched nothing (the isolation harness
    on dev, 2026-11-29). With it, the rule fails alone, as the SQL editor would have told the app."""
    for p in _hubs().values():
        assert p["configuration"]["spark.sql.ansi.enabled"] == "true"
