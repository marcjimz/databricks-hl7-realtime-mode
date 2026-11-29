"""Durable guards for the one bundle: everything deployable lives under resources/, the hub first; the owner's demo
deploys on the dev target only; a customer's target block is its whole environment; the registry is never destroyed by
a deploy; the Makefile is a thin wrapper over `databricks bundle`."""

import importlib.util
import re
import subprocess
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
RESOURCES = ROOT / "resources"
DEMO = RESOURCES / "demo"
BUNDLE = yaml.safe_load((ROOT / "databricks.yml").read_text())
MAKEFILE = (ROOT / "Makefile").read_text()
VAR = re.compile(r"\$\{var\.(\w+)\}")


def _yml(path: Path) -> dict:
    return yaml.safe_load(path.read_text())


def _platform_files():
    return sorted(p for p in RESOURCES.rglob("*.yml") if DEMO not in p.parents)


def test_only_the_six_folders_are_tracked():
    """docs, examples, infra, resources, src, tests: the owner's rule for the repo (2026-11-29)."""
    tracked = subprocess.run(["git", "ls-files"], cwd=ROOT, capture_output=True, text=True, check=True).stdout
    folders = {p.split("/", 1)[0] for p in tracked.splitlines() if "/" in p and not p.startswith(".")}
    assert folders == {"docs", "examples", "infra", "resources", "src", "tests"}, sorted(folders)
    assert BUNDLE["include"] == ["resources/**/*.yml", "targets/*.yml"], "resources/, plus private targets out of git"
    ignored = subprocess.run(["git", "check-ignore", "-q", "targets/x.yml"], cwd=ROOT)
    assert ignored.returncode == 0, "targets/ (a workspace's real values) is gitignored"


def test_the_demo_deploys_on_dev_only():
    """resources/demo/*.yml declare their resources under targets.dev only: a customer target never sees them."""
    files = sorted(DEMO.glob("*.yml"))
    assert files, "the demo's resources live in resources/demo/"
    for f in files:
        doc = _yml(f)
        assert "resources" not in doc, f"{f.name}: a top-level resources: would deploy on every target"
        assert set(doc) == {"targets"} and set(doc["targets"]) == {"dev"}, f"{f.name}: dev only"
        assert doc["targets"]["dev"]["resources"], f.name


def test_the_platform_deploys_on_every_target():
    """The hub, its schema, the API, the registry, and the init and preflight jobs are top-level resources."""
    kinds = {}
    for f in _platform_files():
        doc = _yml(f)
        assert "targets" not in doc, f"{f.name}: the platform isn't target-scoped"
        for kind, items in doc["resources"].items():
            kinds.setdefault(kind, set()).update(items)
    assert kinds == {
        "pipelines": {"subscription_hub", "subscription_hub_deferred"},
        "schemas": {"hub"},
        "apps": {"subscription_api"},
        "postgres_projects": {"registry_project"},
        "postgres_databases": {"registry_database"},
        "jobs": {"registry_init", "preflight"},
    }


def test_the_registry_is_never_destroyed_by_a_deploy():
    doc = _yml(RESOURCES / "registry/lakebase.yml")["resources"]
    (project,) = doc["postgres_projects"].values()
    (database,) = doc["postgres_databases"].values()
    assert project["lifecycle"] == {"prevent_destroy": True} and database["lifecycle"] == {"prevent_destroy": True}
    assert project["enable_pg_native_login"] is False, "identities only: no Postgres passwords"
    assert database["replace_existing"] is True, "a new project already has databricks_postgres: adopt it"
    assert database["role"].endswith("/roles/${var.registry_owner_role}"), "the deployer owns the registry"
    (api,) = _yml(RESOURCES / "apps/subscription_api.yml")["resources"]["apps"].values()
    registry = next(r for r in api["resources"] if r["name"] == "registry")
    assert "${resources.postgres_databases.registry_database.database_id}" in registry["postgres"]["database"], (
        "the App binds to the bundle's database, so it is created after it"
    )


def test_every_variable_a_resource_uses_is_declared():
    declared = set(BUNDLE["variables"])
    for f in RESOURCES.rglob("*.yml"):
        used = set(VAR.findall(f.read_text()))
        assert used <= declared, f"{f.relative_to(ROOT)} uses undeclared variables: {sorted(used - declared)}"


def test_anchors_never_cross_files():
    """A YAML anchor is scoped to its file: an alias here to an anchor in another resource file would silently fail."""
    for f in RESOURCES.rglob("*.yml"):
        text = f.read_text()
        anchors = set(re.findall(r"&(\w+)", text))
        aliases = set(re.findall(r"(?<![\w\"'])\*(\w+)", text))
        assert aliases <= anchors, f"{f.relative_to(ROOT)}: aliases without an anchor here: {sorted(aliases - anchors)}"


def test_a_target_block_is_the_whole_environment():
    """Variables without a default (or a lookup) are the environment: the example target sets them, and the Makefile
    supplies dev's from Terraform."""
    required = {n for n, spec in BUNDLE["variables"].items() if "default" not in spec and "lookup" not in spec}
    assert required == {"catalog", "eh_namespace", "registry_owner_role"}, sorted(required)
    example = BUNDLE["targets"]["example"]
    assert required <= set(example["variables"]), "the example sets every value a deployment needs"
    assert example["workspace"]["host"].startswith("https://adb-"), "a target pins its workspace"
    assert "default" not in example, "dev is the default target"
    dev_block = re.search(r"ifeq \(\$\(TARGET\),dev\)(.*?)endif", MAKEFILE, re.S).group(1)
    assert "BUNDLE_VAR_catalog" in dev_block and "BUNDLE_VAR_eh_namespace" in dev_block, "dev's values: Terraform's"
    assert BUNDLE["targets"]["dev"]["variables"]["registry_owner_role"], "the owner's Lakebase role"
    for name, target in BUNDLE["targets"].items():
        assert target.get("mode") != "development", f"{name}: development mode turns continuous off"


def test_the_makefile_is_a_thin_wrapper_over_the_bundle():
    assert re.search(r"^TARGET \?= dev$", MAKEFILE, re.M) and "DATABRICKS_CONFIG_PROFILE := $(PROFILE)" in MAKEFILE
    deploy = re.search(r"^deploy:\n((?:\t.*\n)+)", MAKEFILE, re.M).group(1)
    for step in ("$(BUNDLE) validate", "$(BUNDLE) deploy", "$(BUNDLE) run registry_init", "run subscription_api"):
        assert step in deploy, step
    setup = re.search(r"^setup:\n((?:\t.*\n)+)", MAKEFILE, re.M).group(1)
    assert setup.count("$(BUNDLE) deploy") == 2, "first time: two passes, the second settles what the first created"
    for gone in ("SUBS_ENV", "HUB_BUNDLE", "guard-hub", "guard-subscriptions", "hub/", "subscriptions/"):
        assert gone not in MAKEFILE, gone
    for owner_only in ("demo", "clear-data", "up", "uc", "examples"):
        assert re.search(rf"^{owner_only}: guard-dev", MAKEFILE, re.M), f"{owner_only}: the owner's sandbox only"


def test_the_init_job_passes_every_value_the_script_takes():
    spec = importlib.util.spec_from_file_location("registry_bootstrap", ROOT / "infra/registry.py")
    registry = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(registry)
    (job,) = _yml(RESOURCES / "registry/init_job.yml")["resources"]["jobs"].values()
    (task,) = job["tasks"]
    assert task["spark_python_task"]["python_file"] == "${workspace.file_path}/infra/registry.py"
    params = task["spark_python_task"]["parameters"]
    assert "--root=${workspace.file_path}" in params, "a serverless python task exec()s the script without __file__"
    values = [re.fullmatch(r"--(\w+)=\$\{var\.(\w+)\}", p) for p in params if not p.startswith("--root=")]
    assert all(values), "every other argument is one bundle variable"
    assert dict(m.groups() for m in values) == registry.ARGS
    (env,) = job["environments"]
    assert env["spec"]["environment_version"] == "3"
    assert {d.split("==")[0] for d in env["spec"]["dependencies"]} == {"pg8000", "databricks-sdk", "sqlglot"}, "pinned"
    assert all("==" in d for d in env["spec"]["dependencies"])
    excludes = BUNDLE["sync"]["exclude"]
    assert "infra/**" not in excludes and "infra/azure/**" in excludes, "infra/registry.py syncs; Terraform doesn't"


def test_the_preflight_job_runs_the_notebook_with_the_targets_values():
    (job,) = _yml(RESOURCES / "registry/preflight_job.yml")["resources"]["jobs"].values()
    (task,) = job["tasks"]
    assert task["notebook_task"]["notebook_path"] == "${workspace.file_path}/infra/preflight.py"
    params = task["notebook_task"]["base_parameters"]
    assert params["source_table"] == "${var.subscription_tables}" and params["warehouse"] == "${var.warehouse}"
    assert params["subscriber_group"] == "${var.subscriber_group}"
    widgets = set(
        re.findall(r'dbutils\.widgets\.(?:text|dropdown)\(\s*"([^"]+)"', (ROOT / "infra/preflight.py").read_text())
    )
    assert set(params) <= widgets, f"the job sets widgets the notebook doesn't have: {sorted(set(params) - widgets)}"
