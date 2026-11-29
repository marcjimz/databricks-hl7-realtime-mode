"""Idempotent subscription registry bootstrap (`make registry`, run by `make up` and `make demo`). Safe to re-run.

Two inputs, the same steps (a Config):
  Terraform         (default) the platform's environment: infra/azure's outputs
  --target <env>    the subscription layer alone, in a workspace that already has its data: subscriptions/targets/
                    <env>.yml read as its bundle reads it (`make subscriptions TARGET=<env>`, or the notebook
                    subscriptions/setup.py, which imports these steps from a Git folder)

  Lakebase project  <registry_project> (created if missing; scales to zero)
  registry schema   src/registry/registry.sql (tables, owner trigger, RLS, API functions, monitor views, grants)
  UC catalog        <catalog>_registry (Terraform's path): the registry database in Unity Catalog, read by the
                    subscriptions dashboard (schema subscription_monitor; nothing granted to apps)
  subscription hubs edp_shared (the platform's; the main bundle, or the subscriptions bundle, deploys it) and each team
                    hub of terraform var subscriber_hubs (bring your own hub: the team deploys hub/ as its service
                    principal). A team hub's SP gets a login role in hub_<name> (in `hub`: it reads only its apps' rules
                    and writes only its own rows), use of the Lakebase project, and a schema <catalog>.hub_<name> for
                    its pipeline. A hub gone from the config is deleted once its apps are moved back to edp_shared. A
                    target's hub pipelines get their schema <catalog>.<hub_schema>.
  Subscription API  its service principal joins `subscription_service` (so it can act as each app); the Lakebase Data
                    API is turned off, so the API is the only way in
  admin grants      printed as copy-paste (after the deploy): what the subscribers group needs (SELECT on the configured
                    tables, USE CATALOG, USE SCHEMA, CAN USE on the warehouse, the databricks-sql-access entitlement),
                    and what the hub's identity needs (SELECT on the tables, ACCESS on the Sender credential)
  app settings      (Terraform only) examples/subscribers/apps/<app>.properties (gitignored) for the example apps,
                    rewritten every run (URLs change when the workspace is rebuilt): their destination (the Event Hub
                    and credential Terraform and infra/uc.sh made for each) and the e2e's settings. A dev convenience.

Self-service: nothing here is per app. An app registers itself on its first call to the Subscription API, declares its
own destination, and reads what its own Unity Catalog grants allow (membership of the subscribers group). The platform
assigns an app to a team hub with UPDATE subscription_registry.apps SET hub = '<name>'.

Two phases: before the bundle deploys (--phase before-deploy: everything above but the Subscription API's role and the
printed grants), and after it deployed the API (--phase after-deploy). Without --phase, both: until the API exists, its
part is skipped, so `make demo dev` runs this before and after its deploy.

Runs as you (the project owner): Terraform's path authenticated like the rest of the Makefile (DATABRICKS_HOST + Azure
CLI), a target's as its bundle (its workspace host, profile, or auth_type), and in a notebook as the notebook's user.
"""

import argparse
import json
import os
import re
import ssl
import subprocess
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path

import pg8000.native
import yaml
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.iam import AccessControlRequest, PermissionLevel
from databricks.sdk.service.postgres import Catalog, CatalogCatalogSpec

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
SUBSCRIPTIONS = ROOT / "subscriptions"  # the subscription layer's bundle; --target reads its targets/<env>.yml
DEFAULT_GROUP = "hl7-subscribers"  # = the bundles' subscriber_group default


def tf_output(name: str):
    out = subprocess.run(["terraform", "-chdir=infra/azure", "output", "-json", name], cwd=ROOT,
                         capture_output=True, text=True, check=True)  # fmt: skip
    return json.loads(out.stdout)


def credential(app: str) -> str:
    """An example app's UC service credential for its hub (infra/uc.sh creates it with this name, ACCESS to the app's
    service principal)."""
    return f"sub_{app.replace('-', '_')}_eventhubs"


SHARED_HUB = "edp_shared"  # the platform's subscription hub (registry.sql seeds it; the main bundle deploys it)


def hub_role(hub: str) -> str:
    """A team hub's group role (and the name of its pipeline's schema, <catalog>.hub_<name>)."""
    return f"hub_{hub}"


def hub_credential(hub: str) -> str:
    """A team hub's UC service credential (infra/uc.sh creates it with this name)."""
    return f"hub_{hub}_eventhubs"


class ConfigError(ValueError):
    """A configuration the registry can't be built from; the message says what to fix."""


# ---------------------------------------------------------------------------------------------------------------------
# A target of the subscriptions bundle, read as the Databricks CLI reads it.
_REF = re.compile(r"\$\{([A-Za-z0-9_.\-]+)\}")


def _text(value) -> str:
    return ("true" if value else "false") if isinstance(value, bool) else str(value)


def resolve_variables(values: dict, target: str, unresolved: frozenset = frozenset()) -> dict:
    """`values` with ${var.<name>} (and ${var.<name>.<key>...}) and ${bundle.target} interpolated, as the CLI does.
    Other references (${workspace...}, ${resources...}) stay as written, as do references to `unresolved` variables
    (lookups: the CLI resolves them in the workspace). A reference that is the whole string keeps its value's type."""
    done = {}

    def var(path: str, stack: list, text):
        name, *keys = path.split(".")
        if name in unresolved:
            return text
        if name not in values:
            raise ConfigError(f"${{var.{name}}} names no variable with a value (in {stack[-1] if stack else name})")
        if name in stack:
            raise ConfigError(f"variables reference each other in a cycle: {' -> '.join([*stack, name])}")
        if name not in done:
            done[name] = sub(values[name], [*stack, name])
        value = done[name]
        for key in keys:
            try:
                value = value[key]
            except (KeyError, IndexError, TypeError):
                raise ConfigError(f"${{var.{path}}}: {name} has no {key}") from None
        return value

    def ref(path: str, stack: list, text: str):
        if path == "bundle.target":
            return target
        return var(path[4:], stack, text) if path.startswith("var.") else text

    def sub(value, stack: list):
        if isinstance(value, dict):
            return {k: sub(v, stack) for k, v in value.items()}
        if isinstance(value, list):
            return [sub(v, stack) for v in value]
        if not isinstance(value, str):
            return value
        whole = _REF.fullmatch(value)
        if whole:
            return ref(whole.group(1), stack, value)
        return _REF.sub(lambda m: _text(ref(m.group(1), stack, m.group(0))), value)

    return {name: var(name, [], None) for name in values}


_LONG_FORM = {"default", "lookup", "description", "type"}  # a target may set a variable as {default: ...}


def read_target(env: str, bundle: Path = SUBSCRIPTIONS) -> tuple[dict, dict]:
    """Target `env` of a bundle as the CLI reads it: targets/<env>.yml's variables over the bundle's defaults,
    resolved. Returns (variables, the target's workspace block). A lookup variable (warehouse_id) is left out unless the
    target sets its value: the workspace resolves it."""
    declared = yaml.safe_load((bundle / "databricks.yml").read_text())["variables"]
    path = bundle / "targets" / f"{env}.yml"
    if not path.is_file():
        raise ConfigError(f"no {path}: copy {bundle / 'target.example.yml'} there and name its target {env}")
    target = ((yaml.safe_load(path.read_text()) or {}).get("targets") or {}).get(env)
    if target is None:
        raise ConfigError(f"{path} has no target {env} (name the target after its file)")
    values = {name: spec["default"] for name, spec in declared.items() if "default" in spec}
    lookups = {name for name, spec in declared.items() if "lookup" in spec}
    for name, value in (target.get("variables") or {}).items():
        if name not in declared:
            raise ConfigError(f"{path}: variable {name} is undeclared in {bundle / 'databricks.yml'}")
        if isinstance(value, dict) and set(value) & {"default", "lookup"} and set(value) <= _LONG_FORM:
            if "default" not in value:
                continue  # a lookup of its own
            value = value["default"]
        values[name] = value
    missing = sorted(name for name in declared if name not in values and name not in lookups)
    if missing:
        raise ConfigError(f"{path}: set {', '.join(missing)} (no default)")
    return resolve_variables(values, env, frozenset(lookups - set(values))), target.get("workspace") or {}


_SOURCE = re.compile(r"[a-z_][a-z0-9_]*")


def source_tables(tables: str) -> dict[str, str]:
    """subscription_tables (a comma list of <catalog>.<schema>.<table>) as source -> table: a source is named by its
    table, in lowercase, as rules name it (identifiers are case-insensitive) and Unity Catalog stores it."""
    out = {}
    for table in (t.strip() for t in tables.split(",")):
        if not table:
            continue
        parts = table.split(".")
        source = parts[-1].strip("`")
        if len(parts) != 3 or not all(parts) or not _SOURCE.fullmatch(source) or source in out:
            raise ConfigError(f"subscription_tables: {table} isn't <catalog>.<schema>.<table> with a lowercase table "
                              "name of its own")  # fmt: skip
        out[source] = table
    return out


def silver_tables(catalog: str, schema: str) -> dict[str, str]:
    """The platform's silver sources and their tables, exactly as the Subscription API resolves them."""
    from subscription_api import rules  # sqlglot: only the silver path needs it

    return rules.tables_in(f"{catalog}.{schema}", rules.SOURCES)


@dataclass
class Config:
    """What the bootstrap builds, from Terraform (the platform's environment) or a target of the subscriptions bundle.
    Nothing per app: apps register themselves through the API."""

    target: str | None  # the subscriptions bundle's target; None: Terraform's
    project: str  # Lakebase project
    endpoint: str
    database: str
    api_app: str  # the Subscription API's app name
    warehouse: str  # SQL warehouse, by name (warehouse_id, when set, wins)
    catalog: str  # the hub pipelines' schema's catalog (and the silver tables', when they're the sources)
    schema: str | None  # the platform's silver schema
    hub_schema: str | None  # the hub pipelines' schema, created here (None: the main bundle creates its own)
    hub_credential: str  # edp_shared's UC service credential (Event Hubs Data Sender on the apps' topics)
    registry_catalog: str  # the registry in Unity Catalog ("" skips it)
    tables: dict  # source -> its table: what the group needs SELECT on
    subscriber_group: str = DEFAULT_GROUP  # the group whose members may subscribe (the API's guide names it)
    hubs: dict = field(default_factory=dict)  # team hubs (subscriber_hubs)
    workspace: dict = field(default_factory=dict)  # a target's workspace block (host, profile, auth_type)
    workspace_id: str | None = None
    warehouse_id: str | None = None
    examples: dict = field(default_factory=dict)  # Terraform only: the example apps, name -> {principal, topic}

    @property
    def branch(self) -> str:
        return self.endpoint.rsplit("/endpoints/", 1)[0]

    @classmethod
    def from_terraform(cls, project: str = "hl7-subscriptions") -> "Config":
        catalog, schema = tf_output("catalog"), tf_output("schema")
        examples = {name: {"principal": a["application_id"], "topic": a["hub"]}
                    for name, a in tf_output("subscriber_apps").items()}  # fmt: skip
        return cls(
            target=None, project=project, endpoint=f"projects/{project}/branches/production/endpoints/primary",
            database="databricks_postgres", api_app=os.environ.get("HL7_API_APP", "hl7-subscriptions-dev"),
            warehouse=os.environ.get("HL7_WAREHOUSE", "Serverless Starter Warehouse"), catalog=catalog, schema=schema,
            hub_schema=None, hub_credential=f"{catalog}_eventhubs", registry_catalog=f"{catalog}_registry",
            tables=silver_tables(catalog, schema), hubs=tf_output("subscriber_hubs"),
            subscriber_group=os.environ.get("HL7_SUBSCRIBER_GROUP", DEFAULT_GROUP),
            workspace_id=str(tf_output("workspace_id")), examples=examples,
        )  # fmt: skip

    @classmethod
    def from_target(cls, env: str, bundle: Path = SUBSCRIPTIONS) -> "Config":
        v, workspace = read_target(env, bundle)
        if v.get("subscription_hub", SHARED_HUB) != SHARED_HUB:
            raise ConfigError(f"subscription_hub: this bundle deploys {SHARED_HUB}; a team's own hub is hub/'s bundle")
        tables = source_tables(v.get("subscription_tables") or "")
        if not tables:  # none of your own: the hub reads the platform's silver, <catalog>.<schema>.<source>
            tables = silver_tables(v["catalog"], v["schema"])
        return cls(
            target=env, project=v["registry_project"], endpoint=v["registry_endpoint"], database=v["registry_database"],
            api_app=v["subscription_api_app"], warehouse=v["warehouse"], warehouse_id=v.get("warehouse_id"),
            catalog=v["catalog"], schema=v.get("schema"), hub_schema=v["hub_schema"],
            hub_credential=v["hub_service_credential"], registry_catalog="", tables=tables,
            subscriber_group=v.get("subscriber_group") or DEFAULT_GROUP, hubs=v.get("subscriber_hubs") or {},
            workspace=workspace,
        )  # fmt: skip


# ---------------------------------------------------------------------------------------------------------------------
# The registry: hubs.


def _login(db, principal: str):
    """The principal's own login role: a Databricks identity on Lakebase, a plain login role on a local PostgreSQL."""
    if db.run("SELECT 1 FROM pg_roles WHERE rolname = :r", r=principal):
        return
    if db.run("SELECT 1 FROM pg_proc WHERE proname = 'databricks_create_role'"):
        db.run("SELECT databricks_create_role(:r, 'SERVICE_PRINCIPAL')", r=principal)
    else:
        db.run(f'CREATE ROLE "{principal}" LOGIN')


def _hub_grants(db, hub: str, principal: str, me: str):
    """A team hub's Postgres identity: hub_<name> in `hub` (whose grants and RLS let it read only its apps' rules and
    write only its own rows), and the hub's service principal, the one member, so its pipeline connects as itself."""
    r = hub_role(hub)  # created, in `hub`, by subscription_registry.onboard_hub
    _login(db, principal)
    members = (
        "SELECT u.rolname FROM pg_auth_members m JOIN pg_roles u ON u.oid = m.member "
        "JOIN pg_roles g ON g.oid = m.roleid WHERE g.rolname = :g AND u.rolname <> ALL (CAST(:keep AS text[]))"
    )
    for (old,) in db.run(members, g=r, keep=[principal, me]):  # the deployer keeps managing the role it created
        db.run(f'REVOKE {r} FROM "{old}"')
    db.run(f'GRANT {r} TO "{principal}"')


def onboard_hubs(db, hubs: dict, me: str, catalog: str, shared_credential: str | None = None) -> list[str]:
    """Register the subscription hubs: edp_shared (the platform's, run as the deployer `me`, which also runs every app's
    deferred rules; it writes with `shared_credential`, by default <catalog>_eventhubs) and each team hub of terraform
    var subscriber_hubs. Which hub serves an app is the registry's (apps.hub: edp_shared for a new app; the platform
    moves one with UPDATE): a hub gone from the config has its apps moved back to edp_shared, then is deleted. Returns
    what it did, a line each."""
    done = []
    db.run(
        "INSERT INTO subscription_registry.hubs (name, principal, eventhubs_credential, runs_deferred) "
        "VALUES (:n, :p, :c, true) ON CONFLICT (name) DO UPDATE SET principal = excluded.principal, "
        "eventhubs_credential = excluded.eventhubs_credential",
        n=SHARED_HUB, p=me, c=shared_credential or f"{catalog}_eventhubs",
    )  # fmt: skip
    for name, h in hubs.items():
        db.run("SELECT subscription_registry.onboard_hub(:n, :p, :c, :m)", n=name, p=h["application_id"],
               c=hub_credential(name), m=h.get("max_enabled_rules", 2000))  # fmt: skip
        _hub_grants(db, name, h["application_id"], me)
        done.append(f"ok       hub {name} runs as {h['application_id']} ({hub_role(name)}, {hub_credential(name)})")
    gone = [n for (n,) in db.run("SELECT name FROM subscription_registry.hubs WHERE name <> ALL (CAST(:k AS text[]))",
                                 k=[SHARED_HUB, *hubs])]  # fmt: skip
    for hub in gone:
        for (moved,) in db.run("UPDATE subscription_registry.apps SET hub = :s WHERE hub = :h RETURNING app_name",
                               s=SHARED_HUB, h=hub):  # fmt: skip
            done.append(f"moved    app {moved} to hub {SHARED_HUB} (hub {hub} is gone)")
        db.run("DELETE FROM subscription_registry.hubs WHERE name = :n", n=hub)
        db.run(f"DROP ROLE IF EXISTS {hub_role(hub)}")
        done.append(f"removed  hub {hub} (no longer in subscriber_hubs)")
    return done


# ---------------------------------------------------------------------------------------------------------------------
# The workspace: steps before and after the bundle deploys.


def grant_hub_workspace(w, warehouse_id: str, catalog: str, hubs: dict, project: str):
    """What a team hub's pipeline needs in the workspace, as its service principal: a schema of its own to target
    (<catalog>.hub_<name>; it writes no tables there) and use of the registry's Lakebase project. Its Event Hubs
    credential is infra/uc.sh's."""
    for name, h in hubs.items():
        sp, schema = h["application_id"], f"{catalog}.{hub_role(name)}"
        sql(w, warehouse_id, f"CREATE SCHEMA IF NOT EXISTS {schema} COMMENT 'Subscription hub {name}: its pipeline'")
        sql(w, warehouse_id, f"GRANT USE CATALOG ON CATALOG {catalog} TO `{sp}`")
        sql(w, warehouse_id, f"GRANT USE SCHEMA, CREATE TABLE, CREATE MATERIALIZED VIEW ON SCHEMA {schema} TO `{sp}`")
        w.permissions.update("database-projects", project, access_control_list=[AccessControlRequest(
            service_principal_name=sp, permission_level=PermissionLevel.CAN_USE)])  # fmt: skip
        print(f"ok       hub {name}: schema {schema} and Lakebase project {project} for {sp}")


def sql(w, warehouse_id: str, statement: str):
    r = w.statement_execution.execute_statement(warehouse_id=warehouse_id, statement=statement, wait_timeout="50s")
    while r.status.state.value in ("PENDING", "RUNNING"):
        time.sleep(1)
        r = w.statement_execution.get_statement(r.statement_id)
    if r.status.state.value != "SUCCEEDED":
        sys.exit(f"error: {statement[:80]}...: {r.status.error.message if r.status.error else r.status.state}")


def client(config: Config) -> WorkspaceClient:
    """The workspace, authenticated as you: in a Databricks notebook, the notebook's; for a target, as its bundle does
    (the target's host, and its profile or auth_type when set); for Terraform's path, the Makefile's environment."""
    if config.target is None or os.environ.get("DATABRICKS_RUNTIME_VERSION"):
        return WorkspaceClient()
    ws = config.workspace
    return WorkspaceClient(host=ws.get("host"), profile=ws.get("profile"), auth_type=ws.get("auth_type"))


def warehouse_id(w, config: Config) -> str:
    if config.warehouse_id:
        return config.warehouse_id
    found = next((x.id for x in w.warehouses.list() if x.name == config.warehouse), None)
    if not found:
        sys.exit(f"error: no SQL warehouse named {config.warehouse!r} (variable warehouse)")
    return found


def connect(w, config: Config):
    """(a registry connection as you, the project owner; the endpoint's host; your user name), once the endpoint has a
    host (a new project's takes a few minutes)."""
    host = None
    for _ in range(90):
        try:
            host = w.postgres.get_endpoint(name=config.endpoint).status.hosts.host
            if host:
                break
        except Exception:  # noqa: BLE001 - still provisioning
            pass
        time.sleep(10)
    if not host:
        sys.exit(f"error: endpoint {config.endpoint} has no host yet; run this again")
    me = w.current_user.me().user_name
    token = w.postgres.generate_database_credential(endpoint=config.endpoint).token
    db = pg8000.native.Connection(me, host=host, database=config.database, password=token,
                                  ssl_context=ssl.create_default_context())  # fmt: skip
    return db, host, me


def _registry_catalog(w, config: Config):
    """The registry database in Unity Catalog, for monitoring (the subscriptions dashboard)."""
    name = config.registry_catalog
    # After a sandbox wipe the shared metastore keeps the old registration, made for the deleted workspace's database.
    # It only feeds the subscriptions dashboard, so say how to replace it and carry on.
    try:
        old = w.catalogs.get(name)
    except Exception:  # noqa: BLE001 - not registered
        old = None
    built_for = (old.properties or {}).get("workspace_id") if old else None
    if built_for and built_for != (config.workspace_id or str(w.get_workspace_id())):
        print(f"STALE    catalog {name} is registered for workspace {built_for} (gone), so the "
              "subscriptions dashboard has no data. Remove it, then run this again:\n"
              f"         databricks api delete /api/2.0/postgres/catalogs/{name}")  # fmt: skip
        return
    try:
        w.postgres.get_catalog(name=f"catalogs/{name}")
        print(f"ok       catalog {name} (the registry database, for the subscriptions dashboard)")
    except Exception:  # noqa: BLE001 - not registered yet
        w.postgres.create_catalog(
            catalog=Catalog(spec=CatalogCatalogSpec(postgres_database=config.database, branch=config.branch)),
            catalog_id=name,
        ).wait()
        print(f"created  catalog {name} (the registry database, for the subscriptions dashboard)")


def before_deploy(w, config: Config):
    """What the bundle's resources need before they deploy: the Lakebase project and registry, the hubs, and the hub
    pipelines' schema. Nothing per app."""
    api = w.api_client
    try:
        w.postgres.get_project(name=f"projects/{config.project}")
        print(f"ok       Lakebase project {config.project}")
    except Exception:  # noqa: BLE001 - not found
        api.do("POST", "/api/2.0/postgres/projects", query={"project_id": config.project}, body={"spec": {
            "display_name": config.project, "pg_version": 17,
            "default_endpoint_settings": {"autoscaling_limit_min_cu": 0.5, "autoscaling_limit_max_cu": 1,
                                          "suspend_timeout_duration": "300s"}}})  # fmt: skip
        print(f"created  Lakebase project {config.project} (0.5-1 CU, suspends after 5 idle minutes)")

    db, host, me = connect(w, config)
    try:
        db.run("CREATE EXTENSION IF NOT EXISTS databricks_auth")
        db.run((ROOT / "src/registry/registry.sql").read_text())
        print("ok       registry schema (src/registry/registry.sql)")

        # The Lakebase Data API was the apps' way in before the Subscription API; turn it off so it can't be a bypass.
        data_api = f"/api/2.0/postgres/{config.branch}/databases/{config.database.replace('_', '-')}/data-api"
        try:
            api.do("GET", data_api)
            api.do("DELETE", data_api)
            print("removed  Lakebase Data API (the Subscription API is the only way in)")
        except Exception:  # noqa: BLE001 - not enabled
            print("ok       Lakebase Data API off")
        # Roles from the Data API design: SP-named roles in `subscriber`, usable by the Data API's `authenticator`. The
        # apps' own roles (app_<key>, which the API creates on first contact) stay.
        members = (
            "SELECT r.rolname FROM pg_auth_members m JOIN pg_roles r ON r.oid = m.member "
            "JOIN pg_roles g ON g.oid = m.roleid WHERE g.rolname = :g AND r.rolname !~ '^app_' AND r.rolname <> :me"
        )
        for (old,) in db.run(members, g="subscriber", me=me):
            db.run(f'REVOKE subscriber FROM "{old}"')
            print(f"revoked  {old} (the old direct-access role)")
        for (old,) in db.run(
            "SELECT g.rolname FROM pg_auth_members m JOIN pg_roles r ON r.oid = m.member "
            "JOIN pg_roles g ON g.oid = m.roleid WHERE r.rolname = 'authenticator'"
        ):
            db.run(f'REVOKE "{old}" FROM authenticator')
            print(f"revoked  {old} from the Data API's authenticator")

        if config.registry_catalog:
            _registry_catalog(w, config)

        # Subscription hubs: edp_shared and the team hubs (bring your own hub).
        wid = warehouse_id(w, config)
        for line in onboard_hubs(db, config.hubs, me, config.catalog, config.hub_credential):
            print(line)
        grant_hub_workspace(w, wid, config.catalog, config.hubs, config.project)
        if config.hub_schema:
            schema = f"{config.catalog}.{config.hub_schema}"
            sql(w, wid, f"CREATE SCHEMA IF NOT EXISTS {schema} COMMENT 'The subscription hub pipelines (no tables)'")
            print(f"ok       schema {schema} (the hub pipelines' target)")
    finally:
        db.close()
    if config.target is None:
        write_example_settings(config, host)


def admin_grants(config: Config, warehouse_id: str, hub_identity: str) -> list[str]:
    """The grants an admin makes once, as copy-paste: what members of the subscribers group need to subscribe (the API
    compiles their rules as them), and what the hub's identity needs to read the tables and write the apps' topics. The
    bootstrap doesn't run them: the tables' owner (or a metastore admin) does, and they outlive any redeploy."""
    group, tables = config.subscriber_group, sorted(config.tables.values())
    schemas = sorted({t.rsplit(".", 1)[0] for t in tables})
    catalogs = sorted({s.split(".", 1)[0] for s in schemas})
    lines = [
        f"-- 1. Members of `{group}` may subscribe to the configured tables (add each subscriber's service "
        "principal, or user, to the group):"
    ]
    lines += [f"GRANT USE CATALOG ON CATALOG {c} TO `{group}`;" for c in catalogs]
    lines += [f"GRANT USE SCHEMA ON SCHEMA {s} TO `{group}`;" for s in schemas]
    lines += [f"GRANT SELECT ON TABLE {t} TO `{group}`;" for t in tables]
    lines += [
        f"-- 2. `{group}` may run SQL on the API's warehouse (it compiles rules there, as the caller):",
        f"databricks permissions update warehouses {warehouse_id} --json "
        f'\'{{"access_control_list": [{{"group_name": "{group}", "permission_level": "CAN_USE"}}]}}\'',
        f"-- 3. `{group}` holds the Databricks SQL access entitlement (Settings > Identity and access > Groups > "
        f"{group} > Entitlements), or its members can't compile anything (CALLER_CANNOT_COMPILE).",
        "-- 4. Each subscriber holds ACCESS on its own service credential (Event Hubs Data Receiver on its own topic):"
        " databricks grants update credential <its credential> --json "
        '\'{"changes": [{"principal": "<its principal>", "add": ["ACCESS"]}]}\'',
        f"-- 5. The hub ({SHARED_HUB}) runs as {hub_identity}: it reads the tables and writes the apps' topics with "
        f"{config.hub_credential} (Event Hubs Data Sender):",
    ]
    lines += [f"GRANT SELECT ON TABLE {t} TO `{hub_identity}`;" for t in tables]
    lines.append(f"databricks grants update credential {config.hub_credential} --json "
                 f"'{{\"changes\": [{{\"principal\": \"{hub_identity}\", \"add\": [\"ACCESS\"]}}]}}'")  # fmt: skip
    return lines


def after_deploy(w, config: Config):
    """What needs the deployed Subscription API: its service principal acts for the registered apps (it joins
    subscription_service). Then the admin grants, printed: the bootstrap grants nothing per app. Skipped, saying so,
    until the app exists."""
    try:
        api_app = w.apps.get(config.api_app)
    except Exception:  # noqa: BLE001 - not deployed yet
        api_app = None
    api_sp = api_app.service_principal_client_id if api_app else None
    if not api_sp:
        how = "make demo dev deploys it" if config.target is None else "deploy the bundle, then run this step again"
        print(f"skipped  Subscription API grants: app {config.api_app} isn't deployed yet ({how})")
        return
    db, _, me = connect(w, config)
    try:
        if not db.run("SELECT 1 FROM pg_roles WHERE rolname = :r", r=api_sp):
            db.run("SELECT databricks_create_role(:r, 'SERVICE_PRINCIPAL')", r=api_sp)
        db.run(f'GRANT subscription_service TO "{api_sp}"')
    finally:
        db.close()
    print(f"ok       Subscription API {config.api_app} ({api_sp}) acts for the apps that register; {api_app.url}")
    print(f"ADMIN    once, as the tables' owner or a metastore admin (the API compiles every rule as its caller, so "
          f"members of `{config.subscriber_group}` subscribe to what they can read):")  # fmt: skip
    for line in admin_grants(config, warehouse_id(w, config), me):
        print(f"         {line}")


def bootstrap(config: Config, before: bool = True, after: bool = True, w=None):
    """Both phases by default (the second skips itself until the Subscription API is deployed). Idempotent."""
    w = w or client(config)
    if before:
        before_deploy(w, config)
    if after:
        after_deploy(w, config)


def example_settings(config: Config, name: str, host: str) -> str:
    """examples/subscribers/apps/<name>.properties: the app's destination (the Event Hub and credential Terraform and
    infra/uc.sh made for it) and the e2e's settings. The e2e's "another app's topic" is another example app's, when
    there is one (else that check prints SKIP)."""
    catalog, schema, apps = config.catalog, config.schema, config.examples
    others = sorted(a["topic"] for n, a in apps.items() if n != name)
    taken = f"e2e.taken_topic          = {others[0]}\n" if others else ""
    return (
        "# Written by `make registry` (rewritten every run). No secrets: the profile holds the SP's credentials.\n"
        f"# Self-service: this service principal must be a member of `{config.subscriber_group}` (SELECT on the\n"
        "# silver tables, CAN USE on the API's App and its warehouse, the databricks-sql-access entitlement) and\n"
        "# holds ACCESS on its own credential below (make uc grants it). Its first declare registers it with this\n"
        "# destination.\n"
        f"databricks.profile       = {name}\n"
        f"api.app                  = {config.api_app}\n"
        f"destination.topic        = {apps[name]['topic']}\n"
        f"destination.credential   = {credential(name)}\n"
        "# E2E checks (--e2e): all must be refused to this app.\n"
        f"e2e.forbidden_credential = {config.hub_credential}\n"
        f"e2e.forbidden_topic      = {catalog}.{schema}.silver_observations\n"
        f"{taken}"
        f"e2e.forbidden_table      = {catalog}.{schema}.bronze_hl7\n"
        f"e2e.own_topic            = {apps[name]['topic']}\n"
        f"e2e.data_api_url         = {data_api_url(config, host)}\n"
    )


def data_api_url(config: Config, host: str) -> str:
    """The Lakebase Data API URL apps used before the Subscription API (the e2e proves it's gone)."""
    return f"https://{host}/api/2.0/workspace/{config.workspace_id}/rest/{config.database}"


def write_example_settings(config: Config, host: str, root: Path = ROOT):
    """examples/subscribers' settings for the platform's example apps (Terraform's path only), and the subscriber
    bundle's variables (examples/subscribers/java/databricks.yml, the workspace E2E job) for the first app."""
    out = root / "examples/subscribers/apps"
    out.mkdir(exist_ok=True)
    for name in config.examples:
        (out / f"{name}.properties").write_text(example_settings(config, name, host))
        print(f"wrote    examples/subscribers/apps/{name}.properties")
    if config.examples:
        name, a = sorted(config.examples.items())[0]
        others = sorted(x["topic"] for n, x in config.examples.items() if n != name)
        overrides = root / "examples/subscribers/java/.databricks/bundle/dev/variable-overrides.json"
        overrides.parent.mkdir(parents=True, exist_ok=True)
        overrides.write_text(json.dumps({
            "app": name, "app_id": a["principal"], "api_app": config.api_app,
            "destination_topic": a["topic"], "destination_credential": credential(name),
            "forbidden_credential": config.hub_credential,
            "forbidden_topic": f"{config.catalog}.{config.schema}.silver_observations",
            "taken_topic": others[0] if others else "",
            "forbidden_table": f"{config.catalog}.{config.schema}.bronze_hl7",
            "data_api_url": data_api_url(config, host),
        }, indent=2))  # fmt: skip
        print(f"wrote    examples/subscribers/java/.databricks/bundle/dev/variable-overrides.json ({name})")


def main(argv=None):
    parser = argparse.ArgumentParser(description="Create or repair the subscription registry (idempotent).")
    parser.add_argument("project", nargs="?", default="hl7-subscriptions", help="Lakebase project (Terraform's path)")
    parser.add_argument("--target", help="a target of the subscriptions bundle (subscriptions/targets/<env>.yml), "
                                         "instead of Terraform's outputs")  # fmt: skip
    parser.add_argument("--phase", choices=["before-deploy", "after-deploy"], help="one phase only (default: both)")
    args = parser.parse_args(argv)
    try:
        config = Config.from_target(args.target) if args.target else Config.from_terraform(args.project)
        bootstrap(config, before=args.phase != "after-deploy", after=args.phase != "before-deploy")
    except ConfigError as e:
        sys.exit(f"error: {e}")


if __name__ == "__main__":
    main()
