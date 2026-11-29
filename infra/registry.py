"""The subscription registry's init: idempotent, run after every deploy. The bundle's job `registry_init`
(resources/registry/init_job.yml) runs it in the workspace as the deployer, with every value on argv; locally,
`uv run python infra/registry.py --target <target>` reads the same values from the bundle (databricks bundle validate).

The Lakebase project and database are the bundle's (resources/registry/lakebase.yml). This script does what a deploy
can't: as the registry's owner it
  registry schema   applies src/registry/registry.sql (tables, owner trigger, RLS, API functions, monitor views, grants)
  only way in       turns the Lakebase Data API off and sweeps the old direct-access roles
  the hub           seeds the hub's row (edp_shared: runs as the deployer, runs every app's deferred rules, writes with
                    the hub's service credential)
  Subscription API  its service principal joins `subscription_service`, so it can act as each app that registers
  admin grants      printed as copy-paste (never run): what the subscribers group needs (SELECT on the configured
                    tables, USE CATALOG, USE SCHEMA, CAN USE on the warehouse, the databricks-sql-access entitlement),
                    and what the hub's identity needs (SELECT on the tables, ACCESS on the Sender credential)

Self-service: nothing here is per app. An app registers itself on its first call to the Subscription API, declares its
own topic, and reads what its own Unity Catalog grants allow (membership of the subscribers group).

Owner's dev sandbox only (--examples): examples/subscribers/apps/<app>.properties (gitignored) for the example
apps, from Terraform's subscriber_apps, rewritten every run (URLs change when the workspace is rebuilt).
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
from databricks.sdk import WorkspaceClient

# The repo (locally) or the bundle's files in the workspace. A serverless python task exec()s this file without
# __file__, so the registry_init job passes --root=${workspace.file_path} (main() sets ROOT before anything reads it).
ROOT = Path(__file__).resolve().parents[1] if "__file__" in globals() else Path.cwd()


def set_root(root: Path):
    global ROOT
    ROOT = Path(root).resolve()
    if str(ROOT / "src") not in sys.path:
        sys.path.insert(0, str(ROOT / "src"))


set_root(ROOT)
DEFAULT_GROUP = "hl7-subscribers"  # = the bundle's subscriber_group default
SHARED_HUB = "edp_shared"  # the hub's name in the registry (registry.sql seeds it)
NO_TABLES = "silver"  # subscription_tables' value for "none: the hub reads the silver topics"


def tf_output(name: str):
    out = subprocess.run(["terraform", "-chdir=infra/azure", "output", "-json", name], cwd=ROOT,
                         capture_output=True, text=True, check=True)  # fmt: skip
    return json.loads(out.stdout)


def credential(app: str) -> str:
    """An example app's UC service credential for its topic (infra/uc.sh creates it with this name, ACCESS to the app's
    service principal)."""
    return f"sub_{app.replace('-', '_')}_eventhubs"


class ConfigError(ValueError):
    """A configuration the registry can't be built from; the message says what to fix."""


_SOURCE = re.compile(r"[a-z_][a-z0-9_]*")


def source_tables(tables: str) -> dict[str, str]:
    """subscription_tables (a comma list of <catalog>.<schema>.<table>, or `silver` for none) as source -> table: a
    source is named by its table, in lowercase, as rules name it (identifiers are case-insensitive) and Unity Catalog
    stores it."""
    out = {}
    if tables.strip() == NO_TABLES:
        return out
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


# The job's arguments = the bundle's variables (resources/registry/init_job.yml); --target reads them from the bundle.
ARGS = {
    "catalog": "catalog", "schema": "schema", "hub_schema": "hub_schema", "subscription_tables": "subscription_tables",
    "registry_project": "registry_project", "registry_endpoint": "registry_endpoint",
    "registry_database": "registry_database", "warehouse_id": "warehouse_id", "subscriber_group": "subscriber_group",
    "api_app": "subscription_api_app", "hub_credential": "hub_service_credential", "hub": "subscription_hub",
}  # fmt: skip


@dataclass
class Config:
    """What the init builds, from the bundle's variables. Nothing per app: apps register themselves through the API."""

    catalog: str  # the hub pipelines' schema's catalog (and the silver tables', when they're the sources)
    schema: str  # the silver schema (names the silver tables when subscription_tables is `silver`)
    hub_schema: str  # the hub pipelines' schema (the bundle creates it)
    project: str  # Lakebase project
    endpoint: str
    database: str
    warehouse_id: str  # the API's warehouse (CAN USE for the group; the grants name it)
    api_app: str  # the Subscription API's app name
    hub_credential: str  # the hub's UC service credential (Event Hubs Data Sender on the apps' topics)
    tables: dict  # source -> its table: what the group needs SELECT on
    hub: str = SHARED_HUB
    subscriber_group: str = DEFAULT_GROUP
    target: str | None = None  # set when read from the bundle locally (--target)
    workspace: dict = field(default_factory=dict)  # the target's workspace block (host, profile), local runs only
    examples: dict = field(default_factory=dict)  # dev only: the example apps, name -> {principal, topic}
    workspace_id: str | None = None

    @property
    def branch(self) -> str:
        return self.endpoint.rsplit("/endpoints/", 1)[0]

    @classmethod
    def from_values(cls, v: dict, target: str | None = None, workspace: dict | None = None) -> "Config":
        """From the job's arguments (or the bundle's resolved variables): ARGS' keys."""
        missing = sorted(k for k in ARGS if not v.get(k))
        if missing:
            raise ConfigError(f"set {', '.join('--' + k for k in missing)}")
        tables = source_tables(v["subscription_tables"])
        if not tables:  # none of your own: the hub reads the silver topics, <catalog>.<schema>.<source>
            tables = silver_tables(v["catalog"], v["schema"])
        return cls(
            catalog=v["catalog"], schema=v["schema"], hub_schema=v["hub_schema"], project=v["registry_project"],
            endpoint=v["registry_endpoint"], database=v["registry_database"], warehouse_id=v["warehouse_id"],
            api_app=v["api_app"], hub_credential=v["hub_credential"], tables=tables, hub=v["hub"],
            subscriber_group=v["subscriber_group"] or DEFAULT_GROUP, target=target, workspace=workspace or {},
        )  # fmt: skip

    @classmethod
    def from_target(cls, target: str, bundle: Path = ROOT) -> "Config":
        """A target of the bundle, as the CLI resolves it (lookups included): databricks bundle validate -o json."""
        run = subprocess.run(["databricks", "bundle", "validate", "-t", target, "-o", "json"], cwd=bundle,
                             capture_output=True, text=True)  # fmt: skip
        if run.returncode != 0:
            raise ConfigError(f"databricks bundle validate -t {target}: {run.stderr.strip()[-400:]}")
        resolved = json.loads(run.stdout)
        variables = {name: spec.get("value") for name, spec in resolved.get("variables", {}).items()}
        values = {arg: variables.get(var) for arg, var in ARGS.items()}
        ws = resolved.get("workspace") or {}
        return cls.from_values(values, target=target, workspace={k: ws.get(k) for k in ("host", "profile")})

    def with_examples(self) -> "Config":
        """Dev only: the example apps from Terraform's subscriber_apps (their settings files are written locally)."""
        self.examples = {name: {"principal": a["application_id"], "topic": a["hub"]}
                         for name, a in tf_output("subscriber_apps").items()}  # fmt: skip
        self.workspace_id = str(tf_output("workspace_id"))
        return self


# ---------------------------------------------------------------------------------------------------------------------
# The workspace and the registry.


def client(config: Config) -> WorkspaceClient:
    """In the job (or a notebook), the runtime's identity; locally, the target's workspace with the CLI's profile."""
    if not config.target or os.environ.get("DATABRICKS_RUNTIME_VERSION"):
        return WorkspaceClient()
    ws = config.workspace
    return WorkspaceClient(host=ws.get("host"), profile=ws.get("profile"))


def connect(w, config: Config):
    """(a registry connection as the deployer, the registry's owner; the endpoint's host; the deployer's user name),
    once the endpoint has a host (a new project's takes a few minutes)."""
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


def apply_registry(w, db, config: Config):
    """The schema, and the Subscription API as the only way in."""
    db.run("CREATE EXTENSION IF NOT EXISTS databricks_auth")
    db.run((ROOT / "src/registry/registry.sql").read_text())
    print("ok       registry schema (src/registry/registry.sql)")
    # The Lakebase Data API was the apps' way in before the Subscription API; turn it off so it can't be a bypass.
    data_api = f"/api/2.0/postgres/{config.branch}/databases/{config.database.replace('_', '-')}/data-api"
    try:
        w.api_client.do("GET", data_api)
        w.api_client.do("DELETE", data_api)
        print("removed  Lakebase Data API (the Subscription API is the only way in)")
    except Exception:  # noqa: BLE001 - not enabled
        print("ok       Lakebase Data API off")
    # Roles from the Data API design: SP-named roles in `subscriber`, usable by the Data API's `authenticator`. The
    # apps' own roles (app_<key>, which the API creates on first contact) stay.
    me = w.current_user.me().user_name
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


def seed_hub(db, config: Config, me: str):
    """The hub's row: it runs as the deployer, runs every app's deferred rules, and writes with the hub's credential.
    Apps register on it (apps.hub)."""
    db.run(
        "INSERT INTO subscription_registry.hubs (name, principal, eventhubs_credential, runs_deferred) "
        "VALUES (:n, :p, :c, true) ON CONFLICT (name) DO UPDATE SET principal = excluded.principal, "
        "eventhubs_credential = excluded.eventhubs_credential",
        n=config.hub, p=me, c=config.hub_credential,
    )  # fmt: skip
    print(f"ok       hub {config.hub} runs as {me}, writes with {config.hub_credential}")


def grant_api(w, db, config: Config) -> str | None:
    """The Subscription API's service principal acts for the registered apps (it joins subscription_service). Skipped,
    saying so, until the App exists (the first pass of `make setup`)."""
    try:
        api_app = w.apps.get(config.api_app)
    except Exception:  # noqa: BLE001 - not deployed yet
        api_app = None
    api_sp = api_app.service_principal_client_id if api_app else None
    if not api_sp:
        print(
            f"skipped  Subscription API grants: app {config.api_app} isn't deployed yet (deploy, then run this again)"
        )
        return None
    if not db.run("SELECT 1 FROM pg_roles WHERE rolname = :r", r=api_sp):
        db.run("SELECT databricks_create_role(:r, 'SERVICE_PRINCIPAL')", r=api_sp)
    db.run(f'GRANT subscription_service TO "{api_sp}"')
    print(f"ok       Subscription API {config.api_app} ({api_sp}) acts for the apps that register; {api_app.url}")
    return api_sp


def admin_grants(config: Config, warehouse_id: str, hub_identity: str) -> list[str]:
    """The grants an admin makes once, as copy-paste: what members of the subscribers group need to subscribe (the API
    compiles their rules as them), and what the hub's identity needs to read the tables and write the apps' topics. The
    init doesn't run them: the tables' owner (or a metastore admin) does, and they outlive any redeploy."""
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
        f"-- 5. The hub ({config.hub}) runs as {hub_identity}: it reads the tables and writes the apps' topics with "
        f"{config.hub_credential} (Event Hubs Data Sender):",
    ]
    lines += [f"GRANT SELECT ON TABLE {t} TO `{hub_identity}`;" for t in tables]
    lines.append(f"databricks grants update credential {config.hub_credential} --json "
                 f"'{{\"changes\": [{{\"principal\": \"{hub_identity}\", \"add\": [\"ACCESS\"]}}]}}'")  # fmt: skip
    return lines


def bootstrap(config: Config, w=None) -> str:
    """Everything, idempotent. Returns the registry endpoint's host."""
    w = w or client(config)
    db, host, me = connect(w, config)
    try:
        apply_registry(w, db, config)
        seed_hub(db, config, me)
        grant_api(w, db, config)
    finally:
        db.close()
    print(f"ADMIN    once, as the tables' owner or a metastore admin (the API compiles every rule as its caller, so "
          f"members of `{config.subscriber_group}` subscribe to what they can read):")  # fmt: skip
    for line in admin_grants(config, config.warehouse_id, me):
        print(f"         {line}")
    return host


# ---------------------------------------------------------------------------------------------------------------------
# The owner's dev sandbox: the example apps' settings.


def example_settings(config: Config, name: str, host: str) -> str:
    """examples/subscribers/apps/<name>.properties: the app's destination (the Event Hub and credential Terraform and
    infra/uc.sh made for it) and the e2e's settings. The e2e's "another app's topic" is another example app's, when
    there is one (else that check prints SKIP)."""
    catalog, schema, apps = config.catalog, config.schema, config.examples
    others = sorted(a["topic"] for n, a in apps.items() if n != name)
    taken = f"e2e.taken_topic          = {others[0]}\n" if others else ""
    return (
        "# Written by `make examples` (rewritten every run). No secrets: the profile holds the SP's credentials.\n"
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
    """examples/subscribers' settings for the example apps, and the subscriber bundle's variables
    (examples/subscribers/java/databricks.yml, the workspace E2E job) for the first app."""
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
    parser.add_argument("--target", help="read the values from this target of the bundle (databricks bundle validate)")
    parser.add_argument("--root", help="the bundle's files (the job passes ${workspace.file_path}); default: this repo")
    parser.add_argument("--examples", action="store_true",
                        help="dev only: write the example apps' settings from Terraform's subscriber_apps")  # fmt: skip
    for arg in ARGS:
        parser.add_argument(f"--{arg}", help=f"the bundle's {ARGS[arg]} (the registry_init job passes it)")
    args = parser.parse_args(argv)
    if args.root:
        set_root(args.root)
    try:
        if args.target:
            config = Config.from_target(args.target)
        else:
            config = Config.from_values({arg: getattr(args, arg) for arg in ARGS})
        if args.examples:
            config.with_examples()
        host = bootstrap(config)
        if args.examples:
            write_example_settings(config, host)
    except ConfigError as e:
        sys.exit(f"error: {e}")


if __name__ == "__main__":
    main()
