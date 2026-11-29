"""Subscription API: the one way apps register subscriptions. A thin facade; Databricks compiles, as the caller.

  PUT    /api/v1/subscriptions          the app's full set [{name, sql}] (+ its destination the first time): atomic (any
                                        refusal applies nothing), cancels what's no longer declared
  PUT    /api/v1/subscriptions/{name}   one subscription {sql}
  DELETE /api/v1/subscriptions/{name}   cancel one
  GET    /api/v1/subscriptions?wait=N   the app's subscriptions and the hub's state; with wait, until the hub runs
                                        exactly these revisions (READY), can't (FAILED), or isn't processing (HUB_STALE)
  POST   /api/v1/validate               the same checks as PUT, applying nothing
  GET    /api/v1/connection             what you have and what's missing: registration, destination, hub, how to read
                                        your topic, and whether you can read each source
  GET    /api/v1/health
  GET    /                              the guide (this contract's description, as Swagger UI)

Self-service: nothing is configured per app by the platform. The first call from a principal registers it (its own
registry role and row); its first declare names its destination (its own Event Hub and the Unity Catalog service
credential it reads it with); what it may read is decided by its own Unity Catalog grants, because Databricks compiles
every rule AS THE CALLER: the Apps proxy forwards the caller's token (user_api_scopes [sql]) and the API runs DESCRIBE
QUERY against the real table with it. Databricks' verdict (INSUFFICIENT_PERMISSIONS, UNRESOLVED_COLUMN, ...) passes
through unchanged, and the API keeps checking: a rule the caller can no longer compile is disabled (ACCESS_REVOKED).

The same calls whichever hub runs an app's rules (the platform assigns it: edp_shared, or a team's own hub): the
registry says which hub runs each rule, and only that hub's verdict and heartbeat count.

The caller is the identity the Databricks Apps proxy verified (X-Forwarded-Email = the service principal's application
ID, or a person's email; a client can't forge it). Writes run as that app's own registry role (SET LOCAL ROLE), so the
registry's triggers and row-level security apply as if the app wrote them itself.

Stateless: the registry is the only state, so any instance can serve any call (horizontal scaling).
"""

import contextlib
import os
import re
import threading
import time
from typing import Any, Literal

from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import PermissionDenied
from fastapi import FastAPI, Header, Query, Request
from fastapi.openapi.utils import get_openapi
from fastapi.responses import JSONResponse, RedirectResponse
from pg8000.exceptions import InterfaceError
from pydantic import BaseModel, ConfigDict, Field

try:
    from subscription_api import db, rules  # tests and the hub (src/ on the path)
except ImportError:  # the deployed app: its folder is the root
    import db
    import rules

HOST = os.environ.get("DATABRICKS_HOST", "")  # the workspace (set by Databricks Apps)
CATALOG = os.environ.get("HL7_CATALOG", "hl7_rtm_demo")
SCHEMA = os.environ.get("HL7_SCHEMA", "hl7_realtime")  # the silver tables' schema (when no HL7_SOURCE_TABLES)
ENDPOINT = os.environ.get("HL7_REGISTRY_ENDPOINT", "")
DATABASE = os.environ.get("HL7_REGISTRY_DATABASE", "databricks_postgres")
WAREHOUSE = os.environ.get("DATABRICKS_WAREHOUSE_ID", "")
EVENTHUBS_NAMESPACE = os.environ.get("HL7_EVENTHUBS_NAMESPACE", "")  # where every app's topic lives
SUBSCRIBER_GROUP = os.environ.get("HL7_SUBSCRIBER_GROUP", "hl7-subscribers")  # the group that reads the sources
RULE_QUOTA = int(os.environ.get("HL7_APP_RULE_QUOTA", "200"))  # enabled rules per app (under the hub's cap)
RECHECK_SECONDS = int(os.environ.get("HL7_RECHECK_SECONDS", "600"))  # how often a caller's access is compiled again


def configured_tables(spec: str, catalog: str, schema: str) -> dict[str, str]:
    """The sources rules may name, each with the table Databricks compiles it against: the Delta tables the hub reads
    instead of the silver topics (HL7_SOURCE_TABLES = its hl7.subscriptions.tables), else the silver tables of
    <catalog>.<schema>."""
    return rules.source_tables(spec) or rules.tables_in(f"{catalog}.{schema}", rules.SOURCES)


TABLES = configured_tables(os.environ.get("HL7_SOURCE_TABLES", ""), CATALOG, SCHEMA)  # source -> its table
SOURCES = frozenset(TABLES)
NAME = re.compile(r"[a-z0-9][a-z0-9-]{0,62}")  # = the registry's CHECK on subscriptions.name
HUB_STALE_AFTER = 120  # seconds without a hub batch for a source
DEFERRED_INTERVAL = int(os.environ.get("HL7_HUB_DEFERRED_INTERVAL_SECONDS", "60"))  # the deferred hub's trigger
RUNNING = ("PLACED", "ACTIVE")  # the hub's verdicts that mean it runs the revision
MAX_WAIT = 60  # per call; clients poll (a proxy in between may cut long requests)
WAIT_POLL = 0.25  # seconds between registry reads while a call waits (each is part of edit -> ACTIVE)

DESCRIPTION = f"""
Receive HL7 records you choose with Databricks SQL, delivered to your own Event Hub within seconds. Self-service: this
page is the guide, `GET /api/v1/connection` tells you what's missing, and nothing is configured for you by the platform.
The long form, with client examples: docs/integration.md in the repo.

**What you need** (ask the platform team for the first two):

1. Your identity (a service principal for an application; you, for a notebook) is a member of the group
   **`{SUBSCRIBER_GROUP}`**: it holds `SELECT` on the source tables, `CAN USE` on this App and on its SQL warehouse, and
   the `databricks-sql-access` entitlement. Every rule is compiled **as you**, so you can subscribe to exactly what you
   can read: `SELECT ... FROM <source>` in the SQL editor must work for you.
2. `ACCESS` on your own Unity Catalog service credential, whose identity has *Event Hubs Data Receiver* on your own
   Event Hub (your topic) in the platform's namespace. Only you read your topic; the hub writes it.
3. A rule is `SELECT <columns> FROM <source> WHERE <filter>` in Databricks SQL: one source (`/connection` lists them,
   and the columns you can read), any built-in in the filter. The same SQL in the SQL editor returns the records you'll
   receive.

**Authentication.** Call with `Authorization: Bearer <token>`: your service principal's OAuth token (machine-to-machine,
`POST https://<workspace>/oidc/v1/token` with `scope=all-apis`), or from a notebook a token exchanged for this App. The
Databricks Apps proxy verifies it, tells the API who is calling, and forwards your token so Databricks compiles your
rules as you (in a browser, Databricks asks your consent for that once). Without it: `401 CALLER_TOKEN_REQUIRED`.

**The four calls** (`APP` is this App's URL; a service principal's `TOKEN` as above):

0. What's missing: `curl -H "Authorization: Bearer $TOKEN" $APP/api/v1/connection` -> `registered`, your `topic` and
   `credential` (null until your first declare), `hub`, how to read your topic (`bootstrapServers`, `tokenScope`), the
   `sources` and your `access` to each (`ok`, or Databricks' error class: `INSUFFICIENT_PERMISSIONS` means ask for
   membership of `{SUBSCRIBER_GROUP}`).
1. Declare your whole set, with your destination the first time:
   `curl -X PUT -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" $APP/api/v1/subscriptions -d
   '{{"destination": {{"topic": "<your Event Hub>", "credential": "<your service credential>"}}, "subscriptions":
   [{{"name": "critical-potassium", "sql": "SELECT patient_id, value_num FROM silver_observations WHERE
   observation_cd_desc = ''Potassium'' AND value_num >= 6.5"}}]}}'`
   Databricks compiles every rule as you. Either all are accepted (each with a `revision`), or nothing is applied and
   each refusal carries Databricks' own error. Anything you no longer list is cancelled. Your destination can't change
   while you have rules: declare `{{"subscriptions": []}}` first, then declare with the new one.
2. `curl -H "Authorization: Bearer $TOKEN" "$APP/api/v1/subscriptions?wait=25"`, repeated until `state` is `READY`:
   the hub runs exactly those revisions. `FAILED` and `HUB_STALE` are final answers too. Keep each call short (<= 25 s):
   a proxy in between may cut long requests. Each call also re-checks, now and then, that you can still read what your
   rules use; a rule you can't is disabled (`FAILED`, `ACCESS_REVOKED: <error class>`) until you declare it again.
3. Read your topic (Kafka protocol on Azure Event Hubs, `SASL_SSL` + `OAUTHBEARER`) with a token from **your**
   credential: `curl -X POST -H "Authorization: Bearer $TOKEN" https://<workspace>/api/2.1/unity-catalog/temporary-service-credentials
   -d '{{"credential_name": "<credential>", "azure_options": {{"resources": ["<tokenScope>"]}}}}'` ->
   `azure_aad.aad_token` (ask again before it expires). Deduplicate on `notificationId`, and act only on the
   `(subscriptionId, revision)` pairs you registered.

**What you receive.** Each message's value is a `Notification` (schemas below): `notificationId`, `subscriptionId`,
`subscription`, `revision`, `source`, `sourcePartition`, `sourceOffset`, `source_ts`, and `payload`, exactly the columns
your rule selects, nulls included. Its Kafka key is the patient ID.

**Hubs.** A hub is the pipeline that runs rules and delivers matches. The platform assigns each app one: `edp_shared`
(the default), or a team's own hub, which serves only the apps assigned to it. Every app's `deferred` rules run on
`edp_shared`'s deferred pipeline. Either way your calls, rules, and topic are the same; `hub` fields say which hub runs
what, and only that hub's verdict and heartbeat count.

**Errors** (`code` in the body): `CALLER_TOKEN_REQUIRED` (401: the proxy forwarded no token for you; the App needs
`user_api_scopes: [sql]`), `CALLER_CANNOT_COMPILE` (you lack the `databricks-sql-access` entitlement or `CAN USE` on the
warehouse), Databricks' own classes (`INSUFFICIENT_PERMISSIONS`, `TABLE_OR_VIEW_NOT_FOUND`, `UNRESOLVED_COLUMN`,
`PARSE_SYNTAX_ERROR`, ...), `SQL_NOT_ALLOWED` (a shape the hub won't run: one SELECT of columns from one source with a
WHERE; no joins, subqueries, aggregates, or functions that reach outside the record), `DESTINATION_REQUIRED`,
`DESTINATION_TAKEN` (another app's topic), `DESTINATION_IMMUTABLE` (you have rules), `APP_RULE_LIMIT_REACHED` (your
quota of enabled rules), `RULE_LIMIT_REACHED` (the hub's cap), `ACCESS_REVOKED: <class>` (in `problems`).

**Compatibility.** Version 1 only adds fields: clients must ignore fields they don't know.
"""

app = FastAPI(
    title="HL7 Subscription API",
    version="1",
    description=DESCRIPTION,
    openapi_tags=[
        {"name": "subscriptions", "description": "Declare, change, cancel, and watch your subscriptions"},
        {"name": "service", "description": "Health"},
    ],
)
# Set by the Apps proxy, never by the client: who is calling, and the caller's own token (user_api_scopes [sql]), which
# Databricks compiles rules with. Neither is a client parameter; the token is never logged or stored.
_VERIFIED_CALLER = Header(default=None, include_in_schema=False)
_CALLER_TOKEN = Header(default=None, include_in_schema=False)


_TIER = Field(default="realtime", description="realtime: delivered within seconds (clinical), by your app's hub. "
              "deferred: delivered by edp_shared's deferred pipeline on a longer trigger, for work that can wait (e.g. "
              "billing); it never shares a batch with realtime rules.")  # fmt: skip
_HUB = Field(default=None, description="The hub that runs it: your app's hub for realtime rules, edp_shared for "
             "deferred ones", examples=["edp_shared"])  # fmt: skip
_TEMPLATE = Field(default=None, deprecated=True, description="Deprecated and ignored: what you may read is decided by "
                  "your own Unity Catalog grants, not by a named template.")  # fmt: skip


class Destination(BaseModel):
    """Where your notifications go: your own Event Hub, and the Unity Catalog service credential you read it with."""

    topic: str = Field(description="Your Event Hub (Kafka topic) in the platform's namespace: the hub writes it, you "
                       "read it", examples=["<catalog>.subscribers.my-app"])  # fmt: skip
    credential: str = Field(description="Your Unity Catalog service credential (you hold ACCESS on it; its identity "
                            "has Event Hubs Data Receiver on your topic)",
                            examples=["sub_my_app_eventhubs"])  # fmt: skip


_DESTINATION = Field(default=None, description="Your destination. Required with your first rules; afterwards optional "
                     "(the same one), and immutable while you have enabled rules (DESTINATION_IMMUTABLE): declare an "
                     "empty set first to change it. Another app's topic is refused (DESTINATION_TAKEN).")  # fmt: skip


class Item(BaseModel):
    name: str = Field(description="1-63 lowercase letters, digits, or '-'; unique within your app",
                      examples=["critical-potassium"])  # fmt: skip
    sql: str = Field(
        description="SELECT <columns> FROM <source> WHERE <filter>, in Databricks SQL",
        examples=["SELECT patient_id, value_num, units FROM silver_observations "
                  "WHERE observation_cd_desc = 'Potassium' AND value_num >= 6.5"],
    )  # fmt: skip
    template: str | None = _TEMPLATE
    tier: Literal["realtime", "deferred"] = _TIER


class Declared(BaseModel):
    subscriptions: list[Item] = Field(description="Your app's whole set: anything not listed is cancelled")
    destination: Destination | None = _DESTINATION


class One(BaseModel):
    sql: str = Field(description="SELECT <columns> FROM <source> WHERE <filter>, in Databricks SQL")
    template: str | None = _TEMPLATE
    tier: Literal["realtime", "deferred"] = _TIER
    destination: Destination | None = _DESTINATION


# Responses. Extra fields are kept, so the contract can grow without breaking clients.
class _Open(BaseModel):
    model_config = ConfigDict(extra="allow")


class Accepted(_Open):
    subscriptionId: str = Field(description="Stable for the subscription's life; notifications carry it")
    name: str
    revision: int = Field(description="Counts every change; an identical rule keeps its revision")
    state: Literal["ACCEPTED"]
    query: str = Field(description="The canonical SQL that's stored and run")
    destination: str = Field(description="Your topic: where notifications arrive")
    template: str | None = Field(default=None, deprecated=True, description="Deprecated: always null")
    tier: str = Field(default="realtime", description="realtime or deferred")
    hub: str | None = _HUB
    unchanged: bool | None = Field(default=None, description="True when the rule was already active as is")


class Cancelled(_Open):
    subscriptionId: str
    name: str
    revision: int
    state: Literal["CANCELLING"] = Field(description="The hub stops it at its next batch (then CANCELLED)")


class DeclareResult(_Open):
    applied: Literal[True]
    accepted: list[Accepted]
    cancelled: list[Cancelled] = Field(description="Subscriptions you no longer declare")


class Refusal(_Open):
    name: str | None = Field(default=None, description="The rule refused; null when the refusal is about the call "
                             "(your destination, your quota, compiling as you)")  # fmt: skip
    code: str = Field(description="Databricks' error class (INSUFFICIENT_PERMISSIONS, UNRESOLVED_COLUMN, "
                      "PARSE_SYNTAX_ERROR, ...) or ours (SQL_NOT_ALLOWED, INVALID_NAME, CALLER_CANNOT_COMPILE, "
                      "DESTINATION_REQUIRED, DESTINATION_TAKEN, DESTINATION_IMMUTABLE, APP_RULE_LIMIT_REACHED, "
                      "RULE_LIMIT_REACHED)")  # fmt: skip
    message: str


class RefusedResult(_Open):
    applied: Literal[False]
    refused: list[Refusal]


class Error(_Open):
    code: str = Field(description="UNAUTHENTICATED, CALLER_TOKEN_REQUIRED, DUPLICATE_NAME, NOT_FOUND_OR_INACCESSIBLE, "
                      "NOT_CONFIGURED")  # fmt: skip
    message: str


class Checked(_Open):
    name: str
    query: str


class ValidateResult(_Open):
    valid: bool
    refused: list[Refusal]
    accepted: list[Checked]


class Subscription(_Open):
    subscriptionId: str
    name: str
    revision: int
    enabled: bool
    source: str
    query: str
    fields: list[str]
    template: str | None = Field(default=None, deprecated=True, description="Deprecated: always null")
    tier: str = "realtime"
    hub: str | None = _HUB
    state: str = Field(description="The verdict of the hub that runs it, for this revision: PENDING (not yet), PLACED "
                       "(in the hub's matcher: it decides every record from now on), ACTIVE (it has decided a batch "
                       "with it), FAILED, or CANCELLED")  # fmt: skip
    error: str | None = Field(default=None, description="Spark's error when FAILED")
    disabledReason: str | None = Field(default=None, description="Why the API disabled it: 'ACCESS_REVOKED: "
                                       "<Databricks error class>' when you could no longer compile it (declare it "
                                       "again once you can). Null for a rule you cancelled.")  # fmt: skip


class Heartbeat(_Open):
    hub: str = Field(description="The hub", examples=["edp_shared"])
    tier: str = Field(description="realtime or deferred: which of its pipelines")
    source: str = Field(description="The source it read")
    lastBatchAt: str = Field(description="When it last processed a batch of the source (ISO 8601)")
    batchId: int = Field(json_schema_extra={"format": "int64"})
    rules: int = Field(description="Rules it ran on the source in that batch")


class Status(_Open):
    app: str
    state: Literal["READY", "PENDING", "FAILED", "HUB_STALE"] = Field(
        description="READY: the hub runs exactly your current revisions (each PLACED or ACTIVE). PENDING: not yet. "
        "FAILED: it can't run one, or the API revoked one (ACCESS_REVOKED; see problems). HUB_STALE: the hub that runs "
        "one of your rules hasn't processed its source recently."
    )  # fmt: skip
    problems: list[str]
    subscriptions: list[Subscription]
    hub: dict[str, str] = Field(description="Source -> the last batch time (ISO 8601) of the hubs that run your rules; "
                                "the deferred tier's sources are prefixed 'deferred:'")  # fmt: skip
    hubName: str = Field(description="Your app's hub: the one that runs your realtime rules", examples=["edp_shared"])
    heartbeats: list[Heartbeat] = Field(description="The heartbeats of the hubs that run your rules (your hub's "
                                        "realtime pipeline and the deferred pipeline), per source")  # fmt: skip


class Health(_Open):
    ok: bool


class Connection(_Open):
    """What you have and what's missing, for any caller: your registration and destination, how to read your topic, the
    sources and whether you can read each (compiled as you, now)."""

    app: str = Field(description="Your app's name: your principal, lowercase")
    principal: str = Field(description="Who the Apps proxy says you are: your service principal's application ID, or "
                           "your email", examples=["00000000-0000-0000-0000-000000000000"])  # fmt: skip
    registered: bool = Field(description="Whether the registry knows you yet (your first declare registers you)")
    topic: str | None = Field(description="Your topic: the Kafka topic your notifications arrive on (your declared "
                              "destination; null until then)")  # fmt: skip
    credential: str | None = Field(description="Your Unity Catalog service credential, as declared (null until then). "
                                   "Mint your Kafka token from it: POST <workspace>/api/2.1/unity-catalog/"
                                   "temporary-service-credentials "
                                   '{"credential_name": credential, "azure_options": {"resources": [tokenScope]}} -> '
                                   "azure_aad.aad_token.", examples=["sub_my_app_eventhubs"])  # fmt: skip
    bootstrapServers: str = Field(description="Kafka bootstrap servers (SASL_SSL, OAUTHBEARER)",
                                  examples=["<namespace>.servicebus.windows.net:9093"])  # fmt: skip
    tokenScope: str = Field(description="The resource to request the Kafka token for",
                            examples=["https://<namespace>.servicebus.windows.net/.default"])  # fmt: skip
    hub: str = Field(description="The hub that runs your realtime rules (the platform assigns it): edp_shared, or "
                     "your team's own hub. Your deferred rules run on edp_shared.",
                     examples=["edp_shared"])  # fmt: skip
    sources: list[str] = Field(description="The sources rules may name (FROM <source>)")
    fields: list[str] = Field(description="The columns you can read, across the sources you have access to")
    access: dict[str, str] = Field(description="Source -> 'ok' when SELECT FROM it compiles as you, else Databricks' "
                                   "error class (INSUFFICIENT_PERMISSIONS: ask for membership of the subscribers "
                                   "group) or CALLER_CANNOT_COMPILE",
                                   examples=[{"silver_observations": "ok"}])  # fmt: skip
    problems: list[str] = Field(default=[], description="Databricks' words for each source you can't read")


class Notification(_Open):
    """The JSON value of each message on your destination topic. Its Kafka key is the patient ID. Not returned by any
    call: published here so clients can generate it with the API's own models."""

    notificationId: str = Field(description="Stable across redeliveries (at-least-once delivery): deduplicate on it")
    subscriptionId: str
    subscription: str = Field(description="The subscription's name")
    revision: int = Field(description="Act only on the (subscriptionId, revision) pairs your last declare returned")
    source: str = Field(description="The source the record came from")
    sourcePartition: int
    sourceOffset: int = Field(json_schema_extra={"format": "int64"})
    source_ts: str = Field(description="When the source record was produced (ISO 8601, broker time)")
    payload: dict[str, Any] = Field(description="Exactly the columns the rule selects, nulls included")


_ERRORS = {
    401: {"model": Error, "description": "No verified caller, or no caller token forwarded (CALLER_TOKEN_REQUIRED)"},
}
_REFUSED = {422: {"model": RefusedResult, "description": "Refused: nothing applied; Databricks' error per rule, or "
                  "one about the call (destination, quota, compiling as you)"}}  # fmt: skip


class Refused(Exception):
    def __init__(self, status: int, body: dict):
        self.status, self.body = status, body


@app.exception_handler(Refused)
def _refused(_: Request, e: Refused):
    return JSONResponse(status_code=e.status, content=e.body)


def _refusal(code: str, message: str, status: int = 422) -> Refused:
    """A refusal about the call, not one rule: the same shape clients read rule refusals from."""
    return Refused(status, {"applied": False, "refused": [{"code": code, "message": message}]})


# ---------------------------------------------------------------------------------------------------------------------
# Registry connections: a small pool per instance, renewed before the database credential expires. Lakebase closes
# idle connections (and suspends when idle), so a pooled one may be dead: if its first statement hits a network error
# (nothing has happened on it yet), it's closed and the statement runs on a new connection. A connection that failed
# is never pooled, or every later request would fail on it.
class Pool:
    def __init__(self, connect):
        self._connect, self._idle, self._lock = connect, [], threading.Lock()

    def get(self):
        with self._lock:
            while self._idle:
                conn, opened = self._idle.pop()
                if time.time() - opened < db.TOKEN_SECONDS:
                    return conn, opened
                _close(conn)
        return self._connect(), time.time()

    def open(self, first: str, **params):
        """A connection, its open time, and its first statement's result."""
        conn, opened = self.get()
        try:
            return conn, opened, conn.run(first, **params)
        except InterfaceError:
            _close(conn)
        conn, opened = self._connect(), time.time()
        try:
            return conn, opened, conn.run(first, **params)
        except Exception:
            _close(conn)
            raise

    def put(self, conn, opened):
        with self._lock:
            self._idle.append((conn, opened))


def _close(conn):
    with contextlib.suppress(Exception):  # already gone
        conn.close()


pool = Pool(lambda: db.connect(ENDPOINT, DATABASE))


class Session:
    """One registry transaction as the calling app's own role."""

    def __init__(self, role: str):
        self.role = role

    def __enter__(self):
        self.conn, self.opened, _ = pool.open("BEGIN")
        self.conn.run(f'SET LOCAL ROLE "{self.role}"')
        return self.conn

    def __exit__(self, exc_type, *_):
        try:
            self.conn.run("ROLLBACK" if exc_type else "COMMIT")
            pool.put(self.conn, self.opened)
        except Exception:  # noqa: BLE001 - a broken connection isn't returned to the pool
            _close(self.conn)


# One declare at a time per app on this instance (snapshot, apply, cancel); the registry's own locks hold across
# instances.
_LOCKS: dict[str, threading.Lock] = {}
_LOCKS_LOCK = threading.Lock()


def _lock(role: str) -> threading.Lock:
    with _LOCKS_LOCK:
        return _LOCKS.setdefault(role, threading.Lock())


_APP = "app_role, app_name, destination_topic, eventhubs_credential, hub, max_enabled_rules"
_LOOKUP = f"SELECT {_APP} FROM subscription_registry.apps WHERE lower(service_principal) = lower(:sp)"  # any case
_REGISTER = f"SELECT {_APP} FROM subscription_api.register(:sp, :q)"
_DEFAULT_HUB = "SELECT subscription_registry.runs_on(NULL, 'deferred')"  # the platform's hub: where a new app lands


def _caller(email: str | None, register: bool = True) -> dict:
    """Who is calling, from the proxy's header: its registry row, registered now if it has none (every route works
    before the first declare) and its quota brought to this App's setting; with register=False (a read-only look), an
    unregistered caller is returned as such."""
    if not email:
        raise Refused(401, {"code": "UNAUTHENTICATED", "message": "no verified caller"})
    conn, opened, rows = pool.open(_LOOKUP, sp=email)
    try:
        if register and (not rows or rows[0][5] != RULE_QUOTA):
            rows = conn.run(_REGISTER, sp=email, q=RULE_QUOTA)
        hub = rows[0][4] if rows else conn.run(_DEFAULT_HUB)[0][0]
    except Exception:
        _close(conn)
        raise
    pool.put(conn, opened)
    principal = email.lower()
    if not rows:
        return {"role": None, "name": principal, "principal": principal, "topic": None, "credential": None, "hub": hub,
                "quota": RULE_QUOTA, "registered": False}  # fmt: skip
    role, name, topic, credential, hub, quota = rows[0]
    return {"role": role, "name": name, "principal": principal, "topic": topic, "credential": credential, "hub": hub,
            "quota": quota, "registered": True}  # fmt: skip


def caller_token(forwarded: str | None) -> str:
    """The caller's own token, as the Apps proxy forwards it (user_api_scopes [sql]): what Databricks compiles rules
    with, so a rule can only read what the caller can. The one place the token comes from."""
    if not forwarded:
        raise Refused(401, {"code": "CALLER_TOKEN_REQUIRED", "message": (
            "the Apps proxy forwarded no token for the caller, so Databricks can't compile rules as you: the App needs "
            "user_api_scopes: [sql] (and, in a browser, your consent to it)")})  # fmt: skip
    return forwarded


# ---------------------------------------------------------------------------------------------------------------------
# Databricks compiles each rule as the caller, against the real table; its error passes through unchanged.
_ERROR_CLASS = re.compile(r"\[([A-Z_][A-Z0-9_.]*)\]")


def _location(source: str | None) -> tuple[str, str]:
    """The catalog and schema a compile runs in: the source's table's (any configured table's for SQL that names no
    known source), so a bare source name resolves to the real table."""
    catalog, schema, _ = (TABLES.get(source) or next(iter(TABLES.values()))).split(".", 2)
    return catalog, schema


def describe_with_databricks(sql: str, source: str | None, token: str) -> tuple[dict | None, list[str]]:
    """DESCRIBE QUERY `sql` on the warehouse as the caller (its forwarded token), in the catalog and schema of
    `source`'s table: (None, the result's columns) when it compiles; else ({code, message}, []) with Databricks' own
    error class and words, or CALLER_CANNOT_COMPILE when the caller may not use the statement API or the warehouse at
    all (the databricks-sql-access entitlement, CAN USE on the warehouse)."""
    catalog, schema = _location(source)
    w = WorkspaceClient(host=HOST, token=token, auth_type="pat")  # the caller's token, not this App's identity
    try:
        r = w.statement_execution.execute_statement(warehouse_id=WAREHOUSE, statement=f"DESCRIBE QUERY {sql}",
                                                    catalog=catalog, schema=schema, wait_timeout="50s")  # fmt: skip
        while r.status.state.value in ("PENDING", "RUNNING"):
            time.sleep(1)
            r = w.statement_execution.get_statement(r.statement_id)
    except PermissionDenied as e:
        return {"code": "CALLER_CANNOT_COMPILE", "message": f"Databricks won't run SQL as you: {_first_line(e)}"}, []
    if r.status.state.value == "SUCCEEDED":
        return None, [row[0] for row in ((r.result.data_array if r.result else None) or [])]
    message = (r.status.error.message if r.status.error else r.status.state.value).strip()
    m = _ERROR_CLASS.search(message)
    return {"code": m.group(1) if m else "DATABRICKS_ERROR", "message": message}, []


def compile_with_databricks(sql: str, source: str | None, token: str) -> dict | None:
    """None if Databricks compiles `sql` as the caller, else {code, message} from Databricks."""
    return describe_with_databricks(sql, source, token)[0]


def _first_line(e: Exception) -> str:
    return (str(e).strip().splitlines() or [""])[0]


# Shapes Databricks compiled for a caller lately: (principal, rules.shape(query)) -> when. A rule edit that only changes
# literals (a patient list) reuses it and skips the warehouse. Kept SHAPE_TTL, so a revoked grant shows.
_COMPILED: dict[tuple[str, str], float] = {}
SHAPE_TTL = 300  # seconds


def _check(item: Item, who: dict, registered: dict, token: str) -> dict:
    """{name, ok: True, rule, tier} or {name, ok: False, code, message} (shape check, then Databricks, as the
    caller)."""
    try:
        rule = rules.parse(item.sql, SOURCES, TABLES)
    except rules.RuleError as e:
        if e.code != "PARSE":
            return {"name": item.name, "ok": False, "code": e.code, "message": e.message}
        error = compile_with_databricks(item.sql, None, token)  # Databricks' own words for why it doesn't parse
        return {"name": item.name, "ok": False, **(error or {"code": "SQL_NOT_ALLOWED", "message": e.message})}
    same = registered.get(item.name)
    if not (same and same["enabled"] and same["query"] == rule.query):  # unchanged rules were compiled before
        key = (who["principal"], rules.shape(rule.query))
        if time.monotonic() - _COMPILED.get(key, -SHAPE_TTL) >= SHAPE_TTL:  # a new shape, or not recently
            error = compile_with_databricks(rule.query, rule.source, token)
            if error:
                return {"name": item.name, "ok": False, **error}
            if len(_COMPILED) > 20_000:
                _COMPILED.clear()
            _COMPILED[key] = time.monotonic()
    return {"name": item.name, "ok": True, "rule": rule, "tier": item.tier}


def _registered(conn) -> dict:
    listing = conn.run("SELECT subscription_api.list_subscriptions()")[0][0]
    return {s["name"]: s for s in listing["subscriptions"]}


def _apply(conn, checked: list[dict], registered: dict) -> list[dict]:
    out = []
    for c in checked:
        r = c["rule"]
        try:
            receipt = conn.run("SELECT subscription_api.subscribe(:n, :s, :q, :w, CAST(:f AS text[]), :tier)",
                               n=c["name"], s=r.source, q=r.query, w=r.where, f=list(r.fields),
                               tier=c["tier"])[0][0]  # fmt: skip
        except Exception as e:  # noqa: BLE001 - a registry domain error (RULE_LIMIT_REACHED, ...): refuse it all
            message = _registry_message(e)
            raise Refused(
                422,
                {"applied": False, "refused": [{"name": c["name"], "code": message.split(":")[0], "message": message}]},
            ) from None
        before = registered.get(c["name"])
        out.append(receipt | {"unchanged": bool(before and before["enabled"] and
                                                before["revision"] == receipt["revision"])})  # fmt: skip
    return out


def _registry_message(e: Exception) -> str:
    return e.args[0].get("M", str(e)) if e.args and isinstance(e.args[0], dict) else str(e)


def _needs_destination(who: dict, destination: Destination | None, items: list):
    """Before compiling anything: rules need somewhere to go."""
    if items and destination is None and who["topic"] is None:
        raise _refusal("DESTINATION_REQUIRED", f"{who['name']} has no destination yet: declare with one (your topic "
                       "and the credential you read it with)")  # fmt: skip


def _destination(conn, who: dict, destination: Destination | None):
    """Record the caller's destination in the same transaction as its rules (the registry refuses another app's topic,
    DESTINATION_TAKEN, and a change while the caller has rules, DESTINATION_IMMUTABLE)."""
    if destination is None:
        return
    try:
        conn.run("SELECT subscription_api.set_destination(:t, :c)", t=destination.topic, c=destination.credential)
    except Exception as e:  # noqa: BLE001 - the registry's domain error
        message = _registry_message(e)
        raise _refusal(message.split(":")[0], message) from None
    who["topic"], who["credential"] = destination.topic, destination.credential


def _validate(items: list[Item], who: dict, registered: dict, token: str) -> list[dict]:
    names = [i.name for i in items]
    if len(names) != len(set(names)):
        raise Refused(422, {"code": "DUPLICATE_NAME", "message": "each subscription name once"})
    bad = [n for n in names if not NAME.fullmatch(n)]
    if bad:
        raise Refused(
            422,
            {
                "applied": False,
                "refused": [
                    {"name": n, "code": "INVALID_NAME", "message": "a name is 1-63 lowercase letters, digits, or -"}
                    for n in bad
                ],
            },
        )
    return [_check(i, who, registered, token) for i in items]


def _refusals(checked):
    return [{k: v for k, v in c.items() if k != "ok"} for c in checked if not c["ok"]]


def _snapshot(who: dict) -> dict:
    with Session(who["role"]) as conn:
        return _registered(conn)


# ---------------------------------------------------------------------------------------------------------------------
# Keep checking (while the app calls the API): at most every RECHECK_SECONDS per caller, one DESCRIBE QUERY per source
# of the columns its enabled rules use, as the caller. A verdict from Databricks (a class: INSUFFICIENT_PERMISSIONS,
# UNRESOLVED_COLUMN, ...) revokes the rules on that source; a call that didn't reach a verdict (the warehouse, the
# network, the caller's entitlement) revokes nothing and is tried again next time.
_RECHECKED: dict[str, float] = {}  # principal -> when
_UNDECIDED = ("DATABRICKS_ERROR", "CALLER_CANNOT_COMPILE")


def _recheck(who: dict, listing: dict, token: str) -> bool:
    """Revoke what the caller can no longer compile; True when something was revoked (read the listing again)."""
    now = time.monotonic()
    if now - _RECHECKED.get(who["principal"], -RECHECK_SECONDS) < RECHECK_SECONDS:
        return False
    needed: dict[str, set[str]] = {}
    for s in listing["subscriptions"]:
        if s["enabled"]:
            needed.setdefault(s["source"], set()).update(rules.query_columns(s["query"]))
    revoked = False
    for source, columns in sorted(needed.items()):
        try:
            error = compile_with_databricks(
                f"SELECT {', '.join(rules.identifier(c) for c in sorted(columns))} FROM {rules.identifier(source)}",
                source, token,
            )  # fmt: skip
        except Exception:  # noqa: BLE001 - no verdict: nothing to act on, try again next time
            return revoked
        if error and error["code"] not in _UNDECIDED:
            with Session(who["role"]) as conn:
                conn.run("SELECT subscription_api.revoke(:r, :s)", r=f"ACCESS_REVOKED: {error['code']}", s=source)
            revoked = True
    _RECHECKED[who["principal"]] = now
    return revoked


_ACCESS: dict[str, tuple[float, dict, list[str], list[str]]] = {}  # principal -> (when, access, fields, problems)


def _access(who: dict, token: str) -> tuple[dict, list[str], list[str]]:
    """Whether the caller can read each source, compiled as the caller now: source -> 'ok' | error class, the columns
    it can read, and Databricks' words for what it can't. A clean answer is kept RECHECK_SECONDS; a denial isn't, so
    a grant shows at once."""
    hit = _ACCESS.get(who["principal"])
    if hit and time.monotonic() - hit[0] < RECHECK_SECONDS:
        return hit[1:]
    access, fields, problems = {}, set(), []
    for source in sorted(SOURCES):
        error, columns = describe_with_databricks(f"SELECT * FROM {rules.identifier(source)}", source, token)
        if error is None:
            access[source] = "ok"
            fields |= set(columns)
            continue
        access[source] = error["code"]
        problems.append(f"{source}: {error['message']}")
        if error["code"] == "CALLER_CANNOT_COMPILE":  # every source would say the same
            access |= {s: error["code"] for s in SOURCES if s not in access}
            break
    if all(a == "ok" for a in access.values()):
        _ACCESS[who["principal"]] = (time.monotonic(), access, sorted(fields), problems)
    return access, sorted(fields), problems


# ---------------------------------------------------------------------------------------------------------------------
@app.get("/", include_in_schema=False)
def root():
    return RedirectResponse("/docs")  # the guide: this contract's description, as Swagger UI


@app.get("/api/v1/health", operation_id="health", tags=["service"], response_model=Health, summary="Liveness")
def health():
    return {"ok": True}


@app.get(
    "/api/v1/connection",
    operation_id="getConnection",
    tags=["subscriptions"],
    response_model=Connection,
    responses=_ERRORS
    | {503: {"model": Error, "description": "The platform hasn't configured the Event Hubs namespace"}},
    summary="What you have and what's missing: registration, destination, hub, how to read your topic, your access",
)
def connection(x_forwarded_email: str | None = _VERIFIED_CALLER, x_forwarded_access_token: str | None = _CALLER_TOKEN):
    who = _caller(x_forwarded_email, register=False)  # a look, not a registration
    if not EVENTHUBS_NAMESPACE:
        raise Refused(503, {"code": "NOT_CONFIGURED", "message": "the Subscription API has no Event Hubs namespace "
                            "(HL7_EVENTHUBS_NAMESPACE): the platform sets it"})  # fmt: skip
    access, fields, problems = _access(who, caller_token(x_forwarded_access_token))
    return {"app": who["name"], "principal": who["principal"], "registered": who["registered"], "topic": who["topic"],
            "credential": who["credential"], "bootstrapServers": f"{EVENTHUBS_NAMESPACE}.servicebus.windows.net:9093",
            "tokenScope": f"https://{EVENTHUBS_NAMESPACE}.servicebus.windows.net/.default", "hub": who["hub"],
            "sources": sorted(SOURCES), "fields": fields, "access": access, "problems": problems}  # fmt: skip


@app.post(
    "/api/v1/validate",
    operation_id="validate",
    tags=["subscriptions"],
    response_model=ValidateResult,
    responses=_ERRORS,
    summary="Check rules without applying anything (compiled as you)",
)
def validate(body: Declared, x_forwarded_email: str | None = _VERIFIED_CALLER,
             x_forwarded_access_token: str | None = _CALLER_TOKEN):  # fmt: skip
    who = _caller(x_forwarded_email)
    token = caller_token(x_forwarded_access_token)
    checked = _validate(body.subscriptions, who, _snapshot(who), token)
    return {"valid": all(c["ok"] for c in checked), "refused": _refusals(checked),
            "accepted": [{"name": c["name"], "query": c["rule"].query} for c in checked if c["ok"]]}  # fmt: skip


@app.put(
    "/api/v1/subscriptions",
    operation_id="declare",
    tags=["subscriptions"],
    response_model=DeclareResult,
    responses=_ERRORS | _REFUSED,
    summary="Declare your whole set (atomic; cancels what you no longer declare), with your destination the first time",
)
def declare(body: Declared, x_forwarded_email: str | None = _VERIFIED_CALLER,
            x_forwarded_access_token: str | None = _CALLER_TOKEN):  # fmt: skip
    who = _caller(x_forwarded_email)
    token = caller_token(x_forwarded_access_token)
    _needs_destination(who, body.destination, body.subscriptions)
    checked = _validate(body.subscriptions, who, _snapshot(who), token)  # compiles: no registry transaction open
    if not all(c["ok"] for c in checked):
        raise Refused(422, {"applied": False, "refused": _refusals(checked)})
    with _lock(who["role"]), Session(who["role"]) as conn:
        registered = _registered(conn)
        _destination(conn, who, body.destination)
        accepted = _apply(conn, checked, registered)
        keep = {c["name"] for c in checked}
        cancelled = []
        for name, s in registered.items():
            if (s["enabled"] or s.get("disabledReason")) and name not in keep:
                cancelled.append(conn.run("SELECT subscription_api.unsubscribe(:n)", n=name)[0][0])
    return {"applied": True, "accepted": accepted, "cancelled": cancelled}


@app.put(
    "/api/v1/subscriptions/{name}",
    operation_id="putSubscription",
    tags=["subscriptions"],
    response_model=Accepted,
    responses=_ERRORS | _REFUSED,
    summary="Create or change one subscription",
)
def put_one(name: str, body: One, x_forwarded_email: str | None = _VERIFIED_CALLER,
            x_forwarded_access_token: str | None = _CALLER_TOKEN):  # fmt: skip
    who = _caller(x_forwarded_email)
    token = caller_token(x_forwarded_access_token)
    _needs_destination(who, body.destination, [name])
    item = Item(name=name, sql=body.sql, tier=body.tier)
    checked = _validate([item], who, _snapshot(who), token)
    if not checked[0]["ok"]:
        raise Refused(422, {"applied": False, "refused": _refusals(checked)})
    with _lock(who["role"]), Session(who["role"]) as conn:
        registered = _registered(conn)
        _destination(conn, who, body.destination)
        return _apply(conn, checked, registered)[0]


@app.delete(
    "/api/v1/subscriptions/{name}",
    operation_id="cancel",
    tags=["subscriptions"],
    response_model=Cancelled,
    responses=_ERRORS | {404: {"model": Error, "description": "No active subscription with that name"}},
    summary="Cancel one subscription",
)
def cancel(name: str, x_forwarded_email: str | None = _VERIFIED_CALLER):
    who = _caller(x_forwarded_email)
    with Session(who["role"]) as conn:
        try:
            return conn.run("SELECT subscription_api.unsubscribe(:n)", n=name)[0][0]
        except Exception as e:  # noqa: BLE001 - the registry's domain error
            message = _registry_message(e)
            raise Refused(404, {"code": message.split(":")[0], "message": message}) from None


def _state(listing: dict) -> dict:
    """READY, PENDING, FAILED, or HUB_STALE from the registry's listing, whose `hub` holds only the heartbeats of the
    hubs that run the caller's rules (another hub beating says nothing about this app's)."""
    subs = [s for s in listing["subscriptions"] if s["enabled"]]
    revoked = [f"{s['name']}: {s['disabledReason']}" for s in listing["subscriptions"] if s.get("disabledReason")]
    failed = [f"{s['name']}: {s['error']}" for s in subs if s["state"] == "FAILED"]
    pending = [s["name"] for s in subs if s["state"] not in RUNNING]
    now = time.time()

    def fresh(key):  # the deferred pipeline runs a batch per trigger interval
        at = listing["hub"].get(key)
        return at is not None and now - _epoch(at) < HUB_STALE_AFTER + (DEFERRED_INTERVAL if ":" in key else 0)

    keys = {s["source"] if s.get("tier", "realtime") == "realtime" else f"{s['tier']}:{s['source']}" for s in subs}
    stale = sorted(k for k in keys if not fresh(k))
    if revoked or failed:
        return {"state": "FAILED", "problems": revoked + failed}
    if pending:
        return {"state": "PENDING", "problems": pending}
    if stale:
        hub = f"hub {listing.get('hubName')}"
        return {
            "state": "HUB_STALE",
            "problems": [f"the {'deferred hub' if ':' in s else hub} hasn't processed {s} for {HUB_STALE_AFTER} s"
                         for s in stale],
        }  # fmt: skip
    return {"state": "READY", "problems": []}


def _epoch(ts: str) -> float:
    from datetime import datetime

    return datetime.fromisoformat(ts).timestamp()


@app.get(
    "/api/v1/subscriptions",
    operation_id="getStatus",
    tags=["subscriptions"],
    response_model=Status,
    responses=_ERRORS,
    summary="Your subscriptions and whether the hub runs them (optionally wait); re-checks your access now and then",
)
def status(
    wait: int = Query(0, description=f"Seconds to wait for READY or FAILED (capped at {MAX_WAIT}; use <= 25)"),
    x_forwarded_email: str | None = _VERIFIED_CALLER,
    x_forwarded_access_token: str | None = _CALLER_TOKEN,
):
    who = _caller(x_forwarded_email)
    token = caller_token(x_forwarded_access_token)
    deadline = time.time() + min(max(wait, 0), MAX_WAIT)
    checked = False
    while True:
        with Session(who["role"]) as conn:
            listing = conn.run("SELECT subscription_api.list_subscriptions()")[0][0]
        if not checked:
            checked = True
            if _recheck(who, listing, token):
                continue  # read what's left
        state = _state(listing)
        if state["state"] in ("READY", "FAILED") or time.time() >= deadline:
            return {"app": who["name"], **state, **listing}
        time.sleep(WAIT_POLL)


def _openapi() -> dict:
    """The served contract, plus the Notification message clients receive on their topic."""
    if app.openapi_schema is None:
        schema = get_openapi(title=app.title, version=app.version, description=app.description, routes=app.routes,
                             tags=app.openapi_tags)  # fmt: skip
        schema["components"]["schemas"]["Notification"] = Notification.model_json_schema(
            ref_template="#/components/schemas/{model}"
        )
        for model in schema["components"]["schemas"].values():  # the contract: clients ignore fields they don't know
            model.pop("additionalProperties", None)
        app.openapi_schema = schema
    return app.openapi_schema


app.openapi = _openapi


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("DATABRICKS_APP_PORT", os.environ.get("PORT", "8000"))))
