"""The Subscription API's published contract (docs/api/openapi.json) is exactly what the API serves.

Any language can generate a client from that file, so it must not drift. After changing the API, regenerate it:
    uv run python tests/test_openapi.py
"""

import json
import pathlib

from subscription_api.app import app

CONTRACT = pathlib.Path(__file__).resolve().parent.parent / "docs" / "api" / "openapi.json"


def _spec() -> dict:
    return json.loads(json.dumps(app.openapi()))


def test_the_published_contract_is_what_the_api_serves():
    assert CONTRACT.exists(), "docs/api/openapi.json is missing: run `uv run python tests/test_openapi.py`"
    assert json.loads(CONTRACT.read_text()) == _spec(), (
        "docs/api/openapi.json is out of date: run `uv run python tests/test_openapi.py`"
    )


def test_every_operation_documents_its_response_and_errors():
    for path, operations in _spec()["paths"].items():
        for method, op in operations.items():
            ok = op["responses"]["200"]["content"]["application/json"]["schema"]
            assert ok, f"{method.upper()} {path}: no response schema"
            if path != "/api/v1/health":
                assert "401" in op["responses"], f"{method.upper()} {path}: the auth error is undocumented"
                assert "403" not in op["responses"], "nobody is 'not onboarded': a caller registers on first contact"


# Every operation, by the name generated clients call it: the set before self-service registration, less the token
# endpoint (apps mint their own Event Hubs token from their own credential; the App holds ACCESS on none).
OPERATIONS = {"health", "getConnection", "validate", "declare", "getStatus", "putSubscription", "cancel"}


def test_the_operations_are_the_known_ones_less_the_token_endpoint():
    ids = {op["operationId"] for operations in _spec()["paths"].values() for op in operations.values()}
    assert ids == OPERATIONS
    assert "getTopicToken" not in ids and "/api/v1/connection/token" not in _spec()["paths"]
    assert "/" not in _spec()["paths"], "the redirect to the guide isn't an operation"


def test_the_guide_is_the_contracts_description():
    """The Swagger page (what `/` opens) is the self-service guide: what you need, the four calls, the errors."""
    text = _spec()["info"]["description"]
    for phrase in ("hl7-subscribers", "ACCESS", "curl", "/api/v1/connection", "temporary-service-credentials",
                   "DESTINATION_REQUIRED", "DESTINATION_TAKEN", "DESTINATION_IMMUTABLE", "APP_RULE_LIMIT_REACHED",
                   "ACCESS_REVOKED", "CALLER_TOKEN_REQUIRED", "CALLER_CANNOT_COMPILE", "databricks-sql-access",
                   "notificationId"):  # fmt: skip
        assert phrase in text, phrase
    schemas = _spec()["components"]["schemas"]
    assert schemas["Item"]["properties"]["template"]["deprecated"] is True, "kept: version 1 only adds"
    assert set(schemas["Destination"]["required"]) == {"topic", "credential"}
    assert "destination" in schemas["Declared"]["properties"] and "destination" in schemas["One"]["properties"]
    for name in ("principal", "registered", "access", "problems"):
        assert name in schemas["Connection"]["properties"], name
    assert "disabledReason" in schemas["Subscription"]["properties"]


def test_clients_never_send_the_identity_header():
    """The Apps proxy sets the caller's identity and overwrites a forged copy, so it isn't a client parameter."""
    for path, operations in _spec()["paths"].items():
        for method, op in operations.items():
            names = {p["name"].lower() for p in op.get("parameters", [])}
            assert "x-forwarded-email" not in names, f"{method.upper()} {path} exposes the proxy's identity header"


if __name__ == "__main__":
    CONTRACT.parent.mkdir(parents=True, exist_ok=True)
    CONTRACT.write_text(json.dumps(_spec(), indent=2) + "\n")
    print(f"wrote {CONTRACT}")
