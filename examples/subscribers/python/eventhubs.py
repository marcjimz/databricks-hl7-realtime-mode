"""Reading this app's own Event Hub with no Azure secret and no permission on any credential. The Subscription API
issues a short-lived Entra token for the app's topic (get_topic_token: from the app's service credential
sub_<app>_eventhubs, whose identity has Data Receiver on this app's hub only), Kafka gets it through the OAUTHBEARER
callback, and the client follows Microsoft's Event Hubs guidance. (= the Java platform/EventHubs.)
"""

import threading
import time
from datetime import datetime

import api
from databricks.sdk.service.catalog import GenerateTemporaryServiceCredentialAzureOptions
from hl7_subscriptions_client.api.subscriptions import get_topic_token

REFRESH_MARGIN = 300  # seconds before expiry

# learn.microsoft.com/azure/event-hubs/apache-kafka-configurations: Azure closes idle connections after 240 s.
_EVENT_HUBS = {"metadata.max.age.ms": 180_000, "connections.max.idle.ms": 180_000, "socket.keepalive.enable": True}
_QUIET = {"log_level": 3}  # library logs at errors only, so the output stays readable (the Java example: WARN)


class Tokens:
    """A token source, cached until close to expiry: (token, expires_at in epoch seconds)."""

    def __init__(self, fetch, clock=time.time):
        self._fetch, self._clock, self._current, self._lock = fetch, clock, None, threading.Lock()

    def get(self) -> tuple[str, float]:
        with self._lock:
            if self._current is None or self._clock() > self._current[1] - REFRESH_MARGIN:
                token = self._fetch()
                if not token or not token[0]:
                    raise RuntimeError("the Subscription API returned no Event Hubs token")
                self._current = token
            return self._current


def from_api(client) -> tuple[str, float]:
    """One token for this app's topic from the Subscription API, which issues it from the app's credential. A refusal
    is api.ApiError, e.g. 503 TOKEN_UNAVAILABLE, whose message names the GRANT the platform hasn't made."""
    t = api.call(get_topic_token, client)
    return t.token, datetime.fromisoformat(t.expires_at).timestamp()


def tokens_for(client) -> Tokens:
    """The tokens this app reads its topic with: from the API, asked for again REFRESH_MARGIN before they expire."""
    return Tokens(lambda: from_api(client))


def mint(workspace, credential: str, scope: str) -> tuple[str, float]:
    """One token straight from Unity Catalog: PERMISSION_DENIED unless this identity has ACCESS on `credential`. An app
    has none (the API issues its token), so only the e2e calls this, to show that."""
    c = workspace.credentials.generate_temporary_service_credential(
        credential_name=credential, azure_options=GenerateTemporaryServiceCredentialAzureOptions(resources=[scope])
    )
    return c.azure_aad.aad_token, c.expiration_time / 1000


def _oauth_cb(tokens: Tokens):
    """Kafka's OAUTHBEARER callback. librdkafka keeps only that a callback raised, so a refusal says why here first."""

    def cb(_config):
        try:
            return tokens.get()
        except Exception as e:
            print(f"WARNING     no Event Hubs token: {e}", flush=True)
            raise

    return cb


def _auth(bootstrap_servers: str, tokens: Tokens) -> dict:
    return {"bootstrap.servers": bootstrap_servers, "security.protocol": "SASL_SSL", "sasl.mechanism": "OAUTHBEARER",
            "oauth_cb": _oauth_cb(tokens), **_EVENT_HUBS, **_QUIET}  # fmt: skip


def consumer_config(bootstrap_servers: str, group: str, tokens: Tokens) -> dict:
    """confluent-kafka Consumer settings: Entra OAUTHBEARER (no keys) plus Microsoft's Event Hubs client guidance."""
    return {**_auth(bootstrap_servers, tokens), "group.id": group, "enable.auto.commit": False,
            "auto.offset.reset": "latest", "session.timeout.ms": 30_000}  # fmt: skip


def producer_config(bootstrap_servers: str, tokens: Tokens) -> dict:
    """Producer settings (the E2E checks use one to prove the app can't write to its own hub)."""
    return {**_auth(bootstrap_servers, tokens), "request.timeout.ms": 20_000, "message.timeout.ms": 30_000}
