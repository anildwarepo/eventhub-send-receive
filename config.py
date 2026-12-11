"""Shared configuration and credential helpers for the Event Hubs sender/receiver."""

import base64
import hashlib
import hmac
import os
import signal
import threading
import time
import urllib.parse
from dataclasses import dataclass

from azure.eventhub import TransportType
from dotenv import load_dotenv

load_dotenv()

# Empty placeholders in .env would make DefaultAzureCredential attempt an incomplete service principal.
for _var in ("AZURE_TENANT_ID", "AZURE_CLIENT_ID", "AZURE_CLIENT_SECRET"):
    if not os.environ.get(_var, "").strip():
        os.environ.pop(_var, None)

EVENTHUBS_SCOPE = "https://eventhubs.azure.net/.default"
PROTOCOLS = ("amqp", "https")


@dataclass
class EventHubSettings:
    namespace: str
    eventhub_name: str
    consumer_group: str
    connection_string: str
    protocol: str

    @property
    def uses_sas(self) -> bool:
        return bool(self.connection_string)


def load_settings() -> EventHubSettings:
    conn_str = os.getenv("EVENTHUB_CONNECTION_STRING", "").strip()
    namespace = os.getenv("EVENTHUB_NAMESPACE", "").strip()
    eventhub_name = os.getenv("EVENTHUB_NAME", "").strip()

    if conn_str:
        parts = _parse_connection_string(conn_str)
        namespace = namespace or urllib.parse.urlparse(parts["Endpoint"]).hostname
        eventhub_name = eventhub_name or parts.get("EntityPath", "")

    if not namespace or not eventhub_name:
        raise SystemExit("Set EVENTHUB_NAMESPACE and EVENTHUB_NAME (or EVENTHUB_CONNECTION_STRING) in .env")

    if "." not in namespace:
        namespace = f"{namespace}.servicebus.windows.net"

    protocol = os.getenv("EVENTHUB_PROTOCOL", "amqp").strip().lower()
    if protocol not in PROTOCOLS:
        raise SystemExit(f"EVENTHUB_PROTOCOL must be one of {PROTOCOLS}")

    return EventHubSettings(
        namespace=namespace,
        eventhub_name=eventhub_name,
        consumer_group=os.getenv("EVENTHUB_CONSUMER_GROUP", "$Default").strip() or "$Default",
        connection_string=conn_str,
        protocol=protocol,
    )


def amqp_transport(protocol: str) -> TransportType:
    # "https" maps to AMQP over WebSockets (TLS on port 443) for SDK-based clients.
    return TransportType.AmqpOverWebsocket if protocol == "https" else TransportType.Amqp


class _CachingCredential:
    """Reuses access tokens until shortly before expiry.

    AzureCliCredential (used by DefaultAzureCredential after `az login`) spawns the
    Azure CLI on every get_token call; without caching each partition link pays
    that cost, which delays receiver startup considerably.
    """

    def __init__(self, inner, refresh_margin_seconds: int = 300):
        self._inner = inner
        self._margin = refresh_margin_seconds
        self._tokens = {}
        self._lock = threading.Lock()

    def get_token(self, *scopes, **kwargs):
        key = (scopes, kwargs.get("tenant_id"), kwargs.get("claims"))
        with self._lock:
            token = self._tokens.get(key)
            if token is None or token.expires_on - self._margin <= time.time():
                token = self._inner.get_token(*scopes, **kwargs)
                self._tokens[key] = token
            return token

    def close(self):
        self._inner.close()


_credential = None
_credential_lock = threading.Lock()


def get_credential():
    global _credential
    with _credential_lock:
        if _credential is None:
            from azure.identity import DefaultAzureCredential

            _credential = _CachingCredential(DefaultAzureCredential())
        return _credential


def stop_on_sigterm():
    """Treat SIGTERM like Ctrl+C so scripts shut down cleanly when stopped by run.sh."""

    def _handler(signum, frame):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, _handler)


def _parse_connection_string(conn_str: str) -> dict:
    parts = {}
    for segment in conn_str.split(";"):
        if "=" in segment:
            key, value = segment.split("=", 1)
            parts[key.strip()] = value.strip()
    if "Endpoint" not in parts:
        raise SystemExit("EVENTHUB_CONNECTION_STRING is missing 'Endpoint='")
    return parts


def generate_sas_token(resource_uri: str, key_name: str, key: str, ttl_seconds: int = 3600) -> str:
    expiry = str(int(time.time()) + ttl_seconds)
    encoded_uri = urllib.parse.quote_plus(resource_uri.lower())
    to_sign = f"{encoded_uri}\n{expiry}".encode("utf-8")
    signature = base64.b64encode(hmac.new(key.encode("utf-8"), to_sign, hashlib.sha256).digest())
    return (
        f"SharedAccessSignature sr={encoded_uri}"
        f"&sig={urllib.parse.quote_plus(signature)}&se={expiry}&skn={key_name}"
    )


def get_https_auth_header(settings: EventHubSettings) -> str:
    """Authorization header value for the Event Hubs REST API."""
    if settings.uses_sas:
        parts = _parse_connection_string(settings.connection_string)
        resource_uri = f"https://{settings.namespace}/{settings.eventhub_name}"
        return generate_sas_token(resource_uri, parts["SharedAccessKeyName"], parts["SharedAccessKey"])
    token = get_credential().get_token(EVENTHUBS_SCOPE)
    return f"Bearer {token.token}"
