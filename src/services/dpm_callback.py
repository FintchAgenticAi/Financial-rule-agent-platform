import os
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
from enum import Enum
from email.utils import parsedate_to_datetime
from typing import Any
from urllib.parse import urlsplit

import httpx


_APPROVED_URL_ENV = "RULE_MANAGER_APPROVED_CALLBACK_URL"
_TOKEN_ENV = "DPM_RULE_SELECTION_CALLBACK_TOKEN"
_CALLBACK_TIMEOUT = httpx.Timeout(10.0, connect=3.0)
_EXPECTED_FIELDS = {
    "request_id",
    "batch_id",
    "dataset_id",
    "selected_rules",
}
_RULE_CATEGORIES = {
    "transformation",
    "validation",
    "deduplication",
}


class DeliveryOutcome(str, Enum):
    PROVISIONAL_SUCCESS = "provisional_success"
    RETRYABLE_HTTP = "retryable_http"
    AUTHENTICATION_FAILURE = "authentication_failure"
    REQUEST_REJECTED = "request_rejected"
    UNEXPECTED_HTTP_STATUS = "unexpected_http_status"
    CONNECTION_TIMEOUT = "connection_timeout"
    REQUEST_TIMEOUT = "request_timeout"
    NETWORK_ERROR = "network_error"
    INVALID_CONFIGURATION = "invalid_configuration"
    DESTINATION_NOT_ALLOWED = "destination_not_allowed"
    INVALID_PAYLOAD = "invalid_payload"


@dataclass(frozen=True)
class CallbackDeliveryResult:
    outcome: DeliveryOutcome
    http_status: int | None = None
    retryable: bool = False
    error: str | None = None
    retry_after_seconds: float | None = None


class DPMCallbackClient:
    def __init__(
        self,
        *,
        approved_url: str | None = None,
        token: str | None = None,
        http_client: httpx.Client | None = None,
    ) -> None:
        self.approved_url = (
            approved_url
            if approved_url is not None
            else os.environ.get(_APPROVED_URL_ENV, "").strip()
        )
        self._token = (
            token if token is not None else os.environ.get(_TOKEN_ENV, "")
        )
        self._owns_http_client = http_client is None
        self.http_client = (
            http_client
            if http_client is not None
            else httpx.Client(
                timeout=_CALLBACK_TIMEOUT,
                follow_redirects=False,
            )
        )

    def deliver(
        self,
        destination_url: str,
        payload: Mapping[str, Any],
    ) -> CallbackDeliveryResult:
        configuration_error = self._configuration_error()
        if configuration_error is not None:
            return configuration_error

        if destination_url != self.approved_url:
            return CallbackDeliveryResult(
                outcome=DeliveryOutcome.DESTINATION_NOT_ALLOWED,
                error="Callback destination does not match the approved URL.",
            )

        validation_error = self._validate_payload(payload)
        if validation_error is not None:
            return CallbackDeliveryResult(
                outcome=DeliveryOutcome.INVALID_PAYLOAD,
                error=validation_error,
            )

        try:
            response = self.http_client.post(
                destination_url,
                json=dict(payload),
                headers={
                    "Authorization": f"Bearer {self._token}",
                    "Content-Type": "application/json",
                },
                timeout=_CALLBACK_TIMEOUT,
                follow_redirects=False,
            )
        except httpx.ConnectTimeout:
            return CallbackDeliveryResult(
                outcome=DeliveryOutcome.CONNECTION_TIMEOUT,
                retryable=True,
                error="Connection to DPM timed out.",
            )
        except httpx.TimeoutException:
            return CallbackDeliveryResult(
                outcome=DeliveryOutcome.REQUEST_TIMEOUT,
                retryable=True,
                error="DPM callback request timed out.",
            )
        except httpx.RequestError:
            return CallbackDeliveryResult(
                outcome=DeliveryOutcome.NETWORK_ERROR,
                retryable=True,
                error="DPM callback network request failed.",
            )

        return self._classify_response(
            response.status_code,
            response.headers.get("Retry-After"),
        )

    def close(self) -> None:
        if self._owns_http_client:
            self.http_client.close()

    def validate_configuration(self) -> CallbackDeliveryResult | None:
        return self._configuration_error()

    def _configuration_error(self) -> CallbackDeliveryResult | None:
        if not self._is_http_url(self.approved_url) or self._is_placeholder_url(
            self.approved_url
        ):
            return CallbackDeliveryResult(
                outcome=DeliveryOutcome.INVALID_CONFIGURATION,
                error="Approved DPM callback URL is missing or invalid.",
            )
        if not self._token or any(
            character.isspace()
            or ord(character) < 33
            or ord(character) > 126
            for character in self._token
        ) or self._token.lower().startswith(("replace-with", "your_")):
            return CallbackDeliveryResult(
                outcome=DeliveryOutcome.INVALID_CONFIGURATION,
                error="DPM callback Bearer token is missing or invalid.",
            )
        return None

    @staticmethod
    def _is_http_url(value: str | None) -> bool:
        if not isinstance(value, str) or not value or value != value.strip():
            return False
        try:
            parsed = urlsplit(value)
            port = parsed.port
            return (
                parsed.scheme in {"http", "https"}
                and bool(parsed.hostname)
                and (port is None or 1 <= port <= 65535)
                and parsed.username is None
                and parsed.password is None
                and not parsed.fragment
            )
        except ValueError:
            return False

    @staticmethod
    def _is_placeholder_url(value: str | None) -> bool:
        if not isinstance(value, str):
            return True
        hostname = (urlsplit(value).hostname or "").lower()
        return (
            hostname in {"example.com", "example.net", "example.org"}
            or hostname.endswith(".example.com")
            or hostname.startswith("your_")
        )

    @staticmethod
    def _validate_payload(payload: Mapping[str, Any]) -> str | None:
        if not isinstance(payload, Mapping) or set(payload) != _EXPECTED_FIELDS:
            return "Callback payload must contain exactly the required fields."

        if not isinstance(payload["request_id"], str) or not payload[
            "request_id"
        ].strip():
            return "request_id must be a non-empty string."
        batch_id = payload["batch_id"]
        if isinstance(batch_id, bool) or not isinstance(batch_id, int):
            return "batch_id must be an integer."
        if not isinstance(payload["dataset_id"], str) or not payload[
            "dataset_id"
        ].strip():
            return "dataset_id must be a non-empty string."

        selected_rules = payload["selected_rules"]
        if (
            not isinstance(selected_rules, Mapping)
            or set(selected_rules) != _RULE_CATEGORIES
        ):
            return (
                "selected_rules must contain exactly transformation, "
                "validation, and deduplication."
            )
        if any(
            not isinstance(selected_rules[category], str)
            or not selected_rules[category].strip()
            for category in _RULE_CATEGORIES
        ):
            return "Each selected_rules value must be a non-empty string."
        return None

    @staticmethod
    def _classify_response(
        status_code: int,
        retry_after_header: str | None = None,
    ) -> CallbackDeliveryResult:
        retry_after_seconds = DPMCallbackClient._parse_retry_after(
            retry_after_header
        )
        if 200 <= status_code < 300:
            return CallbackDeliveryResult(
                outcome=DeliveryOutcome.PROVISIONAL_SUCCESS,
                http_status=status_code,
            )
        if status_code in {408, 429} or 500 <= status_code < 600:
            return CallbackDeliveryResult(
                outcome=DeliveryOutcome.RETRYABLE_HTTP,
                http_status=status_code,
                retryable=True,
                error=f"DPM returned HTTP {status_code}.",
                retry_after_seconds=retry_after_seconds,
            )
        if status_code in {401, 403}:
            return CallbackDeliveryResult(
                outcome=DeliveryOutcome.AUTHENTICATION_FAILURE,
                http_status=status_code,
                error=f"DPM authentication failed with HTTP {status_code}.",
            )
        if status_code in {400, 422}:
            return CallbackDeliveryResult(
                outcome=DeliveryOutcome.REQUEST_REJECTED,
                http_status=status_code,
                error=f"DPM rejected the callback with HTTP {status_code}.",
            )
        return CallbackDeliveryResult(
            outcome=DeliveryOutcome.UNEXPECTED_HTTP_STATUS,
            http_status=status_code,
            error=f"DPM returned unexpected HTTP status {status_code}.",
        )

    @staticmethod
    def _parse_retry_after(value: str | None) -> float | None:
        if not value:
            return None
        value = value.strip()
        if value.isascii() and value.isdigit():
            try:
                return float(min(int(value), 2_147_483_647))
            except (ValueError, OverflowError):
                return None
        try:
            retry_at = parsedate_to_datetime(value)
            if retry_at.tzinfo is None:
                retry_at = retry_at.replace(tzinfo=timezone.utc)
            return max(
                0.0,
                (retry_at - datetime.now(timezone.utc)).total_seconds(),
            )
        except (TypeError, ValueError, OverflowError):
            return None
