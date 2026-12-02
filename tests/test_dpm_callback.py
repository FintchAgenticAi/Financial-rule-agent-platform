import json
import unittest
from datetime import datetime, timedelta, timezone
from email.utils import format_datetime
from unittest.mock import patch

import httpx

from src.services.dpm_callback import (
    DPMCallbackClient,
    DeliveryOutcome,
)


CALLBACK_URL = "http://127.0.0.1:8081/api/v1/rule-selection-results"
TOKEN = "callback-test-token"
PAYLOAD = {
    "request_id": "req-001",
    "batch_id": 24,
    "dataset_id": "ds--024",
    "selected_rules": {
        "transformation": "rule-results/ds--024/req-001/transformation.json",
        "validation": "rule-results/ds--024/req-001/validation.json",
        "deduplication": "rule-results/ds--024/req-001/deduplication.json",
    },
}


class DPMCallbackClientTests(unittest.TestCase):
    def setUp(self) -> None:
        self.requests: list[httpx.Request] = []
        self.http_clients: list[httpx.Client] = []

    def client(self, handler) -> DPMCallbackClient:
        transport = httpx.MockTransport(handler)
        http_client = httpx.Client(transport=transport)
        self.http_clients.append(http_client)
        return DPMCallbackClient(
            approved_url=CALLBACK_URL,
            token=TOKEN,
            http_client=http_client,
        )

    def recording_handler(
        self,
        status_code: int = 200,
    ):
        def handler(request: httpx.Request) -> httpx.Response:
            self.requests.append(request)
            return httpx.Response(status_code)

        return handler

    def tearDown(self) -> None:
        for http_client in self.http_clients:
            http_client.close()

    def test_sends_contract_payload_and_bearer_auth(self) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            self.requests.append(request)
            return httpx.Response(202, content=b"unparsed response")

        client = self.client(handler)
        try:
            result = client.deliver(CALLBACK_URL, PAYLOAD)
        finally:
            client.close()

        self.assertEqual(result.outcome, DeliveryOutcome.PROVISIONAL_SUCCESS)
        self.assertEqual(result.http_status, 202)
        self.assertFalse(result.retryable)
        request = self.requests[0]
        self.assertEqual(request.method, "POST")
        self.assertEqual(
            request.url.path,
            "/api/v1/rule-selection-results",
        )
        self.assertEqual(request.headers["content-type"], "application/json")
        self.assertEqual(
            request.headers["authorization"],
            f"Bearer {TOKEN}",
        )
        self.assertEqual(json.loads(request.read()), PAYLOAD)

    def test_uses_environment_configuration(self) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            self.requests.append(request)
            return httpx.Response(200)

        http_client = httpx.Client(transport=httpx.MockTransport(handler))
        self.http_clients.append(http_client)
        with patch.dict(
            "os.environ",
            {
                "RULE_MANAGER_APPROVED_CALLBACK_URL": CALLBACK_URL,
                "DPM_RULE_SELECTION_CALLBACK_TOKEN": TOKEN,
            },
            clear=False,
        ):
            client = DPMCallbackClient(http_client=http_client)
            try:
                result = client.deliver(CALLBACK_URL, PAYLOAD)
            finally:
                client.close()

        self.assertEqual(result.outcome, DeliveryOutcome.PROVISIONAL_SUCCESS)
        self.assertEqual(len(self.requests), 1)

    def test_rejects_non_allowlisted_destination_without_request(self) -> None:
        client = self.client(self.recording_handler())
        try:
            result = client.deliver(
                "http://127.0.0.1:8081/other-path",
                PAYLOAD,
            )
        finally:
            client.close()

        self.assertEqual(result.outcome, DeliveryOutcome.DESTINATION_NOT_ALLOWED)
        self.assertEqual(self.requests, [])

    def test_missing_configuration_does_not_send_request(self) -> None:
        http_client = httpx.Client(
            transport=httpx.MockTransport(self.recording_handler())
        )
        self.http_clients.append(http_client)
        client = DPMCallbackClient(
            approved_url=CALLBACK_URL,
            token="",
            http_client=http_client,
        )
        try:
            result = client.deliver(CALLBACK_URL, PAYLOAD)
        finally:
            client.close()

        self.assertEqual(result.outcome, DeliveryOutcome.INVALID_CONFIGURATION)
        self.assertEqual(self.requests, [])

    def test_invalid_payloads_are_rejected_without_request(self) -> None:
        invalid_payloads = [
            {**PAYLOAD, "batch_id": True},
            {**PAYLOAD, "batch_id": "24"},
            {**PAYLOAD, "status": "completed"},
            {
                **PAYLOAD,
                "selected_rules": {
                    **PAYLOAD["selected_rules"],
                    "validation": "",
                },
            },
            {
                **PAYLOAD,
                "selected_rules": {
                    "transformation": "transform.json",
                    "validation": "validation.json",
                },
            },
        ]
        client = self.client(self.recording_handler())
        try:
            results = [
                client.deliver(CALLBACK_URL, payload)
                for payload in invalid_payloads
            ]
        finally:
            client.close()

        self.assertTrue(
            all(
                result.outcome == DeliveryOutcome.INVALID_PAYLOAD
                for result in results
            )
        )
        self.assertEqual(self.requests, [])

    def test_retriable_http_responses_are_classified_without_retrying(self) -> None:
        request_count = 0

        def handler(request: httpx.Request) -> httpx.Response:
            nonlocal request_count
            request_count += 1
            return httpx.Response(
                503,
                text="sensitive response content",
                request=request,
            )

        client = self.client(handler)
        try:
            result = client.deliver(CALLBACK_URL, PAYLOAD)
        finally:
            client.close()

        self.assertEqual(result.outcome, DeliveryOutcome.RETRYABLE_HTTP)
        self.assertEqual(result.http_status, 503)
        self.assertTrue(result.retryable)
        self.assertEqual(request_count, 1)
        self.assertNotIn(TOKEN, repr(result))
        self.assertNotIn("sensitive response content", repr(result))

    def test_retry_after_header_is_returned_as_scheduling_metadata(self) -> None:
        client = self.client(
            lambda _request: httpx.Response(
                429,
                headers={"Retry-After": "17"},
                text="ignored body",
                request=_request,
            )
        )
        try:
            result = client.deliver(CALLBACK_URL, PAYLOAD)
        finally:
            client.close()

        self.assertEqual(result.retry_after_seconds, 17)
        self.assertNotIn("ignored body", repr(result))

    def test_retry_after_http_date_is_parsed_and_invalid_header_is_ignored(self) -> None:
        retry_at = datetime.now(timezone.utc) + timedelta(seconds=120)
        date_header = format_datetime(retry_at, usegmt=True)
        cases = [(date_header, True), ("not-a-date", False)]

        for header, should_parse in cases:
            with self.subTest(header=header):
                client = self.client(
                    lambda _request, value=header: httpx.Response(
                        503,
                        headers={"Retry-After": value},
                        request=_request,
                    )
                )
                try:
                    result = client.deliver(CALLBACK_URL, PAYLOAD)
                finally:
                    client.close()
                if should_parse:
                    self.assertGreater(result.retry_after_seconds, 100)
                    self.assertLessEqual(result.retry_after_seconds, 120)
                else:
                    self.assertIsNone(result.retry_after_seconds)

    def test_placeholder_bearer_token_is_invalid_configuration(self) -> None:
        http_client = httpx.Client(
            transport=httpx.MockTransport(self.recording_handler())
        )
        self.http_clients.append(http_client)
        client = DPMCallbackClient(
            approved_url=CALLBACK_URL,
            token="replace-with-a-real-token",
            http_client=http_client,
        )
        try:
            result = client.deliver(CALLBACK_URL, PAYLOAD)
        finally:
            client.close()

        self.assertEqual(result.outcome, DeliveryOutcome.INVALID_CONFIGURATION)
        self.assertEqual(self.requests, [])

    def test_example_callback_url_is_invalid_configuration(self) -> None:
        http_client = httpx.Client(
            transport=httpx.MockTransport(self.recording_handler())
        )
        self.http_clients.append(http_client)
        client = DPMCallbackClient(
            approved_url=(
                "https://dpm.example.com/api/v1/rule-selection-results"
            ),
            token=TOKEN,
            http_client=http_client,
        )
        try:
            result = client.deliver(
                "https://dpm.example.com/api/v1/rule-selection-results",
                PAYLOAD,
            )
        finally:
            client.close()

        self.assertEqual(result.outcome, DeliveryOutcome.INVALID_CONFIGURATION)
        self.assertEqual(self.requests, [])

    def test_http_statuses_have_dispatcher_friendly_classifications(self) -> None:
        cases = {
            408: (DeliveryOutcome.RETRYABLE_HTTP, True),
            429: (DeliveryOutcome.RETRYABLE_HTTP, True),
            500: (DeliveryOutcome.RETRYABLE_HTTP, True),
            400: (DeliveryOutcome.REQUEST_REJECTED, False),
            422: (DeliveryOutcome.REQUEST_REJECTED, False),
            401: (DeliveryOutcome.AUTHENTICATION_FAILURE, False),
            403: (DeliveryOutcome.AUTHENTICATION_FAILURE, False),
            302: (DeliveryOutcome.UNEXPECTED_HTTP_STATUS, False),
        }

        for status_code, expected in cases.items():
            with self.subTest(status_code=status_code):
                client = self.client(
                    lambda _request, code=status_code: httpx.Response(
                        code,
                        request=_request,
                    )
                )
                try:
                    result = client.deliver(CALLBACK_URL, PAYLOAD)
                finally:
                    client.close()
                self.assertEqual((result.outcome, result.retryable), expected)

    def test_connection_and_request_timeouts_are_distinguished(self) -> None:
        errors = [
            (
                httpx.ConnectTimeout("sensitive text"),
                DeliveryOutcome.CONNECTION_TIMEOUT,
            ),
            (
                httpx.ReadTimeout("sensitive text"),
                DeliveryOutcome.REQUEST_TIMEOUT,
            ),
            (
                httpx.ConnectError("sensitive text"),
                DeliveryOutcome.NETWORK_ERROR,
            ),
        ]

        for error, expected in errors:
            with self.subTest(expected=expected):
                def error_handler(
                    request: httpx.Request,
                    exception: Exception = error,
                ) -> httpx.Response:
                    if request.method != "POST":
                        raise AssertionError("Expected callback POST.")
                    raise exception

                client = self.client(
                    error_handler
                )
                try:
                    result = client.deliver(CALLBACK_URL, PAYLOAD)
                finally:
                    client.close()
                self.assertEqual(result.outcome, expected)
                self.assertTrue(result.retryable)
                self.assertNotIn("sensitive text", repr(result))


if __name__ == "__main__":
    unittest.main()
