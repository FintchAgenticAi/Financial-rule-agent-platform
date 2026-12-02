import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

import httpx

from src.jobs.callback_dispatcher import (
    CallbackDispatcher,
    CallbackDispatcherConfig,
    CallbackDispatcherConfigurationError,
)
from src.jobs.database import JobStore
from src.services.dpm_callback import DPMCallbackClient


CALLBACK_URL = "http://127.0.0.1:8081/api/v1/rule-selection-results"
OTHER_CALLBACK_URL = "http://127.0.0.1:8082/api/v1/rule-selection-results"
TOKEN = "callback-test-token"
NOW = datetime(2026, 1, 1, tzinfo=timezone.utc)
PAYLOAD = {
    "request_id": "req-001",
    "batch_id": 24,
    "dataset_id": "ds--024",
    "r2_bucket": "bucket",
    "csv_object_key": "datasets/ds--024/input.csv",
    "callback_url": CALLBACK_URL,
}
RESULT = {
    "transformation_json_key": "rules/transformation.json",
    "validation_json_key": "rules/validation.json",
    "deduplication_json_key": "rules/deduplication.json",
}


class CallbackDispatcherTests(unittest.TestCase):
    def setUp(self) -> None:
        self.directory = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
        self.database_path = str(Path(self.directory.name) / "jobs.db")
        self.store = JobStore(self.database_path)
        self.store.submit(PAYLOAD)
        self.assertTrue(self.store.acquire_processing("req-001", "worker-a", 60))
        self.store.complete_with_callback("req-001", "worker-a", RESULT)
        self.http_clients: list[httpx.Client] = []
        self.config = CallbackDispatcherConfig(
            poll_interval_seconds=1,
            lease_seconds=15,
            max_attempts=3,
            retry_base_seconds=10,
            retry_max_delay_seconds=30,
            batch_size=10,
        )

    def tearDown(self) -> None:
        for http_client in self.http_clients:
            http_client.close()
        self.store.close()
        self.directory.cleanup()

    def client(self, handler, *, approved_url: str = CALLBACK_URL) -> DPMCallbackClient:
        http_client = httpx.Client(transport=httpx.MockTransport(handler))
        self.http_clients.append(http_client)
        return DPMCallbackClient(
            approved_url=approved_url,
            token=TOKEN,
            http_client=http_client,
        )

    def dispatcher(
        self,
        handler,
        *,
        approved_url: str = CALLBACK_URL,
        store: JobStore | None = None,
        config: CallbackDispatcherConfig | None = None,
        clock=None,
        jitter=None,
    ) -> CallbackDispatcher:
        return CallbackDispatcher(
            store or self.store,
            self.client(handler, approved_url=approved_url),
            config or self.config,
            clock=clock or (lambda: NOW),
            jitter=jitter or (lambda low, high: high),
        )

    def test_successful_delivery_marks_only_callback_delivered(self) -> None:
        requests: list[httpx.Request] = []

        def handler(request: httpx.Request) -> httpx.Response:
            requests.append(request)
            return httpx.Response(202)

        processed = self.dispatcher(handler).dispatch_once()

        event = self.store.get_callback_event("req-001")
        self.assertEqual(processed, 1)
        self.assertEqual(event["status"], "delivered")
        self.assertEqual(event["attempt_count"], 1)
        self.assertEqual(event["last_attempt_at"], "2026-01-01T00:00:00+00:00")
        self.assertIsNotNone(event["delivered_at"])
        self.assertEqual(len(requests), 1)
        self.assertEqual(self.store.get("req-001")["status"], "completed")

    def test_http_500_schedules_capped_exponential_retry(self) -> None:
        dispatcher = self.dispatcher(
            lambda request: httpx.Response(500),
        )

        dispatcher.dispatch_once()

        event = self.store.get_callback_event("req-001")
        self.assertEqual(event["status"], "retry_wait")
        self.assertEqual(event["attempt_count"], 1)
        self.assertEqual(event["next_attempt_at"], "2026-01-01T00:00:10+00:00")

    def test_http_429_respects_retry_after_with_configured_cap(self) -> None:
        dispatcher = self.dispatcher(
            lambda request: httpx.Response(
                429,
                headers={"Retry-After": "45"},
            ),
        )

        dispatcher.dispatch_once()

        event = self.store.get_callback_event("req-001")
        self.assertEqual(event["status"], "retry_wait")
        self.assertEqual(event["next_attempt_at"], "2026-01-01T00:00:30+00:00")

    def test_network_timeout_is_scheduled_for_retry(self) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            raise httpx.ConnectTimeout("sensitive exception text")

        self.dispatcher(handler).dispatch_once()

        event = self.store.get_callback_event("req-001")
        self.assertEqual(event["status"], "retry_wait")
        self.assertEqual(event["attempt_count"], 1)
        self.assertNotIn("sensitive", event["last_error"])

    def test_http_400_and_422_require_manual_review(self) -> None:
        for status_code in (400, 422):
            with self.subTest(status_code=status_code):
                self._reset_outbox()
                self.dispatcher(
                    lambda request, code=status_code: httpx.Response(code)
                ).dispatch_once()
                event = self.store.get_callback_event("req-001")
                self.assertEqual(event["status"], "terminal_failure")
                self.assertEqual(event["attempt_count"], 1)
                self.assertIsNone(event["next_attempt_at"])

    def test_http_401_and_403_require_manual_review(self) -> None:
        for status_code in (401, 403):
            with self.subTest(status_code=status_code):
                self._reset_outbox()
                self.dispatcher(
                    lambda request, code=status_code: httpx.Response(code)
                ).dispatch_once()
                event = self.store.get_callback_event("req-001")
                self.assertEqual(event["status"], "terminal_failure")
                self.assertEqual(event["attempt_count"], 1)

    def test_duplicate_dispatch_does_not_repeat_delivered_callback(self) -> None:
        request_count = 0

        def handler(request: httpx.Request) -> httpx.Response:
            nonlocal request_count
            request_count += 1
            return httpx.Response(200)

        dispatcher = self.dispatcher(handler)

        self.assertEqual(dispatcher.dispatch_once(), 1)
        self.assertEqual(dispatcher.dispatch_once(), 0)
        self.assertEqual(request_count, 1)

    def test_concurrent_dispatchers_cannot_claim_same_event(self) -> None:
        second_store = JobStore(self.database_path)
        barrier = threading.Barrier(2)

        def claim(store: JobStore, token: str):
            try:
                barrier.wait()
                return store.claim_callback_event(
                    token,
                    lease_seconds=15,
                    max_attempts=3,
                    now=NOW,
                )
            finally:
                store.close()

        try:
            with ThreadPoolExecutor(max_workers=2) as executor:
                first_future = executor.submit(claim, self.store, "claim-a")
                second_future = executor.submit(claim, second_store, "claim-b")
                claims = [first_future.result(), second_future.result()]
        finally:
            second_store.close()

        self.assertEqual(sum(event is not None for event in claims), 1)

    def test_expired_lease_is_reclaimed_and_stale_owner_is_fenced(self) -> None:
        first = self.store.claim_callback_event("claim-a", 15, 3, now=NOW)
        self.assertIsNotNone(first)
        reclaimed_at = NOW + timedelta(seconds=16)
        second = self.store.claim_callback_event(
            "claim-b",
            15,
            3,
            now=reclaimed_at,
        )

        self.assertIsNotNone(second)
        self.assertEqual(second["attempt_count"], 2)
        self.assertFalse(
            self.store.finish_callback_attempt(
                "req-001",
                "claim-a",
                "delivered",
                now=reclaimed_at,
            )
        )
        self.assertTrue(
            self.store.finish_callback_attempt(
                "req-001",
                "claim-b",
                "delivered",
                now=reclaimed_at,
            )
        )

    def test_retry_wait_survives_store_restart_and_is_delivered_when_due(self) -> None:
        self.dispatcher(lambda request: httpx.Response(500)).dispatch_once()
        self.store.close()
        self.store = JobStore(self.database_path)
        due_time = NOW + timedelta(seconds=10)
        dispatcher = self.dispatcher(
            lambda request: httpx.Response(202),
            clock=lambda: due_time,
        )

        dispatcher.dispatch_once()

        event = self.store.get_callback_event("req-001")
        self.assertEqual(event["status"], "delivered")
        self.assertEqual(event["attempt_count"], 2)

    def test_maximum_attempts_moves_callback_to_terminal_failure(self) -> None:
        config = CallbackDispatcherConfig(
            lease_seconds=15,
            max_attempts=1,
            retry_base_seconds=1,
            retry_max_delay_seconds=1,
        )
        self.dispatcher(
            lambda request: httpx.Response(503),
            config=config,
        ).dispatch_once()

        event = self.store.get_callback_event("req-001")
        self.assertEqual(event["status"], "terminal_failure")
        self.assertEqual(event["attempt_count"], 1)

    def test_missing_auth_configuration_does_not_claim_or_mutate_event(self) -> None:
        requests: list[httpx.Request] = []
        http_client = httpx.Client(
            transport=httpx.MockTransport(
                lambda request: requests.append(request) or httpx.Response(200)
            )
        )
        self.http_clients.append(http_client)
        client = DPMCallbackClient(
            approved_url=CALLBACK_URL,
            token="",
            http_client=http_client,
        )
        dispatcher = CallbackDispatcher(
            self.store,
            client,
            self.config,
            clock=lambda: NOW,
        )

        with self.assertRaises(CallbackDispatcherConfigurationError):
            dispatcher.dispatch_once()

        event = self.store.get_callback_event("req-001")
        self.assertEqual(event["status"], "pending")
        self.assertEqual(event["attempt_count"], 0)
        self.assertEqual(requests, [])

    def test_non_allowlisted_destination_is_terminal_without_http_request(self) -> None:
        self.store.close()
        self.store = JobStore(str(Path(self.directory.name) / "other.db"))
        self.store.submit({**PAYLOAD, "callback_url": OTHER_CALLBACK_URL})
        self.store.acquire_processing("req-001", "worker-a", 60)
        self.store.complete_with_callback("req-001", "worker-a", RESULT)
        requests: list[httpx.Request] = []

        self.dispatcher(
            lambda request: requests.append(request) or httpx.Response(200),
        ).dispatch_once()

        event = self.store.get_callback_event("req-001")
        self.assertEqual(event["status"], "terminal_failure")
        self.assertEqual(requests, [])

    def test_sensitive_token_and_response_body_are_not_logged(self) -> None:
        token = "super-secret-test-token"
        http_client = httpx.Client(
            transport=httpx.MockTransport(
                lambda request: httpx.Response(
                    500,
                    text=token,
                )
            )
        )
        self.http_clients.append(http_client)
        client = DPMCallbackClient(
            approved_url=CALLBACK_URL,
            token=token,
            http_client=http_client,
        )
        dispatcher = CallbackDispatcher(
            self.store,
            client,
            self.config,
            clock=lambda: NOW,
            jitter=lambda low, high: high,
        )

        with self.assertLogs("src.jobs.callback_dispatcher", level="WARNING") as logs:
            dispatcher.dispatch_once()

        self.assertNotIn(token, "\n".join(logs.output))

    def test_callback_failure_does_not_fail_job_or_rerun_processing(self) -> None:
        with patch("src.jobs.rq_worker.process_r2_dataset") as process:
            self.dispatcher(lambda request: httpx.Response(500)).dispatch_once()

        self.assertEqual(self.store.get("req-001")["status"], "completed")
        process.assert_not_called()

    def test_invalid_stored_payload_is_not_sent(self) -> None:
        self.store._connect().execute(
            """
            UPDATE rule_selection_callback_outbox
            SET payload_json = ?
            WHERE request_id = ?
            """,
            ("{invalid-json", "req-001"),
        )
        self.store._connect().commit()
        requests: list[httpx.Request] = []

        self.dispatcher(
            lambda request: requests.append(request) or httpx.Response(200),
        ).dispatch_once()

        event = self.store.get_callback_event("req-001")
        self.assertEqual(event["status"], "terminal_failure")
        self.assertEqual(requests, [])
        self.assertEqual(self.store.get("req-001")["status"], "completed")

    def _reset_outbox(self) -> None:
        self.store._connect().execute(
            """
            UPDATE rule_selection_callback_outbox
            SET status = 'pending', attempt_count = 0, next_attempt_at = NULL,
                lease_owner = NULL, lease_expires_at = NULL, delivered_at = NULL,
                last_error = NULL
            WHERE request_id = 'req-001'
            """
        )
        self.store._connect().commit()


if __name__ == "__main__":
    unittest.main()
