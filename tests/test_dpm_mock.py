import tempfile
import unittest
from pathlib import Path

import httpx
from fastapi.testclient import TestClient

from devtools.dpm_mock import DPMMockSettings, create_app
from src.jobs.callback_dispatcher import (
    CallbackDispatcher,
    CallbackDispatcherConfig,
)
from src.jobs.database import JobStore
from src.services.dpm_callback import DPMCallbackClient


MOCK_URL = "http://dpm-mock:8002/api/v1/rule-selection-results"
TOKEN = "development-only-test-token"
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
API_01_PAYLOAD = {
    "request_id": "req-001",
    "batch_id": 24,
    "dataset_id": "ds--024",
    "r2_bucket": "mock-bucket",
    "csv_object_key": "datasets/ds--024/input.csv",
    "callback_url": MOCK_URL,
}


class DPMMockTests(unittest.TestCase):
    def setUp(self) -> None:
        self.directory = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
        database_path = str(Path(self.directory.name) / "dpm-mock.sqlite")
        self.settings = DPMMockSettings(
            token=TOKEN,
            database_path=database_path,
            timeout_seconds=0.01,
        )
        self.app = create_app(self.settings)
        self.client = TestClient(self.app)
        self.auth_headers = {"Authorization": f"Bearer {TOKEN}"}

    def tearDown(self) -> None:
        self.client.close()
        self.directory.cleanup()

    def post_callback(
        self,
        payload: dict | None = None,
        *,
        headers: dict[str, str] | None = None,
    ):
        return self.client.post(
            "/api/v1/rule-selection-results",
            json=PAYLOAD if payload is None else payload,
            headers=self.auth_headers if headers is None else headers,
        )

    def test_valid_callback_returns_labeled_provisional_success(self) -> None:
        response = self.post_callback()

        self.assertEqual(response.status_code, 202)
        self.assertEqual(
            response.json(),
            {
                "status": "accepted",
                "request_id": "req-001",
                "message": (
                    "Provisional acceptance from the development DPM mock."
                ),
            },
        )

    def test_missing_and_invalid_bearer_tokens_are_rejected(self) -> None:
        missing = self.post_callback(headers={})
        invalid = self.post_callback(
            headers={"Authorization": "Bearer invalid-development-token"}
        )

        self.assertEqual(missing.status_code, 401)
        self.assertEqual(invalid.status_code, 401)
        self.assertEqual(missing.headers["www-authenticate"], "Bearer")

    def test_batch_id_requires_a_strict_json_integer(self) -> None:
        for batch_id in (True, "24"):
            with self.subTest(batch_id=batch_id):
                response = self.post_callback(
                    {**PAYLOAD, "batch_id": batch_id}
                )
                self.assertEqual(response.status_code, 422)

        accepted = self.post_callback({**PAYLOAD, "batch_id": 24})
        self.assertEqual(accepted.status_code, 202)

    def test_invalid_selected_rules_and_unexpected_fields_are_rejected(self) -> None:
        invalid_payloads = [
            {key: value for key, value in PAYLOAD.items() if key != "dataset_id"},
            {
                **PAYLOAD,
                "selected_rules": {
                    "transformation": "transformation.json",
                    "validation": "validation.json",
                },
            },
            {
                **PAYLOAD,
                "selected_rules": {
                    **PAYLOAD["selected_rules"],
                    "deduplication": "   ",
                },
            },
            {
                **PAYLOAD,
                "selected_rules": {
                    **PAYLOAD["selected_rules"],
                    "extra": "unexpected.json",
                },
            },
            {**PAYLOAD, "unexpected": "field"},
        ]

        for payload in invalid_payloads:
            with self.subTest(payload=payload):
                self.assertEqual(self.post_callback(payload).status_code, 422)

    def test_identical_duplicate_is_idempotent_and_conflict_is_409(self) -> None:
        first = self.post_callback()
        duplicate = self.post_callback()
        conflicting = self.post_callback({**PAYLOAD, "batch_id": 25})
        inspected = self.client.get(
            "/__dev/callbacks",
            headers=self.auth_headers,
        ).json()["callbacks"]

        self.assertEqual(first.status_code, 202)
        self.assertEqual(duplicate.status_code, 202)
        self.assertEqual(duplicate.json(), first.json())
        self.assertEqual(conflicting.status_code, 409)
        self.assertEqual(len(inspected), 1)

    def test_records_persist_across_mock_app_recreation(self) -> None:
        self.assertEqual(self.post_callback().status_code, 202)

        restarted_app = create_app(self.settings)
        with TestClient(restarted_app) as restarted_client:
            response = restarted_client.get(
                "/__dev/callbacks",
                headers=self.auth_headers,
            )

        self.assertEqual(response.status_code, 200)
        self.assertEqual(len(response.json()["callbacks"]), 1)
        self.assertEqual(
            response.json()["callbacks"][0]["payload"],
            PAYLOAD,
        )

    def test_health_is_public_and_inspection_is_authenticated(self) -> None:
        self.assertEqual(self.client.get("/health").json(), {"status": "ok"})
        self.assertEqual(self.client.get("/__dev/callbacks").status_code, 401)

    def test_simulated_http_failures_are_controlled_and_recoverable(self) -> None:
        for mode, status_code in (
            ("http_500", 500),
            ("http_429", 429),
            ("http_422", 422),
        ):
            with self.subTest(mode=mode):
                control = self.client.post(
                    "/__dev/failure-mode",
                    json={"mode": mode, "count": 1},
                    headers=self.auth_headers,
                )
                failed = self.post_callback()
                retried = self.post_callback()

                self.assertEqual(control.status_code, 200)
                self.assertEqual(failed.status_code, status_code)
                if mode == "http_429":
                    self.assertEqual(failed.headers["retry-after"], "1")
                self.assertEqual(retried.status_code, 202)

    def test_timeout_mode_delays_then_persists_provisional_acceptance(self) -> None:
        configured = self.client.post(
            "/__dev/failure-mode",
            json={"mode": "timeout"},
            headers=self.auth_headers,
        )

        response = self.post_callback()

        self.assertEqual(configured.status_code, 200)
        self.assertEqual(response.status_code, 202)
        self.assertEqual(
            len(
                self.client.get(
                    "/__dev/callbacks",
                    headers=self.auth_headers,
                ).json()["callbacks"]
            ),
            1,
        )

    def test_dpm_client_and_dispatcher_deliver_into_the_mock(self) -> None:
        job_store = JobStore(
            str(Path(self.directory.name) / "rule-manager-jobs.sqlite")
        )
        job_store.submit(API_01_PAYLOAD)
        self.assertTrue(
            job_store.acquire_processing("req-001", "worker-a", 60)
        )
        job_store.complete_with_callback(
            "req-001",
            "worker-a",
            {
                "transformation_json_key": (
                    PAYLOAD["selected_rules"]["transformation"]
                ),
                "validation_json_key": PAYLOAD["selected_rules"]["validation"],
                "deduplication_json_key": (
                    PAYLOAD["selected_rules"]["deduplication"]
                ),
            },
        )

        def forward_to_mock(request: httpx.Request) -> httpx.Response:
            response = self.client.post(
                request.url.path,
                content=request.content,
                headers={
                    "Authorization": request.headers["authorization"],
                    "Content-Type": request.headers["content-type"],
                },
            )
            return httpx.Response(
                response.status_code,
                content=response.content,
                headers={"Content-Type": "application/json"},
                request=request,
            )

        http_client = httpx.Client(
            transport=httpx.MockTransport(forward_to_mock)
        )
        callback_client = DPMCallbackClient(
            approved_url=MOCK_URL,
            token=TOKEN,
            http_client=http_client,
        )
        dispatcher = CallbackDispatcher(
            job_store,
            callback_client,
            CallbackDispatcherConfig(
                lease_seconds=15,
                max_attempts=2,
                retry_base_seconds=1,
                retry_max_delay_seconds=5,
            ),
        )
        try:
            self.assertEqual(dispatcher.dispatch_once(), 1)
        finally:
            http_client.close()
            job_store.close()

        self.assertEqual(
            self.app.state.callback_store.list_received(10)[0]["payload"],
            PAYLOAD,
        )


if __name__ == "__main__":
    unittest.main()
