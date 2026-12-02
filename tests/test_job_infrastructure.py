import asyncio
import json
import os
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from fastapi.testclient import TestClient

from src.api import create_app
from src.jobs.database import (
    JobAlreadyCompleted,
    JobDatabaseError,
    JobIdConflict,
    JobRecordNotFound,
    JobStore,
)
from src.jobs.queue import QueueUnavailable
from src.jobs.submission import DurableJobSubmitter


CALLBACK_URL = "https://dpm.example.com/api/v1/rule-selection-results"
PAYLOAD = {
    "request_id": "req-001",
    "batch_id": 24,
    "dataset_id": "dataset-001",
    "r2_bucket": "financial-rule-platform-dev",
    "csv_object_key": "datasets/dataset-001/input.csv",
    "callback_url": CALLBACK_URL,
}


class FakeQueue:
    def __init__(self, fail: bool = False) -> None:
        self.fail = fail
        self.enqueued = []

    def ping(self) -> None:
        if self.fail:
            raise QueueUnavailable("Redis unavailable")

    def enqueue(self, request_id: str) -> bool:
        if self.fail:
            raise QueueUnavailable("Redis unavailable")
        self.enqueued.append(request_id)
        return True


class JobInfrastructureTests(unittest.TestCase):
    def setUp(self) -> None:
        self.directory = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
        self.store = JobStore(str(Path(self.directory.name) / "jobs.db"))
        self.environment = patch.dict(
            os.environ,
            {
                "RULE_MANAGER_API_TOKEN": "test-token",
                "RULE_MANAGER_APPROVED_CALLBACK_URL": CALLBACK_URL,
                "JOB_RECOVERY_ENABLED": "true",
                "JOB_DATABASE_PATH": str(Path(self.directory.name) / "jobs.db"),
            },
            clear=False,
        )
        self.environment.start()

    def tearDown(self) -> None:
        self.environment.stop()
        self.store.close()
        self.directory.cleanup()

    def request_model(self):
        from src.api import RuleSelectionRequest

        return RuleSelectionRequest(**PAYLOAD)

    def test_durable_202_and_identical_duplicate(self) -> None:
        queue = FakeQueue()
        submitter = DurableJobSubmitter(self.store, queue)
        client = TestClient(create_app(submitter))

        first = client.post(
            "/api/v1/rule-selection-requests",
            json=PAYLOAD,
            headers={"Authorization": "Bearer test-token"},
        )
        second = client.post(
            "/api/v1/rule-selection-requests",
            json=PAYLOAD,
            headers={"Authorization": "Bearer test-token"},
        )

        self.assertEqual(first.status_code, 202)
        self.assertEqual(second.status_code, 202)
        self.assertEqual(queue.enqueued, ["req-001"])
        self.assertEqual(self.store.get("req-001")["status"], "queued")
        self.assertEqual(first.json()["status"], "queued")
        self.assertEqual(first.json()["batch_id"], 24)
        self.assertIsInstance(first.json()["batch_id"], int)
        self.assertEqual(self.store.get("req-001")["batch_id"], 24)
        self.assertEqual(self.store.get("req-001")["batch_id_json"], "24")

    def test_conflicting_duplicate_returns_409(self) -> None:
        submitter = DurableJobSubmitter(self.store, FakeQueue())
        submitter.submit(self.request_model())

        conflicting = {**PAYLOAD, "batch_id": 25}
        client = TestClient(create_app(submitter))
        response = client.post(
            "/api/v1/rule-selection-requests",
            json=conflicting,
            headers={"Authorization": "Bearer test-token"},
        )
        self.assertEqual(response.status_code, 409)

    def test_redis_outage_is_pending_but_202_when_recovery_enabled(self) -> None:
        submitter = DurableJobSubmitter(self.store, FakeQueue(fail=True))
        client = TestClient(create_app(submitter))

        response = client.post(
            "/api/v1/rule-selection-requests",
            json=PAYLOAD,
            headers={"Authorization": "Bearer test-token"},
        )

        self.assertEqual(response.status_code, 202)
        self.assertEqual(
            self.store.get("req-001")["status"],
            "pending_enqueue",
        )

    def test_pending_recovery_enqueues_and_marks_queued(self) -> None:
        submitter = DurableJobSubmitter(self.store, FakeQueue())
        submitter.submit(self.request_model())

        self.store.mark_pending_enqueue("req-001")
        queue = FakeQueue()
        from src.jobs.recovery import dispatch_pending_jobs_once

        count = dispatch_pending_jobs_once(self.store, queue)

        self.assertEqual(queue.enqueued, ["req-001"])
        self.assertEqual(self.store.get("req-001")["status"], "queued")
        self.assertEqual(count, 1)

    def test_status_endpoint_is_authenticated_and_safe(self) -> None:
        submitter = DurableJobSubmitter(self.store, FakeQueue())
        submitter.submit(self.request_model())
        client = TestClient(create_app(submitter))

        unauthenticated = client.get(
            "/api/v1/rule-selection-requests/req-001/status"
        )
        authenticated = client.get(
            "/api/v1/rule-selection-requests/req-001/status",
            headers={"Authorization": "Bearer test-token"},
        )

        self.assertEqual(unauthenticated.status_code, 401)
        self.assertEqual(authenticated.status_code, 200)
        self.assertEqual(authenticated.json()["status"], "queued")
        self.assertEqual(authenticated.json()["batch_id"], 24)
        self.assertIsInstance(authenticated.json()["batch_id"], int)
        self.assertNotIn("callback_url", authenticated.json())

    def test_old_schema_migrates_without_changing_historical_batch_id(self) -> None:
        legacy_path = Path(self.directory.name) / "legacy-jobs.db"
        connection = sqlite3.connect(legacy_path)
        connection.execute(
            """
            CREATE TABLE rule_selection_jobs (
                request_id TEXT PRIMARY KEY,
                batch_id TEXT NOT NULL,
                dataset_id TEXT NOT NULL,
                r2_bucket TEXT NOT NULL,
                csv_object_key TEXT NOT NULL,
                callback_url TEXT NOT NULL,
                canonical_payload TEXT NOT NULL,
                status TEXT NOT NULL,
                processing_attempts INTEGER NOT NULL DEFAULT 0,
                owner_id TEXT,
                lease_expires_at TEXT,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                queued_at TEXT,
                processing_started_at TEXT,
                completed_at TEXT,
                failed_at TEXT,
                error_message TEXT,
                transformation_json_key TEXT,
                validation_json_key TEXT,
                deduplication_json_key TEXT
            )
            """
        )
        connection.execute(
            """
            INSERT INTO rule_selection_jobs (
                request_id, batch_id, dataset_id, r2_bucket, csv_object_key,
                callback_url, canonical_payload, status, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                "legacy-req",
                "batch-legacy",
                "legacy-dataset",
                "financial-rule-platform-dev",
                "datasets/legacy/input.csv",
                CALLBACK_URL,
                '{"batch_id":"batch-legacy"}',
                "completed",
                "2026-01-01T00:00:00+00:00",
                "2026-01-01T00:00:00+00:00",
            ),
        )
        connection.commit()
        connection.close()

        migrated_store = JobStore(str(legacy_path))
        try:
            migrated = migrated_store.get("legacy-req")
            columns = {
                row["name"]
                for row in migrated_store._connect().execute(
                    "PRAGMA table_info(rule_selection_jobs)"
                )
            }
            self.assertIn("batch_id_json", columns)
            self.assertEqual(migrated["batch_id"], "batch-legacy")
            self.assertEqual(
                migrated_store.status_payload("legacy-req")["batch_id"],
                "batch-legacy",
            )
            with self.assertRaises(JobAlreadyCompleted):
                migrated_store.complete_with_callback(
                    "legacy-req",
                    "worker-a",
                    self.successful_result(),
                )
            with self.assertRaises(JobRecordNotFound):
                migrated_store.get_callback_event("legacy-req")
        finally:
            migrated_store.close()

    def test_legacy_callback_outbox_migration_preserves_rows_and_is_repeatable(
        self,
    ) -> None:
        legacy_path = Path(self.directory.name) / "legacy-outbox.db"
        connection = sqlite3.connect(legacy_path)
        connection.execute(
            """
            CREATE TABLE rule_selection_callback_outbox (
                request_id TEXT PRIMARY KEY,
                destination_url TEXT NOT NULL,
                payload_json TEXT NOT NULL,
                status TEXT NOT NULL,
                attempt_count INTEGER NOT NULL DEFAULT 0,
                next_attempt_at TEXT,
                lease_owner TEXT,
                lease_expires_at TEXT,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                delivered_at TEXT,
                last_error TEXT
            )
            """
        )
        connection.execute(
            """
            INSERT INTO rule_selection_callback_outbox (
                request_id, destination_url, payload_json, status,
                attempt_count, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                "legacy-callback",
                CALLBACK_URL,
                "{}",
                "pending",
                0,
                "2026-01-01T00:00:00+00:00",
                "2026-01-01T00:00:00+00:00",
            ),
        )
        connection.commit()
        connection.close()

        migrated_store = JobStore(str(legacy_path))
        try:
            columns = {
                row["name"]
                for row in migrated_store._connect().execute(
                    "PRAGMA table_info(rule_selection_callback_outbox)"
                )
            }
            event = migrated_store.get_callback_event("legacy-callback")
            self.assertIn("last_attempt_at", columns)
            self.assertEqual(event["status"], "pending")
            self.assertIsNone(event["last_attempt_at"])
        finally:
            migrated_store.close()

        repeated_store = JobStore(str(legacy_path))
        try:
            event = repeated_store.get_callback_event("legacy-callback")
            self.assertEqual(event["status"], "pending")
            self.assertIsNone(event["last_attempt_at"])
        finally:
            repeated_store.close()

    @staticmethod
    def successful_result() -> dict:
        return {
            "transformation_json_key": (
                "rule-results/dataset-001/req-001/"
                "selected_transformation_rules.json"
            ),
            "validation_json_key": (
                "rule-results/dataset-001/req-001/"
                "selected_validation_rules.json"
            ),
            "deduplication_json_key": (
                "rule-results/dataset-001/req-001/"
                "selected_deduplication_rules.json"
            ),
        }

    def start_processing(self, request_id: str = "req-001") -> str:
        self.store.submit({**PAYLOAD, "request_id": request_id})
        owner_id = "worker-a"
        self.assertTrue(
            self.store.acquire_processing(request_id, owner_id, 60)
        )
        return owner_id

    def test_recovery_setting_wires_durable_submitter(self) -> None:
        with patch.dict(
            os.environ,
            {"JOB_RECOVERY_ENABLED": "true"},
            clear=False,
        ):
            from src.api import create_durable_app

            durable_app = create_durable_app()
            submitter = durable_app.state.job_submitter
            self.assertNotEqual(
                submitter.__class__.__name__,
                "UnavailableJobSubmitter",
            )

    def test_compose_passes_phase5_environment_and_host_ollama(self) -> None:
        compose_path = Path(__file__).resolve().parents[1] / "compose.yaml"
        compose = compose_path.read_text(encoding="utf-8")

        self.assertIn("env_file:", compose)
        self.assertIn("- .env", compose)
        self.assertIn("JOB_DATABASE_PATH: /app/job-state/jobs.db", compose)
        self.assertIn("REDIS_URL: redis://redis:6379/0", compose)
        self.assertIn("OLLAMA_BASE_URL: http://host.docker.internal:11434", compose)

    def test_compose_callback_dispatcher_uses_shared_job_state_volume(self) -> None:
        compose_path = Path(__file__).resolve().parents[1] / "compose.yaml"
        compose = compose_path.read_text(encoding="utf-8")

        self.assertIn("callback-dispatcher:", compose)
        self.assertIn(
            'command: ["python", "-m", "src.jobs.callback_dispatcher"]',
            compose,
        )
        self.assertIn("JOB_DATABASE_PATH: /app/job-state/jobs.db", compose)
        self.assertIn("- job-state:/app/job-state", compose)
        self.assertIn("restart: unless-stopped", compose)

    def test_execution_ownership_prevents_concurrency(self) -> None:
        submitter = DurableJobSubmitter(self.store, FakeQueue())
        submitter.submit(self.request_model())
        self.store.mark_pending_enqueue("req-001")

        self.assertTrue(
            self.store.acquire_processing("req-001", "worker-a", 60)
        )
        self.assertFalse(
            self.store.acquire_processing("req-001", "worker-b", 60)
        )

    def test_missing_database_parent_directory_is_created(self) -> None:
        nested_path = Path(self.directory.name) / "new-state" / "jobs.db"
        store = JobStore(str(nested_path))
        try:
            store.ping()
            self.assertTrue(nested_path.parent.is_dir())
            self.assertTrue(nested_path.is_file())
        finally:
            store.close()

    def test_database_path_under_file_raises_database_error(self) -> None:
        blocking_file = Path(self.directory.name) / "not-a-directory"
        blocking_file.write_text("occupied", encoding="utf-8")

        with self.assertRaises(JobDatabaseError):
            JobStore(str(blocking_file / "jobs.db"))

    def test_worker_success_persists_three_output_keys(self) -> None:
        submitter = DurableJobSubmitter(self.store, FakeQueue())
        submitter.submit(self.request_model())
        self.store.mark_pending_enqueue("req-001")

        async def fake_process(**kwargs):
            return {
                "transformation_json_key": (
                    "rule-results/dataset-001/req-001/"
                    "selected_transformation_rules.json"
                ),
                "validation_json_key": (
                    "rule-results/dataset-001/req-001/"
                    "selected_validation_rules.json"
                ),
                "deduplication_json_key": (
                    "rule-results/dataset-001/req-001/"
                    "selected_deduplication_rules.json"
                ),
            }

        with patch(
            "src.jobs.rq_worker.process_r2_dataset",
            new=fake_process,
        ):
            from src.jobs.rq_worker import process_request

            result = process_request("req-001")

        self.assertEqual(result["status"], "completed")
        record = self.store.get("req-001")
        self.assertEqual(
            record["transformation_json_key"],
            "rule-results/dataset-001/req-001/"
            "selected_transformation_rules.json",
        )
        callback_event = self.store.get_callback_event("req-001")
        self.assertEqual(callback_event["destination_url"], CALLBACK_URL)
        self.assertEqual(callback_event["status"], "pending")
        self.assertEqual(callback_event["attempt_count"], 0)
        self.assertEqual(
            json.loads(callback_event["payload_json"]),
            {
                "request_id": "req-001",
                "batch_id": 24,
                "dataset_id": "dataset-001",
                "selected_rules": {
                    "transformation": (
                        "rule-results/dataset-001/req-001/"
                        "selected_transformation_rules.json"
                    ),
                    "validation": (
                        "rule-results/dataset-001/req-001/"
                        "selected_validation_rules.json"
                    ),
                    "deduplication": (
                        "rule-results/dataset-001/req-001/"
                        "selected_deduplication_rules.json"
                    ),
                },
            },
        )

    def test_completion_and_outbox_insert_roll_back_together(self) -> None:
        owner_id = self.start_processing()
        self.store._connect().execute(
            """
            CREATE TRIGGER reject_callback_outbox_insert
            BEFORE INSERT ON rule_selection_callback_outbox
            BEGIN
                SELECT RAISE(ABORT, 'simulated outbox insert failure');
            END
            """
        )
        self.store._connect().commit()

        with self.assertRaises(JobDatabaseError):
            self.store.complete_with_callback(
                "req-001",
                owner_id,
                self.successful_result(),
            )

        job = self.store.get("req-001")
        self.assertEqual(job["status"], "processing")
        self.assertIsNone(job["transformation_json_key"])
        with self.assertRaises(JobRecordNotFound):
            self.store.get_callback_event("req-001")

    def test_duplicate_completion_is_idempotent(self) -> None:
        owner_id = self.start_processing()
        result = self.successful_result()

        first = self.store.complete_with_callback("req-001", owner_id, result)
        second = self.store.complete_with_callback("req-001", owner_id, result)
        count = self.store._connect().execute(
            "SELECT COUNT(*) FROM rule_selection_callback_outbox"
        ).fetchone()[0]

        self.assertEqual(first["request_id"], second["request_id"])
        self.assertEqual(first["payload_json"], second["payload_json"])
        self.assertEqual(count, 1)

    def test_outbox_persists_across_job_store_restart(self) -> None:
        owner_id = self.start_processing()
        self.store.complete_with_callback(
            "req-001",
            owner_id,
            self.successful_result(),
        )
        database_path = self.store.database_path
        self.store.close()

        restarted_store = JobStore(database_path)
        try:
            event = restarted_store.get_callback_event("req-001")
            self.assertEqual(event["status"], "pending")
            self.assertEqual(
                json.loads(event["payload_json"])["batch_id"],
                24,
            )
        finally:
            restarted_store.close()

    def test_missing_output_key_does_not_complete_or_enqueue(self) -> None:
        owner_id = self.start_processing()
        result = self.successful_result()
        del result["validation_json_key"]

        with self.assertRaises(JobDatabaseError):
            self.store.complete_with_callback("req-001", owner_id, result)

        job = self.store.get("req-001")
        self.assertEqual(job["status"], "processing")
        self.assertIsNone(job["transformation_json_key"])
        with self.assertRaises(JobRecordNotFound):
            self.store.get_callback_event("req-001")

    def test_worker_failure_is_sanitized_and_bounded(self) -> None:
        submitter = DurableJobSubmitter(self.store, FakeQueue())
        submitter.submit(self.request_model())
        self.store.mark_pending_enqueue("req-001")

        async def fake_process(**kwargs):
            raise RuntimeError("secret=DO-NOT-STORE")

        with patch.dict(os.environ, {"RQ_MAX_RETRIES": "1"}), patch(
            "src.jobs.rq_worker.process_r2_dataset",
            new=fake_process,
        ):
            from src.jobs.rq_worker import process_request

            with self.assertRaises(RuntimeError):
                process_request("req-001")

        record = self.store.get("req-001")
        self.assertEqual(record["status"], "failed")
        self.assertEqual(record["error_message"], "Processing failed with RuntimeError")
        self.assertNotIn("DO-NOT-STORE", record["error_message"])


if __name__ == "__main__":
    unittest.main()
