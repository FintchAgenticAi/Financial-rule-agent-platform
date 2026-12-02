import asyncio
import hmac
import json
import logging
import os
import sqlite3
import threading
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Literal

from fastapi import Depends, FastAPI, HTTPException, Query, status
from fastapi.responses import JSONResponse
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import BaseModel, ConfigDict, Field, StrictInt, StrictStr, field_validator


_LOGGER = logging.getLogger(__name__)
_TOKEN_ENV = "DPM_RULE_SELECTION_CALLBACK_TOKEN"
_DATABASE_PATH_ENV = "DPM_MOCK_DATABASE_PATH"
_TIMEOUT_SECONDS_ENV = "DPM_MOCK_TIMEOUT_SECONDS"
_CALLBACK_PATH = "/api/v1/rule-selection-results"


class DPMMockConfigurationError(RuntimeError):
    pass


class DPMMockStoreError(RuntimeError):
    pass


class MockCallbackConflict(RuntimeError):
    pass


@dataclass(frozen=True)
class DPMMockSettings:
    token: str
    database_path: str
    timeout_seconds: float = 12.0

    def __post_init__(self) -> None:
        if (
            not self.token
            or any(
                character.isspace()
                or ord(character) < 33
                or ord(character) > 126
                for character in self.token
            )
            or self.token.lower().startswith(("replace-with", "your_"))
        ):
            raise DPMMockConfigurationError(
                "A development-only DPM mock Bearer token must be configured."
            )
        if not self.database_path.strip():
            raise DPMMockConfigurationError(
                "A DPM mock database path must be configured."
            )
        if not 0 < self.timeout_seconds <= 60:
            raise DPMMockConfigurationError(
                "DPM mock timeout simulation must be between 0 and 60 seconds."
            )

    @classmethod
    def from_environment(cls) -> "DPMMockSettings":
        raw_timeout = os.environ.get(_TIMEOUT_SECONDS_ENV, "12")
        try:
            timeout_seconds = float(raw_timeout)
        except ValueError as error:
            raise DPMMockConfigurationError(
                "DPM mock timeout configuration is invalid."
            ) from error
        return cls(
            token=os.environ.get(_TOKEN_ENV, ""),
            database_path=os.environ.get(
                _DATABASE_PATH_ENV,
                "devtools/state/received-callbacks.sqlite",
            ),
            timeout_seconds=timeout_seconds,
        )


class SelectedRules(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    transformation: StrictStr = Field(min_length=1)
    validation: StrictStr = Field(min_length=1)
    deduplication: StrictStr = Field(min_length=1)

    @field_validator("transformation", "validation", "deduplication")
    @classmethod
    def reject_blank_references(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("rule references must not be blank")
        return value


class RuleSelectionResult(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    request_id: StrictStr = Field(min_length=1)
    batch_id: StrictInt
    dataset_id: StrictStr = Field(min_length=1)
    selected_rules: SelectedRules

    @field_validator("request_id", "dataset_id")
    @classmethod
    def reject_blank_identifiers(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("identifiers must not be blank")
        return value


FailureMode = Literal["none", "http_500", "http_429", "http_422", "timeout"]


class FailureModeRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    mode: FailureMode
    count: int = Field(default=1, ge=1, le=100)
    timeout_seconds: float | None = Field(default=None, gt=0, le=60)


class FailureController:
    def __init__(self, default_timeout_seconds: float) -> None:
        self._lock = threading.Lock()
        self._mode: FailureMode = "none"
        self._remaining = 0
        self._default_timeout_seconds = default_timeout_seconds
        self._timeout_seconds = default_timeout_seconds

    def configure(self, configuration: FailureModeRequest) -> None:
        with self._lock:
            self._mode = configuration.mode
            self._remaining = (
                configuration.count if configuration.mode != "none" else 0
            )
            self._timeout_seconds = (
                configuration.timeout_seconds
                if configuration.timeout_seconds is not None
                else self._default_timeout_seconds
            )

    def consume(self) -> tuple[FailureMode, float] | None:
        with self._lock:
            if self._remaining == 0:
                return None
            self._remaining -= 1
            return self._mode, self._timeout_seconds


class DPMMockCallbackStore:
    def __init__(self, database_path: str) -> None:
        try:
            path = Path(database_path).expanduser()
            if not path.is_absolute():
                path = path.resolve()
            path.parent.mkdir(parents=True, exist_ok=True)
            self.database_path = str(path)
            with closing(self._connect()) as connection:
                connection.execute("PRAGMA journal_mode = WAL")
                connection.execute(
                    """
                    CREATE TABLE IF NOT EXISTS received_callbacks (
                        request_id TEXT PRIMARY KEY,
                        payload_json TEXT NOT NULL,
                        response_json TEXT NOT NULL,
                        received_at TEXT NOT NULL
                    )
                    """
                )
                connection.commit()
        except (OSError, sqlite3.Error, ValueError) as error:
            raise DPMMockStoreError(
                "The development mock callback store is unavailable."
            ) from error

    def _connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(self.database_path, timeout=10)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA busy_timeout = 10000")
        return connection

    def ping(self) -> None:
        try:
            with closing(self._connect()) as connection:
                connection.execute("SELECT 1").fetchone()
        except sqlite3.Error as error:
            raise DPMMockStoreError(
                "The development mock callback store is unavailable."
            ) from error

    def receive(
        self,
        payload: dict[str, object],
    ) -> dict[str, object]:
        canonical_payload = json.dumps(
            payload,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
        )
        connection: sqlite3.Connection | None = None
        try:
            connection = self._connect()
            connection.execute("BEGIN IMMEDIATE")
            existing = connection.execute(
                """
                SELECT payload_json, response_json
                FROM received_callbacks
                WHERE request_id = ?
                """,
                (payload["request_id"],),
            ).fetchone()
            if existing is not None:
                if existing["payload_json"] != canonical_payload:
                    raise MockCallbackConflict(
                        "request_id already exists with a different payload"
                    )
                response = json.loads(existing["response_json"])
                connection.commit()
                return response

            response = {
                "status": "accepted",
                "request_id": payload["request_id"],
                "message": "Provisional acceptance from the development DPM mock.",
            }
            received_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
            connection.execute(
                """
                INSERT INTO received_callbacks (
                    request_id, payload_json, response_json, received_at
                ) VALUES (?, ?, ?, ?)
                """,
                (
                    payload["request_id"],
                    canonical_payload,
                    json.dumps(
                        response,
                        sort_keys=True,
                        separators=(",", ":"),
                    ),
                    received_at,
                ),
            )
            connection.commit()
            return response
        except MockCallbackConflict:
            if connection is not None:
                connection.rollback()
            raise
        except (sqlite3.Error, json.JSONDecodeError, TypeError) as error:
            if connection is not None:
                connection.rollback()
            raise DPMMockStoreError(
                "The development mock callback store is unavailable."
            ) from error
        finally:
            if connection is not None:
                connection.close()

    def list_received(self, limit: int) -> list[dict[str, object]]:
        try:
            with closing(self._connect()) as connection:
                rows = connection.execute(
                    """
                    SELECT request_id, payload_json, received_at
                    FROM received_callbacks
                    ORDER BY received_at DESC, request_id
                    LIMIT ?
                    """,
                    (limit,),
                ).fetchall()
            return [
                {
                    "request_id": row["request_id"],
                    "payload": json.loads(row["payload_json"]),
                    "received_at": row["received_at"],
                }
                for row in rows
            ]
        except (sqlite3.Error, json.JSONDecodeError) as error:
            raise DPMMockStoreError(
                "The development mock callback store is unavailable."
            ) from error


def create_app(settings: DPMMockSettings | None = None) -> FastAPI:
    configured = settings or DPMMockSettings.from_environment()
    store = DPMMockCallbackStore(configured.database_path)
    failure_controller = FailureController(configured.timeout_seconds)
    security = HTTPBearer(auto_error=False)
    app = FastAPI(
        title="Development-only DPM API 02 Mock",
        version="0.1.0",
        docs_url=None,
        redoc_url=None,
        openapi_url=None,
    )
    app.state.callback_store = store
    app.state.failure_controller = failure_controller

    def authenticate(
        credentials: HTTPAuthorizationCredentials | None = Depends(security),
    ) -> None:
        if (
            credentials is None
            or credentials.scheme.lower() != "bearer"
            or not hmac.compare_digest(credentials.credentials, configured.token)
        ):
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Invalid bearer token",
                headers={"WWW-Authenticate": "Bearer"},
            )

    @app.get("/health")
    def health() -> dict[str, str]:
        try:
            store.ping()
        except DPMMockStoreError:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="Mock callback storage is unavailable",
            ) from None
        return {"status": "ok"}

    @app.post(
        _CALLBACK_PATH,
        status_code=status.HTTP_202_ACCEPTED,
        dependencies=[Depends(authenticate)],
    )
    async def receive_callback(
        callback: RuleSelectionResult,
    ) -> JSONResponse:
        failure = failure_controller.consume()
        if failure is not None:
            mode, timeout_seconds = failure
            simulated_responses = {
                "http_500": (
                    500,
                    "Simulated mock DPM HTTP 500 response.",
                    None,
                ),
                "http_429": (
                    429,
                    "Simulated mock DPM HTTP 429 response.",
                    {"Retry-After": "1"},
                ),
                "http_422": (
                    422,
                    "Simulated mock DPM HTTP 422 response.",
                    None,
                ),
            }
            if mode in simulated_responses:
                response_status, detail, headers = simulated_responses[mode]
                return JSONResponse(
                    status_code=response_status,
                    content={"detail": detail},
                    headers=headers,
                )
            if mode == "timeout":
                await asyncio.sleep(timeout_seconds)

        payload = callback.model_dump(mode="json")
        try:
            response = store.receive(payload)
        except MockCallbackConflict as error:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=str(error),
            ) from error
        except DPMMockStoreError:
            _LOGGER.error("Mock DPM callback persistence failed.")
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="Mock callback storage is unavailable",
            ) from None
        return JSONResponse(
            status_code=status.HTTP_202_ACCEPTED,
            content=response,
        )

    @app.get(
        "/__dev/callbacks",
        dependencies=[Depends(authenticate)],
    )
    def inspect_callbacks(
        limit: int = Query(default=100, ge=1, le=500),
    ) -> dict[str, list[dict[str, object]]]:
        try:
            return {"callbacks": store.list_received(limit)}
        except DPMMockStoreError:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="Mock callback storage is unavailable",
            ) from None

    @app.post(
        "/__dev/failure-mode",
        dependencies=[Depends(authenticate)],
    )
    def configure_failure_mode(
        configuration: FailureModeRequest,
    ) -> dict[str, object]:
        failure_controller.configure(configuration)
        return {
            "mode": configuration.mode,
            "remaining": (
                configuration.count if configuration.mode != "none" else 0
            ),
            "timeout_seconds": (
                configuration.timeout_seconds
                if configuration.timeout_seconds is not None
                else configured.timeout_seconds
            ),
        }

    return app


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(
        "devtools.dpm_mock:create_app",
        factory=True,
        host="127.0.0.1",
        port=8002,
    )
