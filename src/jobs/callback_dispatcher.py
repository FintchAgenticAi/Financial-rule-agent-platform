import json
import logging
import math
import os
import random
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Callable
from uuid import uuid4

from src.jobs.database import JobDatabaseError, JobStore
from src.services.dpm_callback import (
    CallbackDeliveryResult,
    DeliveryOutcome,
    DPMCallbackClient,
)


_LOGGER = logging.getLogger(__name__)
_MIN_LEASE_SECONDS = 15


class CallbackDispatcherConfigurationError(RuntimeError):
    pass


@dataclass(frozen=True)
class CallbackDispatcherConfig:
    poll_interval_seconds: int = 5
    lease_seconds: int = 30
    max_attempts: int = 10
    retry_base_seconds: int = 5
    retry_max_delay_seconds: int = 900
    batch_size: int = 20

    def __post_init__(self) -> None:
        positive_values = {
            "poll_interval_seconds": self.poll_interval_seconds,
            "max_attempts": self.max_attempts,
            "retry_base_seconds": self.retry_base_seconds,
            "retry_max_delay_seconds": self.retry_max_delay_seconds,
            "batch_size": self.batch_size,
        }
        for name, value in positive_values.items():
            if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
                raise ValueError(f"{name} must be a positive integer.")
        if (
            isinstance(self.lease_seconds, bool)
            or not isinstance(self.lease_seconds, int)
            or self.lease_seconds < _MIN_LEASE_SECONDS
        ):
            raise ValueError(
                f"lease_seconds must be at least {_MIN_LEASE_SECONDS}."
            )
        if self.retry_max_delay_seconds < self.retry_base_seconds:
            raise ValueError(
                "retry_max_delay_seconds must be at least retry_base_seconds."
            )

    @classmethod
    def from_environment(cls) -> "CallbackDispatcherConfig":
        defaults = {
            "CALLBACK_DISPATCH_INTERVAL_SECONDS": 5,
            "CALLBACK_DISPATCH_LEASE_SECONDS": 30,
            "CALLBACK_MAX_ATTEMPTS": 10,
            "CALLBACK_RETRY_BASE_SECONDS": 5,
            "CALLBACK_RETRY_MAX_DELAY_SECONDS": 900,
            "CALLBACK_DISPATCH_BATCH_SIZE": 20,
        }
        values: dict[str, int] = {}
        for environment_name, default in defaults.items():
            raw_value = os.environ.get(environment_name, str(default)).strip()
            try:
                values[environment_name] = int(raw_value)
            except ValueError as error:
                raise CallbackDispatcherConfigurationError(
                    f"{environment_name} must be an integer."
                ) from error
        try:
            return cls(
                poll_interval_seconds=values[
                    "CALLBACK_DISPATCH_INTERVAL_SECONDS"
                ],
                lease_seconds=values["CALLBACK_DISPATCH_LEASE_SECONDS"],
                max_attempts=values["CALLBACK_MAX_ATTEMPTS"],
                retry_base_seconds=values["CALLBACK_RETRY_BASE_SECONDS"],
                retry_max_delay_seconds=values[
                    "CALLBACK_RETRY_MAX_DELAY_SECONDS"
                ],
                batch_size=values["CALLBACK_DISPATCH_BATCH_SIZE"],
            )
        except ValueError as error:
            raise CallbackDispatcherConfigurationError(
                "Callback dispatcher settings are invalid."
            ) from error


class CallbackDispatcher:
    def __init__(
        self,
        store: JobStore,
        client: DPMCallbackClient,
        config: CallbackDispatcherConfig | None = None,
        *,
        clock: Callable[[], datetime] | None = None,
        jitter: Callable[[float, float], float] | None = None,
    ) -> None:
        self.store = store
        self.client = client
        self.config = config or CallbackDispatcherConfig.from_environment()
        self.clock = clock or (lambda: datetime.now(timezone.utc))
        self.jitter = jitter or random.uniform

    def dispatch_once(self) -> int:
        configuration_error = self.client.validate_configuration()
        if configuration_error is not None:
            raise CallbackDispatcherConfigurationError(
                "DPM callback configuration is invalid; outbox events were not claimed."
            )

        processed = 0
        for _ in range(self.config.batch_size):
            claim_token = str(uuid4())
            claimed_at = self.clock()
            event = self.store.claim_callback_event(
                claim_token,
                self.config.lease_seconds,
                self.config.max_attempts,
                now=claimed_at,
            )
            if event is None:
                break

            try:
                payload = json.loads(event["payload_json"])
            except (TypeError, json.JSONDecodeError):
                result = CallbackDeliveryResult(
                    outcome=DeliveryOutcome.INVALID_PAYLOAD,
                    error="Stored callback payload is invalid.",
                )
            else:
                result = self.client.deliver(
                    event["destination_url"],
                    payload,
                )

            status, next_attempt_at, safe_error = self._delivery_transition(
                result,
                int(event["attempt_count"]),
                self.clock(),
            )
            finalized = self.store.finish_callback_attempt(
                event["request_id"],
                claim_token,
                status,
                next_attempt_at=next_attempt_at,
                last_error=safe_error,
                now=self.clock(),
            )
            if not finalized:
                _LOGGER.info(
                    "Callback attempt result ignored because its lease was superseded."
                )
            elif status == "retry_wait":
                _LOGGER.warning(
                    "DPM callback delivery will retry; outcome=%s.",
                    result.outcome.value,
                )
            elif status == "terminal_failure":
                _LOGGER.error(
                    "DPM callback requires manual review; outcome=%s.",
                    result.outcome.value,
                )
            processed += 1
        return processed

    def _delivery_transition(
        self,
        result: CallbackDeliveryResult,
        attempt_count: int,
        now: datetime,
    ) -> tuple[str, datetime | None, str | None]:
        if result.outcome == DeliveryOutcome.PROVISIONAL_SUCCESS:
            return "delivered", None, None

        safe_error = self._safe_error(result)
        if not result.retryable:
            return "terminal_failure", None, safe_error
        if attempt_count >= self.config.max_attempts:
            return "terminal_failure", None, safe_error
        return (
            "retry_wait",
            now + timedelta(seconds=self._retry_delay(result, attempt_count)),
            safe_error,
        )

    def _retry_delay(
        self,
        result: CallbackDeliveryResult,
        attempt_count: int,
    ) -> int:
        exponent = min(max(attempt_count - 1, 0), 60)
        exponential_cap = min(
            self.config.retry_max_delay_seconds,
            self.config.retry_base_seconds * (2**exponent),
        )
        jittered = self.jitter(0.0, float(exponential_cap))
        if not math.isfinite(jittered):
            jittered = float(exponential_cap)
        delay = min(max(jittered, 0.0), float(exponential_cap))
        retry_after = result.retry_after_seconds
        if retry_after is not None and math.isfinite(retry_after):
            delay = max(
                delay,
                min(max(retry_after, 0.0), self.config.retry_max_delay_seconds),
            )
        return min(
            self.config.retry_max_delay_seconds,
            max(1, math.ceil(delay)),
        )

    @staticmethod
    def _safe_error(result: CallbackDeliveryResult) -> str:
        if result.http_status is not None:
            return f"Callback outcome {result.outcome.value}; HTTP {result.http_status}."
        return f"Callback outcome {result.outcome.value}."


def run_callback_dispatcher() -> None:
    config = CallbackDispatcherConfig.from_environment()
    client = DPMCallbackClient()
    configuration_error = client.validate_configuration()
    if configuration_error is not None:
        client.close()
        raise CallbackDispatcherConfigurationError(
            "DPM callback configuration is invalid; outbox events were not claimed."
        )

    store = JobStore()
    dispatcher = CallbackDispatcher(store, client, config)
    try:
        while True:
            dispatcher.dispatch_once()
            time.sleep(config.poll_interval_seconds)
    finally:
        client.close()
        store.close()


if __name__ == "__main__":
    try:
        run_callback_dispatcher()
    except (CallbackDispatcherConfigurationError, JobDatabaseError) as error:
        _LOGGER.error("Callback dispatcher stopped safely: %s", error)
        raise SystemExit(1) from None
