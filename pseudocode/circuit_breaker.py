
import time
import threading
from enum import Enum


class CircuitState(Enum):
    CLOSED = "CLOSED"
    OPEN = "OPEN"
    HALF_OPEN = "HALF_OPEN"


class CircuitOpenError(Exception):
    pass


class CircuitBreaker:

    def __init__(
        self,
        failure_threshold=3,
        recovery_timeout=10
    ):
        self.failure_threshold = failure_threshold
        self.recovery_timeout = recovery_timeout

        self.failure_count = 0
        self.last_failure_time = 0

        self.state = CircuitState.CLOSED
        self._lock = threading.Lock()
        self._probe_in_progress = False

    def _allow_request(self):

        with self._lock:

            if self.state == CircuitState.OPEN:

                if (
                    time.monotonic() - self.last_failure_time
                    >= self.recovery_timeout
                ):
                    self.state = CircuitState.HALF_OPEN
                else:
                    raise CircuitOpenError(
                        "Circuit breaker is OPEN"
                    )

            if self.state == CircuitState.HALF_OPEN:

                if self._probe_in_progress:
                    raise CircuitOpenError(
                        "Recovery test already in progress"
                    )

                self._probe_in_progress = True

    def _record_success(self):

        with self._lock:
            self.failure_count = 0
            self.state = CircuitState.CLOSED
            self._probe_in_progress = False

    def _record_failure(self):

        with self._lock:

            self.failure_count += 1
            self.last_failure_time = time.monotonic()

            self._probe_in_progress = False

            if (
                self.failure_count >= self.failure_threshold
                or self.state == CircuitState.HALF_OPEN
            ):
                self.state = CircuitState.OPEN

    def call(self, function, *args, **kwargs):

        self._allow_request()

        try:
            result = function(*args, **kwargs)

            self._record_success()

            return result

        except Exception:
            self._record_failure()
            raise
