
import json
import hashlib
import threading
import time


class IdempotencyConflictError(Exception):
    pass


class IdempotencyTimeoutError(Exception):
    pass


class IdempotencyHandler:

    def __init__(self):
        self._records = {}
        self._lock = threading.RLock()
        self._condition = threading.Condition(self._lock)

    def _generate_fingerprint(self, payload):

        serialized = json.dumps(
            payload,
            sort_keys=True,
            default=str
        )

        return hashlib.sha256(
            serialized.encode("utf-8")
        ).hexdigest()

    def execute(
        self,
        idempotency_key,
        payload,
        operation,
        wait_timeout=30
    ):

        if not idempotency_key:
            raise ValueError("Idempotency key is required")

        fingerprint = self._generate_fingerprint(payload)
        deadline = time.monotonic() + wait_timeout

        with self._condition:

            while True:

                record = self._records.get(idempotency_key)

                if record is None:

                    self._records[idempotency_key] = {
                        "status": "PROCESSING",
                        "fingerprint": fingerprint
                    }

                    break

                if record["fingerprint"] != fingerprint:
                    raise IdempotencyConflictError(
                        "Same key used with different payload"
                    )

                if record["status"] == "COMPLETED":
                    return record["result"]

                remaining = deadline - time.monotonic()

                if remaining <= 0:
                    raise IdempotencyTimeoutError(
                        "Waiting for original request timed out"
                    )

                self._condition.wait(remaining)

        try:
            result = operation()

            with self._condition:

                self._records[idempotency_key] = {
                    "status": "COMPLETED",
                    "fingerprint": fingerprint,
                    "result": result
                }

                self._condition.notify_all()

            return result

        except Exception:

            with self._condition:

                self._records.pop(idempotency_key, None)

                self._condition.notify_all()

            raise
