"""
Optimistic Concurrency Control (OCC) balance update and double-entry posting
for the PayScale / HTTPE transaction engine (PostgreSQL + Citus, ap-south-1).

Pairs OCC version checks on `accounts` with:
  - Monotonic fencing tokens (for distributed lock / lease-guarded paths)
  - Idempotency key deduplication
  - Atomic ledger_entries + transaction_events (Transactional Outbox) inserts
  - Bounded jittered retries on version/serialization conflicts
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
import hashlib
import random
import time
from typing import Callable, Optional, Protocol


class TxnStatus(str, Enum):
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    COMPENSATED = "COMPENSATED"


class ErrorCode(str, Enum):
    IDEMPOTENT_REPLAY = "IDEMPOTENT_REPLAY"
    INSUFFICIENT_FUNDS = "INSUFFICIENT_FUNDS"
    ACCOUNT_INACTIVE = "ACCOUNT_INACTIVE"
    OCC_CONFLICT_EXHAUSTED = "OCC_CONFLICT_EXHAUSTED"
    STALE_FENCING_TOKEN = "STALE_FENCING_TOKEN"
    DAILY_LIMIT_EXCEEDED = "DAILY_LIMIT_EXCEEDED"


@dataclass(frozen=True)
class AccountRecord:
    account_id: str
    status: str
    balance_minor: int
    reserved_minor: int
    daily_limit_minor: int
    version: int
    fencing_token: int


@dataclass(frozen=True)
class TransferRequest:
    transaction_id: str
    idempotency_key: str
    payer_account_id: str
    payee_account_id: str
    amount_minor: int
    currency: str = "INR"
    fencing_token: Optional[int] = None


@dataclass(frozen=True)
class TransferResult:
    ok: bool
    status: TxnStatus
    code: str
    payer_version_after: Optional[int] = None
    payee_version_after: Optional[int] = None
    error: Optional[ErrorCode] = None


class LedgerStore(Protocol):
    def begin_tx(self, isolation_level: str) -> "TxContext": ...
    def get_account(self, tx: "TxContext", account_id: str) -> AccountRecord: ...
    def get_daily_debit_sum_minor(self, tx: "TxContext", account_id: str, created_at_iso: str) -> int: ...
    def cas_update_account(
        self,
        tx: "TxContext",
        account_id: str,
        expected_version: int,
        new_version: int,
        delta_balance_minor: int,
        min_required_balance_minor: int,
        expected_fencing_token: Optional[int],
    ) -> int: ...
    def insert_transaction_if_absent(self, tx: "TxContext", req: TransferRequest, status: TxnStatus) -> bool: ...
    def insert_ledger_entry(
        self,
        tx: "TxContext",
        entry_id: str,
        transaction_id: str,
        account_id: str,
        side: str,  # "DEBIT" | "CREDIT"
        amount_minor: int,
        balance_after_minor: int,
        entry_hash: str,
    ) -> None: ...
    def insert_outbox_event(
        self,
        tx: "TxContext",
        event_id: str,
        aggregate_id: str,
        event_type: str,
        partition_key: str,
        payload: dict,
    ) -> None: ...


class TxContext(Protocol):
    def commit(self) -> None: ...
    def rollback(self) -> None: ...


def compute_entry_hash(transaction_id: str, account_id: str, side: str, amount_minor: int, balance_after: int) -> str:
    raw = f"{transaction_id}:{account_id}:{side}:{amount_minor}:{balance_after}".encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def occ_transfer_with_retries(
    store: LedgerStore,
    req: TransferRequest,
    *,
    max_retries: int = 3,
    base_backoff_ms: float = 2.0,
    max_backoff_ms: float = 12.0,
    clock_ms: Callable[[], float] = lambda: time.monotonic() * 1000.0,
    sleep_s: Callable[[float], None] = time.sleep,
) -> TransferResult:
    """
    Executes a P2P/account transfer using Optimistic Concurrency Control (OCC).

    Concurrency & correctness properties:
      1. Atomic check-and-set (CAS) on `accounts.version` prevents lost updates and double-spend.
      2. Optional monotonic `fencing_token` rejects delayed writes from expired lock holders.
      3. Double-entry `ledger_entries` + `transaction_events` outbox rows commit in one TX.
      4. Retry loop uses bounded exponential backoff + full jitter to avoid thundering herds.
    """
    if req.amount_minor <= 0:
        raise ValueError("amount_minor must be positive")
    if req.payer_account_id == req.payee_account_id:
        raise ValueError("payer and payee accounts must differ")

    attempt = 0
    while True:
        tx = store.begin_tx(isolation_level="REPEATABLE READ")
        try:
            # 1. Idempotency guard at DB boundary (complements Redis 24h TTL gate)
            is_new = store.insert_transaction_if_absent(tx, req, TxnStatus.COMPLETED)
            if not is_new:
                tx.rollback()
                return TransferResult(
                    ok=True,
                    status=TxnStatus.COMPLETED,
                    code=ErrorCode.IDEMPOTENT_REPLAY.value,
                )

            # 2. Read current snapshots (no pessimistic row lock held during app logic)
            payer = store.get_account(tx, req.payer_account_id)
            payee = store.get_account(tx, req.payee_account_id)

            if payer.status != "ACTIVE" or payee.status != "ACTIVE":
                tx.rollback()
                return TransferResult(
                    ok=False,
                    status=TxnStatus.FAILED,
                    code=ErrorCode.ACCOUNT_INACTIVE.value,
                    error=ErrorCode.ACCOUNT_INACTIVE,
                )

            # 3. Fencing token check (if lease/lock-protected path is active)
            if req.fencing_token is not None and req.fencing_token < payer.fencing_token:
                tx.rollback()
                return TransferResult(
                    ok=False,
                    status=TxnStatus.FAILED,
                    code=ErrorCode.STALE_FENCING_TOKEN.value,
                    error=ErrorCode.STALE_FENCING_TOKEN,
                )

            # 4. Available balance & daily limit check
            available_minor = payer.balance_minor - payer.reserved_minor
            if available_minor < req.amount_minor:
                tx.rollback()
                return TransferResult(
                    ok=False,
                    status=TxnStatus.FAILED,
                    code=ErrorCode.INSUFFICIENT_FUNDS.value,
                    error=ErrorCode.INSUFFICIENT_FUNDS,
                )

            daily_spent = store.get_daily_debit_sum_minor(tx, payer.account_id, "2026-12-21T00:00:00Z")
            if daily_spent + req.amount_minor > payer.daily_limit_minor:
                tx.rollback()
                return TransferResult(
                    ok=False,
                    status=TxnStatus.FAILED,
                    code=ErrorCode.DAILY_LIMIT_EXCEEDED.value,
                    error=ErrorCode.DAILY_LIMIT_EXCEEDED,
                )

            # 5. OCC CAS debit on payer (fails with 0 rows if version changed or balance dropped)
            payer_next_version = payer.version + 1
            payer_rows = store.cas_update_account(
                tx=tx,
                account_id=payer.account_id,
                expected_version=payer.version,
                new_version=payer_next_version,
                delta_balance_minor=-req.amount_minor,
                min_required_balance_minor=req.amount_minor + payer.reserved_minor,
                expected_fencing_token=req.fencing_token,
            )
            if payer_rows != 1:
                raise OccConflictError(f"Payer OCC conflict on {payer.account_id} v={payer.version}")

            # 6. OCC CAS credit on payee
            payee_next_version = payee.version + 1
            payee_rows = store.cas_update_account(
                tx=tx,
                account_id=payee.account_id,
                expected_version=payee.version,
                new_version=payee_next_version,
                delta_balance_minor=req.amount_minor,
                min_required_balance_minor=0,
                expected_fencing_token=None,
            )
            if payee_rows != 1:
                raise OccConflictError(f"Payee OCC conflict on {payee.account_id} v={payee.version}")

            # 7. Append immutable double-entry ledger records (conservation: -amt + amt = 0)
            payer_balance_after = payer.balance_minor - req.amount_minor
            payee_balance_after = payee.balance_minor + req.amount_minor

            store.insert_ledger_entry(
                tx=tx,
                entry_id=f"{req.transaction_id}:dr",
                transaction_id=req.transaction_id,
                account_id=payer.account_id,
                side="DEBIT",
                amount_minor=req.amount_minor,
                balance_after_minor=payer_balance_after,
                entry_hash=compute_entry_hash(
                    req.transaction_id, payer.account_id, "DEBIT", req.amount_minor, payer_balance_after
                ),
            )
            store.insert_ledger_entry(
                tx=tx,
                entry_id=f"{req.transaction_id}:cr",
                transaction_id=req.transaction_id,
                account_id=payee.account_id,
                side="CREDIT",
                amount_minor=req.amount_minor,
                balance_after_minor=payee_balance_after,
                entry_hash=compute_entry_hash(
                    req.transaction_id, payee.account_id, "CREDIT", req.amount_minor, payee_balance_after
                ),
            )

            # 8. Transactional Outbox row for Debezium CDC -> Kafka (`payment.completed`)
            store.insert_outbox_event(
                tx=tx,
                event_id=f"evt-{req.transaction_id}",
                aggregate_id=req.transaction_id,
                event_type="payment.completed",
                partition_key=payer.account_id,
                payload={
                    "transaction_id": req.transaction_id,
                    "payer_account_id": payer.account_id,
                    "payee_account_id": payee.account_id,
                    "amount_minor": req.amount_minor,
                    "currency": req.currency,
                    "payer_version": payer_next_version,
                    "payee_version": payee_next_version,
                },
            )

            tx.commit()
            return TransferResult(
                ok=True,
                status=TxnStatus.COMPLETED,
                code="COMMITTED",
                payer_version_after=payer_next_version,
                payee_version_after=payee_next_version,
            )

        except (OccConflictError, SerializationFailureError):
            tx.rollback()
            if attempt >= max_retries:
                return TransferResult(
                    ok=False,
                    status=TxnStatus.FAILED,
                    code=ErrorCode.OCC_CONFLICT_EXHAUSTED.value,
                    error=ErrorCode.OCC_CONFLICT_EXHAUSTED,
                )
            exp_ms = min(max_backoff_ms, base_backoff_ms * (2 ** attempt))
            jitter_ms = random.uniform(0.0, exp_ms)
            attempt += 1
            _ = clock_ms()
            sleep_s(jitter_ms / 1000.0)
        except Exception:
            tx.rollback()
            raise


class OccConflictError(RuntimeError):
    """Raised when compare-and-set version check fails (0 rows updated)."""


class SerializationFailureError(RuntimeError):
    """Raised on PostgreSQL/Citus SQLSTATE 40001 / 40P01 deadlock or serialization abort."""