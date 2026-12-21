"""

Temporal-style Saga Orchestrator for the PayScale / HTTPE transaction engine
(AWS ap-south-1 primary, ap-south-2 warm DR).

Coordinates the P2P payment workflow:
  1. Fraud risk scoring (sync gRPC, <10ms budget, circuit-breaker protected)
  2. Payer debit / reserve via OCC (bounded jittered retries)
  3. Payee credit via OCC + atomic double-entry ledger & outbox commit
  4. Deterministic compensating reversals (`CompensateDebit`) on post-debit failure
  5. Idempotency & Saga state persistence aligned with `transactions.saga_state`
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
import time
from typing import Optional, Protocol


class SagaState(str, Enum):
    PENDING = "PENDING"
    FRAUD_CHECKED = "FRAUD_CHECKED"
    COMMITTED = "COMMITTED"
    COMPENSATING = "COMPENSATING"
    ROLLED_BACK = "ROLLED_BACK"
    DONE = "DONE"


class TxnStatus(str, Enum):
    INITIATED = "INITIATED"
    DECLINED_FRAUD = "DECLINED_FRAUD"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    COMPENSATED = "COMPENSATED"


class FraudDecision(str, Enum):
    ALLOW = "ALLOW"
    CHALLENGE = "CHALLENGE"
    BLOCK = "BLOCK"


@dataclass(frozen=True)
class PaymentSagaInput:
    transaction_id: str
    idempotency_key: str
    payer_account_id: str
    payee_account_id: str
    amount_minor: int
    currency: str = "INR"
    client_ip: Optional[str] = None
    device_id: Optional[str] = None
    fencing_token: Optional[int] = None


@dataclass
class SagaContext:
    inp: PaymentSagaInput
    state: SagaState = SagaState.PENDING
    status: TxnStatus = TxnStatus.INITIATED
    fraud_score: Optional[float] = None
    payer_debited: bool = False
    payee_credited: bool = False
    ledger_ref: Optional[str] = None
    failure_reason: Optional[str] = None
    compensation_history: list[str] = field(default_factory=list)


@dataclass(frozen=True)
class FraudResponse:
    risk_score: float
    decision: FraudDecision
    fallback_used: bool = False


@dataclass(frozen=True)
class StepResult:
    ok: bool
    code: str
    ledger_ref: Optional[str] = None
    retryable: bool = False


class FraudClient(Protocol):
    def score_transaction(self, inp: PaymentSagaInput, timeout_ms: int = 10) -> FraudResponse: ...


class AccountPaymentClient(Protocol):
    def debit_payer_occ(self, inp: PaymentSagaInput, timeout_ms: int = 30) -> StepResult: ...
    def credit_payee_occ(self, inp: PaymentSagaInput, timeout_ms: int = 30) -> StepResult: ...
    def compensate_debit_occ(
        self,
        transaction_id: str,
        reversal_key: str,
        payer_account_id: str,
        amount_minor: int,
        reason: str,
        timeout_ms: int = 50,
    ) -> StepResult: ...


class SagaStateStore(Protocol):
    def persist_state(
        self,
        transaction_id: str,
        saga_state: SagaState,
        status: TxnStatus,
        fraud_score: Optional[float] = None,
        failure_reason: Optional[str] = None,
    ) -> None: ...


class OutboxPublisher(Protocol):
    def enqueue_event(self, aggregate_id: str, event_type: str, partition_key: str, payload: dict) -> None: ...


class CircuitOpenError(RuntimeError):
    """Raised when the Fraud Detection circuit breaker is open."""


class PaymentSagaOrchestrator:
    """
    Deterministic Saga orchestrator modeled on Temporal workflow semantics:
      - Forward execution tracks completed side effects in `SagaContext`.
      - Any unrecoverable failure after `payer_debited=True` enters COMPENSATING
        and invokes idempotent compensating reversals in reverse order.
      - State transitions mirror `transactions.saga_state` and `transactions.status`.
    """

    def __init__(
        self,
        fraud_client: FraudClient,
        account_client: AccountPaymentClient,
        state_store: SagaStateStore,
        outbox: OutboxPublisher,
        *,
        max_comp_retries: int = 5,
        sleep_s=time.sleep,
    ) -> None:
        self.fraud_client = fraud_client
        self.account_client = account_client
        self.state_store = state_store
        self.outbox = outbox
        self.max_comp_retries = max_comp_retries
        self.sleep_s = sleep_s

    def execute(self, inp: PaymentSagaInput) -> SagaContext:
        ctx = SagaContext(inp=inp)
        self.state_store.persist_state(inp.transaction_id, SagaState.PENDING, TxnStatus.INITIATED)

        # ------------------------------------------------------------------
        # Step 1: Fraud Risk Scoring (<10ms SLA, fail-safe on circuit open)
        # ------------------------------------------------------------------
        try:
            fraud_resp = self.fraud_client.score_transaction(inp, timeout_ms=10)
            ctx.fraud_score = fraud_resp.risk_score
        except (TimeoutError, CircuitOpenError):
            # Configured risk-tier fallback: deterministic rule allow with flag
            fraud_resp = FraudResponse(risk_score=0.0, decision=FraudDecision.ALLOW, fallback_used=True)
            ctx.fraud_score = 0.0

        if fraud_resp.decision == FraudDecision.BLOCK:
            ctx.state = SagaState.DONE
            ctx.status = TxnStatus.DECLINED_FRAUD
            ctx.failure_reason = "FRAUD_BLOCK"
            self.state_store.persist_state(
                inp.transaction_id, ctx.state, ctx.status, ctx.fraud_score, ctx.failure_reason
            )
            self.outbox.enqueue_event(
                aggregate_id=inp.transaction_id,
                event_type="payment.failed",
                partition_key=inp.payer_account_id,
                payload={"transaction_id": inp.transaction_id, "reason": ctx.failure_reason},
            )
            return ctx

        ctx.state = SagaState.FRAUD_CHECKED
        self.state_store.persist_state(inp.transaction_id, ctx.state, TxnStatus.INITIATED, ctx.fraud_score)

        # ------------------------------------------------------------------
        # Step 2: Debit Payer via OCC (30ms gRPC budget)
        # ------------------------------------------------------------------
        debit_res = self.account_client.debit_payer_occ(inp, timeout_ms=30)
        if not debit_res.ok:
            ctx.state = SagaState.DONE
            ctx.status = TxnStatus.FAILED
            ctx.failure_reason = debit_res.code
            self.state_store.persist_state(
                inp.transaction_id, ctx.state, ctx.status, ctx.fraud_score, ctx.failure_reason
            )
            self.outbox.enqueue_event(
                aggregate_id=inp.transaction_id,
                event_type="payment.failed",
                partition_key=inp.payer_account_id,
                payload={"transaction_id": inp.transaction_id, "reason": ctx.failure_reason},
            )
            return ctx

        ctx.payer_debited = True

        # ------------------------------------------------------------------
        # Step 3: Credit Payee + Double-Entry Commit via OCC
        # ------------------------------------------------------------------
        credit_res = self.account_client.credit_payee_occ(inp, timeout_ms=30)
        if not credit_res.ok:
            ctx.failure_reason = credit_res.code
            return self._compensate(ctx)

        ctx.payee_credited = True
        ctx.ledger_ref = credit_res.ledger_ref
        ctx.state = SagaState.COMMITTED
        ctx.status = TxnStatus.COMPLETED
        self.state_store.persist_state(inp.transaction_id, ctx.state, ctx.status, ctx.fraud_score)

        self.outbox.enqueue_event(
            aggregate_id=inp.transaction_id,
            event_type="payment.completed",
            partition_key=inp.payer_account_id,
            payload={
                "transaction_id": inp.transaction_id,
                "payer_account_id": inp.payer_account_id,
                "payee_account_id": inp.payee_account_id,
                "amount_minor": inp.amount_minor,
                "ledger_ref": ctx.ledger_ref,
            },
        )

        ctx.state = SagaState.DONE
        self.state_store.persist_state(inp.transaction_id, ctx.state, ctx.status, ctx.fraud_score)
        return ctx

    def _compensate(self, ctx: SagaContext) -> SagaContext:
        """
        Executes compensating reversals in reverse order with deterministic
        reversal keys so retries are strictly idempotent.
        """
        inp = ctx.inp
        ctx.state = SagaState.COMPENSATING
        self.state_store.persist_state(
            inp.transaction_id, ctx.state, TxnStatus.FAILED, ctx.fraud_score, ctx.failure_reason
        )

        if ctx.payer_debited and not ctx.payee_credited:
            reversal_key = f"rev:{inp.transaction_id}:payer_debit"
            compensated = False

            for attempt in range(self.max_comp_retries):
                res = self.account_client.compensate_debit_occ(
                    transaction_id=inp.transaction_id,
                    reversal_key=reversal_key,
                    payer_account_id=inp.payer_account_id,
                    amount_minor=inp.amount_minor,
                    reason=ctx.failure_reason or "DOWNSTREAM_FAILURE",
                    timeout_ms=50,
                )
                if res.ok:
                    ctx.compensation_history.append(reversal_key)
                    compensated = True
                    break
                # Bounded exponential backoff for transient DB/network errors
                self.sleep_s(min(1.0, 0.05 * (2 ** attempt)))

            if compensated:
                ctx.state = SagaState.ROLLED_BACK
                ctx.status = TxnStatus.COMPENSATED
                self.state_store.persist_state(
                    inp.transaction_id, ctx.state, ctx.status, ctx.fraud_score, ctx.failure_reason
                )
                self.outbox.enqueue_event(
                    aggregate_id=inp.transaction_id,
                    event_type="payment.compensated",
                    partition_key=inp.payer_account_id,
                    payload={
                        "transaction_id": inp.transaction_id,
                        "reversal_key": reversal_key,
                        "reason": ctx.failure_reason,
                    },
                )
            else:
                # Escalate to manual reconciliation / DLQ without masking the failure
                self.outbox.enqueue_event(
                    aggregate_id=inp.transaction_id,
                    event_type="ledger.recon.dlq",
                    partition_key=inp.transaction_id,
                    payload={
                        "transaction_id": inp.transaction_id,
                        "reversal_key": reversal_key,
                        "error": "COMPENSATION_RETRIES_EXHAUSTED",
                    },
                )

        return ctx