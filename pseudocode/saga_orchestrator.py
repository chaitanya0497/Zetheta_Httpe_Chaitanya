
from dataclasses import dataclass
from typing import Callable, Dict, List, Any


class SagaExecutionError(Exception):
    def __init__(self, message, compensation_errors=None):
        super().__init__(message)
        self.compensation_errors = compensation_errors or []


@dataclass
class SagaStep:
    name: str
    action: Callable
    compensation: Callable


class SagaOrchestrator:

    def __init__(self):
        self.steps: List[SagaStep] = []

    def add_step(
        self,
        name: str,
        action: Callable,
        compensation: Callable
    ):
        self.steps.append(
            SagaStep(name, action, compensation)
        )

    def execute(self, context: Dict[str, Any]):

        completed_steps = []

        try:
            for step in self.steps:

                step.action(context)

                completed_steps.append(step)

            return {
                "status": "SUCCESS",
                "completed_steps": [
                    step.name for step in completed_steps
                ]
            }

        except Exception as original_error:

            compensation_errors = []

            for step in reversed(completed_steps):

                try:
                    step.compensation(context)

                except Exception as compensation_error:
                    compensation_errors.append({
                        "step": step.name,
                        "error": str(compensation_error)
                    })

            raise SagaExecutionError(
                f"Saga failed: {original_error}",
                compensation_errors
            ) from original_error


def create_transfer_saga(balance_service):

    orchestrator = SagaOrchestrator()

    def debit_sender(context):
        result = balance_service.update_balance(
            context["sender_id"],
            -context["amount"]
        )
        context["debit_result"] = result

    def refund_sender(context):
        balance_service.update_balance(
            context["sender_id"],
            context["amount"]
        )

    def credit_receiver(context):
        result = balance_service.update_balance(
            context["receiver_id"],
            context["amount"]
        )
        context["credit_result"] = result

    def reverse_receiver_credit(context):
        balance_service.update_balance(
            context["receiver_id"],
            -context["amount"]
        )

    orchestrator.add_step(
        "DEBIT_SENDER",
        debit_sender,
        refund_sender
    )

    orchestrator.add_step(
        "CREDIT_RECEIVER",
        credit_receiver,
        reverse_receiver_credit
    )

    return orchestrator
