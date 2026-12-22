
import threading
from dataclasses import dataclass
from typing import Dict


class AccountNotFoundError(Exception):
    pass


class InsufficientBalanceError(Exception):
    pass


class ConcurrentUpdateError(Exception):
    pass


@dataclass
class Account:
    account_id: str
    balance: float
    version: int = 0


class AccountStore:
    def __init__(self):
        self._accounts: Dict[str, Account] = {}
        self._lock = threading.RLock()

    def create_account(self, account_id: str, balance: float):
        if balance < 0:
            raise ValueError("Initial balance cannot be negative")

        with self._lock:
            if account_id in self._accounts:
                raise ValueError("Account already exists")

            self._accounts[account_id] = Account(
                account_id=account_id,
                balance=balance,
                version=0
            )

    def get_account(self, account_id: str) -> Account:
        with self._lock:
            account = self._accounts.get(account_id)

            if account is None:
                raise AccountNotFoundError(account_id)

            return Account(
                account_id=account.account_id,
                balance=account.balance,
                version=account.version
            )

    def update_balance(
        self,
        account_id: str,
        amount: float,
        expected_version: int
    ) -> Account:

        with self._lock:
            account = self._accounts.get(account_id)

            if account is None:
                raise AccountNotFoundError(account_id)

            if account.version != expected_version:
                raise ConcurrentUpdateError(
                    f"Version conflict: expected {expected_version}, "
                    f"actual {account.version}"
                )

            new_balance = account.balance + amount

            if new_balance < 0:
                raise InsufficientBalanceError(
                    "Insufficient account balance"
                )

            account.balance = new_balance
            account.version += 1

            return self.get_account(account_id)


class OCCBalanceService:

    def __init__(self, account_store: AccountStore, max_retries=5):
        self.account_store = account_store
        self.max_retries = max_retries

    def update_balance(self, account_id: str, amount: float):

        if amount == 0:
            raise ValueError("Amount cannot be zero")

        for attempt in range(self.max_retries):

            account = self.account_store.get_account(account_id)

            try:
                updated_account = self.account_store.update_balance(
                    account_id=account_id,
                    amount=amount,
                    expected_version=account.version
                )

                return {
                    "account_id": updated_account.account_id,
                    "balance": updated_account.balance,
                    "version": updated_account.version,
                    "status": "SUCCESS"
                }

            except ConcurrentUpdateError:
                if attempt == self.max_retries - 1:
                    raise

        raise ConcurrentUpdateError("Maximum retries exceeded")
