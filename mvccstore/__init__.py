"""只支持两张表(parent/child)的版本化事务存储 + 可后台重建的外键校验索引。"""

from .errors import (
    ConflictError,
    FKViolationError,
    StoreError,
    TransactionAborted,
)
from .fk import Policy, RebuildState
from .store import Snapshot, Transaction, VersionedStore

__all__ = [
    "VersionedStore",
    "Transaction",
    "Snapshot",
    "Policy",
    "RebuildState",
    "StoreError",
    "ConflictError",
    "FKViolationError",
    "TransactionAborted",
]
