"""存储层异常类型。"""


class StoreError(Exception):
    """所有存储层错误的基类。"""


class TransactionAborted(StoreError):
    """事务未能提交(违反约束或被显式回滚)。"""


class ConflictError(TransactionAborted):
    """写-写冲突:本事务读取后,该行已被更早提交的事务修改。"""


class FKViolationError(TransactionAborted):
    """外键约束被破坏:孤儿子行,或删除仍有子行引用的父行。"""
