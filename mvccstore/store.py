"""版本化事务存储:两张固定表 + 提交序 + 快照隔离。

并发模型(刻意简化但语义完整):
- 一把可重入锁 ``_lock`` 保护所有可变元数据;事务在 *提交时* 才持锁,
  事务体内的读写不持锁(写暂存在事务本地)。
- 全局单调递增的提交序号 CSN(commit sequence number),既决定事务提交序,
  也是所有版本可见性判断、索引代际水位(watermark)与增量追平的唯一时间轴。
- 每行是一条版本链,版本记录 (begin_csn, end_csn, value);end_csn 为 None
  表示该版本当前仍存活。读快照用二分在版本链上定位可见版本。
- 写-写冲突采用 first-committer-wins:提交时若任何被改行的当前版本
  begin_csn 大于事务读快照 CSN,则抛 :class:`ConflictError`。
"""

from __future__ import annotations

import bisect
import threading
from dataclasses import dataclass, field
from typing import Any, Callable, Optional

from .errors import ConflictError

PARENT = "parent"
CHILD = "child"


@dataclass
class Version:
    """一行的一个版本。value=None 表示墓碑(已删除)。"""

    begin_csn: int
    end_csn: Optional[int]
    value: Optional[dict[str, Any]]
    txn_id: int


@dataclass
class CommitRecord:
    """提交日志的一条记录,同时是增量追平的唯一事实来源。"""

    csn: int
    txn_id: int
    # (table, key, is_insert, is_delete)
    parent_writes: list[tuple[str, Any, bool, bool]]
    child_writes: list[tuple[str, Any, bool, bool]]


class VersionedStore:
    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._next_txn = 1
        self._next_csn = 1
        # (table, key) -> 版本链(按 begin_csn 升序)
        self._rows: dict[tuple[str, str], list[Version]] = {}
        # 全部已提交记录,按 csn 升序(索引与 csn-1 一一对应)
        self._commit_log: list[CommitRecord] = []
        # 当前存活快照集合:用于判断旧代索引何时可回收
        self._snapshots: set[Snapshot] = set()

        # 提交期钩子:外键索引模块挂在这里。
        # (store, txn, csn, parent_writes, child_writes) -> None
        self.before_commit_hooks: list[Callable] = []
        # (store, record) -> None,提交成功、版本安装完成后触发
        self.after_commit_hooks: list[Callable] = []
        # 提交等待钩子:阻塞式策略在重建期间让父键删除等待
        # (store, txn, parent_writes) -> None,内部按需自行 wait
        self.commit_wait_hooks: list[Callable] = []
        # 快照生命周期钩子:索引代际在快照创建/释放时 pin/unpin
        self.snapshot_hooks: list[Callable] = []
        self.snapshot_release_hooks: list[Callable] = []

    # ------------------------------------------------------------------ 锁

    @property
    def lock(self) -> threading.RLock:
        return self._lock

    # ----------------------------------------------------------- 基础访问

    def _version_chain(self, table: str, key: Any) -> list[Version]:
        return self._rows.setdefault((table, key), [])

    def visible_at(self, table: str, key: Any, csn: int) -> Optional[dict]:
        """返回 csn 时刻 (table,key) 的可见值,不可见或已删除返回 None。"""
        chain = self._rows.get((table, key))
        if not chain:
            return None
        # 最后一个 begin_csn <= csn 的版本
        idx = bisect.bisect_right([v.begin_csn for v in chain], csn) - 1
        if idx < 0:
            return None
        v = chain[idx]
        if v.end_csn is not None and v.end_csn <= csn:
            return None
        return v.value

    def live(self, table: str, key: Any) -> Optional[dict]:
        """最新已提交状态(frontier)。调用方须持锁。"""
        return self.visible_at(table, key, self._next_csn - 1)

    def all_live_keys(self, table: str) -> list[Any]:
        with self._lock:
            csn = self.frontier_csn
            keys = [key for (t, key) in list(self._rows) if t == table]
            return [key for key in keys
                    if self.visible_at(table, key, csn) is not None]

    @property
    def frontier_csn(self) -> int:
        """已提交的最大 CSN;尚无提交时为 0。"""
        return self._next_csn - 1

    @property
    def commit_log(self) -> list[CommitRecord]:
        return self._commit_log

    def oldest_snapshot_csn(self) -> Optional[int]:
        with self._lock:
            if not self._snapshots:
                return None
            return min(s.snapshot_csn for s in self._snapshots)

    # ------------------------------------------------------------- 快照

    def snapshot(self) -> "Snapshot":
        with self._lock:
            snap = Snapshot(self, self.frontier_csn)
            self._snapshots.add(snap)
            for hook in self.snapshot_hooks:
                hook(self, snap)
            return snap

    def _release_snapshot(self, snap: "Snapshot") -> None:
        with self._lock:
            if snap in self._snapshots:
                self._snapshots.discard(snap)
                for hook in self.snapshot_release_hooks:
                    hook(self, snap)

    # ------------------------------------------------------------- 事务

    def begin(self) -> "Transaction":
        with self._lock:
            txn_id = self._next_txn
            self._next_txn += 1
            read_csn = self.frontier_csn
        return Transaction(self, txn_id, read_csn)

    def commit(self, txn: "Transaction") -> int:
        """提交事务,返回分配的 CSN。失败抛异常,事务进入 aborted 状态。"""
        if txn.aborted:
            raise RuntimeError("事务已结束")
        with self._lock:
            try:
                self._commit_locked(txn)
            except Exception:
                txn.aborted = True
                raise
            txn.committed = True
            return txn.commit_csn

    def _commit_locked(self, txn: "Transaction") -> None:
        parent_writes, child_writes = txn.parent_writes, txn.child_writes

        # 1) 提交等待钩子(阻塞式策略:重建期间父键删除在此等待)。
        for hook in self.commit_wait_hooks:
            hook(self, txn, parent_writes)

        # 2) 写-写冲突检查(first-committer-wins)。
        for table, key, _, _ in parent_writes + child_writes:
            chain = self._rows.get((table, key))
            if chain:
                top = chain[-1]
                if top.begin_csn > txn.read_csn and top.txn_id != txn.txn_id:
                    raise ConflictError(
                        f"写冲突: {table}.{key} 已被 csn={top.begin_csn} 的事务修改")

        # 3) 提交前钩子(外键索引在此做 FK 校验 + 收集热路径增量)。
        for hook in self.before_commit_hooks:
            hook(self, txn, parent_writes, child_writes)

        # 4) 分配提交序号 —— 提交序在此刻被唯一确定。
        csn = self._next_csn
        self._next_csn += 1
        txn.commit_csn = csn

        # 5) 安装版本(insert/update 放新版本;delete 封端旧版本 + 墓碑)。
        self._install(txn, PARENT, parent_writes, csn)
        self._install(txn, CHILD, child_writes, csn)

        record = CommitRecord(csn, txn.txn_id,
                              list(parent_writes), list(child_writes))
        self._commit_log.append(record)

        # 6) 提交后钩子(热代际增量在此应用;此时新代际尚不可见,仅记账)。
        for hook in self.after_commit_hooks:
            hook(self, record)

    def _install(self, txn: "Transaction", table: str,
                 writes: list[tuple[str, Any, bool, bool]], csn: int) -> None:
        for _, key, _is_insert, is_delete in writes:
            chain = self._version_chain(table, key)
            value = None if is_delete else txn.buffers[table][key]
            if chain and chain[-1].end_csn is None:
                chain[-1].end_csn = csn
            chain.append(Version(begin_csn=csn, end_csn=None,
                                 value=value, txn_id=txn.txn_id))

    def rollback(self, txn: "Transaction") -> None:
        txn.aborted = True


class Transaction:
    """一个读写事务。写操作先缓存在本地,commit 时才进入版本链。"""

    def __init__(self, store: VersionedStore, txn_id: int, read_csn: int):
        self._store = store
        self.txn_id = txn_id
        self.read_csn = read_csn
        self.commit_csn: Optional[int] = None
        self.committed = False
        self.aborted = False
        self.buffers: dict[str, dict[Any, dict]] = {PARENT: {}, CHILD: {}}
        self.parent_writes: list[tuple[str, Any, bool, bool]] = []
        self.child_writes: list[tuple[str, Any, bool, bool]] = []
        self._touched: set[tuple[str, Any]] = set()

    # --------------------------------------------------------------- 读

    def get(self, table: str, key: Any) -> Optional[dict]:
        if (table, key) in self._touched:
            buf = self.buffers[table].get(key)
            return buf  # 本事务删除后为 None(键不存在语义)
        return self._store.visible_at(table, key, self.read_csn)

    def range(self, table: str) -> list[tuple[Any, dict]]:
        with self._store.lock:
            keys = [k for (t, k) in list(self._store._rows) if t == table]
            base = {k: v for k, v in
                    ((k, self._store.visible_at(table, k, self.read_csn))
                     for k in keys)
                    if v is not None}
        base.update({k: v for k, v in self.buffers[table].items()
                     if v is not None})
        return sorted(base.items(), key=lambda kv: str(kv[0]))

    # --------------------------------------------------------------- 写

    def insert_parent(self, key: Any, **cols: Any) -> None:
        self._write(PARENT, key, cols, is_insert=True)

    def update_parent(self, key: Any, **cols: Any) -> None:
        self._write(PARENT, key, cols, is_insert=False)

    def delete_parent(self, key: Any) -> None:
        self._delete(PARENT, key)

    def insert_child(self, key: Any, parent_key: Any, **cols: Any) -> None:
        cols = {"parent_key": parent_key, **cols}
        self._write(CHILD, key, cols, is_insert=True)

    def update_child(self, key: Any, **cols: Any) -> None:
        self._write(CHILD, key, cols, is_insert=False)

    def delete_child(self, key: Any) -> None:
        self._delete(CHILD, key)

    def _write(self, table: str, key: Any, cols: dict, is_insert: bool) -> None:
        self._check_open()
        writes = self.parent_writes if table == PARENT else self.child_writes
        if (table, key) in self._touched:
            # 同事务内覆盖:保留首次 write 的 is_insert 语义
            for i, (t, k, _, d) in enumerate(writes):
                if t == table and k == key:
                    writes[i] = (t, k, writes[i][2], False)
                    break
        else:
            writes.append((table, key, is_insert, False))
            self._touched.add((table, key))
        self.buffers[table][key] = dict(cols)

    def _delete(self, table: str, key: Any) -> None:
        self._check_open()
        writes = self.parent_writes if table == PARENT else self.child_writes
        if (table, key) in self._touched:
            for i, (t, k, ins, _d) in enumerate(writes):
                if t == table and k == key:
                    writes[i] = (t, k, ins, True)
                    break
        else:
            writes.append((table, key, False, True))
            self._touched.add((table, key))
        self.buffers[table][key] = None

    def _check_open(self) -> None:
        if self.committed or self.aborted:
            raise RuntimeError("事务已结束")

    # ------------------------------------------------- 提交期 FK 校验辅助

    def own_parent_inserts(self) -> set[Any]:
        return {k for (t, k, ins, dele) in self.parent_writes
                if ins and not dele}

    def parent_deletes(self) -> list[Any]:
        return [k for (t, k, _ins, dele) in self.parent_writes if dele]


class Snapshot:
    """只读快照:固定 read_csn,并 pin 住该时刻需要的索引代际。"""

    def __init__(self, store: VersionedStore, csn: int):
        self._store = store
        self.snapshot_csn = csn
        self._released = False
        # 由 FKIndex 在创建快照时回填:快照读 FK 时使用的代际基座
        self.fk_base: Optional[object] = None

    def get(self, table: str, key: Any) -> Optional[dict]:
        return self._store.visible_at(table, key, self.snapshot_csn)

    def range(self, table: str) -> list[tuple[Any, dict]]:
        with self._store.lock:
            keys = [k for (t, k) in list(self._store._rows) if t == table]
            out = [(k, v) for k in keys
                   for v in [self._store.visible_at(table, k, self.snapshot_csn)]
                   if v is not None]
        return sorted(out, key=lambda kv: str(kv[0]))

    def parent_exists(self, key: Any) -> bool:
        """快照语义下父键是否存在(走被 pin 的旧代索引 + 日志重放)。"""
        base = self.fk_base
        if base is None:
            return self._store.visible_at(PARENT, key,
                                          self.snapshot_csn) is not None
        gen, _base_csn = base
        # 被 pin 的代际键集合是"某水位时刻"的状态;无论该水位在快照
        # CSN 之前还是之后,以代际键集合为终点,反向重放 (snap_csn, wm]
        # 的父键写,即可还原快照时刻的精确存活性,无需触碰活跃代际。
        state = key in gen.keys
        for rec in self._store.commit_log:
            if not (self.snapshot_csn < rec.csn <= gen.watermark):
                continue
            for _t, k, _ins, is_delete in rec.parent_writes:
                if k == key:
                    # 反向语义:若该写是删除,回滚后应为存活;反之亦然
                    state = is_delete
        return state

    def release(self) -> None:
        if not self._released:
            self._released = True
            self._store._release_snapshot(self)

    def __enter__(self) -> "Snapshot":
        return self

    def __exit__(self, *exc) -> None:
        self.release()
