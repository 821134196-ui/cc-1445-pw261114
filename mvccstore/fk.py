"""外键校验索引:代际管理 + 后台重建(基线扫描 → 增量追平 → 查询切换)。

关键不变量
==========
1. 任意时刻只有一个 *活跃代际* ``active``,提交期 FK 校验与新快照都基于它。
2. 重建期间活跃代际被 *冻结* 在基线水位 ``base_watermark``:热路径提交不再
   修改它,重建期间的所有父键写都保存在提交日志里,由增量追平阶段重放。
3. 切换是锁内的一次原子引用替换;被长读 pin 的旧代际保留(只读),直到最后
   一个快照释放才回收。
4. 校验语义始终针对 *最新已提交状态(frontier)*;旧代索引只是缓存,缺失的
   部分用提交日志重放补齐 —— 这就是"依赖旧索引继续校验"与"阻塞部分父键
   写入"之间取舍的落点(见 :class:`Policy`)。
"""

from __future__ import annotations

import threading
from dataclasses import dataclass, field
from enum import Enum
from typing import Callable, Optional

from .errors import FKViolationError
from .store import CHILD, PARENT, CommitRecord, Snapshot, Transaction, VersionedStore


class Policy(str, Enum):
    """重建期间的 FK 校验策略 —— 题目要求的取舍点。"""

    #: 默认策略。旧代索引 + 提交日志增量重放,得到 frontier 精确答案;
    #: 不阻塞任何父键写入,既不放行孤儿,也不误拒合法写入。
    DELTA_CORRECTED = "delta_corrected"

    #: 重建期间阻塞所有父键删除(在提交锁上等待重建结束),换取直接读
    #: 活跃表即可精确校验;插入/更新不受影响。代价是删除延迟。
    BLOCK_DELETES = "block_deletes"

    #: 反例策略(仅用于教学/测试):重建期间只信冻结的旧代索引。
    #: 旧代里没有的新父键会被误拒(假阳性);不查日志也意味着该策略
    #: 下对"删除父行后插入的孤儿子行"会错误放行(假阴性)。
    NAIVE_OLD_INDEX = "naive_old_index"


class RebuildState(str, Enum):
    IDLE = "idle"                       # 无重建,活跃代际随提交热更新
    SCANNING = "scanning"               # 基线扫描中(可中断)
    CATCHING_UP = "catching_up"         # 增量追平中
    READY_TO_SWITCH = "ready_to_switch"  # 追平完成,锁内即刻切换


@dataclass
class Generation:
    """一个外键索引代际:某水位 CSN 下全部存活父键的集合。"""

    gen_id: int
    watermark: int
    keys: set = field(default_factory=set)
    pins: int = 0            # 正在读这一代的长快照数
    retired: bool = False    # 已被切换下线;仅因 pins>0 而保留

    def __repr__(self) -> str:  # 测试输出更易读
        return (f"Generation(id={self.gen_id}, wm={self.watermark}, "
                f"pins={self.pins}, retired={self.retired}, "
                f"keys={sorted(self.keys, key=str)})")


@dataclass
class RebuildHandle:
    """一次后台重建的句柄:测试通过它暂停、中断、等待。"""

    new_gen: Generation
    base_watermark: int
    chunk_size: int
    #: 暂停门:True 时基线扫描在每个分块前阻塞,直到 resume()
    pause_requested: bool = False
    on_chunk: Optional[Callable[["RebuildHandle"], None]] = None
    cancel: threading.Event = field(default_factory=threading.Event)
    done: threading.Event = field(default_factory=threading.Event)
    #: 后台线程已进入基线扫描循环并即将在暂停点等待(测试同步用)
    scanning: threading.Event = field(default_factory=threading.Event)
    #: 后台线程已经停在暂停门上(由重建线程在等待前置位)
    paused: threading.Event = field(default_factory=threading.Event)
    _gate: threading.Condition = field(
        default_factory=lambda: threading.Condition(threading.Lock()))
    chunks_done: int = 0
    error: Optional[BaseException] = None
    switched: bool = False
    _thread: Optional[threading.Thread] = None

    def resume(self) -> None:
        """放行暂停门(可多次调用,无事件 set/clear 竞争)。"""
        with self._gate:
            self.pause_requested = False
            self._gate.notify_all()

    def interrupt(self) -> None:
        """请求中断基线扫描/追平(一次扫描中断的入口)。

        不修改暂停门:由测试自己决定何时 resume,避免中断信号与暂停
        语义互相干扰。
        """
        self.cancel.set()
        self.resume()

    def join(self, timeout: Optional[float] = None) -> None:
        self.done.wait(timeout)
        if self.error is not None:
            raise self.error
        if self._thread is not None:
            self._thread.join(timeout)


class FKIndex:
    def __init__(self, store: VersionedStore,
                 policy: Policy = Policy.DELTA_CORRECTED,
                 wait_timeout: Optional[float] = 30.0):
        self.store = store
        self.policy = policy
        self.wait_timeout = wait_timeout
        self.cond = threading.Condition(store.lock)
        self._next_gen_id = 1

        gen = self._new_generation(watermark=store.frontier_csn)
        gen.keys = set(store.all_live_keys(PARENT))
        self.active: Generation = gen
        self.generations: list[Generation] = [gen]
        self.state: RebuildState = RebuildState.IDLE
        self.rebuild: Optional[RebuildHandle] = None

        # 统计:测试与演示用
        self.rebuilds_started = 0
        self.rebuilds_switched = 0
        self.rebuilds_aborted = 0
        self.blocked_waits = 0

        self._attach()

    # ------------------------------------------------------------ 内部

    def _new_generation(self, watermark: int) -> Generation:
        g = Generation(gen_id=self._next_gen_id, watermark=watermark)
        self._next_gen_id += 1
        return g

    def _attach(self) -> None:
        s = self.store
        s.snapshot_hooks.append(self._on_snapshot)
        s.snapshot_release_hooks.append(self._on_snapshot_release)
        s.commit_wait_hooks.append(self._maybe_wait_parent_delete)
        s.before_commit_hooks.append(self._before_commit)
        s.after_commit_hooks.append(self._after_commit)

    @staticmethod
    def _replay(keys: set, store: VersionedStore,
                base_csn: int, until_csn: int, key) -> bool:
        """在键集合 ``keys``(base_csn 时刻的状态)之上,重放
        (base_csn, until_csn] 的父键写,返回 ``key`` 在 until_csn 的存活性。"""
        state = key in keys
        for rec in store.commit_log:
            if rec.csn <= base_csn or rec.csn > until_csn:
                continue
            for _t, k, _ins, is_delete in rec.parent_writes:
                if k == key:
                    state = not is_delete
        return state

    @staticmethod
    def _apply_range(keys: set, store: VersionedStore,
                     base_csn: int, until_csn: int) -> None:
        """把 (base_csn, until_csn] 的全部父键写应用到集合 ``keys``。"""
        for rec in store.commit_log:
            if rec.csn <= base_csn or rec.csn > until_csn:
                continue
            for _t, k, _ins, is_delete in rec.parent_writes:
                if is_delete:
                    keys.discard(k)
                else:
                    keys.add(k)

    # ----------------------------------------------------- 快照 pin/释放

    def _on_snapshot(self, _store: VersionedStore, snap: Snapshot) -> None:
        # 长读 pin 住 *当前活跃代际*;切换后它变旧代但仍被保留。
        gen = self.active
        gen.pins += 1
        snap.fk_base = (gen, gen.watermark)

    def _on_snapshot_release(self, _store: VersionedStore, snap: Snapshot) -> None:
        base = snap.fk_base
        if base is None:
            return
        gen, _wm = base
        gen.pins -= 1
        snap.fk_base = None
        if gen.retired and gen.pins == 0 and gen in self.generations:
            self.generations.remove(gen)
            gen.keys = set()  # 主动释放内存

    # ----------------------------------------------- 提交期:等待 / 校验

    def _maybe_wait_parent_delete(self, store: VersionedStore,
                                  txn: Transaction,
                                  parent_writes: list) -> None:
        """BLOCK_DELETES 策略:重建期间父键删除在提交序入口等待切换完成。"""
        if self.policy is not Policy.BLOCK_DELETES:
            return
        if not any(is_delete for (_t, _k, _i, is_delete) in parent_writes):
            return
        if self.state == RebuildState.IDLE:
            return
        self.blocked_waits += 1
        ok = self.cond.wait_for(
            lambda: self.state == RebuildState.IDLE,
            timeout=self.wait_timeout)
        if not ok:
            raise TimeoutError("等待索引重建切换超时")

    def _parent_exists_at_frontier(self, key) -> bool:
        """提交期校验:父键在最新已提交状态是否存活。"""
        store = self.store
        if self.state == RebuildState.IDLE:
            return store.live(PARENT, key) is not None

        old = self.active  # 冻结在 base_watermark 的旧代
        if self.policy is Policy.NAIVE_OLD_INDEX:
            # 反例:只信旧代,不看增量。
            return key in old.keys
        if self.policy is Policy.BLOCK_DELETES:
            # 删除已被 wait 钩子挡住,活跃表与 frontier 精确一致。
            return store.live(PARENT, key) is not None
        # DELTA_CORRECTED:旧代索引 + 提交日志重放,精确且不阻塞写入。
        return self._replay(old.keys, store, old.watermark,
                            store.frontier_csn, key)

    def _child_references(self, txn: Transaction, pkey) -> set:
        """frontier 上(含本事务自身写)引用 pkey 的存活子行键集合。"""
        store = self.store
        txn_deleted = {k for (_t, k, _i, d) in txn.child_writes if d}
        refs = set()
        for (table, k) in store._rows:
            if table != CHILD or k in txn_deleted:
                continue
            row = store.live(CHILD, k)
            if row is not None and row.get("parent_key") == pkey:
                refs.add(k)
        # 本事务自己插入/更新的子行(buffers 中的非删除值)
        for k, row in txn.buffers[CHILD].items():
            if row is not None and row.get("parent_key") == pkey:
                refs.add(k)
        return refs

    def _before_commit(self, store: VersionedStore, txn: Transaction,
                       parent_writes: list, child_writes: list) -> None:
        own_new_parents = txn.own_parent_inserts()
        txn_parent_deletes = set(txn.parent_deletes())

        # --- 子行外键:每个非删除子行写都必须能在 frontier 找到父键 ---
        for (_t, ckey, _ins, is_delete) in child_writes:
            if is_delete:
                continue
            pkey = txn.buffers[CHILD][ckey]["parent_key"]
            if pkey in own_new_parents and pkey not in txn_parent_deletes:
                continue  # 父行在同一事务内插入,合法
            if pkey in txn_parent_deletes:
                raise FKViolationError(
                    f"孤儿子行 {ckey}: 父键 {pkey} 在同一事务中被删除")
            if not self._parent_exists_at_frontier(pkey):
                raise FKViolationError(
                    f"孤儿子行 {ckey}: 父键 {pkey} 不存在(策略={self.policy.value})")

        # --- 父行 RESTRICT:frontier 上仍有子行引用则拒绝删除 ---
        for pkey in txn_parent_deletes:
            if pkey in own_new_parents:
                continue  # 同事务删了又插,最终仍存活
            refs = self._child_references(txn, pkey)
            if refs:
                raise FKViolationError(
                    f"拒绝删除父键 {pkey}: 仍有子行引用 {sorted(refs, key=str)}")

    def _after_commit(self, store: VersionedStore, record: CommitRecord) -> None:
        if self.state != RebuildState.IDLE:
            # 重建中:活跃代际冻结,增量只进提交日志,由追平阶段消费。
            return
        for _t, k, _ins, is_delete in record.parent_writes:
            if is_delete:
                self.active.keys.discard(k)
            else:
                self.active.keys.add(k)
        self.active.watermark = record.csn

    # -------------------------------------------------------- 后台重建

    def start_rebuild(self, chunk_size: int = 128,
                      paused: bool = False,
                      on_chunk: Optional[Callable] = None) -> RebuildHandle:
        """启动一次后台重建。返回 :class:`RebuildHandle`。

        重建四阶段(与提交序共用 CSN 时间轴):
        1. 记录基线水位 base_watermark = 当前 frontier;
        2. SCANNING:分块扫描 parent 表基线(可暂停/中断);
        3. CATCHING_UP:重放基线之后的提交日志增量,追平到 frontier;
        4. 锁内原子切换查询入口,旧代按 pin 情况保留或回收。

        ``paused=True`` 时基线扫描在第一个分块前停住,直到测试调用
        ``handle.resume()``。
        """
        with self.store.lock:
            if self.state != RebuildState.IDLE:
                raise RuntimeError("已有重建在进行中")
            base_wm = self.store.frontier_csn
            new_gen = self._new_generation(watermark=base_wm)
            handle = RebuildHandle(
                new_gen=new_gen,
                base_watermark=base_wm,
                chunk_size=max(1, chunk_size),
                pause_requested=paused,
                on_chunk=on_chunk,
            )
            self.rebuild = handle
            self.state = RebuildState.SCANNING
            self.rebuilds_started += 1
            handle._thread = threading.Thread(
                target=self._run_rebuild, args=(handle,),
                name=f"fk-rebuild-gen{new_gen.gen_id}", daemon=True)
            handle._thread.start()
            return handle

    def _run_rebuild(self, h: RebuildHandle) -> None:
        try:
            store = self.store
            # ---- 阶段 2:基线扫描(固定在 base_watermark 的读语义) ----
            with store.lock:
                scan_csn = h.base_watermark
                parent_keys = [k for (t, k) in store._rows if t == PARENT]
            # 空表也要经过一次暂停门,保证 paused 语义与行数无关
            boundaries = list(range(0, max(1, len(parent_keys)), h.chunk_size))
            for start in boundaries:
                h.scanning.set()
                with h._gate:
                    if h.pause_requested:
                        h.paused.set()
                        h._gate.wait_for(lambda: not h.pause_requested)
                    h.paused.clear()
                if h.cancel.is_set():
                    self._abort(h)
                    return
                batch = parent_keys[start:start + h.chunk_size]
                with store.lock:
                    for k in batch:
                        if store.visible_at(PARENT, k, scan_csn) is not None:
                            h.new_gen.keys.add(k)
                h.chunks_done += 1
                if h.on_chunk is not None:
                    h.on_chunk(h)
                if h.cancel.is_set():
                    self._abort(h)
                    return

            # ---- 阶段 3+4:锁内增量追平并原子切换 ----
            # 持有的是提交锁:读 frontier、重放增量、切换查询入口之间不可能
            # 插入新提交,因此一次重放到当前 frontier 即精确追平,无需循环。
            with store.lock:
                if h.cancel.is_set():
                    self._abort(h)
                    return
                self.state = RebuildState.CATCHING_UP
                end_csn = store.frontier_csn
                # 幂等重放:每次都从基线水位开始,集合状态自然收敛
                self._apply_range(h.new_gen.keys, store,
                                  h.base_watermark, end_csn)
                h.new_gen.watermark = end_csn
                self.state = RebuildState.READY_TO_SWITCH
                self._switch(h, end_csn)
        except BaseException as exc:  # 线程内异常留给 join() 抛出
            with self.store.lock:
                h.error = exc
                if self.rebuild is h:
                    self._abort(h)
            h.done.set()
            raise

    def _switch(self, h: RebuildHandle, switch_csn: int) -> None:
        old, new = self.active, h.new_gen
        new.watermark = switch_csn
        self.active = new
        self.generations.append(new)
        self._retire_locked(old)
        self.state = RebuildState.IDLE
        self.rebuild = None
        h.switched = True
        self.rebuilds_switched += 1
        self.cond.notify_all()  # 放行 BLOCK_DELETES 等待者
        h.done.set()

    def _abort(self, h: RebuildHandle) -> None:
        """中断清理:不切换查询入口;用日志把旧代补到 frontier,
        合成替代活跃代,保证下一次重建与后续热更新从精确状态继续。"""
        with self.store.lock:
            store = self.store
            old = self.active
            merged = set(old.keys)
            self._apply_range(merged, store, old.watermark,
                              store.frontier_csn)
            replacement = self._new_generation(store.frontier_csn)
            replacement.keys = merged
            self.active = replacement
            self.generations.append(replacement)
            self._retire_locked(old)
            self.state = RebuildState.IDLE
            self.rebuild = None
            self.rebuilds_aborted += 1
            self.cond.notify_all()
            h.done.set()

    def _retire_locked(self, gen: Generation) -> None:
        gen.retired = True
        if gen.pins == 0 and gen in self.generations:
            self.generations.remove(gen)
            gen.keys = set()

    # ------------------------------------------------------------ 自检

    def active_matches_live(self) -> bool:
        """不变量自检:活跃代际键集合 == parent 表当前存活键集合。"""
        with self.store.lock:
            live = set(self.store.all_live_keys(PARENT))
            return set(self.active.keys) == live \
                and self.active.watermark == self.store.frontier_csn

    def retained_generations(self) -> list[Generation]:
        return [g for g in self.generations if g.retired]
