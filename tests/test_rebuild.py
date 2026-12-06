"""后台重建、切换取舍与并发校验测试。

覆盖题目要求的两个关键场景:
- 一次扫描中断:重建在基线段被暂停并取消,中断期间插入子行/删除父行
  照常发生,中断后索引仍精确、可再次重建并切换;
- 一次并发删除:切换前后各跑一组"孤儿/合法写入"电池,验证既不放行
  孤儿行,也不误拒合法写入;长读全程保留旧代索引。
"""

import threading
import time
import unittest

from mvccstore import FKViolationError, VersionedStore
from mvccstore.fk import FKIndex, Policy, RebuildState
from mvccstore.store import CHILD, PARENT


def seed(store, n_parents=10, child_on=("p1",)):
    t = store.begin()
    for i in range(n_parents):
        t.insert_parent(f"p{i}", v=i)
    store.commit(t)
    if child_on:
        t = store.begin()
        for pk in child_on:
            t.insert_child(f"c-{pk}", pk)
        store.commit(t)


def wait_state(idx, state, timeout=2.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        with idx.store.lock:
            if idx.state == state:
                return
        time.sleep(0.005)
    raise AssertionError(f"等待状态 {state} 超时, 当前 {idx.state}")


def wait_paused(h, timeout=2.0):
    """等待后台线程真正停在基线扫描的暂停点。"""
    if not h.paused.wait(timeout):
        raise AssertionError("重建线程未停在基线扫描暂停点(可能已提前结束)")


def assert_no_orphans_anywhere(store, testcase: unittest.TestCase):
    """全历史重放不变量:每个 CSN 上每个存活子行的父键都必须存活。"""
    parents, children = set(), {}
    for rec in store.commit_log:
        for _t, k, _i, dele in rec.parent_writes:
            if dele:
                parents.discard(k)
            else:
                parents.add(k)
        for _t, k, _i, dele in rec.child_writes:
            if dele:
                children.pop(k, None)
            else:
                children[k] = rec  # 占位,下面取实际值
        for ck, _ in list(children.items()):
            row = store.visible_at(CHILD, ck, rec.csn)
            if row is None:
                continue
            testcase.assertIn(
                row["parent_key"], parents,
                f"csn={rec.csn} 出现孤儿子行 {ck} -> {row['parent_key']}")


class TestRebuildBasics(unittest.TestCase):

    def test_rebuild_on_empty_table(self):
        store = VersionedStore()
        idx = FKIndex(store)
        h = idx.start_rebuild(chunk_size=2, paused=True)
        self.assertTrue(h.paused.wait(2))  # 空表也停在暂停门
        t = store.begin(); t.insert_parent("born"); store.commit(t)
        h.resume(); h.join(5)
        self.assertTrue(h.switched)
        self.assertTrue(idx.active_matches_live())

    def test_delete_and_reinsert_same_key_during_rebuild(self):
        store = VersionedStore()
        idx = FKIndex(store)
        seed(store, n_parents=4)
        h = idx.start_rebuild(chunk_size=2, paused=True)
        h.paused.wait(2)

        # 同键删了又插:日志重放必须收敛到"存活",且新子行不被误拒
        t = store.begin(); t.delete_parent("p3"); store.commit(t)
        t = store.begin(); t.insert_parent("p3"); store.commit(t)
        t = store.begin(); t.insert_child("c-reborn", "p3"); store.commit(t)
        # 再删掉:引用它的新孤儿必须被拦截
        t = store.begin(); t.delete_child("c-reborn"); t.delete_parent("p3")
        store.commit(t)
        t = store.begin(); t.insert_child("c-orphan2", "p3")
        with self.assertRaises(FKViolationError):
            store.commit(t)

        h.resume(); h.join(5)
        self.assertTrue(h.switched)
        self.assertTrue(idx.active_matches_live())
        assert_no_orphans_anywhere(store, self)

    def test_full_rebuild_switches_and_matches_live(self):
        store = VersionedStore()
        idx = FKIndex(store)
        seed(store)
        old_gen = idx.active

        h = idx.start_rebuild(chunk_size=3)

        # 重建期间写入照常:插父、删父、插子(引用合法父键)
        t = store.begin(); t.insert_parent("new1"); store.commit(t)
        t = store.begin(); t.insert_child("c-new1", "new1"); store.commit(t)
        t = store.begin(); t.delete_parent("p9"); store.commit(t)
        t = store.begin(); t.insert_parent("new2"); t.insert_child("c-new2", "new2")
        store.commit(t)

        h.join(5)
        self.assertTrue(h.switched)
        self.assertIs(idx.state, RebuildState.IDLE)
        self.assertIsNot(idx.active, old_gen)
        self.assertIs(idx.active, h.new_gen)
        self.assertTrue(idx.active_matches_live())
        assert_no_orphans_anywhere(store, self)
        self.assertEqual(idx.rebuilds_switched, 1)

    def test_rebuild_is_idempotent_across_catchup_races(self):
        store = VersionedStore()
        idx = FKIndex(store)
        seed(store, n_parents=4)
        stop = threading.Event()

        def writer():
            i = 0
            while not stop.is_set():
                t = store.begin()
                t.insert_parent(f"w{i}")
                try:
                    store.commit(t)
                except Exception:
                    pass
                i += 1
                time.sleep(0.001)

        th = threading.Thread(target=writer)
        th.start()
        h = idx.start_rebuild(chunk_size=2)
        h.join(5)
        stop.set(); th.join()
        self.assertTrue(h.switched)
        self.assertTrue(idx.active_matches_live())
        assert_no_orphans_anywhere(store, self)


class TestScanInterruption(unittest.TestCase):
    """一次扫描中断:中断期间写入照常,中断后状态精确且可再重建。"""

    def test_interrupt_during_baseline_scan(self):
        store = VersionedStore()
        idx = FKIndex(store)
        seed(store, n_parents=20)
        gen_before = idx.active
        h = idx.start_rebuild(chunk_size=2, paused=True)
        wait_paused(h)
        self.assertEqual(h.chunks_done, 0)
        self.assertIs(idx.active, gen_before)  # 切换前查询入口不变

        # —— 中断期间:插入子行、删除父行照常发生 ——
        t = store.begin()
        t.insert_parent("mid1"); t.insert_child("c-mid1", "mid1")
        store.commit(t)
        t = store.begin(); t.delete_parent("p19"); store.commit(t)
        # 孤儿子行在中断期间同样必须被挡住
        bad = store.begin(); bad.insert_child("c-bad", "nobody")
        with self.assertRaises(FKViolationError):
            store.commit(bad)

        h.interrupt()
        h.resume()  # 放行暂停点,让线程观察到 cancel
        h.join(5)
        self.assertEqual(idx.rebuilds_aborted, 1)
        self.assertIs(idx.state, RebuildState.IDLE)
        self.assertIsNot(idx.active, h.new_gen)       # 半成品代际未上线
        self.assertTrue(idx.active_matches_live())     # 合成代际精确
        assert_no_orphans_anywhere(store, self)

        # 中断后立刻再重建:基线扫描 + 增量追平 + 切换完整走通
        h2 = idx.start_rebuild(chunk_size=4)
        t = store.begin(); t.delete_parent("mid1")  # 带级联顺序:先删子
        store.rollback(t)
        t = store.begin(); t.delete_child("c-mid1"); t.delete_parent("mid1")
        store.commit(t)
        h2.join(5)
        self.assertTrue(h2.switched)
        self.assertTrue(idx.active_matches_live())
        assert_no_orphans_anywhere(store, self)

    def test_interrupt_during_catchup(self):
        store = VersionedStore()
        idx = FKIndex(store)
        seed(store, n_parents=5)
        entered_catchup = threading.Event()
        cancel_now = threading.Event()

        def on_chunk(h):
            # 基线刚好扫完、进入追平的瞬间请求中断
            entered_catchup.set()
            cancel_now.wait(2)
            h.interrupt()

        h = idx.start_rebuild(chunk_size=50, on_chunk=on_chunk)
        entered_catchup.wait(2)
        t = store.begin(); t.insert_parent("late"); store.commit(t)
        cancel_now.set()
        h.join(5)
        self.assertEqual(idx.rebuilds_aborted, 1)
        self.assertTrue(idx.active_matches_live())


class TestConcurrentDeleteAndSwitch(unittest.TestCase):
    """一次并发删除:切换前/后各跑一组校验电池。"""

    def _battery(self, store, label):
        # (a) 删除仍有子行引用的父键 -> 拒绝(不会制造孤儿)
        tx = store.begin(); tx.delete_parent("p1")
        with self.assertRaises(FKViolationError):
            store.commit(tx)

        # (b) 父键已删后插引用它的子行 -> 拒绝(不放行孤儿)
        tx = store.begin(); tx.insert_parent("tmp")
        store.commit(tx)
        tx = store.begin(); tx.delete_parent("tmp"); store.commit(tx)
        tx = store.begin(); tx.insert_child(f"orphan-{label}", "tmp")
        with self.assertRaises(FKViolationError):
            store.commit(tx)

        # (c) 合法写入不被误拒:新父键 + 子行,以及无引用父键删除
        tx = store.begin(); tx.insert_parent(f"ok-{label}")
        store.commit(tx)
        tx = store.begin(); tx.insert_child(f"c-ok-{label}", f"ok-{label}")
        store.commit(tx)
        tx = store.begin(); tx.insert_parent(f"gone-{label}"); store.commit(tx)
        tx = store.begin(); tx.delete_parent(f"gone-{label}"); store.commit(tx)

    def test_before_and_after_switch(self):
        store = VersionedStore()
        idx = FKIndex(store)
        seed(store, n_parents=10)

        # 长读在重建前打开:它 pin 的旧代索引必须全程可用
        long_snap = store.snapshot()
        self.assertEqual(long_snap.fk_base[0], idx.active)

        ran_in_scan = threading.Event()

        def on_chunk(h):
            if ran_in_scan.is_set():
                return
            ran_in_scan.set()
            # —— 切换前:重建进行中,旧代索引仍在服务校验 ——
            self.assertIsNot(idx.state, RebuildState.IDLE)
            self._battery(store, "before")

        h = idx.start_rebuild(chunk_size=2, on_chunk=on_chunk)
        h.join(5)
        ran_in_scan.wait(2)
        self.assertTrue(h.switched)

        # —— 切换后:新代索引服务校验,同一组电池结论不变 ——
        self._battery(store, "after")

        self.assertTrue(idx.active_matches_live())
        assert_no_orphans_anywhere(store, self)

        # 长读的旧代视图未被后续写入污染
        self.assertTrue(long_snap.parent_exists("p1"))
        self.assertFalse(long_snap.parent_exists("ok-before"))
        self.assertIsNotNone(long_snap.get(PARENT, "p1"))

        # 旧代因长读 pin 而保留;释放后被回收
        retained = idx.retained_generations()
        self.assertTrue(any(g is long_snap.fk_base[0] for g in retained))
        old = long_snap.fk_base[0]
        long_snap.release()
        self.assertNotIn(old, idx.generations)

    def test_long_read_spans_two_rebuilds(self):
        store = VersionedStore()
        idx = FKIndex(store)
        seed(store, n_parents=6)
        snap = store.snapshot()
        g0 = snap.fk_base[0]

        h1 = idx.start_rebuild(chunk_size=2); h1.join(5)
        t = store.begin(); t.insert_parent("between"); store.commit(t)
        h2 = idx.start_rebuild(chunk_size=2); h2.join(5)

        self.assertFalse(snap.parent_exists("between"))
        self.assertTrue(snap.parent_exists("p0"))
        # 中间代际无人 pin,切换后立即回收;只有长读 pin 的 g0 被保留
        retained = idx.retained_generations()
        self.assertEqual(len(retained), 1)
        self.assertIs(retained[0], g0)
        snap.release()
        self.assertEqual(idx.retained_generations(), [])
        self.assertTrue(idx.active_matches_live())


class TestPolicyTradeoff(unittest.TestCase):

    def test_naive_old_index_both_false_positive_and_negative(self):
        store = VersionedStore()
        idx = FKIndex(store, policy=Policy.NAIVE_OLD_INDEX)
        seed(store, n_parents=5)
        h = idx.start_rebuild(chunk_size=2, paused=True)
        wait_paused(h)

        # 假阳性:重建期间新增的父键不在旧代索引里,合法子行被误拒
        t = store.begin(); t.insert_parent("fresh"); store.commit(t)
        t = store.begin(); t.insert_child("c-fresh", "fresh")
        with self.assertRaises(FKViolationError):
            store.commit(t)

        # 假阴性:删掉一个 *旧代索引里本来就有* 的父键,旧代仍显示存在,
        # 引用它的孤儿子行被错误放行
        t = store.begin(); t.delete_parent("p4"); store.commit(t)
        t = store.begin(); t.insert_child("c-doomed", "p4")
        store.commit(t)  # naive 策略下放行 —— 这正是取舍要避免的结果
        self.assertIsNone(store.live(PARENT, "p4"))
        self.assertIsNotNone(store.live(CHILD, "c-doomed"))

        h.resume(); h.join(5)
        self.assertTrue(h.switched)

    def test_delta_corrected_never_blocks_but_stays_exact(self):
        store = VersionedStore()
        idx = FKIndex(store, policy=Policy.DELTA_CORRECTED)
        seed(store, n_parents=5)
        h = idx.start_rebuild(chunk_size=2, paused=True)
        wait_paused(h)

        # 重建中(含基线暂停时)删除父键不被阻塞
        t = store.begin(); t.insert_parent("d"); store.commit(t)
        t = store.begin(); t.delete_parent("d")
        store.commit(t)  # 不抛异常、不等待
        # 同键立刻重插并挂子行:旧代+日志重放给出精确 frontier 答案
        t = store.begin(); t.insert_parent("d"); store.commit(t)
        t = store.begin(); t.insert_child("c-d", "d"); store.commit(t)
        # 删掉 d 后再引用 -> 孤儿仍被精确拦截
        t = store.begin(); t.delete_child("c-d"); t.delete_parent("d")
        store.commit(t)
        t = store.begin(); t.insert_child("c-orphan", "d")
        with self.assertRaises(FKViolationError):
            store.commit(t)

        self.assertEqual(idx.blocked_waits, 0)
        h.resume(); h.join(5)
        self.assertTrue(idx.active_matches_live())

    def test_block_deletes_policy_waits_until_switch(self):
        store = VersionedStore()
        idx = FKIndex(store, policy=Policy.BLOCK_DELETES)
        seed(store, n_parents=5)
        h = idx.start_rebuild(chunk_size=2, paused=True)
        wait_paused(h)

        worker_done = threading.Event()
        worker_err = []

        def worker():
            try:
                t = store.begin()
                t.insert_parent("blocked-key"); store.commit(t)
                t = store.begin(); t.delete_parent("blocked-key")
                store.commit(t)  # 应在条件变量上等到切换完成
                worker_done.set()
            except BaseException as exc:  # noqa: BLE001
                worker_err.append(exc)

        th = threading.Thread(target=worker)
        th.start()
        time.sleep(0.1)
        self.assertFalse(worker_done.is_set(), "删除应被阻塞到切换之后")
        self.assertGreaterEqual(idx.blocked_waits, 1)

        h.resume()
        self.assertTrue(worker_done.wait(3))
        h.join(5)
        th.join(2)
        self.assertEqual(worker_err, [])
        self.assertIs(idx.state, RebuildState.IDLE)
        self.assertTrue(idx.active_matches_live())


if __name__ == "__main__":
    unittest.main()
