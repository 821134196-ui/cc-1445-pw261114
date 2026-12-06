"""并发压力:多写者 + 周期性重建(含随机中断),全局不变量校验。"""

import random
import threading
import unittest

from mvccstore import ConflictError, FKViolationError, VersionedStore
from mvccstore.fk import FKIndex, Policy, RebuildState
from mvccstore.store import CHILD, PARENT


class TestStress(unittest.TestCase):

    def test_churn_with_concurrent_rebuilds(self):
        rng = random.Random(20261206)
        store = VersionedStore()
        idx = FKIndex(store, policy=Policy.DELTA_CORRECTED)
        stop = threading.Event()
        stats = {"commits": 0, "fk_rejected": 0, "conflicts": 0}
        stats_lock = threading.Lock()

        # 预置一些父键
        t = store.begin()
        for i in range(8):
            t.insert_parent(f"seed-{i}")
        store.commit(t)

        def writer(wid: int):
            local = random.Random(rng.random())
            i = 0
            while not stop.is_set():
                i += 1
                tx = store.begin()
                kind = local.randrange(5)
                try:
                    if kind == 0:  # 插父
                        tx.insert_parent(f"w{wid}-{i}")
                    elif kind == 1:  # 插子,随机挑父键(约 1/4 挑不存在的)
                        pool = store.all_live_keys(PARENT)
                        pk = (local.choice(pool) if pool and local.random() > 0.25
                              else f"ghost-{local.randrange(100000)}")
                        tx.insert_child(f"c-w{wid}-{i}", pk)
                    elif kind == 2:  # 删无引用父键(RESTRICT 会挡掉有引用的)
                        pool = store.all_live_keys(PARENT)
                        if pool:
                            tx.delete_parent(local.choice(pool))
                    elif kind == 3:  # 删子
                        pool = store.all_live_keys(CHILD)
                        if pool:
                            tx.delete_child(local.choice(pool))
                    else:  # 同事务插父+插子
                        pk = f"pair-w{wid}-{i}"
                        tx.insert_parent(pk)
                        tx.insert_child(f"c-{pk}", pk)
                    store.commit(tx)
                    with stats_lock:
                        stats["commits"] += 1
                except FKViolationError:
                    store.rollback(tx)
                    with stats_lock:
                        stats["fk_rejected"] += 1
                except ConflictError:
                    store.rollback(tx)
                    with stats_lock:
                        stats["conflicts"] += 1

        def rebuilder():
            r = random.Random(7)
            while not stop.wait(0.03):
                with store.lock:
                    busy = idx.state != RebuildState.IDLE
                if busy:
                    continue
                h = idx.start_rebuild(chunk_size=r.choice([1, 3, 16]))
                if r.random() < 0.4:
                    # 随机一次扫描中断
                    threading.Timer(r.uniform(0.002, 0.02),
                                    h.interrupt).start()
                try:
                    h.join(10)
                except Exception:
                    raise

        threads = [threading.Thread(target=writer, args=(w,))
                   for w in range(5)]
        rb = threading.Thread(target=rebuilder)
        for th in threads:
            th.start()
        rb.start()

        stop.wait(4.0)
        stop.set()
        for th in threads:
            th.join(5)
        rb.join(10)

        self.assertIs(idx.state.value, "idle")
        self.assertGreater(stats["commits"], 50)
        self.assertGreater(stats["fk_rejected"], 0, "压力中应出现并拦截孤儿")
        self.assertTrue(idx.active_matches_live())

        # 不变量 1:全历史每个 CSN 都不存在孤儿子行
        parents, children = set(), set()
        for rec in store.commit_log:
            for _t, k, _i, dele in rec.parent_writes:
                parents.discard(k) if dele else parents.add(k)
            for _t, k, _i, dele in rec.child_writes:
                if dele:
                    children.discard(k)
                else:
                    children.add(k)
            for ck in children:
                row = store.visible_at(CHILD, ck, rec.csn)
                if row is not None:
                    self.assertIn(row["parent_key"], parents,
                                  f"csn={rec.csn} 孤儿 {ck}")

        # 不变量 2:frontier 上所有存活子行均有存活父行
        for ck in store.all_live_keys(CHILD):
            row = store.live(CHILD, ck)
            self.assertIsNotNone(store.live(PARENT, row["parent_key"]))

        # 不变量 3:再做一次干净重建,结果仍与活跃表一致
        h = idx.start_rebuild(chunk_size=7)
        h.join(5)
        self.assertTrue(h.switched)
        self.assertTrue(idx.active_matches_live())


if __name__ == "__main__":
    unittest.main()
