"""版本化存储与提交序的基础测试。"""

import threading
import unittest

from mvccstore import ConflictError, FKViolationError, VersionedStore
from mvccstore.fk import FKIndex, Policy
from mvccstore.store import CHILD, PARENT


def make_store(policy=Policy.DELTA_CORRECTED):
    store = VersionedStore()
    index = FKIndex(store, policy=policy)
    return store, index


class TestBasics(unittest.TestCase):

    def test_commit_order_drives_csn_and_visibility(self):
        store, idx = make_store()
        t1 = store.begin()
        t1.insert_parent("p1", v=1)
        csn1 = store.commit(t1)
        t2 = store.begin()
        t2.insert_parent("p2", v=2)
        csn2 = store.commit(t2)
        self.assertEqual(csn1 + 1, csn2)
        self.assertEqual(store.frontier_csn, csn2)

        snap = store.snapshot()
        self.assertEqual(snap.snapshot_csn, csn2)
        self.assertIsNotNone(snap.get(PARENT, "p1"))
        self.assertIsNotNone(snap.get(PARENT, "p2"))
        snap.release()

        # 老快照看不到新提交(快照隔离)
        old = store.snapshot()
        t3 = store.begin()
        t3.insert_parent("p3", v=3)
        store.commit(t3)
        self.assertIsNone(old.get(PARENT, "p3"))
        self.assertIsNotNone(store.snapshot().get(PARENT, "p3"))
        old.release()

    def test_version_chain_delete_and_reinsert(self):
        store, idx = make_store()
        for i in range(3):
            t = store.begin()
            if i == 1:
                t.delete_parent("p")
            else:
                t.insert_parent("p", gen=i)
            store.commit(t)
        # csn1: insert, csn2: delete, csn3: reinsert
        self.assertIsNotNone(store.visible_at(PARENT, "p", 1))
        self.assertIsNone(store.visible_at(PARENT, "p", 2))
        self.assertIsNotNone(store.visible_at(PARENT, "p", 3))
        self.assertEqual(store.visible_at(PARENT, "p", 3), {"gen": 2})

    def test_snapshot_holds_historical_read_during_later_changes(self):
        store, idx = make_store()
        t = store.begin(); t.insert_parent("p1", v=1); store.commit(t)
        snap = store.snapshot()
        t = store.begin(); t.delete_parent("p1"); store.commit(t)
        t = store.begin(); t.insert_parent("p2", v=2); store.commit(t)
        self.assertIsNotNone(snap.get(PARENT, "p1"))   # 长读保留旧视图
        self.assertIsNone(snap.get(PARENT, "p2"))
        self.assertTrue(snap.parent_exists("p1"))
        self.assertFalse(snap.parent_exists("p2"))
        snap.release()

    def test_write_write_conflict_first_committer_wins(self):
        store, idx = make_store()
        t = store.begin(); t.insert_parent("p", v=0); store.commit(t)
        a = store.begin()
        b = store.begin()
        a.update_parent("p", v=1)
        b.update_parent("p", v=2)
        store.commit(a)
        with self.assertRaises(ConflictError):
            store.commit(b)
        self.assertTrue(b.aborted)

    def test_fk_orphan_and_restrict(self):
        store, idx = make_store()
        t = store.begin(); t.insert_parent("p1"); store.commit(t)
        t = store.begin(); t.insert_child("c1", "p1"); store.commit(t)

        bad = store.begin(); bad.insert_child("c2", "ghost")
        with self.assertRaises(FKViolationError):
            store.commit(bad)

        dele = store.begin(); dele.delete_parent("p1")
        with self.assertRaises(FKViolationError):
            store.commit(dele)

        ok = store.begin(); ok.delete_child("c1"); ok.delete_parent("p1")
        store.commit(ok)
        self.assertTrue(idx.active_matches_live())

    def test_same_txn_parent_then_child(self):
        store, idx = make_store()
        t = store.begin()
        t.insert_parent("p9")
        t.insert_child("c9", "p9")
        store.commit(t)
        self.assertTrue(idx.active_matches_live())

    def test_same_txn_delete_parent_then_child_rejected(self):
        store, idx = make_store()
        t = store.begin(); t.insert_parent("p"); store.commit(t)
        t = store.begin()
        t.delete_parent("p")
        t.insert_child("c", "p")
        with self.assertRaises(FKViolationError):
            store.commit(t)


if __name__ == "__main__":
    unittest.main()
