#!/usr/bin/env python3 -I
"""端到端演示:版本化事务存储 + 外键索引后台重建的完整生命周期。

运行: python3 -I demo.py
"""

import os
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from mvccstore import FKViolationError, VersionedStore  # noqa: E402
from mvccstore.fk import FKIndex, Policy, RebuildState  # noqa: E402
from mvccstore.store import PARENT  # noqa: E402


def banner(title: str) -> None:
    print(f"\n{'=' * 68}\n{title}\n{'=' * 68}")


def commit_ok(store, desc, fn):
    t = store.begin()
    fn(t)
    csn = store.commit(t)
    print(f"  [csn={csn:>2}] OK   {desc}")
    return csn


def commit_reject(store, desc, fn):
    t = store.begin()
    fn(t)
    try:
        store.commit(t)
    except FKViolationError as e:
        print(f"  [ -- ] 拒绝 {desc}: {e}")
        return
    raise AssertionError(f"本应拒绝: {desc}")


def main() -> None:
    banner("0. 初始化两张固定表 parent / child,外键 child.parent_key -> parent")
    store = VersionedStore()
    idx = FKIndex(store, policy=Policy.DELTA_CORRECTED)
    print(f"  提交序起点 frontier_csn={store.frontier_csn}, "
          f"活跃代际={idx.active.gen_id}")

    banner("1. 事务提交序驱动版本与快照隔离")
    commit_ok(store, "插入父键 p1..p5",
              lambda t: [t.insert_parent(f"p{i}") for i in range(1, 6)])
    commit_ok(store, "p1 下挂子行 c1", lambda t: t.insert_child("c1", "p1"))
    long_snap = store.snapshot()  # 长读开始,pin 住当前活跃代际
    print(f"  长读快照 csn={long_snap.snapshot_csn} 建立, "
          f"pin 代际 {long_snap.fk_base[0].gen_id}")
    commit_ok(store, "删除父键 p5(无引用,合法)", lambda t: t.delete_parent("p5"))
    print(f"  长读视图里 p5 仍存在: {long_snap.parent_exists('p5')} "
          f"(frontier 已不存在: {store.live(PARENT, 'p5') is None})")

    banner("2. 启动后台重建:基线扫描(暂停)→ 增量追平 → 查询切换")
    h = idx.start_rebuild(chunk_size=2, paused=True)
    h.paused.wait(2)
    print(f"  重建状态={idx.state.value}, 基线水位={h.base_watermark}, "
          f"旧代际={idx.active.gen_id} 冻结,新代际={h.new_gen.gen_id} 构建中")

    banner("3. 重建期间写入照常:插子行 / 删父行,且校验依然精确")
    commit_ok(store, "新父键 p6 + 子行 c6(旧代索引里没有 p6)",
              lambda t: (t.insert_parent("p6"), t.insert_child("c6", "p6")))
    commit_ok(store, "删除无引用父键 p4", lambda t: t.delete_parent("p4"))
    commit_reject(store, "引用已删除 p4 的孤儿子行",
                  lambda t: t.insert_child("c-orphan", "p4"))
    commit_reject(store, "删除仍被子行引用的 p1(RESTRICT)",
                  lambda t: t.delete_parent("p1"))
    print(f"  此刻旧代际仍在服务校验: active.gen_id={idx.active.gen_id}, "
          f"状态={idx.state.value}")

    banner("4. 放行基线扫描,增量追平重放提交日志,锁内原子切换查询入口")
    h.resume()
    h.join(5)
    print(f"  切换完成: switched={h.switched}, 新活跃代际={idx.active.gen_id}, "
          f"水位={idx.active.watermark}, 状态={idx.state.value}")
    print(f"  活跃代际与活跃表精确一致: {idx.active_matches_live()}")
    print(f"  被长读 pin 的旧代际仍保留: "
          f"{[g.gen_id for g in idx.retained_generations()]}")

    banner("5. 切换后同一组校验:不放行孤儿,也不误拒合法写入")
    commit_ok(store, "新父键 p7 + 子行 c7",
              lambda t: (t.insert_parent("p7"), t.insert_child("c7", "p7")))
    commit_reject(store, "幽灵父键的孤儿子行",
                  lambda t: t.insert_child("c-ghost", "ghost"))
    commit_ok(store, "先删子行 c6 再删父行 p6(级联合法)",
              lambda t: (t.delete_child("c6"), t.delete_parent("p6")))
    print(f"  不变量自检 active_matches_live={idx.active_matches_live()}")

    banner("6. 长读释放 → 旧代际索引回收")
    print(f"  释放前长读历史视图 p5={long_snap.parent_exists('p5')}, "
          f"p7={long_snap.parent_exists('p7')}")
    long_snap.release()
    print(f"  释放后保留的旧代际: {idx.retained_generations()}")

    banner("7. 一次扫描中断:中断期间写入照常,中断后状态精确且可再重建")
    h2 = idx.start_rebuild(chunk_size=2, paused=True)
    h2.paused.wait(2)
    commit_ok(store, "中断窗口内插入父键 p8", lambda t: t.insert_parent("p8"))
    commit_reject(store, "中断窗口内的孤儿仍被拦截",
                  lambda t: t.insert_child("c-x", "p8-nope"))
    h2.interrupt()
    h2.resume()
    h2.join(5)
    print(f"  中断计数={idx.rebuilds_aborted}, 半成品未上线, "
          f"合成代际精确: {idx.active_matches_live()}")
    h3 = idx.start_rebuild(chunk_size=4)
    h3.join(5)
    print(f"  中断后再次重建并切换成功: switched={h3.switched}, "
          f"精确={idx.active_matches_live()}")

    banner("8. 取舍对照:BLOCK_DELETES 策略在重建期间阻塞父键删除")
    store2 = VersionedStore()
    idx2 = FKIndex(store2, policy=Policy.BLOCK_DELETES)
    t = store2.begin(); t.insert_parent("d1"); store2.commit(t)
    hb = idx2.start_rebuild(chunk_size=2, paused=True)
    hb.paused.wait(2)
    done = threading.Event()

    def blocked_delete():
        t = store2.begin(); t.delete_parent("d1")
        store2.commit(t)
        done.set()

    th = threading.Thread(target=blocked_delete)
    th.start()
    time.sleep(0.1)
    print(f"  重建中删除被阻塞: worker_done={done.is_set()}, "
          f"等待计数={idx2.blocked_waits}")
    hb.resume(); hb.join(5); th.join(2)
    print(f"  切换后删除放行: worker_done={done.is_set()}, "
          f"状态={idx2.state.value}")

    banner("全部场景通过:提交序 / 基线扫描 / 增量追平 / 查询切换已接通,\n"
           "切换前后既不放行孤儿行,也不误拒合法写入。")


if __name__ == "__main__":
    main()
