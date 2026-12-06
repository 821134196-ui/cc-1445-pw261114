# 版本化事务存储 + 可后台重建的外键校验索引

只支持两张固定表(`parent` / `child`,外键 `child.parent_key → parent`)的
版本化事务存储。外键索引可以在后台重建:重建期间插入子行、删除父行照常提交,
长读快照继续 pin 住旧代索引。事务提交序、基线扫描、增量追平、查询切换共用
同一条 CSN(commit sequence number)时间轴并完整接通。

纯标准库实现,无第三方依赖,Python 3.11+。

## 运行

```bash
python3 -I run_tests.py -v   # 17 个单元/并发测试
python3 -I demo.py           # 带讲解的端到端演示
```

(`-I` 隔离模式:不依赖当前目录与 `PYTHONPATH`,避免同名模块注入。)

## 目录结构

```
mvccstore/
  errors.py   异常:冲突、外键违约、事务中止
  store.py    版本化存储:版本链、CSN 提交序、提交日志、快照、事务
  fk.py       外键索引:代际管理、重建状态机、三种校验策略
tests/
  test_store.py    提交序/版本链/快照隔离/写冲突/基础 FK
  test_rebuild.py  扫描中断、并发删除、切换前后电池、长读 pin、策略取舍
  test_stress.py   5 写者 + 周期性重建(含随机中断)的压力与全局不变量
run_tests.py      隔离模式测试入口
demo.py           端到端演示
```

## 核心设计

### 1. 提交序是唯一时间轴 (`store.py`)

- 每行是一条版本链 `Version(begin_csn, end_csn, value)`;`value=None` 为墓碑。
  读快照用二分在链上定位 `begin_csn <= snap_csn < end_csn` 的可见版本。
- 事务写先缓存在本地,`commit` 持锁后按固定顺序处理:
  等待钩子 → 写-写冲突检查(first-committer-wins)→ FK 校验钩子
  → **分配 CSN** → 安装版本 → 写提交日志 → 提交后钩子。
- 提交日志 `CommitRecord(csn, parent_writes, child_writes)` 是增量追平与
  历史重放的唯一事实来源,不依赖任何索引状态。
- 快照在创建时登记并 pin 索引代际,释放时 unpin;旧代际零引用后回收。

### 2. 索引代际与后台重建 (`fk.py`)

一个代际 `Generation(watermark, keys, pins)` 是某 CSN 水位下全部存活父键的
集合。重建状态机:

```
IDLE ──start_rebuild──▶ SCANNING ──基线扫完──▶ CATCHING_UP ──▶ READY_TO_SWITCH
 ▲                                              (锁内重放增量)      │
 │                                                        原子替换 active
 └──────────────────────────────────────────────────────────────────┘
```

- **基线扫描**:固定在启动时的 `base_watermark` 读语义,分块进行、锁外暂停,
  因此不阻塞提交;可随时中断(`handle.interrupt()`)。
- **增量追平**:持提交锁,把 `(base_watermark, frontier]` 的提交日志父键写
  幂等重放到新代际。持锁期间没有新提交能插入,一次重放即精确追平。
- **查询切换**:锁内一次引用替换 `active = new_gen`;旧代际若仍被长读 pin
  则保留(只读),否则立即回收。
- **中断清理**:半成品绝不上线;用提交日志把旧代补到 frontier 合成替代代际,
  保证后续热更新与下一次重建从精确状态继续。

### 3. 取舍:依赖旧索引继续校验 vs. 阻塞部分父键写入

重建期间活跃代际被冻结在基线水位。对"父键在 frontier 是否存活"这个校验
问题,提供三种策略(`fk.Policy`):

| 策略 | 重建期校验方式 | 阻塞写入 | 正确性 |
|---|---|---|---|
| `DELTA_CORRECTED`(默认) | 旧代索引 + 提交日志增量重放 | 不阻塞 | 精确 |
| `BLOCK_DELETES` | 父键删除在条件变量上等到切换完成,其余照常 | 仅阻塞父键删除 | 精确 |
| `NAIVE_OLD_INDEX`(反例) | 只信冻结的旧代索引 | 不阻塞 | 假阳性+假阴性 |

`NAIVE_OLD_INDEX` 的两种错误都有测试复现:重建期新插入的父键不在旧代里,
合法子行被**误拒**(假阳性);旧代里有、重建期被删的父键仍显示存在,
孤儿子行被**放行**(假阴性)。默认策略用日志重放同时消除两者,代价仅是
提交日志区间扫描(日志本身就是追平必须保留的数据)。

### 4. 长读如何使用旧代索引

快照 pin 的代际水位可能早于或晚于快照 CSN,因此 `Snapshot.parent_exists`
以代际键集合为终点,**反向重放** `(snap_csn, gen.watermark]` 的父键写还原
快照时刻状态,完全不触碰已被热路径修改的活跃代际。

## 正确性验证

- `test_rebuild.py::TestScanInterruption`:一次扫描中断,中断窗口内插子行、
  删父行照常,孤儿仍被拦截;中断后立刻再重建并成功切换。
- `test_rebuild.py::TestConcurrentDeleteAndSwitch`:同一份"校验电池"
  (RESTRICT 拒绝、孤儿拒绝、合法写入放行)在切换前(旧代服务)与切换后
  (新代服务)各跑一遍,结论完全一致;长读跨两次重建保留旧代。
- `test_stress.py`:5 个写者持续随机写入、后台线程周期性重建且 40% 概率
  随机中断;结束后重放**全部历史 CSN** 验证从未出现过孤儿子行,并核对
  frontier 不变量与一次干净重建的结果。
