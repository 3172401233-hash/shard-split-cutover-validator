# Shard Split Cutover Protocol Design

本项目是一个纯 Python 标准库、确定性、离线运行的范围分片在线拆分安全协议参考与验收器。它不连接真实数据库，而是在进程内建模拓扑权威、版本化缓存、MVCC/WAL、复制队列、双写台账、回滚日志和故障导演，并用同一剧本对比朴素拆分平面。

## 1. 要消除的故障链

题面中的事故由以下顺序组成：

1. 父范围 `[parent_start, parent_end)` 在 split point 被拆成两个半开子范围。
2. 新子分片已经开始提供读取，但父分片仍接收写入。
3. 复制延迟使已提交事务尚未到达子分片。
4. 拓扑缓存未按版本失效，请求仍被发回旧父分片。
5. 切换或回滚缺少原子版本屏障、存储围栏和提交屏障。
6. 回滚后，同一逻辑键在旧/新代次中都有物理副本；只存在于已关闭父分片 WAL 中的已确认事务无法被新路由发现。

安全协议的目标不是“让所有副本永远相同”，而是保证任意时刻只有一个**有效路由代次**，并且所有已确认事务都能通过 WAL/幂等回放进入该代次。

## 2. 核心身份与代次

每个路由项包含：

```text
Route(KeyRange, shard_id, generation_id, endpoint, fence_epoch)
```

- `KeyRange` 使用半开区间 `[start, end)`；split point 本身属于右子范围。
- `generation_id` 标识一个不可变分片代次，例如 `SPLIT-76339-0001-L-g2`。
- `fence_epoch` 是拓扑版本号。旧缓存即使仍持有旧 `Route`，其 epoch 也低于存储当前围栏。
- `Topology.version` 由 `TopologyAuthority` 单调发布；`TopologyCache.update` 只接受更高版本。

因此，旧拓扑只能作为历史对象存在，不能覆盖当前路由。陈旧缓存请求到达旧分片时，存储层抛出 `FencedRouteError`；客户端刷新拓扑并重试一次。失败发生在全局 LSN 分配和任何存储提交之前，所以重试不会产生重复事务号。

## 3. 阶段状态机

成功路径：

```text
PLANNED
  -> SNAPSHOTTING        # 在全局 commit LSN 上复制一致快照
  -> MIRRORING           # 父分片继续提交；WAL/CDC 事件进入有界迁移队列
  -> CATCHING_UP         # 泵取延迟事件，等待 dual-write 记录全部 APPLIED
  -> CUTTING_OVER        # 先确认 cutover barrier 已追平，再发布 v+1 topology 并 fence
  -> CUTOVER_COMMITTED   # 发布后校验 barrier 快照；退役前再次等待队列排空
  -> RETIRED             # 保留 WAL/回滚记录超过保留期后关闭父分片
  -> COMPLETED
```

关键顺序：

1. 初始快照在 `snapshot_lsn` 上复制父分片的 MVCC 版本，并按子范围过滤。
2. 业务事务先在权威父分片提交并写入 `GlobalCommitLog`/WAL，获得全局 LSN；只有提交成功后客户端才收到确认。
3. 迁移事件从已提交事务派生，而不是依赖客户端“双写成功”。即使队列暂时积压，也可从 WAL 重建。
4. `cutover_lsn = cutover 时刻的最大全局 LSN`。
5. 发布前执行 barrier catch-up：`cutover_lsn` 对应的迁移事件全部回放，且该 split 的 dual-write 记录均为 `APPLIED`；否则切换失败并保留原拓扑。
6. 原子发布 split topology 与 fence 旧父分片使用同一个版本号；发布返回后立即用 `verify_snapshot_at(cutover_lsn, new_topology)` 校验完整快照。
7. 切换后关闭 CDC 镜像入口；新写入直接按新拓扑进入子分片，不会重复进入迁移队列。
8. 父分片退役前再次等待队列排空，并检查父 WAL 最后 LSN 不超过切换屏障；超过保留期后才关闭。

## 4. 跨分片事务与幂等

一个事务可以包含：

- 同一父范围中的多个键；
- 跨越 split point 的左右子范围键；
- 父范围键和外部现有分片键。

`Transaction` 有全局唯一 `txn_id` 和一个全局 `commit_lsn`。提交时按当前拓扑把变更分组到不同 `ShardStore`；同一事务在多个分片上使用相同 `txn_id`/LSN。

回放使用逐键幂等规则：

```text
(txn_id, key) 已存在且 (lsn, value) 相同 -> 跳过，计为 idempotent replay
(txn_id, key) 已存在但内容冲突           -> 报错，不静默覆盖
新行                                      -> 按 LSN 插入 MVCC 历史
```

这保证至少一次传输、重复投递和跨子分片事务子集合并都不会产生重复效果。删除以 tombstone 版本保留，不会被旧快照回放复活。

## 5. 快照读取

快照读取必须显式指定 `snapshot_lsn`：

- `ShardStore.snapshot_at(lsn)` 返回所有 `commit_lsn <= lsn` 的最新可见版本。
- `verify_snapshot_at` 用 `GlobalCommitLog.expected_snapshot(lsn)` 重建期望状态，再按当前拓扑合并各有效分片快照。
- 因为同一事务的所有 mutation 共享一个 LSN，快照在该 LSN 上要么看到整个已提交事务，要么看不到未提交事务。
- 验收战役在切换屏障和多个确定性 LSN 上抽样比对；完整报告中的 `sample_snapshots_ok` 和各 `snapshot.ok` 必须为 true。

## 6. 两种回滚

### 切换前回滚

当状态仍在 `PLANNED/SNAPSHOTTING/MIRRORING/CATCHING_UP/VALIDATING`：

1. 停止新的镜像入队。
2. 泵出已到期事件，但把子分片代次标记为 `ABORTED`；这些物理副本不是有效路由。
3. 发布版本更高的 `rollback-single` topology，仍指向原父分片代次，但把 fence epoch 提升到新版本。
4. 主缓存更新；持有 split 草案或旧版本的缓存随后刷新。
5. 所有已确认写入始终在父分片 WAL 中，因此不丢事务。

即使回滚目标是“回到单父范围”，也使用新的拓扑版本，而不是把权威版本号倒回旧值。这样旧缓存不可能用低版本覆盖回滚路由。

### 切换后回滚

当 split topology 已提交，甚至父分片已关闭：

1. 等待迁移队列和双写状态排空，取得 `rollback_barrier_lsn`。
2. 创建新的 `parent-merged-g<version>` 代次。
3. 从旧父分片保留的 WAL 重放切换前权威提交。
4. 回放左右子分片 WAL 中的所有记录；逐键幂等合并切换后直接写入和已迁移记录。
5. 用全局提交日志重建父范围期望状态，校验 merged store 的键集合和值。
6. 发布更高版本的 `rollback-merged-single` topology，指向 merged parent； fence 两个子分片到 `ABORTED`。
7. 回滚后新写入进入 merged parent；陈旧 v1/v2 缓存的写入被围栏拒绝并刷新重试。

这把“回滚”实现为一次有屏障的反向合并，而不是把路由指针简单改回一个可能已关闭、且缺少切换后写入的旧分片。

## 7. 有界内存

`MemoryBudget` 对三类关键瞬态状态同时限制条目数和估算字节数：

| 资源 | 默认条目上限 | 默认字节上限 | 完整 4 种子战役高水位（聚合口径） |
| --- | ---: | ---: | ---: |
| `migration_queue` | 6,000 | 16 MiB | 415 |
| `dual_write_state` | 12,000 | 24 MiB | 969 |
| `rollback_records` | 256 | 4 MiB | 8 |
| `inflight_transactions` | 4,096 | 64 MiB | 0（同步模型无在途对象） |

超限后 `reserve` 抛出 `ResourceLimitExceeded`。写入提交前会做容量预检；队列满时形成背压，而不是无限增长或静默丢事件。`run_bounds_pressure` 直接验证三类上限都会触发并可排空。

高水位在报告 `gates.resource_high_water` 和每个场景的 `resource_bounds` 中给出。生产实现应把这些预算替换为真实队列容量、分片数、单条变更大小和监控指标，并在接近阈值时限流/扩容。

## 8. 性能口径

离线参考器不能替代真实数据库压测，因此性能报告同时给出：

- 原始进程内路由解析 P50/P99；
- 原始写入准入速率和每操作守卫开销；
- 加相同固定基础时延后的 SLA 模型比值。

默认模型：

- 路由基础派发/框架基线 `route_base_us=20µs`，两个平面相同；
- 写入持久化/网络基础 `write_base_us=250µs`，两个平面相同。

一次最终 4 种子复跑的门禁结果为：路由 P99 模型比值约 `0.997`（要求增加不超过 15%），写入吞吐模型比值约 `0.944`（要求不低于基线 75%）；同机多任务竞争时写入模型比值曾降至约 `0.83`，仍通过门禁。原始安全路径包含屏障等待、迁移队列、双写台账和预算记账，因此进程内原始速率低于极简基线；这正是生产实现应通过异步 CDC、批量提交和紧凑状态进一步优化的部分。

## 9. 故障剧本

每个种子运行四类安全战役：

- `happy-path-cutover`：复制延迟、边界热点、跨边界事务、跨外部分片事务、删除、陈旧缓存探针、快照抽样、父分片退役。
- `rollback-before-cutover`：切换前注入回滚。
- `rollback-after-cutover-closed-parent`：切换后等待、退役关闭旧父分片、再回滚并反向合并。
- `bounded-memory-pressure`：填满迁移队列、双写状态和回滚日志上限。

另外运行 `legacy-naive-split` 对照平面。它没有单调拓扑、存储围栏、提交屏障、幂等合并和回滚重建；在相同种子下会产生大量双范围副本、冲突值、仅存于已关闭父分片的事务和陈旧路由覆盖。完整运行中每个种子的朴素平面违规数约为 1.17k–1.20k，证明剧本确实能复现题述故障，而安全平面为零违规。

## 10. 生产接入映射

本仓库是协议参考和验收器，不是存储引擎补丁。生产落地时建议：

1. 用共识存储保存 `Topology(version, routes, fence_epoch)`，发布采用 CAS；路由器缓存只接受更高版本并订阅版本事件。
2. 每个分片存储实现 epoch 围栏：低于当前 fencing token 的写请求拒绝；协调器捕获后刷新路由并重试。
3. 所有已确认事务先写持久 WAL/事务日志；迁移以 WAL LSN 为唯一来源，至少一次投递，接收端按 `(txn_id,key)` 和 LSN 幂等。
4. 拆分使用一致快照 + CDC 追平 + 短切换屏障；不要在子分片尚未追平 `cutover_lsn` 时关闭父分片。
5. 回滚区分切换前和切换后；切换后回滚必须反向合并新代次写入并发布更高版本拓扑。
6. 对迁移队列、双写/镜像状态、回滚记录设置硬容量、背压和告警；预算耗尽时拒绝新迁移或限流，不允许无界内存。
7. 在真实 staging 用复制延迟、网络分区、进程重启、拓扑推送乱序和高并发写入重放本剧本，并把 `performance.py` 的模型时延替换为真实 P99/吞吐。

## 11. 非目标

- 不连接真实 MySQL/PostgreSQL/CockroachDB/TiDB 等数据库，也不发送网络包。
- 不实现完整两阶段提交、分布式共识或真实复制协议；跨分片事务在进程内以全局 LSN 和原子分组提交建模。
- 逻辑时间用于确定性故障编排；性能数值是参考模型，不代表特定硬件上的真实 SLA。
