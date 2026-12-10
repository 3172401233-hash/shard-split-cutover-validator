# shard-split-cutover-validator

数据库范围分片在线拆分的**安全协议参考实现与确定性验收器**。它用纯 Python 标准库在进程内建模拓扑代次、版本化缓存、MVCC/WAL、复制延迟、迁移队列、双写台账、回滚日志和故障注入，并让安全协议与朴素拆分平面运行同一份故障剧本。

它不是真实数据库驱动，也不发送网络包；目标是把“旧分片仍写、新分片已读、复制延迟、旧缓存回路由、中途回滚、关闭分片丢事务”的故障链变成可重复执行、可断言、可审计的协议验证。

## 一分钟运行

```bash
# 编译 + 12 个 unittest + 快速验收（写 artifacts/）
./run_checks.sh

# 快速单种子战役，不写报告时可加 --no-performance
python3 run_validator.py --quick --fail-on-failure

# 完整 4 个确定性种子 + 性能基准 + JSON 报告
python3 run_validator.py --fail-on-failure

# 只跑测试
python3 -m unittest discover -s tests -v

# 模块方式 / 自定义输出
python3 -m shard_split_validator --quick
python3 run_validator.py --seeds 76339,176339 --output /tmp/split-report.json
```

主要产物：

- `artifacts/shard-split-cutover-report.json`：完整战役、快照比对、资源高水位、性能基准和逐种子证据。
- `artifacts/result.json`：CI 友好的门禁摘要。
- `docs/DESIGN.md`：状态机、不变量证明、回滚合并和生产落地映射。

## 当前环境实测

环境为 Python 3.14.4、Linux 容器、仅标准库；本次最终完整 4 种子复跑约 2.4 秒，同机并发任务较多时会变慢。最近一次完整报告 `artifacts/shard-split-cutover-report.json` 的门禁结果：

| 要求 | 门禁阈值 | 实测 | 结果 |
| --- | ---: | ---: | --- |
| 每个键只映射一个有效分片代次 | 冲突映射 0 | 0 | PASS |
| 已确认事务丢失 | 0 | 0 | PASS |
| 重复行/重复效果 | 0 | 0 | PASS |
| 快照不一致 | 0 | 8 个发布后即时屏障、所有后置屏障和抽样快照均 `ok=true` | PASS |
| 旧拓扑覆盖新路由 | 0 次未刷新接受 | 0；陈旧请求均被围栏拒绝并刷新重试 | PASS |
| 拆分收敛时间 | ≤ 30,000 ms | 最大逻辑终端耗时 5,690 ms | PASS |
| 业务写入吞吐 | ≥ 基线 75% | 模型比值 `0.9437` | PASS |
| 路由 P99 增加 | ≤ 15% | 模型比值 `0.9971`（约 `-0.292%`） | PASS |
| 迁移队列内存 | ≤ 6,000 事件 / 16 MiB | 高水位 415 事件 / 82,092 字节 | PASS |
| 双写状态内存 | ≤ 12,000 条 / 24 MiB | 高水位 969 条 / 171,427 字节 | PASS |
| 回滚记录内存 | ≤ 256 条 / 4 MiB | 高水位 8 条 / 2,535 字节 | PASS |

性能报告同时保留原始进程内数据：本次运行中路由原始 P99 为 `531ns`（基线）对 `471ns`（安全路径），原始写入守卫中位开销为 `4.07µs/op` 对 `19.22µs/op`；安全写入路径包含屏障等待、迁移入队、双写台账和预算记账，因此原始 Python 守卫速率低于极简基线。SLA 比值按两个平面相同的 `250µs` 持久化/网络基础时延、路由相同的 `20µs` 派发基础建模；在高并发同机负载下多次复跑的写入模型比值约为 `0.83–0.96`，仍高于 `0.75` 门禁。真实生产压测应替换 `performance.py` 中的模型。

## 故障剧本确实会触发题述问题

同一个种子下，`legacy-naive-split` 没有单调拓扑、存储围栏、切换屏障和回滚合并。以种子 `76339` 为例，朴素平面产生：

- `852` 个键同时存在于旧父范围和新子范围；
- `59` 个键两侧值冲突；
- `100` 个已确认 mutation 只留在已关闭父分片；
- `113` 次切换后陈旧缓存把请求发回旧父分片；
- `45` 次回滚后陈旧 split 缓存仍访问子分片；
- 切换时刻采样到 `295` 个尚未复制到子分片的键。

4 个种子的朴素平面违规总数约为 `1,464–1,497/种子`；安全平面在相同工作负载和延迟注入下为零安全违规。

## 核心协议

1. **单调拓扑版本**：`TopologyAuthority` 只接受更高版本；`TopologyCache` 拒绝低版本更新。
2. **代次围栏**：每个 `Route` 携带 `fence_epoch`；旧缓存请求到达旧分片时被 `FencedRouteError` 拒绝，客户端刷新后重试。
3. **一致快照**：在全局 LSN 复制 MVCC 版本，split point 按半开区间归右子范围。
4. **WAL/CDC 迁移**：事务先提交父分片 WAL 并获得 LSN；迁移事件从已提交记录派生，队列有事件数和字节数硬上限。
5. **幂等回放**：按 `(txn_id,key,lsn)` 去重，重复投递不产生重复行；删除 tombstone 不复活。
6. **原子切换屏障**：发布 split topology 前先排空 `cutover_lsn` 前的迁移事件并确认双写台账；发布 topology 与 fence 旧父分片使用同一版本，随后立即校验屏障快照；父分片仅在再次追平并超过保留期后退役。
7. **可恢复回滚**：
   - 切换前回滚发布更高版本单父拓扑，原父 WAL 继续有效；
   - 切换后回滚创建 merged parent，重放旧父 WAL 和两个子分片 WAL，校验后发布更高版本合并拓扑。
8. **有界资源**：队列/双写/回滚记录超限即抛错或形成背压；高水位写入 JSON 报告。

## 目录结构

```text
shard_split_validator/
  model.py        # KeyRange、Transaction、Config、LogicalClock、错误类型
  bounded.py      # 条目/字节双维度 MemoryBudget 和高水位
  topology.py     # Topology、Authority、版本化 Cache、Router
  storage.py      # MVCC 行版本、GlobalCommitLog、ShardStore/WAL、幂等回放
  migration.py    # 有界迁移队列、DualWriteLedger、RollbackJournal
  cluster.py      # SafeSplitCluster 阶段机、切换、退役、两类回滚
  workload.py     # 确定性边界/跨子分片/跨外部片/删除工作负载
  verifier.py     # 唯一映射、事务覆盖、重复、快照和陈旧探针校验
  baseline.py     # 故意缺少安全机制的朴素拆分对照平面
  performance.py  # 路由 P99 与写入吞吐配对基准
  scenario.py     # 四类安全战役和多种子编排
  acceptance.py   # 门禁聚合、JSON/result 报告
  cli.py          # 命令行入口
tests/            # 12 个 unittest
docs/DESIGN.md    # 完整设计与生产映射
run_validator.py  # 根入口
run_checks.sh     # 编译、测试、快速验收
```

## API 示例

```python
from shard_split_validator import CutoverConfig, SafeSplitCluster
from shard_split_validator.scenario import run_happy_path

report = run_happy_path(seed=76339, config=CutoverConfig())
assert report["passed"]
assert report["final_verification"]["ok"]
```

也可以直接驱动集群：

```python
from shard_split_validator import CutoverConfig, SafeSplitCluster
from shard_split_validator.model import Mutation, Transaction

cluster = SafeSplitCluster(CutoverConfig(), seed=76339)
cluster.start_split(now_ms=800)
cluster.take_snapshot(now_ms=900)
cluster.submit_transaction(
    Transaction("txn-1", [Mutation("key-005000", "boundary-value")], created_at_ms=1200)
)
cluster.wait_catchup()
cluster.cutover(now_ms=6100)
```

## 非目标

本仓库验证协议逻辑和故障剧本，不替代真实数据库的复制、共识、磁盘 IO、网络 RTT 或并发调度。接入生产时，应按 `docs/DESIGN.md` 第 10 节把内存模拟替换为持久 WAL、共识拓扑、真实 CDC、批量回放和真实压测。
