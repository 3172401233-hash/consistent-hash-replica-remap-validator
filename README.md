# Consistent Hash Replica Remap Validator

面向缓存集群成员变化时的哈希环代次分裂问题，提供一个**纯 Python 标准库、确定性、可离线运行**的协议参考实现与验收器。它不连接真实缓存或网络，而是在进程内建模客户端、路由层、环快照、令牌区间、存储副本、WAL、追平状态和迁移记录，并用固定故障战役验证题面中的安全不变量与 SLO。

## 一分钟运行

```bash
# 编译、20 个 unittest、全量种子战役、12 个交错排列和性能/资源门禁
./run_checks.sh

# 只运行测试
python3 -m unittest discover -s tests -v

# 快速验收（1 个主战役 + 2 个矩阵种子 + 性能门禁，写报告）
python3 validate.py --quick

# 不写 artifacts 报告
python3 -m hash_ring_validator --quick --no-write-report
```

全量检查会生成：

- `artifacts/hash-ring-remap-report.json`：完整门禁、战役、性能、对照基线和资源账本
- `artifacts/result.json`：机器可读的通过结果

在本机 Python 3.14、仅标准库环境多次运行 `./run_checks.sh`：20 个测试全部通过；4 个确定性主战役、12 个交错种子、朴素故障对照、性能门禁和内存上限门禁均为 `PASS`。最大成员收敛虚拟时间为 `1400 ms`，门槛 `5000 ms`；建模吞吐保持率约 `0.993–0.995`（门槛 `>= 0.80`），端到端 P99 开销比约 `1.011–1.018`（门槛 `<= 1.15`）。这些性能数字来自真实控制面计时加固定 `5000 us` 缓存服务步长的离线模型；生产部署应替换为真实网络/存储基准。

## 题面故障与强制规则

| 题面风险 | 本实现的强制机制 | 验证结果 |
| --- | --- | --- |
| 客户端、路由、存储使用不同环代次 | 环代次与 fence epoch 单调递增；只有 `COMMITTED` 当前环可提交；存储校验请求代次、fence 和 key 归属 | 旧代次写被 `StaleRingError` 拒绝 |
| 旧主和新主同时接受同一键 | 候选环先处于 `DRAFT/MIGRATING`，完成追平屏障后才在切代点安装到所有存储；切代后旧 owner 对该区间不再是当前主 | 每个哈希区间在当前环中只有一个 owner |
| 写入相互覆盖 | 每次写有全局 `write_id`、节点 WAL `log_seq` 和键版本；同 ID 重放只返回原回执；迁移按源日志顺序应用 | 预切代已确认写在新主去重回放，重复重试不增版本 |
| 重试命中未接管副本并读到旧版本 | 未激活/非 owner 副本拒绝读；读重试刷新环视图后再路由；切代屏障保证目标已应用全部确认记录 | 战役中未接管读探测被阻断，最终读始终为最新值 |
| 成员重新加入后旧环被发布为最新 | 发布层和 `RouteView` 都拒绝 `generation <= current` 的环；旧快照只保留为历史 | gen1/gen3 过期发布均被拒绝 |
| 回滚复活过期环 | 合法回滚复制旧拓扑，但分配 `current+1` 的新环代次和更高 fence，重新走迁移/追平/切代 | 回滚到 gen1 拓扑实际成为 gen5 |
| 收敛超过 5 秒 | 所有战役使用显式虚拟时间，记录成员事件到视图收敛的耗时；不变量检查硬校验 | 主战役最大 `1400 ms`，矩阵最大 `1400 ms` |
| 吞吐低于基线 80%、P99 增加超过 15% | 配对运行朴素路由基线与安全协议，测量控制面 P50/P99，并叠加固定服务步长计算端到端比值 | 吞吐约 `0.994`，P99 比约 `1.016` |
| 环快照、令牌、追平、迁移内存无上限 | `BoundedMap` 同时限制条目数和递归字节预算；环历史只保留固定数量；超限抛 `CapacityExceeded` 并原子拒绝写 | 容量门禁验证条目和字节硬上限；主战役跟踪内存约 `216 KiB`，性能战役约 `3.5 MiB` |

## 协议状态机

```text
成员变化
  -> RingCoordinator.propose_membership()
     生成 generation+1 / fence_epoch+1 的 DRAFT 候选环
  -> overlay_transfers(old_ring, candidate_ring)
     用两段弧分区叠加，得到所有 owner 变化的离散 hash interval
  -> 每个区间生成 MigrationRecord + CatchupState（有界表）

迁移与写入
  -> 旧环仍是唯一 COMMITTED 路由代次，旧主继续提交
  -> StorageNode.commit_write():
     校验 state / observed ring / generation / fence / ownership
     write_id 幂等检查 -> 容量预检 -> WAL + dedup + 版本化 KV
  -> catch_up(): 按源 WAL log_seq 批量复制区间记录
     target.apply_replicated(): 按 write_id/key_version 幂等应用

切代
  -> prepare_cutover():
     设置 barrier_offset = 区间当前最大已确认日志序号
     同步到屏障并校验目标 dedup 包含全部屏障记录
  -> commit_cutover():
     候选环 COMMITTED；所有 StorageNode.observe_ring(new_ring)
     单调安装新代次/fence；迁移记录 COMPLETED；失效节点标记 REMOVED
  -> publish_to_view(): 客户端/路由只接受更高 generation
  -> 旧视图请求收到 StaleRingError/RangeNotServedError 后刷新并重试同一 write_id

成员重加入 / 回滚
  -> 旧 RingSnapshot 只能作为历史被读取
  -> publish_external_ring(old_snapshot) 拒绝 generation <= current
  -> propose_rollback(old_generation) 复制旧拓扑但创建全新 generation/fence
     再次执行 catch-up、barrier、cutover，不能直接复活旧环
```

## 核心不变量

1. **单当前可提交代次**：`RingCoordinator.current` 是唯一 `COMMITTED` 环；环代次严格单调。
2. **单主区间**：当前环的弧集合无重叠覆盖 `[0, 2^64)`，每个弧只有一个 owner。
3. **围栏不回退**：存储只接受与已观察提交环完全匹配的 `ring_generation/fence_epoch`；旧代次写在 WAL 追加前被拒绝。
4. **已确认写不丢**：写回执在 WAL/状态写入后返回；切代屏障包含该区间所有已确认日志，目标必须具备对应 `write_id` 才能提交。
5. **重复不生效**：`write_id` 去重；迁移回放和客户端重试均为幂等，重复记录不会增加键版本。
6. **过期路由不可读旧值**：非 owner、未激活、版本不足或代次不匹配的读返回可重试错误；客户端刷新后路由到当前 owner。
7. **回滚也是新代次**：任何拓扑回退都生成新的单调环和 fence，并重新迁移。
8. **资源有硬上限**：节点、环快照、计划、迁移、追平、键、去重、WAL 和跟踪字节均有配置上限；超载返回背压错误而非无限增长。

## Python API 示例

```python
from hash_ring_validator import RingCoordinator, CacheClient, RouteView, ValidatorConfig

config = ValidatorConfig.validator()
coordinator = RingCoordinator(config)
ring = coordinator.initialize_cluster(["node-a", "node-b", "node-c"], now_ms=0, virtual_nodes=18)
client = CacheClient("client-1", RouteView("client-view", ring))

receipt = client.write_once(coordinator, "user:42", {"name": "Ada"}, now_ms=10, write_id="w-1")
print(receipt.version, receipt.primary_id, receipt.ring_generation)

plan, candidate, transfers = coordinator.propose_membership(
    ["node-a", "node-b", "node-c", "node-d"], now_ms=100, reason="add-d", virtual_nodes=18
)
coordinator.catch_up(plan.plan_id, now_ms=200)
coordinator.prepare_cutover(plan.plan_id, now_ms=1000)
cutover = coordinator.commit_cutover(plan.plan_id, now_ms=1200)
coordinator.converge_views([client.view], now_ms=1500, plan_id=plan.plan_id)

result = client.read_once(coordinator, "user:42", now_ms=1501)
print(result.value, result.owner, cutover.generation)
coordinator.assert_invariants()
```

也可以直接运行完整故障战役：

```python
from hash_ring_validator.scenario import run_safe_campaign

campaign = run_safe_campaign(seed=7)
assert campaign.passed, campaign.violations
print(campaign.max_convergence_ms, campaign.memory_high_water_bytes)
```

## 目录结构

```text
hash_ring_validator/
  model.py        # 枚举、配置、错误、请求/记录/迁移数据类和 SLO 阈值
  bounded.py      # BoundedMap、MemoryLedger、递归逻辑字节估算
  ring.py         # SHA-256 64 位哈希环、弧区间、overlay 迁移差异
  storage.py      # StorageNode：围栏校验、幂等 WAL、版本化 KV、迁移回放、读门禁
  routing.py      # RouteView/CacheClient/RouteLayer：单调视图和带刷新的重试
  coordinator.py  # RingCoordinator/RingHistory：分阶段重配置、屏障、切代、发布、不变量
  baseline.py     # 无围栏 LWW 朴素对照，复现全部原始故障
  performance.py  # 配对控制面基准、P99/吞吐模型和 SLO 门禁
  scenario.py     # 四个阶段的确定性战役和 12 种子交错矩阵
  acceptance.py   # 门禁聚合、JSON 报告、result.json 和 CLI
  cli.py          # python -m hash_ring_validator 入口
tests/            # 20 个 unittest：环算法、协议、战役、性能、CLI
validate.py       # 根目录验收入口
run_validator.py  # 兼容入口
run_checks.sh     # compileall + unittest + 全量验收
docs/DESIGN.md    # 形式化时序、生产映射和取舍
```

## 测试覆盖

- 哈希确定性、环弧全覆盖/无重叠、路由稳定性和重复位置拒绝。
- 环区间 overlay 对 owner 变化的精确切分。
- 正常写读、旧代次拒绝、切代后旧主拒绝、新主服务。
- 已确认预切代写迁移、相同 `write_id` 重试/回放不重复应用、不同载荷同 ID 冲突。
- 未接管副本读阻断、陈旧路由刷新重试。
- 旧环发布拒绝、视图代次回滚拒绝、安全回滚生成新代次。
- 条目数和字节预算硬上限、非法 SLO 配置。
- 多个确定性种子和 12 个交错种子全部通过。
- 朴素实现必须复现双主、覆盖、旧读、丢写和旧环发布。
- 性能门禁和两个 CLI 入口冒烟。

## 设计取舍与边界

- 安全优先于可用性：切代前必须完成追平屏障；切代点同步安装环和围栏。真实分布式系统中应把该线性化点放在共识配置存储/租约协议上，并把 `fence_epoch` 写入存储提交校验。
- 离线模型使用显式 `now_ms`，不等待真实网络；`1400 ms` 是剧本虚拟收敛时间，用于验证协议序列和 5 秒预算，不代表真实网络延迟。
- 性能基准的控制面耗时是真实 `perf_counter` 测量；端到端模型额外加入固定 `5000 us` 服务步长，以避免共享 CI 主机的调度噪声淹没协议开销。生产验收应使用真实缓存客户端、网络和副本磁盘/WAL 延迟重新测量。
- 所有控制面集合都有上限；当容量或字节预算耗尽时协议选择拒绝/背压，而不是静默丢弃活跃迁移或无限增长。
- 本项目只使用 Python 标准库，不需要网络、数据库、第三方包或外部服务。

## 生产落地映射

- `RingSnapshot.generation` → 配置中心/Raft 提交的 routing config version。
- `fence_epoch` → 存储主副本的 fencing token/term；WAL 提交必须携带并校验。
- `MigrationRecord` / `CatchupState` → 持久化迁移任务、源日志偏移、目标 applied offset 和 checkpoint。
- `barrier_offset` → 切代屏障；等待旧主在屏障前的所有确认写复制并 apply。
- `RouteView.update` 的单调检查 → 客户端/路由器配置 watch 的 version CAS；旧事件只更新已知高水位，不能回退。
- `BoundedMap`/`MemoryLedger` → 进程内 LRU/分片表、迁移状态表和内存配额；超过配额时背压或拒绝新迁移。
- `run_safe_campaign` / 交错矩阵 → CI 故障注入和升级前验收剧本。
