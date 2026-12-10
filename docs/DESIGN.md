# 设计说明：单调哈希环代次与安全副本重映射

## 1. 问题模型

设键 `k` 的 64 位哈希为 `h(k)`。一个哈希环由按位置排序的 token 组成；每个 token 拥有若干连续 hash 区间，环的弧集合构成 `[0, 2^64)` 的划分。成员变化会生成新的 token 位置/owner 映射，因此需要新的环代次 `g` 和围栏纪元 `f`。

原始故障的共同根因是缺少一个线性化的“当前可提交代次”和对应的提交授权：

- 客户端缓存 gen1，路由层持有 gen2，存储副本仍按本地 gen1/gen2 服务。
- 新旧主都认为自己拥有同一区间，且没有 fencing 和幂等日志。
- 路由先切换、数据追平后完成，导致请求命中未就绪副本。
- 成员重加入时携带旧快照，发布层没有单调版本校验，旧环被重新当作最新。

## 2. 核心决策

### 2.1 两个单调编号

- `ring_generation`：路由拓扑版本。每次候选环、成员变更或合法回滚都必须 `current.generation + 1`。
- `fence_epoch`：存储提交授权纪元，至少等于环代次；每次切代单调增加。存储节点只接受 `(ring_generation, fence_epoch)` 与已观察提交环完全一致的写请求。

环快照本身不可变拓扑；协调器中的 `current` 是唯一可提交指针。历史环只用于审计、overlay 和生成合法回滚候选，不能直接重新发布。

### 2.2 区间 overlay

每个环被展开为互不重叠的 `Arc(start, end, owner, token_id)`。单 token 的最小位置 token 拥有数值空间两端的绕回弧，因此一个 token 可能对应两个线性区间。对旧环和新环的所有边界排序并扫描，得到 owner 变化的离散区间 `RangeTransferSpec`。这比按少量样本推断迁移范围更严格：迁移记录覆盖完整 hash 空间。

### 2.3 分阶段切代

1. **Draft**：计算候选环和 transfer 列表；候选环不发布给客户端，也不作为存储当前环。
2. **Migrating**：旧环仍为唯一提交代次；旧主继续处理正常写。迁移器按源 WAL 顺序复制区间记录。
3. **Catch-up**：目标通过 `write_id` 去重和 `key_version` 比较幂等应用。
4. **Ready/Barrier**：对每个 transfer 取当前区间最大 WAL `log_seq` 作为 `barrier_offset`，把屏障前记录全部同步到目标，并校验目标 dedup 包含这些 `write_id`。
5. **Commit/Cutover**：候选环标记 committed；所有存储同步观察新环和 fence；`current` 原子切换；迁移记录完成。
6. **Publish**：客户端/路由通过版本化更新获得新环。即使某些视图暂时落后，存储端的代次/owner 校验也会拒绝旧请求，客户端刷新后用同一 `write_id` 重试。

离线模型中 commit 方法同步安装所有存储环，相当于把配置持久化、fence 投递和切代放在同一个确定性线性化点。真实系统应使用共识配置存储和带 fencing 的主租约实现该顺序；若 fence 消息可能延迟，应先持久化并确认旧 owner fence，再激活新 owner，或使用共识组提交。

### 2.4 已确认写不丢失、不重复

写路径在 WAL、dedup 和版本化 KV 全部写入后才返回回执。每个写有调用方生成的全局唯一 `write_id`；每个节点维护单调 `log_seq`，每个键维护单调 `key_version`。

切代屏障保证：所有在屏障前已被旧主确认的区间写都已复制并 apply 到新主。客户端在超时或陈旧路由错误后重试同一 `write_id`：

- 若记录已迁移，新主 dedup 返回原回执，状态不变；
- 若记录未到达，迁移/重试按 WAL 顺序应用一次；
- 不同 payload 复用同一 `write_id` 被判定为 `IdempotencyConflict`。

### 2.5 读新鲜度

安全读只路由到当前环 owner，或显式具备足够 applied watermark 的副本。目标在迁移期间即使已收到部分记录，也不是当前 owner；`serve_read` 的环代次和 owner 校验会拒绝请求。切代后目标已应用屏障，因此能读到所有已确认写。调用方可传 `min_version` 做读己之写/水位校验。

### 2.6 重加入与回滚

成员重加入不等于恢复旧配置。节点状态从 `REMOVED` 转为 `REJOINING/ACTIVE` 并增加 incarnation，但它的本地旧环不能发布。协调器基于当前成员集合创建新代次候选；若拓扑需要回到旧成员布局，`propose_rollback(old_generation)` 会复制旧 token 规格，却分配新的 generation/fence，并重新执行迁移和屏障。

`RouteView.update` 和 `RingCoordinator.publish_external_ring` 都拒绝更旧 generation。因此“回滚”在协议中是一次新的前向配置变更，而不是旧环复活。

## 3. 资源上限

`ValidatorConfig` 为以下结构提供硬上限：

- 节点、环快照、计划、迁移记录、追平状态、路由视图；
- 每节点键数、write dedup 条目、WAL 条目；
- 环 token 数和递归跟踪控制字节预算。

`BoundedMap` 在插入前检查条目数，并通过共享 `MemoryLedger` 检查 `deep_size(key)+deep_size(value)`。热路径写入会预检 WAL/dedup/KV 增量和字节预算，容量不足时在任何状态变更前抛出 `CapacityExceeded`。环历史满时淘汰最旧的已取代快照，但当前环始终保留。

这些上限是控制面元数据上限；真实数据 KV、WAL 文件和网络缓冲区还需要部署侧磁盘/内存配额。

## 4. SLO 验证方法

- 收敛时间：剧本使用显式毫秒时间戳，从成员事件 `event_at_ms` 到所有路由视图收敛 `converged_at_ms`；不变量检查硬编码 `<= 5000 ms`。主剧本和 12 个随机交错种子实测最大 `1400 ms`。
- 吞吐/P99：`performance.py` 用相同 80% 写/20% 读负载配对运行朴素路由和安全协议，记录真实控制面 `perf_counter_ns`。端到端延迟模型为固定服务步长 `5000 us` 加实测控制延迟；吞吐比值由相同操作数的模型总时间计算，P99 比值使用线性插值百分位。最近全量报告为吞吐保持率约 `0.994`、P99 开销比约 `1.016`。
- 故障可证伪：`baseline.py` 的无围栏实现必须复现双主提交、LWW 覆盖、旧副本读、已确认写丢失和旧环发布；若对照不再复现，验收门禁失败。

## 5. 与真实系统的对应

| 离线组件 | 生产实现 |
| --- | --- |
| `RingCoordinator` 线性化切代 | Raft/etcd/Consul 配置提交 + 领导者选举/租约 |
| `fence_epoch` | 存储主的 fencing token、term 或 epoch；WAL/缓存写入口校验 |
| `MigrationRecord` | 持久化迁移任务、范围、源/目标、状态机和重试 |
| `CatchupState.source_offset/applied_source_seq` | WAL/日志偏移、checkpoint、复制 lag 和追平水位 |
| `barrier_offset` | 切代 barrier；等待 in-flight ack 和复制水位 |
| `RouteView` | 客户端/Proxy 的环缓存、watch 版本和单调 CAS 更新 |
| `write_id` | 客户端幂等键 + 服务端 dedup/WAL 唯一约束 |
| `BoundedMap/MemoryLedger` | 有界 LRU、分片元数据表、内存配额和背压 |
| `run_safe_campaign` | CI 故障注入、混沌编排和升级前验收 |

## 6. 已验证的反例序列

1. gen1 客户端写旧主，gen2 路由写新主：安全协议中 gen1 请求在切代后被拒；切代前旧主写通过屏障迁移。
2. 重试打到尚未成为 owner 的迁移目标：读在环/owner 校验处被拒，客户端刷新后重试。
3. 成员 c 离开后 gen3 移除其区间；c 重加入时尝试发布 gen1：发布被拒；gen4 新环把区间迁回 c。
4. 随后要求回到 gen1 拓扑：系统创建 gen5（based_on=1）并迁移数据；gen1 仍不能作为最新环发布。
5. 同一预切代写在切代后因客户端重试再次到达新主：dedup 返回原回执，键版本不变。
