# 亚声速风洞档期索引与撤排回滚技术规范 (`SPEC`)

## 1. 数据契约与物理包线约束

| 字段/结构 | 类型与单位 | 合法范围与约定 | 违例处理码 |
|---|---|---|---|
| `mach_min`, `mach_max` | `float`（无量纲） | `0.15 <= mach_min <= mach_max <= 0.85`，有限浮点数 | `INVALID_MACH_RANGE` |
| `reynolds_m` | `float`（百万雷诺数） | `0.5 <= reynolds_m <= 18.0` | `INVALID_REYNOLDS` |
| `dynamic_pressure_kpa` | `float`（千帕 kPa） | `1.5 <= dynamic_pressure_kpa <= 85.0` | `INVALID_DYNAMIC_PRESSURE` |
| `turbulence_pct` | `float`（百分比 %） | `0.02 <= turbulence_pct <= 4.50` | `INVALID_TURBULENCE` |
| `start_utc`, `end_utc` | ISO-8601 字符串 -> `int` UTC 秒 | 强制半开区间 `[start_epoch_s, end_epoch_s)`，要求 `start < end` | `INVALID_TIME_WINDOW` |
| `sequence_no` | `int`（单调增量序号） | 相同 `(sequence_no, payload_digest)` 幂等重放；异摘要同序号拒绝 | `DUPLICATE_SEQUENCE_CONFLICT` |

## 2. 核心数学公式与数值容限

### 2.1 多路秩融合（RRF + IPS 位置纠偏）
- 曝光位置倾斜权重：
  `w_ips(pos) = 1.0 / max(ips_min_propensity, ips_decay ^ (pos - 1))`
- 两路检索按各自降序排序并赋予 1-based 秩 `rank_mach(d)` 与 `rank_acoustic(d)`，融合分定义为：
  `RRF(d) = w_mach / (rrf_k + rank_mach(d)) + w_acoustic / (rrf_k + rank_acoustic(d))`
- **尺度不变性**：将任一路原始分乘以任意正常数 `c > 0` 不改变其内部相对秩次，因此 `RRF(d)` 排序完全不变。

### 2.2 平移 LogSumExp、温度缩放与 OOD 自由能门限
- 令有效候选（`is_pad == False`）的原始兼容度分数为 `z_i`，温度系数 `T > 0`（默认 `T = 1.35`），缩放分数 `s_i = z_i / T`：
  - `m = max(s_i)`
  - `logsumexp(s) = m + ln(sum_i exp(s_i - m))`
  - `P(i) = exp(s_i - m) / sum_j exp(s_j - m)`
  - 亥姆霍兹自由能：`E(x) = -T * logsumexp(s)`
- **数值容限**：在 `Decimal(prec=50)` 参考基准下，含 `±500.0` 极端输入的绝对误差 `< 1e-6`，且无 `NaN`/`Inf` 或 `0/0` 异常。
- **批不变性**：混合长度批次（`batch=8`，含 `is_pad=True` 占位）中任意样本的 `P(i)` 与 `E(x)` 相对单条独立推理（`batch=1`）最大绝对误差 `< 1e-6`。
- **OOD 拒识条件**：当 `mach_target` 越出 `[0.15, 0.85]` 或 `E(x) > energy_threshold`（默认 `-1.20`）时，返回 `OOD_REJECTED`。

### 2.3 离线检索指标与空态三态定义
- 预测序列按首现位置去重并截断至前 `k` 项：
  - `MRR = 1 / first_hit_rank`（无命中为 `0.0`）
  - `Recall@k = |Pred[:k] ∩ Rel| / |Rel|`
  - `DCG@k = sum_{i=1..k} (2^{rel_i} - 1) / log2(i + 1)`，`NDCG@k = DCG@k / IDCG@k`
- **空态与负桶语义**：
  - `EMPTY_RELEVANT_SET`：`relevant_slot_ids` 为空，指标记 `0.0` 且不计入正例分母。
  - `EMPTY_PREDICTIONS`：`relevant_slot_ids` 非空而 `predicted_slot_ids` 为空，指标记 `0.0` 并计入待评集合拉低均值。
  - `ALL_NEGATIVE_BUCKET`：整桶查询均无正例时单独计数标记 `all_negative_only=True`，禁止以负例准确率虚报成绩。

## 3. 配置指纹与缓存失效契约
- `config_hash = SHA256(code_version, epoch_id, segment_digest, tombstone_digest, policy_params)`。
- 所有下游查询与导出缓存均以 `(code_version, epoch_id, config_hash)` 作为前缀键；世代切换或回滚成功后必须显式清空下游缓存并返回 `CacheInvalidationAck`。

## 4. 天平撤排回滚与晚到故障裁定契约 (`balance_abort_tombstone`)

### 4.1 回执与检索同一份隔离事实
- 活动墓碑映射 `active_tombstones()`（`active == True`）是检索排除的唯一事实源：`mach_band_inv_idx.query_inverted` 与 `blowdown_slot_match` 均按 `slot_id` 跳过活动墓碑。
- 撤排/回滚/裁定回执必须携带 `isolated_slot_ids`（操作后全部活动隔离档期）与 `reconciliation`：
  - `consistent = (回执隔离集合 == 检索排除集合)`；
  - `only_in_receipt` / `only_in_retrieval` 给出双向差集。
- 回执 JSON 同时提供消费方常用别名：`retrieval_isolated_slot_ids`、`still_isolated_slot_ids`、`released_slot_ids`。任何回执在返回时都必须 `retrieval_consistent == true`（快照即时对账）。

### 4.2 未指定版本的撤排也要留可恢复的隔离记录
- 撤排单 `BalanceAbortOrder.target_epoch` 为空时，生效版本固定为 `effective_epoch = target_epoch or f"abort-{abort_id}"`（确定性、可重放），并额外以 `abort_id` 作为检查点别名。
- 每次 `apply_abort_order` 都在写入墓碑后保存该版本的检查点，并追加不可变 `IsolationRecord`（撤排窗、严重度、当时命中的 `isolated_slot_ids`、边界保留档期、摘要、时间戳）。
- `rollback_abort_to_epoch("abort-<abort_id>", "<abort_id>")`（或 `restore_checkpoint`）必须把该版隔离状态完整恢复；先回滚到干净检查点再切回该版时，隔离档期与 `is_slot_revoked` 判定必须复原。

### 4.3 版本过期的回滚不得破坏旧撤排状态
- 回滚入口（`WindTunnelIndexPipeline.rollback_to_epoch` / `TunnelEpochSwitchService.rollback_to_epoch`）先在 `BEGIN IMMEDIATE` 事务内做 `epoch_version == expected_version` 乐观锁校验，**提交失败时不得调用墓碑检查点恢复**。
- 失败码沿用 `STALE_EPOCH_CONFLICT`（未知目标世代为 `UNKNOWN_ROLLBACK_EPOCH`）；此时：
  - 旧版撤排墓碑原样保留，`is_slot_revoked` 与检索结果不变；
  - 失败回滚不追加 `BALANCE_ABORT_ROLLBACK` 审计记录，哈希链仍 `valid`，后续发布/裁定记录继续入链；
  - 返回的 `EpochSwitchOutcome.balance_rollback` 携带 `state_preserved=true` 与当前 `isolated_slot_ids` 及对账结果；HTTP 层映射为 `409`。
- 版本校验通过后才恢复对应墓碑检查点，并把 `AbortRollbackReceipt`（含 `restored_slot_ids` 与剩余 `continued_isolation_ids`）挂到 `balance_rollback`。
- 服务级等价守卫：`BalanceAbortService.rollback_abort_to_epoch_versioned(..., expected_version, current_version)` 在版本不符时返回 `VersionedRollbackResult(accepted=False, error_code="STALE_EPOCH_CONFLICT", state_preserved=True)` 且不改动状态。

### 4.4 晚到故障记录的逐窗裁定
- 晚到故障记录（载荷含 `arrived_utc`/`received_utc`、`record_kind="LATE_FAULT_RECORD"` 或 `late_arrival=true`）走 `BalanceAbortService.adjudicate_late_fault` / `receive_late_fault_record`（管线入口 `POST /api/balance/late-fault`、`POST /api/balance/adjudicate`，或向既有 `POST /api/balance/abort` 提交带晚到标记的载荷）。
- 裁定以**当前档期视图**（含已通过增量 UPSERT 更换的 `balance_id`）与全部已登记故障记录为准，逐窗按半开 `[start,end)` 判定，禁止两种极端：
  - 不得照搬旧世代档期整体回滚（会放行当前仍使用故障天平且窗口重叠的邻窗）；
  - 不得把整段档期一律冻结（会挡住已更换健康天平的试验）。
- 裁决码与回执集合：

  | 情形 | `decision` | `reason_code` | 回执集合 | 墓碑结果 |
  |---|---|---|---|---|
  | 当前天平 == 故障天平且窗口重叠 | `ISOLATE`/`KEEP_ISOLATED` | `FAULTY_BALANCE_OVERLAP` | `continued_isolation_ids` | 活动 |
  | 隔离来自另一条仍生效的故障 | `KEEP_ISOLATED` | `OTHER_ACTIVE_FAULT` | `continued_isolation_ids` | 活动 |
  | 原隔离针对旧天平，现档期已换健康天平 | `RESTORE` | `BALANCE_REPLACED_HEALTHY` | `restored_slot_ids` | 置 `active=false` |
  | 仅半开边界相接 | `AVAILABLE`/`RESTORE` | `BOUNDARY_TOUCH_ONLY` | 不隔离 | 不活动 |
  | 窗口与故障窗无重叠 | `AVAILABLE`/`RESTORE` | `FAULT_WINDOW_NO_OVERLAP` | 不隔离 | 不活动 |
  | 当前使用其他天平 | `AVAILABLE` | `OTHER_BALANCE_UNAFFECTED` | 不隔离 | 不活动 |
  | 旧墓碑来源故障无法再评估 | `KEEP_ISOLATED` | `EXISTING_ISOLATION_UNRESOLVED` | `continued_isolation_ids` | 保守保留 |
  | 档期已从当前视图消失 | `KEEP_ISOLATED` | `NO_CURRENT_SLOT_VIEW` | `continued_isolation_ids` | 沿用 |

- `AdjudicationReceipt` 必须列出每个窗口的 `SlotIsolationDecision`（含 `reason_code`、重叠秒数、来源 `abort_id`、`was_active/now_active`），并在 `continued_isolation` 中结构化说明**哪些隔离继续生效及原因**；`whole_segment_frozen` 恒为 `false`。
- 裁定提交后写入 `adjudication-<abort_id>`（或订单显式 `target_epoch`）检查点与 `BALANCE_ADJUDICATION` 哈希链审计动作，并发布新世代广播缓存失效；回执对账集合与 `BlowdownSlotMatchService.search` 实际过滤结果必须一致。
- 标准场景样本：`sample_data/balance_late_fault_adjudication.json`（`LF-SWAP-02` 换 `BAL-6C-999` 恢复；`LF-NEIGH-01` 仍用 `BAL-6C-101` 继续隔离；`LF-OTHER-04` 受 `BAL-6C-204` 独立故障继续隔离；`LF-BOUND-03` 边界放行）；CLI 演示：`python3 -m wind_tunnel_index.cli late-fault`。
