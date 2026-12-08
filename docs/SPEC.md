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
