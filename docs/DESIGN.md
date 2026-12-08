# 航空亚声速风洞试验档期增量索引与天平撤排回滚 设计文档

## 1. 项目定位与核心目标
- 应用领域：AI/ML - 搜索与推荐
- 工程定位：以 Python 3.11 纯标准库实现的亚声速风洞吹风档期增量索引引擎，通过 SQLite WAL 乐观版本锁与 SHA-256 哈希链日志保障多路检索视图切换与测力天平故障撤排回滚的原子一致性。
- 目标场景：气动试验工程师发布风洞吹风档期增量流、按马赫数与声学标签检索匹配试验段、以及在应变天平过载或漂移故障发生时撤排受影响档期并原子回滚到安全世代视图。

## 2. 系统模块划分与调用入口
| 子系统模块 | 核心职责 | 对外入口 | 核心实现 | 测试套件 |
|---|---|---|---|---|
| `tunnel_delta_intake` | 增量流包线校验、UTC 归一与序列幂等去重 | `POST /api/deltas/ingest` | `src/wind_tunnel_index/tunnel_delta_intake/service.py` | `tests/test_tunnel_delta_intake.py` |
| `mach_band_inv_idx` | 马赫数/试验段/支撑方式倒排段构建、原子合并与缓存 | `Delta/Search` 内部调用 | `src/wind_tunnel_index/mach_band_inv_idx/service.py` | `tests/test_mach_band_inv_idx.py` |
| `balance_abort_tombstone` | 天平故障撤排墓碑、半开 UTC 窗口与快照恢复 | `POST /api/balance/abort` | `src/wind_tunnel_index/balance_abort_tombstone/service.py` | `tests/test_balance_abort_tombstone.py` |
| `blowdown_slot_match` | 马赫数倒排 + 声学稀疏标签 RRF 融合与 IPS 纠偏 | `POST /api/slots/search` | `src/wind_tunnel_index/blowdown_slot_match/service.py` | `tests/test_blowdown_slot_match.py` |
| `run_fit_scorer` | 平移 LogSumExp、温度校准、OOD 自由能拒识与批不变性 | `POST /api/slots/search` | `src/wind_tunnel_index/run_fit_scorer/service.py` | `tests/test_run_fit_scorer.py` |
| `tunnel_epoch_switch` | SQLite WAL `BEGIN IMMEDIATE` 乐观锁切换与失效广播 | `POST /api/epoch/switch` / `rollback` | `src/wind_tunnel_index/tunnel_epoch_switch/service.py` | `tests/test_tunnel_epoch_switch.py` |
| `aero_index_journal` | SHA-256 哈希链审计日志、缓存与原子 JSON 导出 | `GET /api/journal` | `src/wind_tunnel_index/aero_index_journal/service.py` | `tests/test_aero_index_journal.py` |
| `tunnel_hit_metrics` | 离线 MRR / NDCG@k / Recall@k 评测与空桶防护 | `POST /api/metrics/evaluate` | `src/wind_tunnel_index/tunnel_hit_metrics/service.py` | `tests/test_tunnel_hit_metrics.py` |

## 3. 关键边界条件与防错设计
| 边界场景 | 潜在风险 | 本项目设计策略 | 代码实现 | 验证测试 |
|---|---|---|---|---|
| 相邻吹风时间窗边界相接 | 闭区间判定误将前后连续吹风判为冲突或连坐撤排 | 统一采用半开区间 `[start, end)` 判定重叠 `a_start < b_end and b_start < a_end` | `src/wind_tunnel_index/balance_abort_tombstone/service.py` | `tests/test_balance_abort_tombstone.py::TestBalanceAbortTombstone::test_half_open_adjacent_windows_not_revoked` |
| 并发切换或回滚携带陈旧版本号 | 后到陈旧提交覆盖当前已生效世代视图 | SQLite WAL `BEGIN IMMEDIATE` 内校验 `epoch_version = expected_version` 并拒绝陈旧提交 | `src/wind_tunnel_index/epoch_wal_store.py` | `tests/test_tunnel_epoch_switch.py::TestTunnelEpochSwitch::test_stale_expected_version_rejected` |
| 候选 Logits 含 `±500` 极端值 | 直接指数运算上溢为 `inf` 或下溢引发 `0/0` 除零 | 平移最大值 `max(logits)` 后计算 LogSumExp 与 Softmax，并用 `Decimal` 核对 | `src/wind_tunnel_index/run_fit_scorer/service.py` | `tests/test_run_fit_scorer.py::TestRunFitScorer::test_extreme_logits_plus_minus_500_decimal_parity` |
| 离线评测含空相关集、空预测集或全负样本桶 | 计算 Recall/NDCG 发生除零崩溃，或全负样本虚高 | 显式区分 `EMPTY_RELEVANT_SET`、`EMPTY_PREDICTIONS`、`ALL_NEGATIVE_BUCKET` 状态码并隔离均值 | `src/wind_tunnel_index/tunnel_hit_metrics/service.py` | `tests/test_tunnel_hit_metrics.py::TestTunnelHitMetrics::test_empty_relevant_empty_pred_and_all_negative_bucket` |
| 分布外超音速请求进入精排打分 | 未校准 Softmax 对最近邻槽位给出虚高置信度放行 | 温度缩放降低 ECE，同时用 Helmholtz 自由能 `E(x) = -T * logsumexp(z/T)` 与马赫包线拦截 OOD | `src/wind_tunnel_index/run_fit_scorer/service.py` | `tests/test_run_fit_scorer.py::TestRunFitScorer::test_temperature_calibration_and_ood_free_energy_rejection` |
| 多路召回分数尺度悬殊（BM25 vs 余弦） | 原始分数直接相加时放大某路得分会完全垄断最终排序 | 采用纯秩融合 `RRF = sum(w / (k + rank))` 搭配 IPS 位置纠偏，保证尺度缩放不变 | `src/wind_tunnel_index/blowdown_slot_match/service.py` | `tests/test_blowdown_slot_match.py::TestBlowdownSlotMatch::test_rrf_scale_invariance_under_1000x_scaling` |
| 动态补齐批推理与单条推理对比 | 填充占位行或跨样本统计量污染有效候选概率 | 按行掩码剔除 `is_pad` 占位行独立计算统计量与归一化，确保 `batch=1` 与 `batch=8` 一致 | `src/wind_tunnel_index/run_fit_scorer/service.py` | `tests/test_run_fit_scorer.py::TestRunFitScorer::test_batch_1_equals_mixed_length_padded_batch_8` |
| 世代切换或策略参数变更后旧缓存未清 | 查询命中旧世代或旧参数下的陈旧倒排与打分缓存 | 缓存键绑定 `config_hash` 与 `epoch_id`，切换/回滚时向三路下游广播失效并验证阶段 DAG 无环 | `src/wind_tunnel_index/tunnel_epoch_switch/service.py` | `tests/test_tunnel_epoch_switch.py::TestTunnelEpochSwitch::test_epoch_switch_and_rollback_broadcast_invalidation` |

## 4. 核心一致性与工程不变式
- **版本单调与传播一致性**：`epoch_version` 仅在 `BEGIN IMMEDIATE` 事务中严格单调递增；世代切换与回滚提交后立即向 `mach_band_inv_idx`、`blowdown_slot_match`、`aero_index_journal` 广播缓存失效并对齐 `config_hash`。
- **幂等与确定性重放**：同一 `sequence_no` 携带相同规范化摘要重放时幂等跳过；相同 `sequence_no` 携带冲突载荷时进入冲突清单，不污染已提交索引。
- **不可写路径降级保护**：当 SQLite WAL 文件或 JSON 导出目标父路径不可写时，自动降级为内存持久化/内存导出并返回显式降级状态码，不留残余临时文件。

## 5. 当前范围与运行边界
- 纯 Python 3.11 标准库离线自足运行，不依赖外网模型权重、消息队列或外部数据库。
- 已知非目标范围：不包含实时风洞 PLC 阀门控制指令下发或三维 CFD 流场求解器计算。
