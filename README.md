> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# 航空亚声速风洞试验档期增量索引与天平撤排回滚引擎 (`wind_tunnel_index`)

面向气动试验工程师的亚声速风洞吹风档期增量索引与测力天平故障撤排回滚后端引擎。基于 **Python 3.11 纯标准库**构建，零第三方运行时依赖，支持多核 Apple Silicon (`linux/arm64`) 与标准 Linux 容器离线运行。

## 核心能力

- **吹风档期增量摄取 (`tunnel_delta_intake`)**：校验马赫数亚声速包线、雷诺数、动压、湍流度与半开时间窗，按序列号执行幂等去重与载荷冲突拦截，统一时区为 UTC。
- **马赫数分段倒排索引 (`mach_band_inv_idx`)**：按马赫数桶/带、试验段尺寸、尾撑/腹撑安装方式与声学标签构建不可变倒排段，支持原子段合并与基于 `config_hash` 的查询缓存。
- **天平故障撤排与半开时间窗 (`balance_abort_tombstone`)**：处理应变天平过载或零点漂移撤排指令，严格按 `[start, end)` 半开 UTC 窗口判定冲突并保护相邻边界档期，支持按世代快照还原状态。撤排回执的隔离集合与检索排除视图逐项对账；撤排未指定版本时仍以 `abort-<abort_id>` 留下当时的隔离快照，切回该版即可恢复；回滚携带的版本号过期时拒绝切换并保留旧版撤排状态（检索与哈希链审计照旧）；对晚到的故障记录按档期当前天平逐窗裁定；已更换健康天平或仅边界相接的档期可恢复，仍使用故障天平且窗口重叠的邻窗与其他未解除故障的隔离继续生效，绝不用“照搬旧档期”或“整段冻结”二选一。
- **多路召回与 RRF 秩融合 (`blowdown_slot_match`)**：融合马赫数倒排匹配与稀疏声学/湍流标签相似度（含 IPS 曝光位置纠偏），通过 Reciprocal Rank Fusion 消除异构分数量纲偏差。
- **批不变性校准打分与 OOD 拒识 (`run_fit_scorer`)**：平移 LogSumExp/Softmax 数值稳定处理与 `Decimal` 高精度核对、温度缩放概率校准、Helmholtz 自由能分布外（OOD）拒识及混合长度批不变性推理。
- **SQLite WAL 世代切换与广播失效 (`tunnel_epoch_switch`)**：基于 `BEGIN IMMEDIATE` 乐观版本锁原子切换或回滚生效世代，更新 `config_hash` 并向下游倒排段、召回匹配与发布日志广播缓存失效。
- **SHA-256 哈希链日志与原子导出 (`aero_index_journal`)**：记录每次世代发布与天平撤排回滚，支持全链防篡改校验与临时文件 `fsync + os.replace` 原子 JSON 导出。
- **离线检索评测 (`tunnel_hit_metrics`)**：计算 MRR、NDCG@k 与 Recall@k，显式区分空相关集、空预测集与全负样本分桶，避免除零崩溃与失真高分。

## 目录结构

```text
configs/
  tunnel_policy.json            # 亚声速包线、RRF、温度缩放与 OOD 能量阈值策略
  blowdown_slots_seed.json      # 初始可吹风试验档期种子数据
sample_data/
  blowdown_delta_stream_mixed.json
  balance_fault_abort_cases.json
  balance_late_fault_adjudication.json
  aero_search_eval_queries.json
src/wind_tunnel_index/
  tunnel_delta_intake/          # 增量流摄取与幂等校验
  mach_band_inv_idx/            # 马赫数/试验段/支撑方式倒排段
  balance_abort_tombstone/      # 天平撤排墓碑与半开窗口裁决
  blowdown_slot_match/          # RRF 多路召回与 IPS 纠偏
  run_fit_scorer/               # 批不变打分、校准与自由能 OOD 拒识
  tunnel_epoch_switch/          # SQLite WAL 乐观锁世代切换与失效广播
  aero_index_journal/           # SHA-256 哈希链日志与原子导出
  tunnel_hit_metrics/           # 离线检索指标与空集保护
  epoch_wal_store.py            # SQLite WAL 持久化存储
  pipeline.py                   # 多阶段编排与 DAG 校验
  cli.py                        # 结构化 JSON 命令行入口
  server.py                     # ThreadingHTTPServer JSON API
tests/
  test_*.py                     # 8 个独立子包单测 + 端到端测试
```

## 快速运行

### 运行单元测试（零第三方依赖）

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
```

### 命令行子命令（输出结构化 JSON）

```bash
PYTHONPATH=src python3 -m wind_tunnel_index.cli demo
PYTHONPATH=src python3 -m wind_tunnel_index.cli late-fault
PYTHONPATH=src python3 -m wind_tunnel_index.cli degraded
PYTHONPATH=src python3 -m wind_tunnel_index.cli search --mach 0.70 --section 2.4m-closed --tags high-re,low-noise
PYTHONPATH=src python3 -m wind_tunnel_index.cli epoch --action status
PYTHONPATH=src python3 -m wind_tunnel_index.cli metrics --k 3
```

### 启动 HTTP API 服务（默认端口 8000，Compose 映射 `20005:8000`）

```bash
PYTHONPATH=src python3 -m wind_tunnel_index.server --host 0.0.0.0 --port 8000
```

或使用 Docker Compose：

```bash
docker compose up --build
curl -s http://127.0.0.1:20005/healthz
curl -s http://127.0.0.1:20005/routes
```
