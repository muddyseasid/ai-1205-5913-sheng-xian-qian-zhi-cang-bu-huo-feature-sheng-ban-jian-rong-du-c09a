# 系统设计文档 · 生鲜前置仓补货特征升版兼容与断流兜底（`darkstore_replen_feats`）

## 1. 系统定位与架构概览

- **领域**：AI/ML - 搜索与推荐
- **交付形态**：CLI/API（Python 3.11 纯标准库，零第三方依赖）
- **阶段定位**：线上特征版本兼容与兜底（生鲜前置仓实时动销特征流与分箱升版及断流状态 -> 跨版本对齐且带同城大区基线兜底的补货推荐特征帧）
- **业务对象与输出**：对象：生鲜前置仓实时动销特征流与分箱升版及断流状态；结果：跨版本对齐且带同城大区基线兜底的补货推荐特征帧
- **运行与存储基线**：零第三方运行时依赖；持久化采用本地 SQLite WAL 事务与原子 JSON 快照写入，支持只读目录挂载下自动回退临时运行目录。

## 2. 子系统职责与模块边界

各功能子系统采用物理子包隔离，仅通过公开契约（`contracts.py` / `service.py` / `__init__.py`）交互，模块依赖保持严格有向无环图（DAG）。

| 子系统 | 核心职责 | 调用入口 | 关键源码 | 对应测试 |
| --- | --- | --- | --- | --- |
| `sku_velocity_ingest` | 前置仓动销/库存/损耗流解析、半开窗切片与空批保护 | 模块门面 `service.py` | `src/darkstore_replen_feats/sku_velocity_ingest/contracts.py`, `src/darkstore_replen_feats/sku_velocity_ingest/velocity_parser.py`, `src/darkstore_replen_feats/sku_velocity_ingest/service.py` | `tests/test_sku_velocity_ingest.py` |
| `binning_schema_bridge` | v1/v2/v3 列改名映射、单调分箱桥接与 `config_hash` 绑定 | 模块门面 `service.py` | `src/darkstore_replen_feats/binning_schema_bridge/contracts.py`, `src/darkstore_replen_feats/binning_schema_bridge/schema_bridge.py`, `src/darkstore_replen_feats/binning_schema_bridge/service.py` | `tests/test_binning_schema_bridge.py` |
| `welford_scaler_ops` | Welford 单趟在线均值方差归约、Chan 合并与 `eps` 防零保护 | 模块门面 `service.py` | `src/darkstore_replen_feats/welford_scaler_ops/contracts.py`, `src/darkstore_replen_feats/welford_scaler_ops/welford_scaler.py`, `src/darkstore_replen_feats/welford_scaler_ops/service.py` | `tests/test_welford_scaler_ops.py` |
| `outage_baseline_fallback` | 心跳断流检测、大区-温层三级基线兜底与哈希变更缓存失效 | 模块门面 `service.py` | `src/darkstore_replen_feats/outage_baseline_fallback/contracts.py`, `src/darkstore_replen_feats/outage_baseline_fallback/region_fallback.py`, `src/darkstore_replen_feats/outage_baseline_fallback/service.py` | `tests/test_outage_baseline_fallback.py` |
| `point_in_time_joiner` | Point-in-Time 严格截止时刻连接与 `batch=1/N` 推理不变性 | 模块门面 `service.py` | `src/darkstore_replen_feats/point_in_time_joiner/contracts.py`, `src/darkstore_replen_feats/point_in_time_joiner/pit_joiner.py`, `src/darkstore_replen_feats/point_in_time_joiner/service.py` | `tests/test_point_in_time_joiner.py` |
| `replen_contract_store` | SQLite WAL `BEGIN IMMEDIATE` CAS 升版/回退、区间排重与哈希广播 | 模块门面 `service.py` | `src/darkstore_replen_feats/replen_contract_store/contracts.py`, `src/darkstore_replen_feats/replen_contract_store/contract_wal_store.py`, `src/darkstore_replen_feats/replen_contract_store/service.py` | `tests/test_replen_contract_store.py` |
| `replen_frame_audit` | 特征帧血缘台账、兜底占比告警与原子 JSON 快照导出 | 模块门面 `service.py` | `src/darkstore_replen_feats/replen_frame_audit/contracts.py`, `src/darkstore_replen_feats/replen_frame_audit/frame_audit.py`, `src/darkstore_replen_feats/replen_frame_audit/service.py` | `tests/test_replen_frame_audit.py` |
| `replen_backfill` | 历史补算、生效期契约解析、排期契约不进在线、契约指纹对账 | 模块门面 `service.py` | `src/darkstore_replen_feats/replen_backfill/service.py` | `tests/test_replen_backfill.py` |

### 模块调用关系


- 叶子层：`M1 (sku_velocity_ingest)`、`M2 (binning_schema_bridge)`、`M3 (welford_scaler_ops)` 相互物理独立，零跨模块依赖。
- 兜底层：`M4 (outage_baseline_fallback)` 仅通过公开契约依赖 `M1`。
- 连接层：`M5 (point_in_time_joiner)` 通过 `contracts.py` 与 `service.py` 编排 `M1, M2, M3, M4`。
- 审计层：`M7 (replen_frame_audit)` 仅依赖 `M5` 契约数据结构与 `core/replen_wal_db.py`。
- 控制层：`M6 (replen_contract_store)` 通过 `service.py` 向 `M2, M4, M7` 广播契约 `config_hash`，全图无环（DAG）。
- 补算层：`M8 (replen_backfill)` 依赖 `M1, M5, M6, M2` 契约结构，历史重算与在线核对，不反向被任何模块依赖。


## 3. 边界条件与可靠性设计

下表汇总系统在数值计算、时间窗口、并发版本、数据隔离及状态同步等关键边界上的工程保护策略：

| 边界场景 | 异常风险与背景 | 工程实现方案 | 代码位置 | 验证测试 |
| --- | --- | --- | --- | --- |
| 半开时间与数值区间边界 | 半开时间窗 `[start | end)` 边界误含 `end_ts` 导致重复统计 | `src/darkstore_replen_feats/sku_velocity_ingest/contracts.py:43` | `tests/test_sku_velocity_ingest.py::TestSkuVelocityIngest::test_half_open_window_boundary` |
| 版本生效时间窗重叠控制 | 契约生效时间区间重叠导致线上路由歧义 | 需半开排重并允许精确首尾相接 | `src/darkstore_replen_feats/replen_contract_store/contract_wal_store.py:22` | `tests/test_replen_contract_store.py::TestReplenContractStore::test_rejects_overlapping_effective_windows` |
| 并发更新乐观锁冲突拦截 | 并发升版/回退覆盖写入冲突 | 需 `BEGIN IMMEDIATE` + `expected_revision` CAS | `src/darkstore_replen_feats/replen_contract_store/contract_wal_store.py:57` | `tests/test_replen_contract_store.py::TestReplenContractStore::test_optimistic_lock_cas_rejects_stale_revision` |
| 单趟方差归约与零方差保护 | 边界输入与退化状态处理（单趟方差归约与零方差保护） | `1e5` 大常数偏移消去与全常数零方差流引发方差失真或 `NaN` | `src/darkstore_replen_feats/welford_scaler_ops/welford_scaler.py:27`, `src/darkstore_replen_feats/welford_scaler_ops/welford_scaler.py:86` | `tests/test_welford_scaler_ops.py::TestWelfordScalerOps::test_large_constant_offset_stability`, `tests/test_welford_scaler_ops.py::TestWelfordScalerOps::test_zero_variance_constant_stream_eps_guard` |
| 时序防穿越与折外隔离 | 边界输入与退化状态处理（时序防穿越与折外隔离） | 决策时刻之后产生的销量/损耗标签穿越进特征连接 (`event_ts >= decision_ts`) | `src/darkstore_replen_feats/point_in_time_joiner/pit_joiner.py:23` | `tests/test_point_in_time_joiner.py::TestPointInTimeJoiner::test_point_in_time_blocks_future_label_leakage` |
| 空集与零正样本安全评测 | 边界输入与退化状态处理（空集与零正样本安全评测） | 空批次或全量过滤后触发除零异常或空引用崩溃 | `src/darkstore_replen_feats/sku_velocity_ingest/velocity_parser.py:114` | `tests/test_sku_velocity_ingest.py::TestSkuVelocityIngest::test_empty_batch_guard` |
| 单条与拼批推理结果一致性 | 边界输入与退化状态处理（单条与拼批推理结果一致性） | `batch=1` 与 `batch=N` 拼批计算互相污染均值方差导致线上离线不一致 | `src/darkstore_replen_feats/point_in_time_joiner/pit_joiner.py:58` | `tests/test_point_in_time_joiner.py::TestPointInTimeJoiner::test_batch_1_vs_batch_n_invariance` |
| 版本与参数变更缓存自动失效 | 边界输入与退化状态处理（版本与参数变更缓存自动失效） | 契约升版/回退后下游分箱器、基线缓存或审计账本仍持有旧版 `config_hash` | `src/darkstore_replen_feats/binning_schema_bridge/service.py:74`, `src/darkstore_replen_feats/outage_baseline_fallback/service.py:51`, `src/darkstore_replen_feats/replen_contract_store/service.py:38` | `tests/test_binning_schema_bridge.py::TestBinningSchemaBridge::test_rejects_stale_config_hash`, `tests/test_outage_baseline_fallback.py::TestOutageBaselineFallback::test_contract_hash_change_invalidates_prior_cache`, `tests/test_replen_contract_store.py::TestReplenContractStore::test_upgrade_and_rollback_broadcast_config_hash_to_3_modules` |

## 4. 核心不变式与一致性约束

- **版本与缓存一致性**：每次策略、词典、特征契约或权限配置发生发布或回滚，均生成确定性配置指纹并同步失效关联子系统缓存。
- **并发写原子性**：所有状态切换均在 SQLite WAL 事务内执行版本校验与原子落盘，过期提交直接拒绝并保留错误码。
- **数值与边界稳定性**：概率归一化、方差归约与空集指标计算均经过极端值保护，确保无 `NaN` / `Inf` 或除零异常。

## 5. 运行边界与非目标范围

- 本系统定位为单机离线自足的检索/推荐核心引擎（CLI + 标准库 HTTP 服务），不依赖外部消息队列、分布式向量库或第三方 Python 运行时包。
- 持久化状态默认写入本地 SQLite WAL 数据库与原子 JSON 快照文件；容器部署支持纯标准库跨架构（`arm64` / `amd64`）无网运行。
