# 架构与核心设计 · 生鲜前置仓补货特征升版兼容与断流兜底 (`darkstore_replen_feats`)

- **运行栈**：Python 3.11 标准库（CLI + HTTP JSON API + SQLite WAL）

## 子系统与模块边界

| 子系统 | 核心职责 | 核心源码 | 单元测试 |
| --- | --- | --- | --- |
| `sku_velocity_ingest` | 前置仓动销/库存/损耗流解析、半开窗切片与空批保护 | `src/darkstore_replen_feats/sku_velocity_ingest/contracts.py` `src/darkstore_replen_feats/sku_velocity_ingest/velocity_parser.py` `src/darkstore_replen_feats/sku_velocity_ingest/service.py` | `tests/test_sku_velocity_ingest.py` |
| `binning_schema_bridge` | v1/v2/v3 列改名映射、单调分箱桥接与 `config_hash` 绑定 | `src/darkstore_replen_feats/binning_schema_bridge/contracts.py` `src/darkstore_replen_feats/binning_schema_bridge/schema_bridge.py` `src/darkstore_replen_feats/binning_schema_bridge/service.py` | `tests/test_binning_schema_bridge.py` |
| `welford_scaler_ops` | Welford 单趟在线均值方差归约、Chan 合并与 `eps` 防零保护 | `src/darkstore_replen_feats/welford_scaler_ops/contracts.py` `src/darkstore_replen_feats/welford_scaler_ops/welford_scaler.py` `src/darkstore_replen_feats/welford_scaler_ops/service.py` | `tests/test_welford_scaler_ops.py` |
| `outage_baseline_fallback` | 心跳断流检测、大区-温层三级基线兜底与哈希变更缓存失效 | `src/darkstore_replen_feats/outage_baseline_fallback/contracts.py` `src/darkstore_replen_feats/outage_baseline_fallback/region_fallback.py` `src/darkstore_replen_feats/outage_baseline_fallback/service.py` | `tests/test_outage_baseline_fallback.py` |
| `point_in_time_joiner` | Point-in-Time 严格截止时刻连接与 `batch=1/N` 推理不变性 | `src/darkstore_replen_feats/point_in_time_joiner/contracts.py` `src/darkstore_replen_feats/point_in_time_joiner/pit_joiner.py` `src/darkstore_replen_feats/point_in_time_joiner/service.py` | `tests/test_point_in_time_joiner.py` |
| `replen_contract_store` | SQLite WAL `BEGIN IMMEDIATE` CAS 升版/回退、区间排重与哈希广播 | `src/darkstore_replen_feats/replen_contract_store/contracts.py` `src/darkstore_replen_feats/replen_contract_store/contract_wal_store.py` `src/darkstore_replen_feats/replen_contract_store/service.py` | `tests/test_replen_contract_store.py` |
| `replen_frame_audit` | 特征帧血缘台账、兜底占比告警与原子 JSON 快照导出 | `src/darkstore_replen_feats/replen_frame_audit/contracts.py` `src/darkstore_replen_feats/replen_frame_audit/frame_audit.py` `src/darkstore_replen_feats/replen_frame_audit/service.py` | `tests/test_replen_frame_audit.py` |
| `replen_backfill` | 历史补算、生效期契约解析、排期契约不进在线、契约指纹对账 | `src/darkstore_replen_feats/replen_backfill/service.py` | `tests/test_replen_backfill.py` |

## 关键工程约束与不变量

| 约束编号 | 边界场景与工程实现 | 实现位置 | 回归测试 |
| --- | --- | --- | --- |
| INV-01 | 半开时间窗 `[start, end)` 边界误含 `end_ts` 导致重复统计 | `src/darkstore_replen_feats/sku_velocity_ingest/contracts.py:43` | `tests/test_sku_velocity_ingest.py::TestSkuVelocityIngest::test_half_open_window_boundary` |
| INV-02 | 契约生效时间区间重叠导致线上路由歧义，需半开排重并允许精确首尾相接 | `src/darkstore_replen_feats/replen_contract_store/contract_wal_store.py:22` | `tests/test_replen_contract_store.py::TestReplenContractStore::test_rejects_overlapping_effective_windows` |
| INV-03 | 并发升版/回退覆盖写入冲突，需 `BEGIN IMMEDIATE` + `expected_revision` CAS | `src/darkstore_replen_feats/replen_contract_store/contract_wal_store.py:57` | `tests/test_replen_contract_store.py::TestReplenContractStore::test_optimistic_lock_cas_rejects_stale_revision` |
| INV-04 | `1e5` 大常数偏移消去与全常数零方差流引发方差失真或 `NaN` | `src/darkstore_replen_feats/welford_scaler_ops/welford_scaler.py:27`, `src/darkstore_replen_feats/welford_scaler_ops/welford_scaler.py:86` | `tests/test_welford_scaler_ops.py::TestWelfordScalerOps::test_large_constant_offset_stability`, `tests/test_welford_scaler_ops.py::TestWelfordScalerOps::test_zero_variance_constant_stream_eps_guard` |
| INV-05 | 决策时刻之后产生的销量/损耗标签穿越进特征连接 (`event_ts >= decision_ts`) | `src/darkstore_replen_feats/point_in_time_joiner/pit_joiner.py:23` | `tests/test_point_in_time_joiner.py::TestPointInTimeJoiner::test_point_in_time_blocks_future_label_leakage` |
| INV-06 | 空批次或全量过滤后触发除零异常或空引用崩溃 | `src/darkstore_replen_feats/sku_velocity_ingest/velocity_parser.py:114` | `tests/test_sku_velocity_ingest.py::TestSkuVelocityIngest::test_empty_batch_guard` |
| INV-07 | `batch=1` 与 `batch=N` 拼批计算互相污染均值方差导致线上离线不一致 | `src/darkstore_replen_feats/point_in_time_joiner/pit_joiner.py:58` | `tests/test_point_in_time_joiner.py::TestPointInTimeJoiner::test_batch_1_vs_batch_n_invariance` |
| INV-08 | 契约升版/回退后下游分箱器、基线缓存或审计账本仍持有旧版 `config_hash` | `src/darkstore_replen_feats/binning_schema_bridge/service.py:74`, `src/darkstore_replen_feats/outage_baseline_fallback/service.py:51`, `src/darkstore_replen_feats/replen_contract_store/service.py:38` | `tests/test_binning_schema_bridge.py::TestBinningSchemaBridge::test_rejects_stale_config_hash`, `tests/test_outage_baseline_fallback.py::TestOutageBaselineFallback::test_contract_hash_change_invalidates_prior_cache`, `tests/test_replen_contract_store.py::TestReplenContractStore::test_upgrade_and_rollback_broadcast_config_hash_to_3_modules` |
| INV-09 | 排期（未生效）契约被误广播改变在线分箱 | `ContractPublishRequest.activate_now=False` 以 `scheduled` 落库、仅推进 revision、不广播 | `src/darkstore_replen_feats/replen_contract_store/contract_wal_store.py:120`, `src/darkstore_replen_feats/replen_contract_store/service.py:89` | `tests/test_replen_backfill.py::TestReplenBackfill::test_scheduled_contract_does_not_change_online_bins` |
| INV-10 | 并发升版/回退与组装并发导致同批混用两套契约 | `assemble_frame` 线程内 pin 单份不可变快照，行/帧/审计同源 | `src/darkstore_replen_feats/binning_schema_bridge/service.py:92`, `src/darkstore_replen_feats/point_in_time_joiner/service.py:45` | `tests/test_replen_backfill.py::TestReplenBackfill::test_batch_assembly_uses_one_contract_under_concurrent_swap` |
| INV-11 | 分箱边界变更后补算无法还原旧分/无法与在线比较先后 | 历史契约解析 + 契约指纹 + 逐行/先后对账 | `src/darkstore_replen_feats/replen_backfill/service.py` | `tests/test_replen_backfill.py::TestReplenBackfill::test_backfill_of_old_window_matches_online`, `tests/test_replen_backfill.py::TestReplenBackfill::test_scheduled_contract_still_resolves_for_backfill` |
