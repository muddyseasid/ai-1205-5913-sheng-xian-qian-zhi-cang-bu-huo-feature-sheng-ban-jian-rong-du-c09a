# 数据字典 (`DATA-DICTIONARY.md`)

## 1. 输入事件流 (`SkuVelocityEvent`)

| 字段 | 类型 | 说明 | 示例 |
| --- | --- | --- | --- |
| `event_id` | `str` | 幂等去重事件标识 | `EV-1001` |
| `darkstore_id` | `str` | 前置仓编码 | `DS-SH-PD-01` |
| `city_region` | `str` | 同城大区标识 | `east-shanghai` |
| `sku_id` | `str` | 生鲜商品编码 | `SKU-LEAF-901` |
| `sku_category` | `str` | 生鲜品类分组 | `leafy_veg` |
| `temp_zone` | `str` | 温层 (`chilled`, `frozen`, `ambient`) | `chilled` |
| `event_ts` | `ISO-8601 UTC` | 事件发生时间戳 | `2026-12-05T09:35:00Z` |
| `schema_version` | `str` | 事件源契约版本 (`v1`, `v2`, `v3`) | `v2` |
| `metrics` | `dict[str, float]` | 原始动销/库存/损耗/效期/价格指标 | `{"qty_sold_1h": 18.0}` |

## 2. 前置仓心跳与降级码 (`DarkstoreHeartbeat` & `FallbackDecision`)

| 降级码 | 触发条件 | 处理动作 |
| --- | --- | --- |
| `LIVE_STREAM` | 心跳滞后 `<= 180s` 且五项核心特征齐全 | 直接采用实时 Welford 规约结果 |
| `DEGR_HEARTBEAT_SILENT` | 心跳缺失、状态为 `silent` 或滞后 `> 180s` | 屏蔽过期门店信号，启用三级大区-温层基线兜底 |
| `DEGR_EMPTY_STREAM` | 目标 SKU 在当前半开窗内无有效事件 | 使用三级优先级基线补齐全部特征并置 `zscore = 0.0` |
| `DEGR_PARTIAL_IMPUTE` | 心跳正常但部分指标列缺失 | 仅缺失列从大区基线补齐，其余列保留实时值 |
| `DEGR_CONTRACT_STALE` | 观测事件所带 `config_hash` 与当前活跃哈希不匹配 | 标记契约漂移告警并按现行契约重分箱 |
| `DEGR_FUTURE_LEAK_DROPPED` | 存在 `event_ts >= decision_ts` 事件被 PIT 拦截 | 丢弃未来事件后使用合法历史事件或兜底基线 |

## 3. SQLite WAL 持久化表结构

- `contract_revision_gate`：单行乐观锁门控表（`gate_id = 1`, `current_revision`, `active_contract_id`, `active_config_hash`）。排期（`scheduled`）契约只推进 `current_revision`，不改写 `active_contract_id` / `active_config_hash`。
- `replen_contract_versions`：契约版本主表（`contract_id`, `schema_version`, `revision`, `effective_from`, `effective_to`, `config_hash`, `payload_json`, `status`）；`status ∈ {active, scheduled, superseded, rolled_back}`。
- `replen_contract_events`：契约升版/回退/排期操作审计流水表（`action ∈ {upgrade, schedule, rollback}`）。
- `replen_frame_audit_ledger`：特征帧血缘与兜底占比审计台账表（`frame_id`, `decision_ts`, `config_hash`, `total_rows`, `fallback_rows`, `fallback_ratio`, `degradation_counts_json`, `lineage_json`）。`lineage_json` 内嵌 `contract_fingerprint` 与逐行 `row_signatures[*].bin_indices / replen_urgency_score`，供按契约指纹核对补算与在线分箱/紧迫度。

## 4. 补算与对账输出 (`replen_backfill`)

| 字段 | 所在结构 | 说明 |
| --- | --- | --- |
| `contract_fingerprint` | `frame` / `audit` | 契约指纹（schema+三组分箱边界+紧迫度公式），不依赖别名/生效窗口 |
| `resolution.contract_id` / `matched_window` / `fallback_reason` | `BackfillResult.resolution` | 按 `decision_ts` 解析的生效期契约及退化原因 |
| `verification.verified` / `mismatches` | `BackfillResult.verification` | 由快照独立重算分箱/紧迫度并与帧结果比对 |
| `online_bins` / `backfill_bins` / `bins_changed` | `RowReconciliation` | 逐行在线与补算分箱差异 |
| `urgency_delta` / `urgency_rank_online` / `urgency_rank_backfill` / `urgency_rank_shifted` | `RowReconciliation` | 逐行紧迫度与补货先后（排名）变化 |
| `replenishment_order_online` / `replenishment_order_backfill` / `order_shifted` | `ReconciliationReport` | 整帧补货先后顺序对比 |

