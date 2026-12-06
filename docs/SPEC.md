# 技术规范与契约协议 (`SPEC.md`)

## 1. 运行约束

- 运行时：Python 3.11+ 纯标准库，禁止任何第三方包导入。
- 持久化：SQLite WAL 模式（`PRAGMA journal_mode=WAL`、`PRAGMA busy_timeout=5000`），写事务采用 `BEGIN IMMEDIATE`。
- 快照输出：先写入同目录临时文件并 `os.fsync`，随后通过 `os.replace` 原子替换目标文件。

## 2. 跨版本特征契约映射

`binning_schema_bridge` 将 `v1`、`v2`、`v3` 事件流统一映射至规范特征列：

| 规范列 (`v3`) | `v1` 历史列名 | `v2` 历史列名 | 物理含义与取值边界 |
| --- | --- | --- | --- |
| `net_velocity_units_hr` | `qty_sold_1h` | `rolling_unit_velocity` | 小时净动销件数，非负截断 `>= 0.0` |
| `sellable_stock_qty` | `on_hand` | `avail_stock` | 前置仓可售库存件数，非负截断 `>= 0.0` |
| `spoilage_loss_rate` | `waste_ratio` | `shrink_rate` | 损耗率，截断至 `[0.0, 1.0]` |
| `remaining_shelf_hours` | `shelf_life_h` | `ttl_hours` | 剩余可售保质小时数 |
| `price_cents_offset` | `unit_price_fen` | `tag_price_cents` | 含 `1e5` 量级偏移基准的标价（分） |

## 3. 契约哈希广播与失效规则

1. `replen_contract_store` 在 `BEGIN IMMEDIATE` 事务中检查 `expected_revision == current_revision` 与半开区间 `[effective_from, effective_to)` 无重叠。
2. 事务提交后生成 16 位十六进制 `config_hash`，立即同步推送至：
   - `binning_schema_bridge.apply_contract_binding(...)`
   - `outage_baseline_fallback.notify_contract_hash_changed(...)`
   - `replen_frame_audit.bind_active_config_hash(...)`
3. 任何携带过期 `config_hash` 调用分箱桥接的行为直接抛出 `ContractBindingError`；审计账本对 `frame.config_hash != active_config_hash` 的帧自动置位 `alert_triggered = true`。

### 3.1 排期（未生效）契约规则

- `ContractPublishRequest.activate_now=False`（HTTP `activate_now: false` / CLI `--schedule`）时，契约以 `status='scheduled'` 落库，**仅推进 `current_revision` 计数，不改写活跃契约绑定、不广播任何下游模块**。
- 在线分箱因此始终沿用旧契约；排期契约只有在其生效窗口被实际激活（或回退/升版）后才进入在线路径。
- 补算在解析 `decision_ts` 所在生效窗口时可使用 `scheduled` 契约（见 §5）。

## 4. Point-in-Time 与拼批不变性规则

- 所有输入事件必须先经 `event_ts < decision_ts` 严格过滤，等于或晚于 `decision_ts` 的事件归入 `quarantined_event_ids` 并附加 `DEGR_FUTURE_LEAK_DROPPED`。
- 单行特征规约严格限定在该 `(darkstore_id, sku_id)` 自身截止前历史事件集合内计算，禁止跨门店或跨 SKU 计算批内均值方差。
- **同批单契约**：`assemble_frame` 在整个批次内固定（pin）一份不可变 `ContractBindingSnapshot`，所有行、`frame.config_hash`、`frame.contract_fingerprint` 与审计入账均取自同一快照；并发升版/回退不会在一帧内混入两套分箱或紧迫度。pin 状态为线程局部，多请求并发不互相串扰。

## 5. 历史补算、契约指纹与对账

- `replen_backfill.resolve_effective_contract(store, decision_ts)` 在 `[effective_from, effective_to)` 中命中的版本优先（多命中取最高 `revision`），否则退化为“已开始窗口的最高 revision”，再退化为当前活跃契约，并以 `fallback_reason` / `diagnosis` 显式标注。
- `HistoricalBackfillService.backfill(...)` 优先级：显式 `resolution` > `historical_contract`（手工旧分箱边界）> `contract_id`（已落库版本）> 按 `decision_ts` 解析。整帧只在所选快照下重算，与在线桥接当前持有哪些契约无关。
- **补算紧迫度以“生效窗口所解析出的历史契约”为准**，而非当前在线分箱：分箱边界变更后，补算的 `bin_indices` 与 `replen_urgency_score` 均由该历史快照计算，从而可还原旧分结果。
- `contract_fingerprint = compute_contract_fingerprint(schema_version, 三组边界, urgency_formula_version)`，16 位十六进制，**不依赖列别名与生效窗口**：边界 + 紧迫度公式相同即同一指纹，可用于跨在线/补算核对。
- `reconcile_frames(online, backfill)` 输出逐行 `online_bins/backfill_bins`、`bins_changed`、`urgency_delta`、`urgency_rank_online/backfill`、`urgency_rank_shifted`（补货先后变化），以及整帧 `bins_match` / `urgency_match` / `contracts_identical`。
- 补算帧以“该帧自身契约哈希”入账审计（`record_frame(frame, expected_config_hash=frame.config_hash)`），审计台账在 `lineage_json` 内持久化 `contract_fingerprint` 及逐行 `bin_indices` / `replen_urgency_score`，并支持 `list_by_contract_fingerprint` / `GET /api/v1/replen/audit/by-fingerprint` 按契约指纹检索，使原补货审计可按同一指纹核对分箱与紧迫度。
