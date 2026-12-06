> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# 生鲜前置仓补货特征升版兼容与断流兜底 (`darkstore_replen_feats`)

基于 Python 3.11 纯标准库构建的生鲜前置仓补货推荐线上特征工程与契约治理系统。针对前置仓实时动销特征流在 v1/v2/v3 架构升版与冷链断流场景下的核心工程隐患，提供半开时间窗切片、跨版本分箱桥接、Welford 在线数值规约、同城大区-温层基线兜底、Point-in-Time 防穿越连接、SQLite WAL 乐观锁契约广播与特征血缘审计。

## 核心架构与模块

- `src/darkstore_replen_feats/core/replen_wal_db.py`：SQLite WAL (`PRAGMA journal_mode=WAL`, `BEGIN IMMEDIATE`) 与原子 JSON 写盘 (`tempfile` + `os.replace`)。
- `sku_velocity_ingest`：前置仓 SKU 动销/库存/损耗流解析、半开区间 `[start, end)` 划分与空批次保护。
- `binning_schema_bridge`：v1/v2/v3 列改名映射与单调分箱桥接，强绑定活跃 `config_hash`。
- `welford_scaler_ops`：Welford 单趟在线均值方差计算与 Chan 并行归并，免疫 `1e5` 大常数偏移消去与零方差除零。
- `outage_baseline_fallback`：心跳断流或流缺失时按 `(city_region, temp_zone, sku_category) -> (city_region, temp_zone) -> (temp_zone)` 三级基线兜底，联动 `config_hash` 失效清理缓存。
- `point_in_time_joiner`：严格截止时刻 `event_ts < decision_ts` 特征连接，保证 `batch=1` 与 `batch=N` 单行特征字节级一致。
- `replen_contract_store`：SQLite WAL CAS 乐观锁契约升级/回退、生效区间重叠拦截及跨模块 `config_hash` 广播。
- `replen_frame_audit`：补货特征帧血缘台账、兜底占比告警与原子 JSON 快照导出。
- `replen_backfill`：按 `decision_ts` 解析生效期契约并进行历史补算，排期（未生效）契约不进入在线分箱，输出契约指纹与在线/补算逐行分箱、紧迫度先后对账。

## 快速运行

```bash
# 运行全部 64 项单元与端到端测试
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v

# 运行 CLI 演示与降级断流场景
PYTHONPATH=src python3 -m darkstore_replen_feats.cli demo
PYTHONPATH=src python3 -m darkstore_replen_feats.cli degraded

# 启动 HTTP 服务（默认端口 8000，Docker Compose 映射宿主机 18713）
PYTHONPATH=src REPLEN_DB_PATH=/tmp/darkstore_feats.db python3 -m darkstore_replen_feats.server
```

## HTTP API 端点

- `GET /healthz`：返回 SQLite WAL 状态、当前修订号与活跃 `config_hash`。
- `GET /routes`：返回全部已注册接口清单。
- `POST /api/v1/replen/features/assemble`：执行完整特征流解析、升版桥接、Welford 规约、断流兜底、PIT 连接与审计入账。
- `POST /api/v1/replen/features/backfill`：按 `reference_time` 解析生效期契约重算历史帧并可与在线分箱/紧迫度先后对账（`reconcile_online`）。请求体支持 `payload`、`reference_time`、`contract_id`、`historical_contract`。
- `POST /api/v1/replen/contract/upgrade`：乐观锁升级特征契约并广播新 `config_hash`；`activate_now=false` 时按排期落库且不广播。
- `POST /api/v1/replen/contract/rollback`：乐观锁回退至历史契约版本并广播恢复 `config_hash`。
- `GET /api/v1/replen/contract/history`：返回全部契约版本（含 `scheduled` 排期版本）及生效窗口。
- `GET /api/v1/replen/audit/recent`：查询近期特征帧血缘与兜底比例台账。
- `GET /api/v1/replen/audit/by-fingerprint?fingerprint=...`：按契约指纹检索补算/在线审计，核对该契约下的分箱与紧迫度。

## 容器启动

```bash
docker compose up --build -d
curl -s http://127.0.0.1:18713/healthz
```
