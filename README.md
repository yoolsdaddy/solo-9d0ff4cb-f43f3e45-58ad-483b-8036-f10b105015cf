# UPS 停电停机演练（FastAPI + Docker Compose）

机房停电应急演练系统：值班员趁 UPS 还有电，按规程停掉**两台日志主机（h1/h2）**和**共用存储（storage）**。
本项目用 FastAPI 把整套流程做成可通过 API 试跑、可自动自测的演练环境，日志真实写入一个共享卷目录（Compose 命名卷）。

- 技术栈：FastAPI + Pydantic v2 + asyncio 状态机 + 原生 JS 看板；无外部服务依赖、无数据库。
- 交付形态：`docker compose up --build` 一键启动；也可本地 uvicorn 直跑。
- 自测：`pytest` 19 个用例全绿；`scripts/api_drill.py all` 对真实 HTTP 服务跑通 3 个场景全部 PASS；
  `scripts/inventory_drill.py all` 跑通“收尾中盘点 / 旧演练 / 重启后盘点”3 个盘点场景全部 PASS。

### 新增：受理凭证与盘点（断电后核对“哪些已受理日志没写进共享卷”）

| 需求 | 实现位置 | 行为 |
| --- | --- | --- |
| 提交日志先写受理凭证到独立持久目录，再交给原收尾流程并返回 202 | `app/receipts.py` + `DrillManager.submit_log` | 同步追加一行凭证并 `fdatasync` 后才登记内存、返回 202；凭证含演练号/主机/序号/级别/正文/受理时间 |
| 凭证写入失败就拒收 | `ReceiptStore.append_receipt` → `ApiError(503, RECEIPT_WRITE_FAILED)` | 不返回 202、不分配序号、不进内存；写一条 `receipt_write_failed` 事件 |
| 新增盘点 API：输入演练号，按主机和序号核对凭证与卷上完整记录 | `GET /api/drills/{id}/inventory` | 单遍只读扫描凭证目录与卷 JSONL，按 `(host_id, seq)` 逐条归类 |
| 卷上已有完整记录就算已落盘，即使内存还没登记 | 盘点 `disk_confirmed` 归类 + 收尾前对账 | 扫描以卷上完整行为准；`persisted_count` 计入；下一次查询会把内存补登记 |
| 缺记录时，仍可收尾的标为待落盘 | 盘点 `pending` 归类 | 由请求时快照的“主机收尾协程是否仍在运行 / 是否 ready”判定 |
| 收尾停止或服务重启后仍缺的标为未落盘 | 盘点 `not_persisted` 归类 | 主机协程已结束、或重启后内存中无演练却仍缺 → 未落盘 |
| 旧演练没有凭证时显示无法核对 | 盘点 `unverifiable` | `receipt_count=0` → `receivable=false`，卷上记录列在 `unclaimed_volume_records` 仅作参考 |
| 盘点扫描日志时两台主机仍能落盘 | `asyncio.to_thread(manager.inventory, ...)` | 阻塞扫描放线程池；事件循环与主机协程不受阻 |
| 恰好赶上补写时，最迟下次查询显示已落盘，本次也不误报未落盘 | 快照先于扫描 + 残行识别 | 请求时先快照收尾状态再扫盘；并发写半行记为 `torn_tail_ignored`，不算坏行/缺记录 |

> 凭证目录与共享卷目录**严格分离**：Compose 是两个命名卷（`/data/shared` 与 `/data/receipts`），
> 本地是两个目录（`SHARED_VOLUME_DIR` 与 `RECEIPT_DIR`）；若误配成同一路径，服务启动即报错。


---

## 1. 业务规则与实现映射

| 需求（题目） | 实现位置 | 行为 |
| --- | --- | --- |
| 向两台主机提交日志 | `POST /api/drills/{id}/hosts/{h1\|h2}/logs` | 仅 `ready`（断电前）受理，返回 202 与记录序号 |
| 设置落盘延迟、关机回执延迟、主机失联、UPS 剩余供电时间 | `POST /api/drills` / `PUT .../config` 的 `DrillConfigIn` | 全局参数 + `hosts.h1/h2` 单机覆盖；单位秒、支持小数 |
| 断电后主机拒收新日志 | `engine.DrillManager.submit_log` + 路由 | 阶段非 `ready` 一律 `409 LOG_REJECTED_POWER_LOST`（终态后重复断电/改参同样 409） |
| 各自等已受理日志写入共享卷再关机 | `engine._host_sequence` | 断电后每台主机先按受理顺序逐条 `sleep(flush_delay)` → 追加 JSONL + `fsync`；全部落盘后才发关机指令 |
| 一台失联，另一台照常收尾 | `HostState.unreachable` 分支 | 失联主机窗口内无回执；另一台协程独立并行，正常落盘、回执、`confirmed` |
| 两台主机都确认后才能下发存储停机指令 | `_orchestrate` + `all_hosts_confirmed_event` 闸门 | 编排器等待双确认事件后才调用 `_command_storage`；失联场景下该事件永不置位，存储指令永不发出 |
| 供电耗尽时存储仍未确认 → 失败并列出未确认设备 | `_ups_watchdog` → `_finalize_failure` | UPS 时限到点终判 `failed`，`unconfirmed_devices` 列出所有未确认设备（含状态与原因） |
| 此后不再下发停机指令；迟到回执不改判 | `Drill.terminal` 守卫 + `_ingest_*_ack` | 终判后所有回执进入 `late_receipts` 与 `late_ack_ignored` 事件，不回改阶段/设备状态/结论 |
| 可查共享卷上实际落盘的日志 | `GET /api/drills/{id}/volume/logs`、`GET /api/volume/files` | 直接从磁盘 JSONL 回读（非内存），另可用 `docker compose exec` 查看卷文件 |
| Docker Compose 启动、从 API 试跑 | `Dockerfile`、`docker-compose.yml`、`scripts/api_drill.py`、看板 `/` | 命名卷 `shared-logs → /data/shared`、`acceptance-receipts → /data/receipts`；内置 3 个一键场景 |

### 状态机

```
            POST /drills(配置)        POST .../power-outage
  (无) ───────────────────────▶ ready ───────────────────────▶ outage
                                  │                                │
                                  │ 提交日志(202)                  ├─ 双主机+存储在 UPS 时限内确认 ─▶ succeeded
                                  │ 改参数(PUT)                    │
                                  │                                └─ UPS 看门狗到点 ────────────▶ failed
                                  ▼
                          断电后提交日志 → 409
```

`outage` 内部并行跑两条主机收尾协程；编排器在**双主机确认**后启动存储协程；一个 UPS 看门狗协程在 `ups_remaining_seconds` 后无条件终判失败。
所有后台协程都在同一 asyncio 事件循环内，状态迁移在同步段完成，不存在竞态；终判标志是唯一裁决点。

### 时序模型（便于设置参数）

- 每条已受理日志的落盘耗时 = `flush_delay_seconds`（单机可用 `hosts.<id>.flush_delay_seconds` 覆盖），同主机日志按序串行写。
- 主机从下发关机指令到确认 = `ack_delay_seconds`（失联主机在窗口内不回执）。
- 存储从指令到确认 = `storage_ack_delay_seconds`。
- UPS 倒计时从**触发断电时刻**开始，预算 = `ups_remaining_seconds`；API 实时返回 `ups.remaining_seconds`。
- 失联主机在终判后 `late_ack_delay_seconds` 会产生一条模拟迟到回执，用于端到端验证“不改判”；慢到越过时限的可达主机回执也会被同一守卫登记为迟到。

---

## 2. 目录结构

```
/workspace
├── app/
│   ├── main.py        # FastAPI 工厂、路由、CORS、一键场景预设、看板入口
│   ├── schemas.py     # Pydantic 配置/日志模型与参数校验
│   ├── engine.py      # 演练状态机、asyncio 编排、UPS 看门狗、迟到回执守卫、盘点核对
│   ├── receipts.py    # 受理凭证持久层（独立目录、O_APPEND+fdatasync、幂等、只读扫描）
│   └── volume.py      # 共享卷 JSONL 追加(fsync)/磁盘回读/文件清单/盘点单遍扫描
├── static/
│   └── index.html     # 零依赖单页演练看板（参数表单、主机卡片、时间线、卷内容、盘点）
├── scripts/
│   ├── api_drill.py       # 纯标准库 API 试跑驱动（normal/lost-contact/storage-timeout/all）
│   ├── inventory_drill.py # 盘点专项走查（mid-drain/legacy/restart/all）
│   └── run_api_drill.sh   # 包装脚本
├── tests/
│   ├── conftest.py       # 每测试独立 tmp 共享卷 + 独立凭证目录 + ASGI client
│   ├── test_drill.py     # 7 个用例（正常/失联超时/存储超时/拒收/校验/场景/看板）
│   └── test_inventory.py # 12 个用例（凭证优先/写失败拒收/盘点各状态/重启/并发/残行）
├── Dockerfile
├── docker-compose.yml
├── .dockerignore
├── requirements.txt          # 运行依赖
├── requirements-dev.txt      # 测试依赖
├── pytest.ini
└── README.md
```

---

## 3. 用 Docker Compose 启动（推荐交付路径）

```bash
cd /workspace
docker compose up --build
```

启动后：

- 演练看板：<http://localhost:8000/>（可在页面上设参数、提交日志、触发断电、看时间线与卷落盘）
- Swagger 文档：<http://localhost:8000/docs>
- 健康检查：`curl http://localhost:8000/healthz`

Compose 会创建两个命名卷：`ups-shutdown-drill_shared-logs` 挂载到容器 `/data/shared`，
`ups-shutdown-drill_acceptance-receipts` 挂载到 `/data/receipts`。
引擎把日志写到 `/data/shared/drills/<drill_id>/h1.jsonl` 与 `h2.jsonl`；
提交日志的受理凭证写到 `/data/receipts/<drill_id>/h1.jsonl` 与 `h2.jsonl`。

从宿主机核对两个卷的真实文件：

```bash
# 共享卷（日志）
docker compose exec api ls -R /data/shared
docker compose exec api sh -c 'cat /data/shared/drills/<drill_id>/h1.jsonl'
# 受理凭证（独立卷）
docker compose exec api ls -R /data/receipts
docker compose exec api sh -c 'cat /data/receipts/drills/../<drill_id>/h1.jsonl' 2>/dev/null || \
  docker compose exec api sh -c 'cat /data/receipts/<drill_id>/h1.jsonl'

# 或用临时容器直接挂命名卷
docker run --rm -v ups-shutdown-drill_shared-logs:/v alpine ls -R /v
docker run --rm -v ups-shutdown-drill_acceptance-receipts:/r alpine ls -R /r
```

一键 API 试跑（在宿主机，需 Python 3，仅用标准库）：

```bash
python3 scripts/api_drill.py all
# 也可单独跑：normal | lost-contact | storage-timeout
python3 scripts/api_drill.py lost-contact --base http://localhost:8000

# 盘点专项走查（mid-drain / legacy 用外部服务；restart 自行起停子进程）
SHARED_VOLUME_DIR=/tmp/x/shared python3 scripts/inventory_drill.py all
```

停止：`docker compose down`（加 `-v` 会删除两个命名卷，即日志与凭证一并删除）。

---

## 4. 本地无 Docker 直跑（开发/自测方式）

```bash
cd /workspace
python3 -m venv .venv
. .venv/bin/activate
pip install -r requirements.txt          # 自测再装：pip install -r requirements-dev.txt

SHARED_VOLUME_DIR=./data/shared \
RECEIPT_DIR=./data/receipts \
  uvicorn app.main:app --host 0.0.0.0 --port 8000
```

另开终端：

```bash
python3 scripts/api_drill.py all
python3 -m pytest tests/ -v
```

> 本仓库的实测是在一个**没有 Docker 守护进程、系统 Python 无 pip** 的沙箱中完成的：
> 用 `python3 -m venv --without-pip` + get-pip 引导出 `/tmp/drill-venv`，安装依赖后以
> 与 Dockerfile `CMD` 等价的 `uvicorn app.main:app --host 127.0.0.1 --port 8000` 实跑。
> Compose/YAML 与构建上下文已做静态校验；`docker compose up --build` 本身需在有 Docker 的环境执行（见“余项”）。

---

## 5. API 手册（摘要）

基址 `http://localhost:8000`，所有请求/响应均为 JSON；错误体统一为
`{"error": {"code": "...", "message": "..."}}`。

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/healthz` | 健康检查 |
| POST | `/api/drills` | 创建演练，body 为完整配置（可空 `{}` 用默认值） |
| GET | `/api/drills` | 演练列表摘要 |
| GET | `/api/drills/{id}` | 完整状态：阶段、UPS 剩余、两台主机/存储状态、全部事件、未确认设备、迟到回执 |
| PUT | `/api/drills/{id}/config` | 断电前修改参数（断电后 409 `CONFIG_LOCKED`） |
| POST | `/api/drills/{id}/hosts/{h1\|h2}/logs` | 提交日志 `{"message":"...","level":"INFO"}`；先写受理凭证再返回 202，仅 ready 受理，凭证写失败 503 |
| POST | `/api/drills/{id}/power-outage` | 触发断电并启动编排（重复触发 409） |
| GET | `/api/drills/{id}/volume/logs` | **从共享卷磁盘回读**该演练的 JSONL 日志 |
| GET | `/api/drills/{id}/inventory` | **盘点核对**：按主机+序号比对受理凭证与卷上完整记录（重启后仍可用） |
| GET | `/api/volume/files` | 共享卷全部文件清单（路径/大小/mtime） |
| GET | `/api/scenarios` | 内置场景与预设参数 |
| POST | `/api/scenarios/{normal\|lost-contact\|storage-timeout}/run` | 一键创建+提交+断电，返回初始状态 |

### curl 走查示例（失联超时）

```bash
B=http://localhost:8000
DID=$(curl -sS -X POST $B/api/drills -H 'Content-Type: application/json' -d '{
  "flush_delay_seconds": 0.25,
  "shutdown_ack_delay_seconds": 0.6,
  "storage_ack_delay_seconds": 0.6,
  "ups_remaining_seconds": 4.0,
  "late_ack_delay_seconds": 1.0,
  "hosts": {"h2": {"unreachable": true}}
}' | jq -r .id)

curl -sS -X POST $B/api/drills/$DID/hosts/h1/logs -H 'Content-Type: application/json' \
  -d '{"message":"h1 收尾日志","level":"INFO"}'
curl -sS -X POST $B/api/drills/$DID/hosts/h2/logs -H 'Content-Type: application/json' \
  -d '{"message":"h2 失联前受理日志","level":"WARN"}'

curl -sS -X POST $B/api/drills/$DID/power-outage
watch -n 0.3 "curl -sS $B/api/drills/$DID | jq -c '{phase, ups:.ups.remaining_seconds, unconfirmed:[.unconfirmed_devices[].device_id], late:[.late_receipts[].device_id]}'"

curl -sS $B/api/drills/$DID/volume/logs | jq .
```

预期：约 4s 后 `phase=failed`、`unconfirmed=["h2","storage"]`、`storage.phase=idle`（指令未下发）；
约 5s 出现 1 条 h2 迟到回执，`phase` 仍为 `failed`。

### 盘点 API 走查示例（断电后查“哪些已受理日志没写进共享卷”）

```bash
B=http://localhost:8000
DID=$(curl -sS -X POST $B/api/drills -H 'Content-Type: application/json' -d '{
  "flush_delay_seconds": 0.3, "ups_remaining_seconds": 10
}' | jq -r .id)

# 提交日志：先落受理凭证，再返回 202
curl -sS -X POST $B/api/drills/$DID/hosts/h1/logs -H 'Content-Type: application/json' \
  -d '{"message":"已受理-待落盘","level":"INFO"}'
curl -sS -X POST $B/api/drills/$DID/hosts/h2/logs -H 'Content-Type: application/json' \
  -d '{"message":"已受理-待落盘2","level":"WARN"}'

# 收尾进行中盘点：缺记录应为 pending（待落盘）
curl -sS -X POST $B/api/drills/$DID/power-outage >/dev/null
sleep 0.1
curl -sS $B/api/drills/$DID/inventory | jq '{
  status, receipt_count, persisted_count, pending_count, not_persisted_count,
  pending: [.pending[] | "\(.host_id)#\(.seq)"]
}'

# 终态后再盘点：全部应为已落盘（consistent / disk_confirmed）
sleep 2
curl -sS $B/api/drills/$DID/inventory | jq '{
  status, persisted_count, pending_count, not_persisted_count,
  per_host: (.hosts | map_values({receipt_count, persisted_count, not_persisted_count}))
}'

# 凭证写失败会被拒收（可把 RECEIPT_DIR 设成只读目录复现）：
#   curl -o /dev/null -w '%{http_code}\n' .../hosts/h1/logs  → 503
```

盘点响应要点（完整字段见 `/docs`）：

| 字段 | 含义 |
| --- | --- |
| `status` | `reconciled` 核对完成 / `in_progress` 仍在收尾 / `unverifiable` 无凭证无法核对 |
| `receipt_count` / `persisted_count` | 已受理凭证数 / 已落盘数（`consistent`+`disk_confirmed`） |
| `pending_count` / `pending[]` | 仍可能补写的缺失条数 / `(host_id, seq)` 清单 |
| `not_persisted_count` / `not_persisted[]` | 收尾已停止或重启后仍缺的条数 / 清单 |
| `hosts.<id>.entries[]` | 逐条：`status`、`on_volume`、`volume_path/line`、`registered_in_memory` |
| `unclaimed_volume_records[]` | 卷上有、但没有对应凭证的完整记录（旧演练/外部写入） |
| `volume_issues[]` | 坏行、`torn_tail_ignored`（并发写半行）、读取异常 |
| `receipts_dir` / `volume_dir` | 两个持久目录的实际路径（用于确认已分离） |

---

## 6. 自测与实测结果（本次交付前实际执行）

### 6.1 自动化测试：`pytest tests/ -v`

```
19 passed in ~18s
```

| 用例 | 覆盖的规则 |
| --- | --- |
| `test_normal_shutdown_success_and_volume_persistence` | 正常停机全链路成功；事件顺序满足“双确认→存储指令→成功”；3 条日志在卷上 JSONL 真实存在且顺序一致；磁盘文件断言 |
| `test_lost_contact_timeout_lists_h2_and_storage_and_late_ack_ignored` | h2 失联、h1 照常确认；存储指令事件不存在且 `storage=idle`；失败清单恰为 `{h2,storage}`；卷上两台日志都在；终判后 h2 迟到回执被登记且不改判；终态后断电/日志均 409 |
| `test_storage_timeout_only_storage_unconfirmed` | 双主机确认、存储指令已发但回执慢于 UPS；失败清单仅 `{storage}`；存储迟到回执不改判 |
| `test_logs_rejected_immediately_after_outage` | 断电瞬间提交即 409 `LOG_REJECTED_POWER_LOST` |
| `test_config_validation_and_unknown_host` | UPS≤0 / 未知主机覆盖 → 422；未知演练/主机 → 404；断电后改参 → 409 |
| `test_scenario_endpoints_and_health` | `/healthz`、场景列表、`/api/scenarios/normal/run` 一键成功、未知场景 404 |
| `test_dashboard_served` | `/` 返回看板 HTML |
| `test_receipt_written_before_202_and_separate_from_volume` | 提交先写独立凭证文件（内容/序号/受理时间），此时卷上尚无日志；凭证与卷目录不同 |
| `test_receipt_write_failure_rejects_log` | 凭证写失败 → 503 `RECEIPT_WRITE_FAILED`；不分配序号、不进内存、无凭证文件；故障恢复后同序号可再受理 |
| `test_receipt_dir_must_differ_from_volume` | 凭证目录与共享卷路径相同 → 启动即 `ValueError` |
| `test_inventory_after_success_all_consistent` | 成功后全部 `consistent`，计数/逐条状态/卷位置一致 |
| `test_volume_record_counts_as_persisted_even_if_memory_never_registered` | 卷上已有完整记录、内存未登记 → `disk_confirmed`（算已落盘），未落盘的 h2 在 ready 阶段为 `pending` |
| `test_inventory_during_outage_shows_pending_then_persisted` | 收尾中 `in_progress`+`pending`；终态后 `reconciled`、全部已落盘、绝无 `not_persisted` |
| `test_restart_inventory_finds_missing_and_marks_not_persisted` | 新进程无内存：凭证仍可读，卷上已有=已落盘，缺失=未落盘 |
| `test_inventory_stopped_drain_after_failure_marks_not_persisted` | 写卷失败使主机协程结束 → `drain_stopped=true`、缺失 2 条明确 `not_persisted` |
| `test_inventory_old_drill_without_receipts_is_unverifiable` | 只有卷数据、无凭证 → `unverifiable`、`receivable=false`，卷记录列为 `unclaimed`，不算未落盘；未知演练仍 404 |
| `test_inventory_does_not_block_flushes_and_ignores_torn_tail` | 并发盘点期间 6 条全部落盘、成功；尾巴半行记为 `torn_tail_ignored` 且 `bad_lines=0` |
| `test_race_record_on_disk_but_not_registered_is_disk_confirmed` | “刚好补写”：卷上有完整记录但内存未登记 → `disk_confirmed`，下次查询转 `consistent`，不误报 |
| `test_inventory_does_not_block_two_host_flushes` | 盘点扫描被强制阻塞 0.6s 时，两台主机仍各自完成 2 条落盘并成功关机 |

测试使用 `httpx.ASGITransport` 直接驱动 FastAPI，每个用例注入 `tmp_path` 下的独立 `VolumeStore`
与独立 `ReceiptStore`，后台 asyncio 协程在同一事件循环真实运行（亚秒级时序），不是 mock 时序；
“重启”用例通过**新建 manager + 复用同一磁盘目录**真实模拟进程重启。

### 6.2 对真实 uvicorn 服务的 API 试跑：`python3 scripts/api_drill.py all`

三个场景全部 `✅ PASS`（脚本对终态、未确认设备集合、各设备阶段、409 拒收、卷记录数、迟到回执、
**盘点状态 + 凭证/卷目录分离**逐项断言）。实测关键时间线：

**normal（配置 flush 0.3s/条、主机回执 0.7s、存储回执 0.7s、UPS 12s，每主机 2 条日志）**

```
t+0.00  power_outage（UPS 剩余 12s）
t+0.25/0.51/0.61  4 条日志逐条 log_persisted → drills/drill-c2b94a0af209/{h1,h2}.jsonl
t+0.61  两台主机下发关机指令
t+1.31  h1、h2 host_confirmed
t+1.31  storage_shutdown_command（闸门满足）
t+2.01  storage_confirmed → drill_succeeded（判胜时 UPS 尚余 9.99s）
断电后补提日志 → HTTP 409 LOG_REJECTED_POWER_LOST
共享卷回读 records=4/4，文件大小与内容正确；盘点 reconciled receipts=4 persisted=4 pending=0 not_persisted=0
```

**lost-contact（h2 unreachable，UPS 4s，late 1.0s）**

```
t+0.51  h1/h2 各自 2 条日志全部落盘；h2 下发指令后 host_unreachable
t+1.10  h1 host_confirmed（另一台照常收尾）
t+4.00  drill_failed：2 台未确认 = 日志主机 h2、共享存储；storage.phase=idle（指令从未下发）
HTTP 409 拒收验证通过
t+5.00  late_ack_ignored：h2 模拟迟到回执登记，verdict_at_receipt=failed，结论不变
共享卷 records=4/4（含失联主机 h2 的日志）；盘点 reconciled persisted=4 pending=0 not_persisted=0
```

**storage-timeout（主机快速，storage ack 2.5s，UPS 1.0s）**

```
t+0.23  h1/h2 confirmed → storage_shutdown_command（storage=commanded）
t+1.00  drill_failed：1 台未确认 = 共享存储
t+2.73  storage 迟到回执被登记，phase 仍 failed
盘点 reconciled receipts=2 persisted=2 pending=0 not_persisted=0
```

### 6.3 盘点专项走查：`scripts/inventory_drill.py all`（对真实 uvicorn，含子进程重启）

三个场景全部 `✅ PASS`：

```
mid-drain：收尾中盘点 → status=in_progress receipts=3 persisted=0 pending=3 not_persisted=0
           终态后盘点   → status=reconciled receipts=3 persisted=3 pending=0 not_persisted=0
legacy  ：只有卷上 1 条记录、无凭证 → status=unverifiable receivable=false，
           not_persisted=0，卷记录列在 unclaimed_volume_records
restart ：提交 3 条后 SIGKILL 服务未断电；重启后盘点 → drill_in_memory=false，
           receipts=3 persisted=0 pending=0 not_persisted=3（清单含 h1#1/h1#2/h2#1）
```

另在真实服务上把 `RECEIPT_DIR` 设为只读目录复现凭证写失败：

```
POST /api/drills/<id>/hosts/h1/logs → HTTP 503
{"error":{"code":"RECEIPT_WRITE_FAILED","message":"受理凭证无法持久化 … Permission denied"}}
演练 accepted_log_count=0、declared_accepted_log_count=0，事件仅 receipt_write_failed。
```

### 6.4 原生 curl + jq 走查

对在 127.0.0.1:8000 运行的服务执行了完整 curl 流程（创建演练、各主机提交、断电、jq 轮询、盘点）：
终态 `succeeded`，h1/h2/storage 均 `confirmed`；终态后提交返回
`HTTP 409 {"error":{"code":"LOG_REJECTED_POWER_LOST",...}}`；
共享卷 `drills/<id>/{h1,h2}.jsonl` 各含提交的记录，API 卷回读与盘点计数一致；
`receipts_dir`/`volume_dir` 为两个不同路径。服务日志全程无 Traceback / 5xx。

### 6.5 交付前核对

- `python -m pytest tests/ -q` → **19 passed**（7 原有用例 + 12 盘点用例）。
- `scripts/api_drill.py all` → **3/3 PASS**；`scripts/inventory_drill.py all` → **3/3 PASS**。
- `docker-compose.yml` 通过 PyYAML 解析，两个命名卷（`shared-logs`、`acceptance-receipts`）、
  两个环境变量（`SHARED_VOLUME_DIR`、`RECEIPT_DIR`）、端口/健康检查结构正确；
  Dockerfile 的 `COPY` 源路径均存在，并创建 `/data/shared` 与 `/data/receipts` 两个目录。
- 应用 OpenAPI 注册全部 11 个路径（含 `/healthz`、看板 `/` 与新增 `/api/drills/{id}/inventory`）。
- 看板新增“盘点核对”面板（3s 轮询），页面 JS 已用 Node 解析校验。

---

## 7. 实现内容小结

1. **可运行的 FastAPI 服务**：9 组路由 + 统一错误码 + OpenAPI + 健康检查 + CORS；模块级 `app` 供 uvicorn/Compose 使用，`create_app(manager=...)` 供测试注入。
2. **确定性的演练引擎**：`Drill/HostState/StorageState/Event/LogRecord` 数据模型 + asyncio 编排协程 + UPS 看门狗 + 终判守卫，事件流带墙钟与相对断电秒数。
3. **真实共享卷**：`VolumeStore` 把日志以 JSONL 追加到真实目录并 `fsync`，查询接口从磁盘回读；Compose 用命名卷挂载 `/data/shared`。
4. **受理凭证与盘点**：`ReceiptStore` 在独立持久目录 `O_APPEND+fdatasync` 写凭证（写失败→503 拒收）；
   `GET .../inventory` 按主机+序号逐条核对，区分已落盘/待落盘/未落盘/无法核对，重启后仍可用。
5. **两种失败路径 + 成功路径**：正常成功、失联超时（列 h2+storage、闸门不开）、存储超时（仅 storage），并统一实现“迟到回执不改判”。
6. **零依赖看板**：参数表单、两主机日志提交、一键三场景、UPS 倒计时条、设备状态徽章、失败设备清单、迟到回执区、增量事件时间线、卷 JSONL 预览、盘点核对面板，600ms/2s/3s 轮询。
7. **可重复自测资产**：19 个 pytest 用例（ASGI 全链路 + 磁盘断言 + 重启模拟）与两个纯标准库试跑脚本（带 PASS/FAIL 断言与退出码，可接 CI）。
8. **容器化交付**：单镜像 `python:3.11-slim`、非 root 用户、healthcheck、Compose 双命名卷与端口映射。

---

## 8. 余项与已知限制

- **本沙箱无 Docker 守护进程（也无 root 装 Docker）**，因此未在此环境实际执行 `docker compose up --build`；
  已用与容器 `CMD` 完全等价的 uvicorn 进程完成全部功能与 API 实测，并静态校验了 Compose/Dockerfile。
  在有 Docker 的机器上 `docker compose up --build` 即可复验；如基础镜像拉取或 PyPI 网络受限，需配置镜像源。
- 演练状态保存在**单进程内存**（设计为单副本、单 uvicorn worker）；容器/进程重启后演练状态与事件丢失，
  但**共享卷上的 JSONL 日志与独立凭证目录的受理凭证都保留**，重启后仍可调用盘点 API 核对。
  若要多副本或历史回溯，可把 `DrillManager` 接到 SQLite/Redis，并让 worker 无状态化。
- **盘点的“待落盘/未落盘”判据与进程生命周期绑定**：同一进程内，主机收尾协程仍在运行则缺失记为待落盘；
  终态或协程结束后仍缺则记未落盘。重启后内存里没有演练，所有缺失一律记未落盘（因为已无人会补写）。
  因此“待落盘”是运行期状态，“未落盘”是运维需要处置的最终缺口。
- 时间采用真实 `asyncio.sleep` 秒级延迟（支持小数，自测用 0.02–0.3s 亚秒时序），未做虚拟时钟/单步 tick；
  超大日志量下按“同主机顺序写”建模，可按需改为并发/批量落盘。
- “主机失联”按演练语义建模为：供电窗口内无关机回执；为验证题目明确要求的“迟到回执不改判”，
  引擎会在终判后按 `late_ack_delay_seconds` 注入一条迟到回执（存储慢回执则由真实睡眠到期自然产生）。
- 接口无鉴权/多租户，定位为内网演练与教学环境；看板为原生 HTML/JS，无前端构建链。
- 未做压测与长时间运行稳定性测试；后台协程在应用关闭时统一 cancel 并 gather。
