# UPS 停电停机演练（FastAPI + Docker Compose）

机房停电应急演练系统：值班员趁 UPS 还有电，按规程停掉**两台日志主机（h1/h2）**和**共用存储（storage）**。
本项目用 FastAPI 把整套流程做成可通过 API 试跑、可自动自测的演练环境，日志真实写入一个共享卷目录（Compose 命名卷）。

- 技术栈：FastAPI + Pydantic v2 + asyncio 状态机 + 原生 JS 看板；无外部服务依赖、无数据库。
- 交付形态：`docker compose up --build` 一键启动；也可本地 uvicorn 直跑。
- 自测：`pytest` 7 个用例全绿；`scripts/api_drill.py all` 对真实 HTTP 服务跑通 3 个场景全部 PASS。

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
| Docker Compose 启动、从 API 试跑 | `Dockerfile`、`docker-compose.yml`、`scripts/api_drill.py`、看板 `/` | 命名卷 `shared-logs → /data/shared`；内置 3 个一键场景 |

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
│   ├── engine.py      # 演练状态机、asyncio 编排、UPS 看门狗、迟到回执守卫
│   └── volume.py      # 共享卷 JSONL 追加(fsync)/磁盘回读/文件清单
├── static/
│   └── index.html     # 零依赖单页演练看板（参数表单、主机卡片、时间线、卷内容）
├── scripts/
│   ├── api_drill.py       # 纯标准库 API 试跑驱动（normal/lost-contact/storage-timeout/all）
│   └── run_api_drill.sh   # 包装脚本
├── tests/
│   ├── conftest.py    # 每测试独立 tmp 共享卷 + ASGI client
│   └── test_drill.py  # 7 个用例（正常/失联超时/存储超时/拒收/校验/场景/看板）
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

Compose 会创建命名卷 `ups-shutdown-drill_shared-logs` 并挂载到容器 `/data/shared`，
引擎把日志写到 `/data/shared/drills/<drill_id>/h1.jsonl` 与 `h2.jsonl`。

从宿主机核对共享卷真实文件：

```bash
# 经容器查看
docker compose exec api ls -R /data/shared
docker compose exec api sh -c 'cat /data/shared/drills/<drill_id>/h1.jsonl'

# 或用临时容器直接挂同一个命名卷
docker run --rm -v ups-shutdown-drill_shared-logs:/v alpine ls -R /v
```

一键 API 试跑（在宿主机，需 Python 3，仅用标准库）：

```bash
python3 scripts/api_drill.py all
# 也可单独跑：normal | lost-contact | storage-timeout
python3 scripts/api_drill.py lost-contact --base http://localhost:8000
```

停止：`docker compose down`（加 `-v` 会删除共享卷）。

---

## 4. 本地无 Docker 直跑（开发/自测方式）

```bash
cd /workspace
python3 -m venv .venv
. .venv/bin/activate
pip install -r requirements.txt          # 自测再装：pip install -r requirements-dev.txt

SHARED_VOLUME_DIR=./data/shared \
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
| POST | `/api/drills/{id}/hosts/{h1\|h2}/logs` | 提交日志 `{"message":"...","level":"INFO"}`，仅 ready 受理 |
| POST | `/api/drills/{id}/power-outage` | 触发断电并启动编排（重复触发 409） |
| GET | `/api/drills/{id}/volume/logs` | **从共享卷磁盘回读**该演练的 JSONL 日志 |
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

---

## 6. 自测与实测结果（本次交付前实际执行）

### 6.1 自动化测试：`pytest tests/ -v`

```
7 passed in 6.75s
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

测试使用 `httpx.ASGITransport` 直接驱动 FastAPI，每个用例注入 `tmp_path` 下的独立 `VolumeStore`，
后台 asyncio 协程在同一事件循环真实运行（亚秒级时序），不是 mock 时序。

### 6.2 对真实 uvicorn 服务的 API 试跑：`python3 scripts/api_drill.py all`

三个场景全部 `✅ PASS`（脚本对终态、未确认设备集合、各设备阶段、409 拒收、卷记录数、迟到回执逐项断言）。实测关键时间线：

**normal（配置 flush 0.3s/条、主机回执 0.7s、存储回执 0.7s、UPS 12s，每主机 2 条日志）**

```
t+0.00  power_outage（UPS 剩余 12s）
t+0.25/0.51/0.61  4 条日志逐条 log_persisted → drills/drill-c2b94a0af209/{h1,h2}.jsonl
t+0.61  两台主机下发关机指令
t+1.31  h1、h2 host_confirmed
t+1.31  storage_shutdown_command（闸门满足）
t+2.01  storage_confirmed → drill_succeeded（判胜时 UPS 尚余 9.99s）
断电后补提日志 → HTTP 409 LOG_REJECTED_POWER_LOST
共享卷回读 records=4/4，文件大小与内容正确
```

**lost-contact（h2 unreachable，UPS 4s，late 1.0s）**

```
t+0.51  h1/h2 各自 2 条日志全部落盘；h2 下发指令后 host_unreachable
t+1.10  h1 host_confirmed（另一台照常收尾）
t+4.00  drill_failed：2 台未确认 = 日志主机 h2、共享存储；storage.phase=idle（指令从未下发）
HTTP 409 拒收验证通过
t+5.00  late_ack_ignored：h2 模拟迟到回执登记，verdict_at_receipt=failed，结论不变
共享卷 records=4/4（含失联主机 h2 的日志）
```

**storage-timeout（主机快速，storage ack 2.5s，UPS 1.0s）**

```
t+0.23  h1/h2 confirmed → storage_shutdown_command（storage=commanded）
t+1.00  drill_failed：1 台未确认 = 共享存储
t+2.73  storage 迟到回执被登记，phase 仍 failed
```

### 6.3 原生 curl + jq 走查

对在 127.0.0.1:8000 运行的服务执行了完整 curl 流程（创建 `drill-c7c2d81381ed`、各提交 1 条、断电、jq 轮询）：
终态 `succeeded`，h1/h2/storage 均 `confirmed`；终态后提交返回
`HTTP 409 {"error":{"code":"LOG_REJECTED_POWER_LOST",...}}`；
磁盘上 `/tmp/shutdown-drill-shared/drills/drill-c7c2d81381ed/h1.jsonl`、`h2.jsonl` 各 258 字节，
API 卷回读 `record_count=2`。服务日志全程无 Traceback / 5xx。

### 6.4 交付前核对

- `python -m pytest tests/ -q` → **7 passed**。
- `scripts/api_drill.py all` → **3/3 PASS**；curl 独立走查通过。
- `docker-compose.yml` 通过 PyYAML 解析，服务/端口/命名卷/健康检查结构正确；
  Dockerfile 的 `COPY requirements.txt / app / static` 源路径均存在；应用 OpenAPI 注册全部 10 个路径（含 `/healthz` 与看板 `/`）。
- `git status`：新增 `app/ static/ scripts/ tests/ Dockerfile docker-compose.yml requirements*.txt pytest.ini .dockerignore .gitignore README.md`；
  `__pycache__/ .pytest_cache/ data/` 已被 `.gitignore` 排除。

---

## 7. 实现内容小结

1. **可运行的 FastAPI 服务**：9 组路由 + 统一错误码 + OpenAPI + 健康检查 + CORS；模块级 `app` 供 uvicorn/Compose 使用，`create_app(manager=...)` 供测试注入。
2. **确定性的演练引擎**：`Drill/HostState/StorageState/Event/LogRecord` 数据模型 + asyncio 编排协程 + UPS 看门狗 + 终判守卫，事件流带墙钟与相对断电秒数。
3. **真实共享卷**：`VolumeStore` 把日志以 JSONL 追加到真实目录并 `fsync`，查询接口从磁盘回读；Compose 用命名卷挂载 `/data/shared`。
4. **两种失败路径 + 成功路径**：正常成功、失联超时（列 h2+storage、闸门不开）、存储超时（仅 storage），并统一实现“迟到回执不改判”。
5. **零依赖看板**：参数表单、两主机日志提交、一键三场景、UPS 倒计时条、设备状态徽章、失败设备清单、迟到回执区、增量事件时间线、卷 JSONL 预览，600ms 轮询。
6. **可重复自测资产**：7 个 pytest 用例（ASGI 全链路 + 磁盘断言）与纯标准库 API 试跑脚本（带 PASS/FAIL 断言与退出码，可接 CI）。
7. **容器化交付**：多阶段无关的单镜像 `python:3.11-slim`、非 root 用户、healthcheck、Compose 命名卷与端口映射。

---

## 8. 余项与已知限制

- **本沙箱无 Docker 守护进程（也无 root 装 Docker）**，因此未在此环境实际执行 `docker compose up --build`；
  已用与容器 `CMD` 完全等价的 uvicorn 进程完成全部功能与 API 实测，并静态校验了 Compose/Dockerfile。
  在有 Docker 的机器上 `docker compose up --build` 即可复验；如基础镜像拉取或 PyPI 网络受限，需配置镜像源。
- 演练状态保存在**单进程内存**（设计为单副本、单 uvicorn worker）；容器/进程重启后演练状态与事件丢失，
  但**共享卷上的 JSONL 日志保留**。若要多副本或历史回溯，可把 `DrillManager` 接到 SQLite/Redis，并让 worker 无状态化。
- 时间采用真实 `asyncio.sleep` 秒级延迟（支持小数，自测用 0.02–0.3s 亚秒时序），未做虚拟时钟/单步 tick；
  超大日志量下按“同主机顺序写”建模，可按需改为并发/批量落盘。
- “主机失联”按演练语义建模为：供电窗口内无关机回执；为验证题目明确要求的“迟到回执不改判”，
  引擎会在终判后按 `late_ack_delay_seconds` 注入一条迟到回执（存储慢回执则由真实睡眠到期自然产生）。
- 接口无鉴权/多租户，定位为内网演练与教学环境；看板为原生 HTML/JS，无前端构建链。
- 未做压测与长时间运行稳定性测试；后台协程在应用关闭时统一 cancel 并 gather。
