# 包裹轨迹查询 · FastAPI 灰度网关

一个用于新版包裹轨迹服务灰度发布的网关示例：值班员在网页上开启试跑，可向新版样例服务
注入延迟或报错，发起并发查件，观察切流状态和每一笔答复的实际版本。

## 架构

```
值班员浏览器 (http://localhost:8000/)
        │
        ▼
┌────────────────────┐    首选/回落     ┌──────────────────────┐
│  gateway (FastAPI) │ ───────────────▶ │ v1 旧版轨迹服务 :8001 │
│  灰度状态机 + 代理  │ ───────────────▶ │ v2 新版轨迹服务 :8002 │
└────────────────────┘                  └──────────────────────┘
```

- `gateway/`：灰度网关。统一查件入口 `/track`、批量查件 `/track/batch`（NDJSON 流式），
  试跑控制 `/api/trial/*`，故障注入代理 `/api/simulate*`，状态查询 `/api/status`。
- `services/v1`：旧版样例服务，固定成功，无故障注入。
- `services/v2`：新版样例服务，支持 `normal / error / slow / flaky` 四种模拟模式。
- `web/index.html`：值班员控制台（原生 HTML/JS，无构建步骤）。
- `tests/e2e_test.py`：三服务真实 HTTP 端到端自测。

## 灰度规则（实现于 `gateway/state.py`）

1. 每轮试跑最多把 **20 笔**查询交给新版（`TRIAL_QUOTA`）。试跑期间进来的第 21 笔及以后
   **直接走旧版，不必等待**试跑结束。
2. 新版成功 → 用新版答复；新版报错或网关侧超时（默认 2s，`GATEWAY_V2_TIMEOUT`）
   → **回落旧版答复，该笔仍计一次失败**。
3. 累计 **2 次失败立即停止分流**（`FAILURE_LIMIT`），后续查询全部走旧版。
4. **收齐 20 笔试跑结果且失败不足 2 次** → 自动全量切换到新版。
5. 停止（含自动停止和手动撤回）后可马上重开新一轮；每轮有独立 `round_id`，
   **旧轮迟到的结果只记日志、不计入新轮**。

## 用 Docker Compose 启动

```bash
docker compose up --build
# 网关/控制台   http://localhost:8000/
# v1 直连      http://localhost:8001/
# v2 直连      http://localhost:8002/
```

停止：`docker compose down`。

## 不用 Docker 的本地启动方式

```bash
pip install -r requirements.txt
PYTHONPATH=. uvicorn services.v1.app:app --port 8001
PYTHONPATH=. uvicorn services.v2.app:app --port 8002
V1_BASE=http://127.0.0.1:8001 V2_BASE=http://127.0.0.1:8002 \
PYTHONPATH=. uvicorn gateway.app:app --port 8000
```

## 控制台操作流程

1. 打开 http://localhost:8000/ ，点击「开启试跑（新轮）」。
2. 在「新版故障注入」中选择模式并应用：
   - `error`：新版直接回 500，演练报错回落；
   - `slow`（延迟填 3s，大于网关 2s 超时）：演练超时回落；
   - `flaky`：按概率报错，演练累计失败自动停止。
3. 在「并发查件」中设置笔数（如 20 / 21 / 50），点击并发查询，
   批次结果会汇总每个请求的首选版本、实际答复版本和是否回落。
4. 在「批量查件」卡片粘贴单号（每行一个），点击批量查询：
   网关以 NDJSON 逐行流式返回，先查完的先回，可逐行核对；点击「停止接收」即断开，
   网关停止派发新单号，已开查的照常结束。
5. 页面每 2 秒刷新切流状态（轮次、已派/已收、成功/失败计数）与逐笔查询表、事件流。
6. 「停止 / 撤回」可随时把流量切回全量旧版，之后可立即开启下一轮。

## 批量查件接口 `POST /track/batch`

请求体：`{"tracking_nos": ["PKG1", "PKG2", ...]}`（1~200 个，空列表/超量返回 422）。
响应为 `application/x-ndjson`，**每查完一笔回一行**，按完成顺序而非输入顺序：

```json
{"seq": 0, "tracking_no": "PKG1", "ok": true, "result": {"target": "v2", "answered_by": "v2", ...}}
{"seq": 1, "tracking_no": "PKG2", "ok": false, "error": "empty tracking_no"}
```

- `seq` 为输入列表序号（从 0 起），用于与输入单号对位；
- 单笔失败（含空单号、上游全部不可用）也回一行 `ok=false`，**不影响其他单号**；
- 每批「正在查 + 已查完但尚未写入响应」的请求合计最多 **4 笔**
  （环境变量 `BATCH_MAX_PENDING` 可调）；
- **每笔开查时才按当时的灰度状态选路**：批次进行中停止试跑，之后开查的单直走旧版，
  之前已开查的单仍按原选路完成，灰度登记归开查时的轮次；
- 客户端断开后网关停止派发，已开查的请求在后台监督任务中照常结束并完成登记，
  未派发的单号不再查询。响应头 `X-Batch-Max-Pending` 回带上限。

## 主要 HTTP 接口

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/track?tracking_no=...` | 统一查件，响应含 `target` / `answered_by` / `fallback` / `round_id` |
| POST | `/track/batch` | 批量查件，NDJSON 逐行流式返回，在途+待写最多 4 笔，支持中途断开 |
| GET | `/api/status` | 灰度状态、当前轮计数、最近 50 笔查询、事件流 |
| POST | `/api/trial/start` | 开启新一轮试跑 |
| POST | `/api/trial/stop` | 停止试跑 / 从全量新版撤回 |
| GET/POST | `/api/simulate` | 查看/设置 v2 故障注入（代理到 v2 的 `/control/simulate`） |
| POST | `/api/simulate/reset` | v2 恢复正常 |
| GET | `/docs` | 网关 OpenAPI 文档 |

## 自测

```bash
python tests/e2e_test.py
```

脚本会自动在 18000/18001/18002 端口拉起三个 uvicorn 进程并覆盖：
空闲全旧版、20 笔成功全量切换、手动撤回、立即重开、报错 2 次自动停止、
超时回落计失败、21 笔并发超额直走旧版、旧轮迟到结果隔离；
批量接口另覆盖：NDJSON 逐行与输入序号对位、单笔失败隔离、快单先回、
在途+待写上限 4 的分波调度、客户端断开后停止派发且在途笔按原轮登记。

## 设计说明与限制

- 灰度状态保存在网关进程内存中，使用 `asyncio.Lock` 保证并发下计数原子；
  因此 Compose 中网关只适合单副本运行，多副本需替换为 Redis 等共享存储。
- 网关对 v2 的调用超时为 2s；超时/5xx/连接错误都会回落 v1 并计失败，
  客户端始终拿到 HTTP 200 的可用答复（除非 v1 也不可用，此时返回 502）。
- 在途请求如果跨越了“停止 + 重开”，其返回会按携带的旧 `round_id` 识别为迟到结果，
  在查询表中标记 `stale_round_ignored`，不影响新轮计数。
- 批量接口的 worker 池跑在独立于请求的后台监督任务中（见 `gateway/app.py` 的
  `supervise`）：uvicorn 借助 AnyIO 取消域在客户端断开时取消请求任务，若 worker 挂在
  请求任务下会被连带取消、无法完成在途登记；独立监督任务不受该取消域影响，
  并在 lifespan 关停时统一 `gather` 收尾。
