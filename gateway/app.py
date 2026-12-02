"""灰度网关 FastAPI 应用。

职责：
- 对外暴露统一的 /track 查询入口，按灰度状态决定走新版还是旧版；
- 新版报错/超时时回落旧版答复，并把该笔记为一次失败；
- /track/batch 批量查件：接收单号列表并发查询，逐笔以 NDJSON 流式回写，
  在途 + 已完成未写出合计不超过 BATCH_MAX_PENDING(=4) 笔；
- 向值班员页面提供试跑开关、故障注入代理、状态与逐笔答复版本查询。
"""
from __future__ import annotations

import asyncio
import json
import os
import time
from contextlib import asynccontextmanager
from typing import Any

import httpx
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import FileResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from .state import state

V1_BASE = os.getenv("V1_BASE", "http://v1:8000")
V2_BASE = os.getenv("V2_BASE", "http://v2:8000")
V2_TIMEOUT = float(os.getenv("GATEWAY_V2_TIMEOUT", "2.0"))
# 控制面/旧版调用使用较宽松超时；V2_TIMEOUT 只约束试跑中的新版调用
CONTROL_TIMEOUT = 10.0
# 批量查件：每批“正在查 + 已查完尚未写入响应”的请求合计上限
BATCH_MAX_PENDING = int(os.getenv("BATCH_MAX_PENDING", "4"))
# 单批允许的单号条数上限，防止超大请求占满连接
BATCH_MAX_ITEMS = int(os.getenv("BATCH_MAX_ITEMS", "200"))

WEB_DIR = os.path.join(os.path.dirname(os.path.dirname(__file__)), "web")


@asynccontextmanager
async def lifespan(app: FastAPI):
    # 用于试跑分流调用新版：严格超时，超时即回落
    app.state.v2_client = httpx.AsyncClient(timeout=V2_TIMEOUT)
    # 用于旧版回落与故障注入控制面
    app.state.default_client = httpx.AsyncClient(timeout=CONTROL_TIMEOUT)
    # 批量查件的后台监督任务（独立于请求取消域，断开后仍完成在途笔登记）
    app.state.batch_tasks: set[asyncio.Task] = set()
    yield
    # 关停时等所有在途批次收尾，避免灰度登记丢失
    if app.state.batch_tasks:
        await asyncio.gather(*app.state.batch_tasks, return_exceptions=True)
    await app.state.v2_client.aclose()
    await app.state.default_client.aclose()


app = FastAPI(title="parcel-gray-gateway", version="1.0.0", lifespan=lifespan)


class SimConfig(BaseModel):
    mode: str = Field(default="normal", pattern="^(normal|error|slow|flaky)$")
    delay: float = Field(default=0.0, ge=0.0, le=60.0)
    error_rate: float = Field(default=1.0, ge=0.0, le=1.0)


class BatchRequest(BaseModel):
    tracking_nos: list[str] = Field(
        ..., min_length=1, description="单号列表，按列表顺序作为输入序号（从 0 起）"
    )


async def _call_service(client: httpx.AsyncClient, base: str, tracking_no: str) -> dict:
    resp = await client.get(f"{base}/track", params={"tracking_no": tracking_no})
    resp.raise_for_status()
    return resp.json()


@app.get("/health")
async def health() -> dict:
    return {"status": "ok", "service": "gateway", "v2_timeout_s": V2_TIMEOUT}


async def _query_once(tracking_no: str) -> dict[str, Any]:
    """单笔查件完整流程：开查时按当时灰度状态选路，并登记灰度结果。

    单笔 /track 与批量 /track/batch 共用本函数，保证选路与登记口径一致。
    v1 不可用等基础设施故障会抛出 HTTPException(502)，由调用方决定如何答复。
    """
    started = time.perf_counter()
    # 每笔开查时才按当时的灰度状态选路（而非批量开始时一次性决定）
    round_id, target = await state.reserve()

    if target == "v1":
        try:
            payload = await _call_service(app.state.default_client, V1_BASE, tracking_no)
        except httpx.HTTPError as exc:  # 旧版本身不可用属于基础设施故障，直接 502
            raise HTTPException(status_code=502, detail=f"v1 service error: {exc}") from exc
        elapsed = int((time.perf_counter() - started) * 1000)
        await state.record_outcome(
            round_id, tracking_no, "v1", "v1", False, 200, elapsed, "direct_v1"
        )
        return {
            "tracking_no": tracking_no,
            "round_id": round_id,
            "target": "v1",
            "answered_by": "v1",
            "fallback": False,
            "elapsed_ms": elapsed,
            "data": payload,
        }

    # target == v2：试跑分流或全量切换后的查询
    v2_client: httpx.AsyncClient = app.state.v2_client
    fallback = False
    detail = "v2_ok"
    http_status = 200
    try:
        payload = await _call_service(v2_client, V2_BASE, tracking_no)
        answered_by = "v2"
    except httpx.TimeoutException:
        fallback = True
        detail = f"v2_timeout(>{V2_TIMEOUT}s)->fallback_v1"
        payload = await _fallback_v1(app.state.default_client, tracking_no)
        answered_by = "v1"
        http_status = 200  # 客户端仍拿到成功答复，只是来自旧版
    except httpx.HTTPStatusError as exc:
        fallback = True
        detail = f"v2_http_{exc.response.status_code}->fallback_v1"
        payload = await _fallback_v1(app.state.default_client, tracking_no)
        answered_by = "v1"
    except httpx.HTTPError as exc:
        fallback = True
        detail = f"v2_error:{type(exc).__name__}->fallback_v1"
        payload = await _fallback_v1(app.state.default_client, tracking_no)
        answered_by = "v1"

    elapsed = int((time.perf_counter() - started) * 1000)
    await state.record_outcome(
        round_id, tracking_no, "v2", answered_by, fallback, http_status, elapsed, detail
    )
    return {
        "tracking_no": tracking_no,
        "round_id": round_id,
        "target": "v2",
        "answered_by": answered_by,
        "fallback": fallback,
        "elapsed_ms": elapsed,
        "data": payload,
    }


@app.get("/track")
async def track(tracking_no: str = Query(..., description="包裹单号")) -> dict[str, Any]:
    """统一查件入口。答复中带 answered_by 标明实际答复版本。"""
    return await _query_once(tracking_no)


async def _query_one_safe(seq: int, tracking_no: str) -> dict[str, Any]:
    """批量中的单笔：任何失败也返回一行结构（ok=false），不影响其他单号。"""
    if not tracking_no or not tracking_no.strip():
        return {
            "seq": seq,
            "tracking_no": tracking_no,
            "ok": False,
            "error": "empty tracking_no",
        }
    try:
        result = await _query_once(tracking_no)
        return {"seq": seq, "tracking_no": tracking_no, "ok": True, "result": result}
    except HTTPException as exc:
        # v1 与回落 v1 均不可用等：本笔失败，照样回一行
        return {
            "seq": seq,
            "tracking_no": tracking_no,
            "ok": False,
            "error": f"HTTP {exc.status_code}: {exc.detail}",
        }
    except Exception as exc:  # noqa: BLE001 - 批处理隔离单笔异常
        return {
            "seq": seq,
            "tracking_no": tracking_no,
            "ok": False,
            "error": f"{type(exc).__name__}: {exc}",
        }


@app.post("/track/batch")
async def track_batch(req: BatchRequest, request: Request) -> StreamingResponse:
    """批量查件：接收单号列表并发查询，每完成一笔回一行 NDJSON。

    - 每行形如 {"seq": 输入序号, "tracking_no": 单号, "ok": ..., "result"/"error": ...}；
    - 单笔失败也回一行（ok=false），其余单号照常查询；
    - 每批正在查与已查完但尚未写入响应的请求合计最多 BATCH_MAX_PENDING 笔；
    - 每笔开查时才按当时灰度状态选路，灰度登记归开查时的轮次；
    - 客户端断开后停止派发新单号，已开查的照常结束（灰度登记照常完成）。
    """
    tracking_nos = req.tracking_nos
    if len(tracking_nos) > BATCH_MAX_ITEMS:
        raise HTTPException(
            status_code=422,
            detail=f"单号数量 {len(tracking_nos)} 超过单批上限 {BATCH_MAX_ITEMS}",
        )

    async def ndjson_stream():
        total = len(tracking_nos)
        # 待派发序号队列与结果队列
        index_queue: asyncio.Queue[int] = asyncio.Queue()
        for i in range(total):
            index_queue.put_nowait(i)
        result_queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(
            maxsize=BATCH_MAX_PENDING
        )
        stop_dispatch = asyncio.Event()

        async def worker() -> None:
            # 全池恰好 BATCH_MAX_PENDING 个 worker：每个 worker 同一时刻要么
            # 正在查一笔，要么已查完、阻塞在结果入队（等响应写出腾位）。
            # 因此“正在查 + 已查完未写出”的笔数恒 <= BATCH_MAX_PENDING。
            while not stop_dispatch.is_set():
                try:
                    seq = index_queue.get_nowait()
                except asyncio.QueueEmpty:
                    return
                # 开查时点在 _query_one_safe -> state.reserve() 内，
                # 读到的是那一刻的灰度状态；灰度登记也归开查时的轮次
                line = await _query_one_safe(seq, tracking_nos[seq])
                await result_queue.put(line)
            # 客户端断开后：未派发的序号留在 index_queue，worker 手头这笔照常收尾

        async def supervise() -> None:
            # 监督任务独立于请求的 AnyIO 取消域：客户端断开、响应生成器被取消时，
            # 已开查的 worker 仍在监督任务下跑完并完成灰度登记，随后清空队列退出。
            worker_tasks = {
                asyncio.create_task(worker())
                for _ in range(min(BATCH_MAX_PENDING, total))
            }
            await asyncio.gather(*worker_tasks, return_exceptions=True)
            if stop_dispatch.is_set():
                # 仅断开路径需要兜底排空：此时响应生成器已不再消费，
                # 排空可保证阻塞在 put 上的 worker 退出，监督任务不悬挂。
                # 正常结束时队列里的行必须留给生成器逐行写出，不能动。
                while not result_queue.empty():
                    result_queue.get_nowait()

        # 强引用挂到 app.state 避免被 GC，监督任务完成后自行摘除
        supervisor = asyncio.create_task(supervise())
        app.state.batch_tasks.add(supervisor)
        supervisor.add_done_callback(app.state.batch_tasks.discard)

        received = 0
        client_gone = False
        try:
            while received < total:
                if await request.is_disconnected():
                    # 客户端断开：停止派发新单号；已开查的由监督任务在后台照常收尾
                    client_gone = True
                    break
                try:
                    line = await asyncio.wait_for(result_queue.get(), timeout=0.5)
                except asyncio.TimeoutError:
                    continue
                received += 1
                yield json.dumps(line, ensure_ascii=False) + "\n"
        finally:
            # 无条件停止派发：正常结束时序号队列已空，set 无副作用；
            # 若生成器是被取消域直接取消（未走到断开分支），同样能阻止 worker 取新单号。
            # set() 为同步调用，在取消域内也不会抛 CancelledError。
            stop_dispatch.set()
            # 不能在此 await 监督任务：请求的取消域会让 await 立即抛
            # CancelledError；监督任务在请求任务之外独立完成在途笔的灰度登记

    return StreamingResponse(
        ndjson_stream(),
        media_type="application/x-ndjson",
        headers={
            "Cache-Control": "no-cache",
            "X-Stream": "ndjson",
            "X-Batch-Max-Pending": str(BATCH_MAX_PENDING),
        },
    )


async def _fallback_v1(client: httpx.AsyncClient, tracking_no: str) -> dict:
    try:
        return await _call_service(client, V1_BASE, tracking_no)
    except httpx.HTTPError as exc:
        raise HTTPException(status_code=502, detail=f"fallback v1 also failed: {exc}") from exc


# ---------------- 灰度控制 ----------------
@app.get("/api/status")
async def get_status() -> dict:
    snap = state.snapshot()
    snap["v2_timeout_s"] = V2_TIMEOUT
    return snap


@app.post("/api/trial/start")
async def start_trial() -> dict:
    r = await state.start_trial()
    return {"ok": True, "round_id": r.round_id, "mode": r.mode.value}


@app.post("/api/trial/stop")
async def stop_trial() -> dict:
    r = await state.stop_trial()
    if r is None:
        raise HTTPException(status_code=409, detail="没有进行中的试跑")
    return {
        "ok": True,
        "round_id": r.round_id,
        "mode": r.mode.value,
        "reason": r.end_reason,
        "changed": r.end_reason in ("manual_stop",),  # 已停止时重复调用为幂等 no-op
    }


@app.get("/api/simulate")
async def get_simulate() -> dict:
    resp = await app.state.default_client.get(f"{V2_BASE}/control/simulate")
    resp.raise_for_status()
    return resp.json()


@app.post("/api/simulate")
async def set_simulate(cfg: SimConfig) -> dict:
    resp = await app.state.default_client.post(
        f"{V2_BASE}/control/simulate", json=cfg.model_dump()
    )
    resp.raise_for_status()
    return resp.json()


@app.post("/api/simulate/reset")
async def reset_simulate() -> dict:
    resp = await app.state.default_client.post(f"{V2_BASE}/control/reset")
    resp.raise_for_status()
    return resp.json()


# ---------------- 值班员页面 ----------------
@app.get("/")
async def index() -> FileResponse:
    return FileResponse(os.path.join(WEB_DIR, "index.html"))


app.mount("/static", StaticFiles(directory=WEB_DIR), name="static")
