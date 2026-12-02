"""新版 (v2) 包裹轨迹样例服务。

支持故障注入，便于灰度试跑演练：
  normal : 正常返回
  error  : 直接返回 HTTP 500
  slow   : 延迟指定秒数后正常返回（可用来触发网关侧超时）
  flaky  : 按概率返回 500，否则正常返回

控制方式：POST /control/simulate，GET /control/simulate，POST /control/reset。
"""
from __future__ import annotations

import asyncio
import os
import random
from datetime import datetime, timezone
from typing import Literal

from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel, Field

SERVICE_VERSION = "v2"

SimMode = Literal["normal", "error", "slow", "flaky"]


class SimConfig(BaseModel):
    mode: SimMode = "normal"
    delay: float = Field(default=0.0, ge=0.0, le=60.0, description="slow 模式下的延迟秒数")
    error_rate: float = Field(default=1.0, ge=0.0, le=1.0, description="flaky 模式报错概率 0~1")


app = FastAPI(title="parcel-tracking-v2", version="2.0.0")

STARTED_AT = datetime.now(timezone.utc).isoformat()

# 单进程内的故障注入状态
_state: SimConfig = SimConfig()


@app.get("/health")
def health() -> dict:
    return {
        "status": "ok",
        "service": SERVICE_VERSION,
        "started_at": STARTED_AT,
        "simulation": _state.model_dump(),
    }


@app.get("/control/simulate")
def get_simulation() -> dict:
    return _state.model_dump()


@app.post("/control/simulate")
def set_simulation(cfg: SimConfig) -> dict:
    global _state
    _state = cfg
    return {"applied": True, "simulation": _state.model_dump()}


@app.post("/control/reset")
def reset_simulation() -> dict:
    global _state
    _state = SimConfig()
    return {"applied": True, "simulation": _state.model_dump()}


@app.get("/track")
async def track(tracking_no: str = Query(..., description="包裹单号")) -> dict:
    now = datetime.now(timezone.utc).isoformat()

    if _state.mode == "slow" and _state.delay > 0:
        await asyncio.sleep(_state.delay)

    if _state.mode == "error":
        raise HTTPException(status_code=500, detail="v2 injected error")

    if _state.mode == "flaky" and random.random() < _state.error_rate:
        raise HTTPException(status_code=500, detail="v2 injected flaky error")

    return {
        "tracking_no": tracking_no,
        "service_version": SERVICE_VERSION,
        "status": "in_transit",
        "events": [
            {"time": now, "location": "新版-杭州智慧转运中心", "desc": "包裹已发出（新版轨迹）"},
            {"time": now, "location": "新版-上海派送站", "desc": "运输中（实时位置已更新）"},
        ],
        "served_by": f"{SERVICE_VERSION}-{os.getenv('HOSTNAME', 'local')}",
    }
