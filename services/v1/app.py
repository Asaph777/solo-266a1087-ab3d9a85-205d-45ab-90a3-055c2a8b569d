"""旧版 (v1) 包裹轨迹样例服务。

行为固定：总是成功返回旧版格式的轨迹数据，不接受故障注入。
"""
from __future__ import annotations

import os
from datetime import datetime, timezone

from fastapi import FastAPI, Query

SERVICE_VERSION = "v1"

app = FastAPI(title="parcel-tracking-v1", version="1.0.0")

STARTED_AT = datetime.now(timezone.utc).isoformat()


@app.get("/health")
def health() -> dict:
    return {"status": "ok", "service": SERVICE_VERSION, "started_at": STARTED_AT}


@app.get("/track")
def track(tracking_no: str = Query(..., description="包裹单号")) -> dict:
    now = datetime.now(timezone.utc).isoformat()
    return {
        "tracking_no": tracking_no,
        "service_version": SERVICE_VERSION,
        "status": "in_transit",
        "events": [
            {"time": now, "location": "旧版-杭州转运中心", "desc": "包裹已发出"},
            {"time": now, "location": "旧版-上海派送站", "desc": "运输中"},
        ],
        "served_by": f"{SERVICE_VERSION}-{os.getenv('HOSTNAME', 'local')}",
    }
