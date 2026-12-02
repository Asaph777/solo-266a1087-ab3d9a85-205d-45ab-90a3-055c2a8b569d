"""端到端自测：灰度网关 + v1 + v2 三服务真实 HTTP 联调。

用法：
  python tests/e2e_test.py
脚本会在本机自动拉起三个 uvicorn 进程（默认 18000/18001/18002 端口），
全部断言通过后退出码为 0。

覆盖场景：
  1. 未开启试跑：全部走旧版
  2. 试跑 20 笔成功 -> 自动全量切换新版
  3. 停止/撤回 -> 立即回到全量旧版
  4. 重开新一轮 -> round_id 递增
  5. v2 报错 2 次 -> 立即停止分流，失败笔回落旧版且 HTTP 200
  6. v2 超时（slow）-> 回落旧版并计失败
  7. 超额查询（21 笔并发）-> 仅 20 笔派新版，第 21 笔直接旧版，无需等待
  8. 旧轮迟到结果不计入新轮
  9. 批量 /track/batch：NDJSON 逐行、输入序号、单笔失败隔离不影响其他单号
 10. 批量快单先回：后输入的快单（直走旧版）先于在途慢单（v2 延迟）返回
 11. 批量并发上限：在途+已完成未写最多 4 笔（10 笔慢单分 3 波，墙钟与登记佐证）
 12. 客户端断开：停止派发新单号，已开查 4 笔照常结束且灰度登记归开查时轮次
"""
from __future__ import annotations

import asyncio
import json
import os
import signal
import socket
import subprocess
import sys
import time

import httpx

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PORT_V1 = int(os.getenv("E2E_PORT_V1", "18001"))
PORT_V2 = int(os.getenv("E2E_PORT_V2", "18002"))
PORT_GW = int(os.getenv("E2E_PORT_GW", "18000"))

V1_URL = f"http://127.0.0.1:{PORT_V1}"
V2_URL = f"http://127.0.0.1:{PORT_V2}"
GW_URL = f"http://127.0.0.1:{PORT_GW}"

PASS = "PASS"
FAIL = "FAIL"
results: list[tuple[str, str, str]] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    results.append((PASS if cond else FAIL, name, detail))
    print(f"  [{PASS if cond else FAIL}] {name} {detail}")
    if not cond:
        raise AssertionError(name + " " + detail)


def wait_port(port: int, timeout: float = 20.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.settimeout(0.5)
            if s.connect_ex(("127.0.0.1", port)) == 0:
                return
        time.sleep(0.2)
    raise RuntimeError(f"port {port} not ready in {timeout}s")


async def wait_health(client: httpx.AsyncClient, url: str) -> None:
    for _ in range(50):
        try:
            r = await client.get(url + "/health")
            if r.status_code == 200:
                return
        except httpx.HTTPError:
            pass
        await asyncio.sleep(0.3)
    raise RuntimeError(f"{url} health check failed")


def spawn(module: str, port: int) -> subprocess.Popen:
    env = dict(os.environ, PYTHONPATH=ROOT)
    log = open(f"/tmp/e2e_{port}.log", "ab")
    return subprocess.Popen(
        [sys.executable, "-m", "uvicorn", module, "--host", "127.0.0.1", "--port", str(port)],        cwd=ROOT, env=env,
        stdout=log, stderr=subprocess.STDOUT,
    )


async def track(client: httpx.AsyncClient, tn: str) -> dict:
    r = await client.get(GW_URL + "/track", params={"tracking_no": tn})
    assert r.status_code == 200, r.text
    return r.json()


async def status(client: httpx.AsyncClient) -> dict:
    return (await client.get(GW_URL + "/api/status")).json()


async def set_sim(client: httpx.AsyncClient, **kw) -> None:
    r = await client.post(V2_URL + "/control/simulate", json=kw)
    r.raise_for_status()


async def reset_sim(client: httpx.AsyncClient) -> None:
    await client.post(V2_URL + "/control/reset")


async def batch_collect(client: httpx.AsyncClient, nos: list[str]) -> tuple[list[dict], httpx.Response]:
    """一次性收完批量接口的 NDJSON，返回 (逐行字典列表, 原始响应)。"""
    req = client.build_request("POST", GW_URL + "/track/batch",
                               json={"tracking_nos": nos})
    resp = await client.send(req, stream=True)
    assert resp.status_code == 200, await resp.aread()
    assert "application/x-ndjson" in resp.headers.get("content-type", ""), \
        resp.headers.get("content-type")
    lines: list[dict] = []
    async for raw in resp.aiter_lines():
        if raw.strip():
            lines.append(json.loads(raw))
    await resp.aclose()
    return lines, resp


async def main() -> int:
    procs = [
        spawn("services.v1.app:app", PORT_V1),
        spawn("services.v2.app:app", PORT_V2),
    ]
    env = dict(os.environ, PYTHONPATH=ROOT,
               V1_BASE=V1_URL, V2_BASE=V2_URL, GATEWAY_V2_TIMEOUT="2.0")
    gw_log = open(f"/tmp/e2e_{PORT_GW}.log", "ab")
    procs.append(subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "gateway.app:app",
         "--host", "127.0.0.1", "--port", str(PORT_GW)],
        cwd=ROOT, env=env, stdout=gw_log, stderr=subprocess.STDOUT,
    ))
    try:
        for p in (PORT_V1, PORT_V2, PORT_GW):
            wait_port(p)
        async with httpx.AsyncClient(timeout=15.0) as client:
            await wait_health(client, V1_URL)
            await wait_health(client, V2_URL)
            await wait_health(client, GW_URL)
            print("== 三服务已就绪 ==")

            # ---- 场景 1：未开启试跑，全部走旧版 ----
            print("[场景1] 空闲态查询全部走旧版")
            r = await track(client, "IDLE-1")
            check("空闲态 answered_by=v1", r["answered_by"] == "v1", str(r["answered_by"]))
            check("空闲态 target=v1", r["target"] == "v1")
            check("空闲态无 fallback", r["fallback"] is False)

            # ---- 场景 2：20 笔成功 -> 全量切换 ----
            print("[场景2] 试跑 20 笔成功后全量切换新版")
            await reset_sim(client)
            s = (await client.post(GW_URL + "/api/trial/start")).json()
            rid1 = s["round_id"]
            batch = await asyncio.gather(*[
                track(client, f"PASS-{rid1}-{i}") for i in range(20)
            ])
            check("20 笔全部由 v2 答复",
                  all(x["answered_by"] == "v2" for x in batch))
            check("20 笔均无回落", all(x["fallback"] is False for x in batch))
            snap = await status(client)
            check("状态切换为 switched", snap["mode"] == "switched", snap["mode"])
            check("收齐 20 笔", snap["round"]["collected"] == 20)
            check("失败 0 次", snap["round"]["failures"] == 0)
            check("结束原因 trial_passed",
                  snap["round"]["end_reason"] == "trial_passed")
            r = await track(client, "AFTER-SWITCH-1")
            check("全量切换后新查询走 v2", r["answered_by"] == "v2")
            check("全量切换后 round_id 一致", r["round_id"] == rid1)

            # ---- 场景 3：撤回 -> 全量旧版 ----
            print("[场景3] 手动撤回新版")
            s = (await client.post(GW_URL + "/api/trial/stop")).json()
            check("撤回后状态 stopped", s["mode"] == "stopped", s["mode"])
            r = await track(client, "AFTER-STOP-1")
            check("撤回后查询回到 v1", r["answered_by"] == "v1")

            # ---- 场景 4：立即重开，轮次递增 ----
            print("[场景4] 停止后立即重开新一轮")
            s = (await client.post(GW_URL + "/api/trial/start")).json()
            rid2 = s["round_id"]
            check("新轮 round_id 递增", rid2 == rid1 + 1, f"{rid1} -> {rid2}")
            snap = await status(client)
            check("新轮计数归零",
                  snap["round"]["dispatched"] == 0 and snap["round"]["failures"] == 0)

            # ---- 场景 5：v2 报错 2 次 -> 立即停止 ----
            print("[场景5] 新版连续报错，2 次失败立即停止分流")
            await set_sim(client, mode="error")
            t0 = time.monotonic()
            r1 = await track(client, f"ERR-{rid2}-1")
            check("第1笔失败回落 v1 且 HTTP 200",
                  r1["answered_by"] == "v1" and r1["fallback"] is True)
            check("回落答复确为 v1 数据",
                  r1["data"]["service_version"] == "v1")
            snap = await status(client)
            check("1 次失败后仍在试跑", snap["mode"] == "trial_running", snap["mode"])
            r2 = await track(client, f"ERR-{rid2}-2")
            check("第2笔同样回落 v1", r2["answered_by"] == "v1" and r2["fallback"])
            elapsed = time.monotonic() - t0
            snap = await status(client)
            check("累计 2 次失败立即 stopped",
                  snap["mode"] == "stopped", snap["mode"])
            check("结束原因 failure_limit_reached",
                  snap["round"]["end_reason"] == "failure_limit_reached")
            check("停止判定在两笔请求内完成", elapsed < 10, f"{elapsed:.1f}s")
            r3 = await track(client, f"ERR-{rid2}-3")
            check("停止后后续查询直接 v1", r3["answered_by"] == "v1" and r3["fallback"] is False)
            await reset_sim(client)

            # ---- 场景 6：v2 超时 -> 回落并计失败 ----
            print("[场景6] 新版超时回落旧版并计一次失败")
            await client.post(GW_URL + "/api/trial/start")
            await set_sim(client, mode="slow", delay=3.0)
            t0 = time.monotonic()
            r = await track(client, "SLOW-1")
            dt = time.monotonic() - t0
            check("超时后回落 v1", r["answered_by"] == "v1" and r["fallback"] is True)
            check("网关侧约 2s 触发超时（<4s）", dt < 4, f"{dt:.1f}s")
            snap = await status(client)
            check("超时计 1 次失败", snap["round"]["failures"] == 1,
                  str(snap["round"]["failures"]))
            await reset_sim(client)
            await client.post(GW_URL + "/api/trial/stop")

            # ---- 场景 7：21 笔并发，超额直接走旧版 ----
            print("[场景7] 并发 21 笔：仅 20 笔派新版，超额直接旧版")
            # 给 v2 加小延迟，确保 21 个请求都先完成配额判定，
            # 避免“前 20 笔极速收回触发全量切换、第 21 笔按切换后规则走 v2”的调度窗口
            await set_sim(client, mode="slow", delay=0.3)
            s = (await client.post(GW_URL + "/api/trial/start")).json()
            rid3 = s["round_id"]
            batch = await asyncio.gather(*[
                track(client, f"OVER-{rid3}-{i}") for i in range(21)
            ])
            v2_targets = [x for x in batch if x["target"] == "v2"]
            v1_direct = [x for x in batch if x["target"] == "v1"]
            check("恰好 20 笔派给新版", len(v2_targets) == 20, str(len(v2_targets)))
            check("恰好 1 笔超额直接走旧版", len(v1_direct) == 1, str(len(v1_direct)))
            check("超额笔 target/answered 均为 v1",
                  v1_direct[0]["target"] == "v1" and v1_direct[0]["answered_by"] == "v1")
            check("超额笔直走旧版、未受 v2 延迟拖累（<200ms）",
                  v1_direct[0]["elapsed_ms"] < 200, f"{v1_direct[0]['elapsed_ms']}ms")
            snap = await status(client)
            check("试跑已全量切换", snap["mode"] == "switched", snap["mode"])
            check("20 笔试跑全部收回", snap["round"]["collected"] == 20)
            await reset_sim(client)

            # ---- 场景 8：旧轮迟到结果不计入新轮 ----
            print("[场景8] 旧轮迟到结果隔离")
            await client.post(GW_URL + "/api/trial/stop")  # 结束当前已切换轮
            s = (await client.post(GW_URL + "/api/trial/start")).json()
            rid4 = s["round_id"]
            await set_sim(client, mode="slow", delay=2.5)
            # 发起一笔占用 rid4 的新版名额，请求在途
            slow_task = asyncio.create_task(track(client, f"LATE-{rid4}-1"))
            await asyncio.sleep(0.4)
            # 立即停止并再开一轮
            await client.post(GW_URL + "/api/trial/stop")
            s = (await client.post(GW_URL + "/api/trial/start")).json()
            rid5 = s["round_id"]
            check("重开后 round_id 再次递增", rid5 == rid4 + 1, f"{rid4} -> {rid5}")
            late = await slow_task
            check("在途请求最终仍回落 v1 答复", late["answered_by"] == "v1")
            check("在途请求携带旧轮 round_id", late["round_id"] == rid4)
            snap = await status(client)
            check("新轮失败数不受旧轮迟到结果影响（仍为 0）",
                  snap["round"]["failures"] == 0, str(snap["round"]["failures"]))
            check("新轮仍处于 trial_running",
                  snap["mode"] == "trial_running", snap["mode"])
            stale_events = [e for e in snap["events"] if e["kind"] == "stale"]
            check("事件流记录了旧轮迟到忽略", len(stale_events) >= 1,
                  str([e["message"] for e in stale_events]))
            await reset_sim(client)

            # ---- 场景 9：批量接口 NDJSON 逐行 + 单笔失败隔离 ----
            print("[场景9] 批量查件：逐行 NDJSON、带输入序号，单笔失败不影响其他单号")
            await client.post(GW_URL + "/api/trial/stop")
            batch_nos = ["B9-1", "B9-2", "", "B9-4"]  # 第 3 个为空单号
            lines, resp = await batch_collect(client, batch_nos)
            check("批量返回行数等于输入单号数", len(lines) == len(batch_nos),
                  str(len(lines)))
            # 并发完成顺序不保证有序，输入序号用于对位；只要求序号集合完整
            check("每行带输入序号，集合覆盖 0..n-1",
                  sorted(ln["seq"] for ln in lines) == list(range(len(batch_nos))),
                  str(sorted(ln["seq"] for ln in lines)))
            by_seq9 = {ln["seq"]: ln for ln in lines}
            check("每行回带原单号",
                  all(by_seq9[i]["tracking_no"] == batch_nos[i] for i in range(4)))
            check("空单号单笔失败回 ok=false 行",
                  by_seq9[2]["ok"] is False and "empty" in by_seq9[2]["error"],
                  str(by_seq9[2]))
            check("其他单号不受失败影响、均 ok=true",
                  all(by_seq9[i]["ok"] for i in (0, 1, 3)))
            check("空闲态批量查询全部由 v1 答复",
                  all(by_seq9[i]["result"]["answered_by"] == "v1" for i in (0, 1, 3)))
            check("响应声明在途/待写上限为 4",
                  resp.headers.get("x-batch-max-pending") == "4",
                  str(resp.headers.get("x-batch-max-pending")))

            # ---- 场景 10：快单先回（慢单在途时，后输入的快单先返回）----
            print("[场景10] 批量快单先回：第 0 笔走慢 v2，后续快单直走旧版先返回")
            await reset_sim(client)
            s = (await client.post(GW_URL + "/api/trial/start")).json()
            rid_b = s["round_id"]
            # 先占掉 19 个新版名额并正常收回
            await asyncio.gather(*[
                track(client, f"PRE-{rid_b}-{i}") for i in range(19)
            ])
            await set_sim(client, mode="slow", delay=1.0)
            try:
                t0 = time.monotonic()
                nos10 = [f"FAST-{rid_b}-{i}" for i in range(6)]
                lines10, _ = await batch_collect(client, nos10)
                wall = time.monotonic() - t0
                seqs = [ln["seq"] for ln in lines10]
                by_seq = {ln["seq"]: ln for ln in lines10}
                check("6 笔全部有回行", len(lines10) == 6, str(len(lines10)))
                check("第 0 笔确实走了 v2 慢单（在途）",
                      by_seq[0]["result"]["target"] == "v2",
                      str(by_seq[0]["result"]["target"]))
                check("后 5 笔配额已满直走 v1 快单",
                      all(by_seq[i]["result"]["target"] == "v1" for i in range(1, 6)),
                      str([by_seq[i]["result"]["target"] for i in range(6)]))
                check("快单先回：第一行不是输入序号 0", seqs[0] != 0, str(seqs))
                check("慢单（序号 0）最后才返回", seqs[-1] == 0, str(seqs))
                check("整批墙钟约等于 1 个慢单周期（<2s）", wall < 2.0, f"{wall:.2f}s")
            finally:
                await reset_sim(client)
                await client.post(GW_URL + "/api/trial/stop")

            # ---- 场景 11：批量并发上限 = 4（在途 + 已完成未写）----
            print("[场景11] 批量并发上限 4：10 笔慢单分波推进，墙钟与登记数符合上限")
            await reset_sim(client)
            await set_sim(client, mode="slow", delay=1.0)
            s = (await client.post(GW_URL + "/api/trial/start")).json()
            rid_c = s["round_id"]
            snap_before = await status(client)
            base_collected = snap_before["round"]["collected"]
            nos11 = [f"CAP-{rid_c}-{i}" for i in range(10)]
            t0 = time.monotonic()
            lines11, _ = await batch_collect(client, nos11)
            wall11 = time.monotonic() - t0
            check("10 笔逐行齐全", len(lines11) == 10, str(len(lines11)))
            # 4 笔/波、每波 1s（2s 超时回落路径更长，这里 v2 延迟 1s 正常返回）
            check("10 笔按上限 4 分波，墙钟在 2~3 波区间（>=2s）",
                  wall11 >= 2.0, f"{wall11:.2f}s")
            check("10 笔墙钟不超过 3 波耗时（<4s，证明没有退化成串行）",
                  wall11 < 4.0, f"{wall11:.2f}s")
            snap = await status(client)
            check("灰度登记恰好新增 10 笔",
                  snap["round"]["collected"] - base_collected == 10,
                  f"{snap['round']['collected']} - {base_collected}")
            cap_records = [q for q in snap["recent_queries"]
                           if q["tracking_no"].startswith(f"CAP-{rid_c}-")]
            check("10 笔全部登记在当前轮次",
                  len(cap_records) == 10 and all(q["round_id"] == rid_c for q in cap_records),
                  f"records={len(cap_records)}")
            check("10 笔均由 v2 正常答复、无回落",
                  all(q["answered_by"] == "v2" and not q["fallback"] for q in cap_records))
            await reset_sim(client)
            await client.post(GW_URL + "/api/trial/stop")

            # ---- 场景 12：客户端断开 -> 停止派发，已开查照常结束、登记归原轮 ----
            print("[场景12] 客户端中途断开：只派发 4 笔，已开查照常结束并按原轮登记")
            await reset_sim(client)
            # 1.5s 慢单（小于网关 2s 超时，正常返回不触发回落）：
            # 客户端在响应头到达后、首笔完成前断开，给服务端留出检测窗口
            await set_sim(client, mode="slow", delay=1.5)
            s = (await client.post(GW_URL + "/api/trial/start")).json()
            rid_d = s["round_id"]
            snap_before = await status(client)
            base_d = snap_before["round"]["dispatched"]
            nos12 = [f"DISC-{rid_d}-{i}" for i in range(8)]
            async with client.stream("POST", GW_URL + "/track/batch",
                                     json={"tracking_nos": nos12}) as r:
                assert r.status_code == 200
                # 先轮询状态，确认 4 笔已开查（在途），再断开；不读响应体
                poll_deadline = time.monotonic() + 5.0
                while time.monotonic() < poll_deadline:
                    snap = await status(client)
                    if snap["round"]["dispatched"] - base_d >= 4:
                        break
                    await asyncio.sleep(0.1)
                check("断开前已有 4 笔开查",
                      (await status(client))["round"]["dispatched"] - base_d == 4)
            # 退出 async with 即关闭连接；等网关侧在途 4 笔收尾（1.5s + 余量）
            deadline = time.monotonic() + 10.0
            while time.monotonic() < deadline:
                snap = await status(client)
                disc = [q for q in snap["recent_queries"]
                        if q["tracking_no"].startswith(f"DISC-{rid_d}-")]
                if len(disc) >= 4:
                    break
                await asyncio.sleep(0.3)
            snap = await status(client)
            disc = [q for q in snap["recent_queries"]
                    if q["tracking_no"].startswith(f"DISC-{rid_d}-")]
            check("断开后恰好只有 4 笔被派发（上限即开查数）",
                  snap["round"]["dispatched"] - base_d == 4,
                  f"dispatched={snap['round']['dispatched']} - {base_d}")
            check("已开查的 4 笔全部照常结束并完成登记",
                  len(disc) == 4, f"records={len(disc)}")
            check("4 笔灰度登记都归开查时的轮次",
                  all(q["round_id"] == rid_d for q in disc),
                  str([q["round_id"] for q in disc]))
            check("剩余 4 个单号从未派发（无对应登记）",
                  not any(q["tracking_no"] in
                          {f"DISC-{rid_d}-{i}" for i in range(4, 8)} for q in disc))
            check("试跑轮次未被断开动作打断",
                  snap["mode"] == "trial_running" and snap["round"]["round_id"] == rid_d,
                  snap["mode"])
            await reset_sim(client)
            await client.post(GW_URL + "/api/trial/stop")

            # ---- 控制台静态页可访问 ----
            print("[附加] 值班员页面与静态资源")
            r = await client.get(GW_URL + "/")
            check("控制台首页 200", r.status_code == 200)
            check("首页为 HTML", "text/html" in r.headers.get("content-type", ""))

        print("\n== 全部断言通过 ==")
        return 0
    except AssertionError as exc:
        print(f"\n== 自测失败: {exc} ==", file=sys.stderr)
        return 1
    finally:
        for p in procs:
            p.send_signal(signal.SIGTERM)
        await asyncio.sleep(0.3)
        for p in procs:
            if p.poll() is None:
                p.kill()


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
