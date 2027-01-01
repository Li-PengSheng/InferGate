#!/usr/bin/env python3
"""InferGate 本地 Compose 演示流量脚本（仅标准库）。

按单调时钟计划速率访问本机回环 Gateway，发送 Unary 与少量 SSE 请求；
不记录请求/响应正文，不生成或写入指标，不操作 Docker。
"""

import argparse
import http.client
import json
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor

GATEWAY_HOST = "127.0.0.1"
GATEWAY_PORT = 8080
API_KEY = "infergate-demo-synthetic-key-do-not-use-in-prod"
HEADERS = {"Authorization": f"Bearer {API_KEY}", "Content-Type": "application/json"}
REQUEST_TIMEOUT_S = 5.0
READY_TIMEOUT_S = 20.0
MAX_INFLIGHT = 32
MAX_WORKERS = 32
STREAM_EVERY = 8
PHASES = (
    ("预热", 30.0, 2),
    ("正常", 60.0, 4),
    ("接近饱和", 60.0, 6),
    ("过载", 60.0, 12),
    ("恢复", 60.0, 3),
    ("静默观察", 30.0, 0),
)


def build_body(stream: bool) -> bytes:
    payload = {
        "model": "mock-chat",
        "messages": [{"role": "user", "content": "InferGate 本地演示请求"}],
        "max_tokens": 64,
        "stream": stream,
    }
    return json.dumps(payload, ensure_ascii=False).encode("utf-8")


BODIES = {False: build_body(False), True: build_body(True)}


def http_get(path: str) -> int:
    conn = http.client.HTTPConnection(GATEWAY_HOST, GATEWAY_PORT, timeout=2.0)
    try:
        conn.request("GET", path)
        resp = conn.getresponse()
        resp.read()
        return resp.status
    except Exception:
        return 0
    finally:
        conn.close()


def send_request(stream: bool) -> str:
    """发送一次请求并消费完整响应；只返回分类结果，不保留正文或响应文本。"""
    conn = http.client.HTTPConnection(GATEWAY_HOST, GATEWAY_PORT, timeout=REQUEST_TIMEOUT_S)
    try:
        conn.request("POST", "/v1/chat/completions", body=BODIES[stream], headers=HEADERS)
        resp = conn.getresponse()
        status = resp.status
        if stream and status == 200:
            seen_done = False
            while line := resp.readline(65536):
                if line.strip() == b"data: [DONE]":
                    seen_done = True
            return "200" if seen_done else "other"
        while resp.read(65536):
            pass
        return str(status) if status in (200, 429, 503, 504) else "other"
    except Exception:
        return "other"
    finally:
        conn.close()


def wait_ready() -> None:
    """有界等待 Gateway 存活/就绪，并用一次真实 Mock 请求确认 Worker 可接流。"""
    deadline = time.monotonic() + READY_TIMEOUT_S
    reachable = False
    while time.monotonic() < deadline:
        health, ready = http_get("/healthz"), http_get("/readyz")
        reachable = reachable or bool(health or ready)
        if health == 200 and ready == 200:
            break
        time.sleep(0.3)
    else:
        if not reachable:
            raise RuntimeError(
                f"无法连接 Gateway http://{GATEWAY_HOST}:{GATEWAY_PORT}，"
                "请先运行: docker compose up -d --build"
            )
        raise RuntimeError("Gateway 尚未就绪（/healthz 或 /readyz 未返回 200），请稍后重试")
    deadline = time.monotonic() + READY_TIMEOUT_S
    while time.monotonic() < deadline:
        if send_request(False) == "200":
            return
        time.sleep(0.3)
    raise RuntimeError("Gateway 已就绪但 Worker 尚未可接流（探测请求未返回 HTTP 200），请检查 compose 服务")


def new_stats():
    return {"sent": 0, "200": 0, "429": 0, "503": 0, "504": 0, "other": 0, "unsent": 0}


def worker(stream: bool, stats, lock, sem) -> None:
    try:
        with lock:
            stats["sent"] += 1
        outcome = send_request(stream)
        key = outcome if outcome in ("200", "429", "503", "504") else "other"
        with lock:
            stats[key] += 1
    finally:
        sem.release()


def run_phase(executor, sem, lock, duration, rps, seq, stats=None):
    stats = stats if stats is not None else new_stats()
    if rps <= 0:
        time.sleep(duration)
        return stats, seq
    start = time.monotonic()
    end = start + duration
    interval = 1.0 / rps
    total_slots = int(round(duration * rps))
    futures = []
    slot = 0
    while slot < total_slots:
        due = start + slot * interval
        now = time.monotonic()
        if now < due:
            time.sleep(due - now)
            continue
        if now >= end:
            stats["unsent"] += total_slots - slot
            break
        late = now - due
        if late >= interval:
            # 本地已落后：跳过错过的计划槽位，不做无界突发补发。
            skip = min(max(1, int(late / interval)), total_slots - slot)
            stats["unsent"] += skip
            slot += skip
            continue
        stream = (seq % STREAM_EVERY) == 0
        seq += 1
        if sem.acquire(blocking=False):
            futures.append(executor.submit(worker, stream, stats, lock, sem))
        else:
            stats["unsent"] += 1
        slot += 1
    for future in futures:
        future.result()
    return stats, seq


def report_phase(name: str, duration: float, rps: int, stats) -> None:
    print(
        f"[{name}] {duration:.1f}s @ {rps} RPS | 已发送={stats['sent']} "
        f"200={stats['200']} 429={stats['429']} 503={stats['503']} 504={stats['504']} "
        f"其他={stats['other']} 本地未发送={stats['unsent']}",
        flush=True,
    )


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="InferGate 本地 Mock 演示流量脚本")
    parser.add_argument("--quick", action="store_true", help="按比例缩短各阶段（约 15 秒）")
    args = parser.parse_args(argv)
    scale = 0.05 if args.quick else 1.0
    phases = [(name, duration * scale, rps) for name, duration, rps in PHASES]
    try:
        wait_ready()
    except KeyboardInterrupt:
        print("\n已取消。", file=sys.stderr)
        return 130
    except RuntimeError as exc:
        print(f"错误: {exc}", file=sys.stderr)
        return 1
    total_seconds = sum(duration for _, duration, _ in phases)
    mode = "快速验证" if args.quick else "完整演示"
    print(
        f"Gateway 已就绪: http://{GATEWAY_HOST}:{GATEWAY_PORT}（{mode}，"
        f"约 {total_seconds:.0f}s，Ctrl+C 停止）",
        flush=True,
    )
    lock = threading.Lock()
    sem = threading.BoundedSemaphore(MAX_INFLIGHT)
    executor = ThreadPoolExecutor(max_workers=MAX_WORKERS, thread_name_prefix="infergate-demo")
    seq = 0
    interrupted = False
    partial_phase = False
    phase_stats = []
    try:
        for name, duration, rps in phases:
            stats = new_stats()
            phase_stats.append(stats)
            partial_phase = True
            stats, seq = run_phase(executor, sem, lock, duration, rps, seq, stats)
            partial_phase = False
            report_phase(name, duration, rps, stats)
    except KeyboardInterrupt:
        interrupted = True
        print("\n收到 Ctrl+C：停止新请求并等待在途请求结束...", flush=True)
    finally:
        executor.shutdown(wait=True, cancel_futures=True)
    overall = new_stats()
    for stats in phase_stats:
        for key, value in stats.items():
            overall[key] += value
    if interrupted:
        if not phase_stats:
            print("已停止（尚未执行任何流量阶段）：")
        elif partial_phase:
            print("已停止（以下包含已完成阶段及中断阶段已实际发送的统计）：")
        else:
            print("已停止（以下包含已完成阶段的统计）：")
    print(
        f"[总计] 已发送={overall['sent']} 200={overall['200']} 429={overall['429']} "
        f"503={overall['503']} 504={overall['504']} 其他={overall['other']} "
        f"本地未发送={overall['unsent']}",
        flush=True,
    )
    print("观测地址：")
    print("  Grafana:    http://127.0.0.1:3000")
    print("  Prometheus: http://127.0.0.1:9090")
    print("  Jaeger:     http://127.0.0.1:16686")
    return 130 if interrupted else 0


if __name__ == "__main__":
    sys.exit(main())
