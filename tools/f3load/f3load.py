#!/usr/bin/env python3
"""F3 固定速率 Unary 负载工具（仅标准库）。

只负责按绝对计划时间发起 14 RPS 级别的开放负载并逐请求记录结果：
发送循环与响应等待解耦，不因慢响应降速，不重试，不补发。
不记录 API Key、请求正文或响应正文；输出写入指定仓库外目录。
"""
from __future__ import annotations

import argparse
import datetime
import hashlib
import http.client
import json
import math
import os
import socket
import sys
import threading
import time
import urllib.parse
import urllib.request
from collections import Counter

DEFAULT_RPS = 14.0
DEFAULT_DURATION_S = 240.0
DEFAULT_MAX_INFLIGHT = 512
DEFAULT_REQUEST_TIMEOUT_S = 35.0
DEFAULT_LATE_TOLERANCE_MS = 25.0
DEFAULT_PROMPT_BYTES = 512
DEFAULT_MAX_TOKENS = 64
DEFAULT_MODEL = "mock-chat"
PROMPT_UNIT = "infergate-f3-synthetic-"

OUTCOME_SUCCESS = "success"
OUTCOME_HTTP429 = "http_429"
OUTCOME_HTTP503 = "http_503"
OUTCOME_HTTP504 = "http_504"
OUTCOME_HTTP4XX = "http_4xx_other"
OUTCOME_HTTP5XX = "http_5xx_other"
OUTCOME_HTTP_OTHER = "http_other"
OUTCOME_CLIENT_TIMEOUT = "client_timeout"
OUTCOME_TRANSPORT_ERROR = "transport_error"
OUTCOME_INVALID_RESPONSE = "invalid_response"
OUTCOME_ORDER = [
    OUTCOME_SUCCESS,
    OUTCOME_HTTP429,
    OUTCOME_HTTP503,
    OUTCOME_HTTP504,
    OUTCOME_HTTP4XX,
    OUTCOME_HTTP5XX,
    OUTCOME_HTTP_OTHER,
    OUTCOME_CLIENT_TIMEOUT,
    OUTCOME_TRANSPORT_ERROR,
    OUTCOME_INVALID_RESPONSE,
]


def now_iso(ts: float | None = None) -> str:
    """返回 UTC 微秒 ISO 时间；用于与观察采样按墙钟对齐。"""
    value = time.time() if ts is None else ts
    return datetime.datetime.fromtimestamp(value, tz=datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def nearest_rank_percentile(values, percentile: float):
    """最近秩百分位（不插值）；空样本返回 None。"""
    if not values:
        return None
    ordered = sorted(values)
    if percentile <= 0:
        return ordered[0]
    rank = math.ceil(percentile / 100.0 * len(ordered))
    rank = max(1, min(rank, len(ordered)))
    return ordered[rank - 1]


def timing_stats_ms(values) -> dict:
    """延迟/偏差的毫秒统计；最近秩 P50/P95/P99，空样本统计字段为 null。"""
    vals = list(values)
    if not vals:
        return {"count": 0, "min_ms": None, "mean_ms": None, "p50_ms": None,
                "p95_ms": None, "p99_ms": None, "max_ms": None}
    return {
        "count": len(vals),
        "min_ms": round(min(vals), 3),
        "mean_ms": round(sum(vals) / len(vals), 3),
        "p50_ms": round(nearest_rank_percentile(vals, 50), 3),
        "p95_ms": round(nearest_rank_percentile(vals, 95), 3),
        "p99_ms": round(nearest_rank_percentile(vals, 99), 3),
        "max_ms": round(max(vals), 3),
    }


def build_prompt(prompt_bytes: int) -> str:
    """生成固定长度、固定的合成提示词；正式请求全部使用同一内容。"""
    if prompt_bytes <= 0:
        raise ValueError("prompt_bytes must be positive")
    repeats = prompt_bytes // len(PROMPT_UNIT) + 1
    return (PROMPT_UNIT * repeats)[:prompt_bytes]


def build_request_json(model: str, prompt: str, max_tokens: int, stream: bool = False) -> bytes:
    """构造合法的聊天补全 Unary/SSE 请求体。"""
    payload = {
        "model": model,
        "messages": [{"role": "user", "content": prompt}],
        "max_tokens": max_tokens,
        "stream": stream,
    }
    return json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def parse_error_code(body: str) -> str:
    try:
        value = json.loads(body)
    except Exception:
        return ""
    if not isinstance(value, dict):
        return ""
    error = value.get("error")
    if isinstance(error, dict):
        code = error.get("code")
        if isinstance(code, str):
            return code
    return ""


def validate_unary_response(status: int, body: str, prompt: str) -> dict:
    """校验 HTTP 200 的完整聊天补全响应：finish_reason=stop 且原样回显合成提示。"""
    result = {"valid_business": False, "finish_reason": None, "echo_match": False,
              "parse_error": None, "response_bytes": len(body.encode("utf-8", "replace"))}
    if status != 200:
        return result
    try:
        obj = json.loads(body)
    except Exception as exc:
        result["parse_error"] = type(exc).__name__
        return result
    if not isinstance(obj, dict):
        result["parse_error"] = "non_object"
        return result
    choices = obj.get("choices") or []
    if not choices or not isinstance(choices[0], dict):
        result["parse_error"] = "missing_choices"
        return result
    choice = choices[0]
    message = choice.get("message") or {}
    content = message.get("content") if isinstance(message, dict) else None
    result["finish_reason"] = choice.get("finish_reason")
    result["echo_match"] = content == prompt
    result["valid_business"] = bool(
        obj.get("object") == "chat.completion"
        and isinstance(obj.get("id"), str) and obj.get("id") != ""
        and isinstance(obj.get("model"), str) and obj.get("model") != ""
        and isinstance(message, dict) and message.get("role") == "assistant"
        and choice.get("finish_reason") == "stop"
        and content == prompt
    )
    return result


def validate_stream_response(status: int, body: str, prompt: str) -> dict:
    """校验 SSE：有增量、唯一最终 [DONE]、finish_reason=stop 且正常完整回显。"""
    result = {
        "valid_business": False, "event_count": 0, "content_delta_count": 0,
        "done_count": 0, "done_is_last": False, "finish_frame_count": 0,
        "final_finish_reason": None, "final_frame_before_done": False,
        "sse_error_frames": 0, "sse_parse_errors": 0, "echo_match": False,
        "normal_eof": True, "stream_body_bytes": len(body.encode("utf-8", "replace")),
    }
    if status != 200:
        return result
    data_lines = [line[len("data: "):] for line in body.splitlines() if line.startswith("data: ")]
    done_indices = []
    finish_indices = []
    finish_reasons = []
    deltas = []
    content_delta_count = 0
    event_count = 0
    for index, payload in enumerate(data_lines):
        payload = payload.strip()
        if payload == "[DONE]":
            done_indices.append(index)
            continue
        event_count += 1
        try:
            obj = json.loads(payload)
        except Exception:
            result["sse_parse_errors"] += 1
            continue
        if not isinstance(obj, dict):
            result["sse_parse_errors"] += 1
            continue
        if "error" in obj:
            result["sse_error_frames"] += 1
        choices = obj.get("choices") or []
        if not choices or not isinstance(choices[0], dict):
            continue
        choice = choices[0]
        delta = choice.get("delta") or {}
        content = delta.get("content") if isinstance(delta, dict) else None
        if isinstance(content, str):
            deltas.append(content)
            content_delta_count += 1
        if choice.get("finish_reason") is not None:
            finish_indices.append(index)
            finish_reasons.append(choice.get("finish_reason"))
    final_finish = finish_reasons[-1] if finish_reasons else None
    result["event_count"] = event_count
    result["content_delta_count"] = content_delta_count
    result["done_count"] = len(done_indices)
    result["done_is_last"] = len(done_indices) == 1 and bool(data_lines) and done_indices[0] == len(data_lines) - 1
    result["finish_frame_count"] = len(finish_indices)
    result["final_finish_reason"] = final_finish
    result["final_frame_before_done"] = (
        len(finish_indices) == 1 and len(done_indices) == 1 and bool(data_lines)
        and finish_indices[0] == len(data_lines) - 2
        and done_indices[0] == len(data_lines) - 1
    )
    result["echo_match"] = "".join(deltas) == prompt
    result["valid_business"] = bool(
        status == 200 and event_count >= 1 and content_delta_count >= 1
        and result["done_count"] == 1 and result["done_is_last"]
        and result["finish_frame_count"] == 1 and result["final_finish_reason"] == "stop"
        and result["final_frame_before_done"]
        and result["sse_error_frames"] == 0 and result["sse_parse_errors"] == 0
        and result["echo_match"]
    )
    return result


def classify_status(status: int) -> str:
    if status == 429:
        return OUTCOME_HTTP429
    if status == 503:
        return OUTCOME_HTTP503
    if status == 504:
        return OUTCOME_HTTP504
    if 400 <= status < 500:
        return OUTCOME_HTTP4XX
    if 500 <= status < 600:
        return OUTCOME_HTTP5XX
    return OUTCOME_HTTP_OTHER


def post_completion(gateway_url: str, api_key: str, body: bytes, timeout_s: float,
                    prompt: str, stream: bool) -> dict:
    """发送一次请求并返回分类结果；不抛网络异常，不保存正文/密钥。"""
    parsed = urllib.parse.urlparse(gateway_url)
    if parsed.scheme != "http" or not parsed.hostname:
        return {"status": 0, "outcome": OUTCOME_TRANSPORT_ERROR, "valid_business": False,
                "finish_reason": None, "echo_match": False, "error_code": "",
                "client_error_type": "invalid_gateway_url", "stream": None}
    port = parsed.port or 80
    path = (parsed.path.rstrip("/") or "") + "/v1/chat/completions"
    result = {"status": 0, "outcome": OUTCOME_TRANSPORT_ERROR, "valid_business": False,
              "finish_reason": None, "echo_match": False, "error_code": "",
              "client_error_type": "", "stream": None}
    conn = None
    try:
        conn = http.client.HTTPConnection(parsed.hostname, port, timeout=timeout_s)
        conn.request("POST", path, body=body, headers={
            "Authorization": "Bearer " + api_key,
            "Content-Type": "application/json",
            "Accept": "text/event-stream" if stream else "application/json",
        })
        resp = conn.getresponse()
        result["status"] = resp.status
        raw = resp.read()
        text = raw.decode("utf-8", "replace")
        if resp.status == 200:
            if stream:
                stream_result = validate_stream_response(resp.status, text, prompt)
                result["stream"] = stream_result
                result["valid_business"] = stream_result["valid_business"]
                result["echo_match"] = stream_result["echo_match"]
                result["finish_reason"] = stream_result["final_finish_reason"]
                result["outcome"] = OUTCOME_SUCCESS if stream_result["valid_business"] else OUTCOME_INVALID_RESPONSE
            else:
                unary = validate_unary_response(resp.status, text, prompt)
                result["valid_business"] = unary["valid_business"]
                result["echo_match"] = unary["echo_match"]
                result["finish_reason"] = unary["finish_reason"]
                result["outcome"] = OUTCOME_SUCCESS if unary["valid_business"] else OUTCOME_INVALID_RESPONSE
        else:
            result["error_code"] = parse_error_code(text)
            result["outcome"] = classify_status(resp.status)
        return result
    except (socket.timeout, TimeoutError) as exc:
        result["outcome"] = OUTCOME_CLIENT_TIMEOUT
        result["client_error_type"] = type(exc).__name__
        return result
    except Exception as exc:
        result["outcome"] = OUTCOME_TRANSPORT_ERROR
        result["client_error_type"] = type(exc).__name__
        return result
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass


def build_schedule(rps: float, duration_s: float):
    """返回 (planned, offsets_ms)；固定间隔 1/rps 秒，计划期间无补发。"""
    if rps <= 0 or duration_s <= 0:
        raise ValueError("rps and duration must be positive")
    planned = int(math.floor(rps * duration_s + 0.5))
    if planned <= 0:
        raise ValueError("planned request count must be positive")
    offsets = [round(index * 1000.0 / rps, 6) for index in range(planned)]
    if offsets[-1] >= duration_s * 1000.0:
        raise ValueError("last scheduled request must fall inside duration")
    return planned, offsets


def sleep_until(target_mono: float, spin_s: float = 0.001) -> None:
    """睡到目标单调时间；最后 spin_s 忙等，降低 sleep 粒度造成的调度偏差。"""
    while True:
        remaining = target_mono - time.monotonic()
        if remaining <= 0:
            return
        if remaining > spin_s:
            time.sleep(remaining - spin_s)


def fetch_url_text(url: str, timeout_s: float = 5.0) -> str:
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    with opener.open(url, timeout=timeout_s) as resp:
        if getattr(resp, "status", 200) != 200:
            raise RuntimeError("GET status %s" % getattr(resp, "status", "?"))
        return resp.read().decode("utf-8", "replace")


def ensure_fresh_out_dir(out_dir: str) -> None:
    os.makedirs(out_dir, exist_ok=True)
    for name in ("requests.jsonl", "unsent.jsonl", "summary.json",
                 "gateway-metrics-before.txt", "gateway-metrics-at-schedule-end.txt",
                 "gateway-metrics-after-drain.txt"):
        if os.path.exists(os.path.join(out_dir, name)):
            raise FileExistsError("refusing to overwrite existing %s in %s" % (name, out_dir))




def split_metric_line(line: str):
    """解析一行 Prometheus 文本为 (name, labels, value)；仅供本实验固定格式使用。"""
    open_index = line.find("{")
    if open_index < 0:
        parts = line.split()
        if len(parts) < 2:
            raise ValueError("invalid metric line")
        return parts[0], {}, parts[1]
    name = line[:open_index].strip()
    close_index = line.find("}", open_index + 1)
    if close_index < 0:
        raise ValueError("unterminated label set")
    labels = {}
    raw_labels = line[open_index + 1:close_index]
    index = 0
    while index < len(raw_labels):
        while index < len(raw_labels) and raw_labels[index] in " ,":
            index += 1
        if index >= len(raw_labels):
            break
        eq = raw_labels.find("=", index)
        if eq < 0:
            raise ValueError("invalid label syntax")
        key = raw_labels[index:eq].strip()
        index = eq + 1
        if index >= len(raw_labels) or raw_labels[index] != '"':
            raise ValueError("label value must be quoted")
        index += 1
        chars = []
        closed = False
        while index < len(raw_labels):
            ch = raw_labels[index]
            if ch == "\\" and index + 1 < len(raw_labels):
                chars.append(raw_labels[index + 1])
                index += 2
                continue
            if ch == '"':
                index += 1
                closed = True
                break
            chars.append(ch)
            index += 1
        if not closed:
            raise ValueError("unterminated label value")
        labels[key] = "".join(chars)
    fields = line[close_index + 1:].strip().split()
    if not fields:
        raise ValueError("missing metric value")
    return name, labels, fields[0]


def parse_prometheus_text(text: str):
    """解析 Prometheus 文本格式为样本列表；跳过注释与空行。"""
    samples = []
    for raw in text.splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        name, labels, value_text = split_metric_line(line)
        try:
            value = float(value_text)
        except ValueError as exc:
            raise ValueError("invalid metric value %r for %s" % (value_text, name)) from exc
        samples.append({"name": name, "labels": labels, "value": value})
    return samples


def parse_worker_metrics_text(text: str) -> dict:
    """提取 Worker gauge、execution 计数（operation/outcome）与拒绝计数（operation/reason）。"""
    result = {
        "active_requests": None,
        "mock_active_requests": None,
        "execution_counts": {},
        "execution_sums": {},
        "rejected_counts": {},
    }
    for sample in parse_prometheus_text(text):
        name = sample["name"]
        labels = sample["labels"]
        value = sample["value"]
        if name == "worker_active_requests":
            result["active_requests"] = value
        elif name == "mock_worker_active_requests":
            result["mock_active_requests"] = value
        elif name in ("worker_execution_seconds_count", "worker_execution_seconds_sum"):
            key = "%s|%s" % (labels.get("operation", ""), labels.get("outcome", ""))
            target = "execution_counts" if name.endswith("_count") else "execution_sums"
            result[target][key] = value
        elif name == "worker_rejected_total":
            key = "%s|%s" % (labels.get("operation", ""), labels.get("reason", ""))
            result["rejected_counts"][key] = value
    return result


def parse_gateway_metrics_text(text: str, pool: str = "mock-chat") -> dict:
    """提取 Gateway queue/inflight、queue_wait histogram 与请求/拒绝计数。"""
    result = {
        "queue_depth": 0.0,
        "inflight": 0.0,
        "queue_wait": {"buckets": {}, "counts": {}, "sums": {}},
        "requests_total": 0.0,
        "requests_by_status_class": {},
        "rejected_total": 0.0,
        "rejected_by_reason": {},
    }
    for sample in parse_prometheus_text(text):
        name = sample["name"]
        labels = sample["labels"]
        value = sample["value"]
        if name in ("queue_depth", "inflight") and labels.get("pool") == pool:
            result[name] += value
        elif name == "queue_wait_seconds_bucket" and labels.get("pool") == pool:
            outcome = labels.get("outcome", "")
            le = labels.get("le", "")
            result["queue_wait"]["buckets"].setdefault(outcome, {})[le] = value
        elif name == "queue_wait_seconds_count" and labels.get("pool") == pool:
            result["queue_wait"]["counts"][labels.get("outcome", "")] = value
        elif name == "queue_wait_seconds_sum" and labels.get("pool") == pool:
            result["queue_wait"]["sums"][labels.get("outcome", "")] = value
        elif name == "requests_total":
            result["requests_total"] += value
            status_class = labels.get("status_class", "")
            if status_class:
                result["requests_by_status_class"][status_class] = result["requests_by_status_class"].get(status_class, 0.0) + value
        elif name == "rejected_total":
            result["rejected_total"] += value
            reason = labels.get("reason", "")
            if reason:
                result["rejected_by_reason"][reason] = result["rejected_by_reason"].get(reason, 0.0) + value
    return result


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="F3 fixed-rate open-loop load generator")
    parser.add_argument("--gateway-url", default="http://127.0.0.1:18080")
    parser.add_argument("--gateway-metrics-url", default="")
    parser.add_argument("--api-key", default=os.environ.get("F3_API_KEY", ""))
    parser.add_argument("--model", default=DEFAULT_MODEL)
    parser.add_argument("--prompt-bytes", type=int, default=DEFAULT_PROMPT_BYTES)
    parser.add_argument("--max-tokens", type=int, default=DEFAULT_MAX_TOKENS)
    parser.add_argument("--rps", type=float, default=DEFAULT_RPS)
    parser.add_argument("--duration", type=float, default=DEFAULT_DURATION_S)
    parser.add_argument("--max-inflight", type=int, default=DEFAULT_MAX_INFLIGHT)
    parser.add_argument("--request-timeout", type=float, default=DEFAULT_REQUEST_TIMEOUT_S)
    parser.add_argument("--late-tolerance-ms", type=float, default=DEFAULT_LATE_TOLERANCE_MS)
    parser.add_argument("--out-dir", required=True)
    return parser


def run_load(args) -> int:
    if not args.api_key:
        print("api key is required (use F3_API_KEY or --api-key; never written to results)", file=sys.stderr)
        return 2
    if args.max_inflight <= 0 or args.request_timeout <= 0 or args.rps <= 0 or args.duration <= 0:
        print("rps, duration, max-inflight and request-timeout must be positive", file=sys.stderr)
        return 2
    if args.late_tolerance_ms < 0:
        print("late tolerance must be non-negative", file=sys.stderr)
        return 2
    try:
        ensure_fresh_out_dir(args.out_dir)
        prompt = build_prompt(args.prompt_bytes)
        body = build_request_json(args.model, prompt, args.max_tokens, stream=False)
        planned, offsets_ms = build_schedule(args.rps, args.duration)
    except Exception as exc:
        print("load setup failed: %s" % exc, file=sys.stderr)
        return 2

    gateway_metrics_url = args.gateway_metrics_url.strip()
    boundary_errors = []
    if gateway_metrics_url:
        try:
            baseline_metrics = fetch_url_text(gateway_metrics_url)
            with open(os.path.join(args.out_dir, "gateway-metrics-before.txt"), "w", encoding="utf-8") as fh:
                fh.write(baseline_metrics)
        except Exception as exc:
            print("gateway metrics baseline fetch failed: %s" % exc, file=sys.stderr)
            return 2

    requests_path = os.path.join(args.out_dir, "requests.jsonl")
    unsent_path = os.path.join(args.out_dir, "unsent.jsonl")
    records = []
    write_lock = threading.Lock()
    semaphore = threading.Semaphore(args.max_inflight)
    threads = []
    missed = 0
    dropped = 0

    requests_fh = open(requests_path, "w", encoding="utf-8")
    unsent_fh = open(unsent_path, "w", encoding="utf-8")
    try:
        start_mono = time.monotonic()
        start_wall = time.time()
        schedule_started_at = now_iso(start_wall)
        schedule_window_end_mono = start_mono + args.duration

        def run_request(index: int, scheduled_offset_ms: float) -> None:
            actual_start_mono = time.monotonic()
            try:
                result = post_completion(
                    args.gateway_url, args.api_key, body, args.request_timeout, prompt, stream=False
                )
            except Exception as exc:
                result = {"status": 0, "outcome": OUTCOME_TRANSPORT_ERROR, "valid_business": False,
                          "finish_reason": None, "echo_match": False, "error_code": "",
                          "client_error_type": type(exc).__name__, "stream": None}
            completed_mono = time.monotonic()
            record = {
                "index": index,
                "scheduled_offset_ms": round(scheduled_offset_ms, 3),
                "actual_start_offset_ms": round((actual_start_mono - start_mono) * 1000.0, 3),
                "completed_offset_ms": round((completed_mono - start_mono) * 1000.0, 3),
                "latency_ms": round((completed_mono - actual_start_mono) * 1000.0, 3),
            }
            record.update(result)
            try:
                with write_lock:
                    records.append(record)
                    requests_fh.write(json.dumps(record, ensure_ascii=False, separators=(",", ":")) + "\n")
                    requests_fh.flush()
            finally:
                semaphore.release()

        try:
            for index, scheduled_offset_ms in enumerate(offsets_ms):
                target_mono = start_mono + scheduled_offset_ms / 1000.0
                sleep_until(target_mono)
                attempt_mono = time.monotonic()
                lateness_ms = (attempt_mono - target_mono) * 1000.0
                if lateness_ms > args.late_tolerance_ms:
                    missed += 1
                    unsent_fh.write(json.dumps({
                        "index": index, "scheduled_offset_ms": round(scheduled_offset_ms, 3),
                        "reason": "missed", "lateness_ms": round(lateness_ms, 3),
                    }) + "\n")
                    unsent_fh.flush()
                    continue
                if not semaphore.acquire(blocking=False):
                    dropped += 1
                    unsent_fh.write(json.dumps({
                        "index": index, "scheduled_offset_ms": round(scheduled_offset_ms, 3),
                        "reason": "dropped", "detail": "max_inflight",
                        "lateness_ms": round(lateness_ms, 3),
                    }) + "\n")
                    unsent_fh.flush()
                    continue
                thread = threading.Thread(target=run_request, args=(index, scheduled_offset_ms), daemon=True)
                threads.append(thread)
                thread.start()
            sleep_until(schedule_window_end_mono)
            schedule_end_actual_offset_ms = round((time.monotonic() - start_mono) * 1000.0, 3)
            if gateway_metrics_url:
                try:
                    end_metrics = fetch_url_text(gateway_metrics_url)
                    with open(os.path.join(args.out_dir, "gateway-metrics-at-schedule-end.txt"), "w", encoding="utf-8") as fh:
                        fh.write(end_metrics)
                except Exception as exc:
                    boundary_errors.append("schedule-end gateway metrics fetch: %s" % type(exc).__name__)
        finally:
            for thread in threads:
                thread.join()

        all_requests_completed_offset_ms = round((time.monotonic() - start_mono) * 1000.0, 3)
        if gateway_metrics_url:
            try:
                after_metrics = fetch_url_text(gateway_metrics_url)
                with open(os.path.join(args.out_dir, "gateway-metrics-after-drain.txt"), "w", encoding="utf-8") as fh:
                    fh.write(after_metrics)
            except Exception as exc:
                boundary_errors.append("post-drain gateway metrics fetch: %s" % type(exc).__name__)

        records.sort(key=lambda item: item["index"])
        outcomes = {name: 0 for name in OUTCOME_ORDER}
        status_counts = Counter()
        error_codes = Counter()
        latencies = {name: [] for name in OUTCOME_ORDER}
        lateness_values = []
        for record in records:
            outcome = record.get("outcome", OUTCOME_TRANSPORT_ERROR)
            outcomes[outcome] = outcomes.get(outcome, 0) + 1
            status_counts[str(record.get("status", 0))] += 1
            code = record.get("error_code") or ""
            if code:
                error_codes[code] += 1
            latencies.setdefault(outcome, []).append(record.get("latency_ms", 0.0))
            lateness_values.append(record["actual_start_offset_ms"] - record["scheduled_offset_ms"])
        sent = len(records)
        outcomes = {name: int(outcomes.get(name, 0)) for name in OUTCOME_ORDER}
        latency_by_outcome = {
            name: timing_stats_ms(values) for name, values in latencies.items() if values
        }
        success_latencies = latencies.get(OUTCOME_SUCCESS, [])
        anomaly = []
        if planned != sent + missed + dropped:
            anomaly.append("planned != sent + missed + dropped")
        if sent != sum(outcomes.values()):
            anomaly.append("sent != sum(outcomes)")
        if any(record["actual_start_offset_ms"] - record["scheduled_offset_ms"] > args.late_tolerance_ms for record in records):
            anomaly.append("some sent requests started after late tolerance")
        if boundary_errors:
            anomaly.extend(boundary_errors)
        summary = {
            "schema_version": 1,
            "config": {
                "gateway_url": args.gateway_url,
                "model": args.model,
                "prompt_bytes": args.prompt_bytes,
                "prompt_sha256": hashlib.sha256(prompt.encode("utf-8")).hexdigest(),
                "max_tokens": args.max_tokens,
                "rps": args.rps,
                "duration_s": args.duration,
                "planned": planned,
                "max_inflight": args.max_inflight,
                "request_timeout_s": args.request_timeout,
                "late_tolerance_ms": args.late_tolerance_ms,
                "schedule_started_at": schedule_started_at,
                "schedule_end_expected_at": now_iso(start_wall + args.duration),
                "load_finished_at": now_iso(),
            },
            "results": {
                "planned": planned,
                "sent": sent,
                "missed": missed,
                "dropped": dropped,
                "actual_send_rps": round(sent / args.duration, 3),
                "first_start_offset_ms": records[0]["actual_start_offset_ms"] if records else None,
                "last_start_offset_ms": records[-1]["actual_start_offset_ms"] if records else None,
                "all_requests_completed_offset_ms": all_requests_completed_offset_ms,
                "schedule_end_actual_offset_ms": schedule_end_actual_offset_ms,
                "start_lateness_ms": timing_stats_ms(lateness_values),
            },
            "outcomes": outcomes,
            "outcome_rates": {name: (round(count / sent, 6) if sent else None) for name, count in outcomes.items()},
            "http_status_counts": dict(sorted(status_counts.items())),
            "error_code_counts": dict(sorted(error_codes.items())),
            "latency_ms_by_outcome": latency_by_outcome,
            "success_latency_ms": timing_stats_ms(success_latencies),
            "boundary_metrics": {
                "before": os.path.join(args.out_dir, "gateway-metrics-before.txt") if gateway_metrics_url else None,
                "at_schedule_end": os.path.join(args.out_dir, "gateway-metrics-at-schedule-end.txt") if gateway_metrics_url else None,
                "after_drain": os.path.join(args.out_dir, "gateway-metrics-after-drain.txt") if gateway_metrics_url else None,
                "errors": boundary_errors,
            },
            "files": {
                "requests": requests_path,
                "unsent": unsent_path,
                "summary": os.path.join(args.out_dir, "summary.json"),
            },
            "anomalies": anomaly,
        }
        with open(os.path.join(args.out_dir, "summary.json"), "w", encoding="utf-8") as fh:
            json.dump(summary, fh, ensure_ascii=False, indent=2)
            fh.write("\n")
        print(json.dumps({"planned": planned, "sent": sent, "missed": missed, "dropped": dropped,
                          "outcomes": outcomes, "anomalies": anomaly}, ensure_ascii=False))
        return 0
    finally:
        requests_fh.close()
        unsent_fh.close()


def main() -> int:
    parser = build_arg_parser()
    args = parser.parse_args()
    return run_load(args)


if __name__ == "__main__":
    sys.exit(main())
