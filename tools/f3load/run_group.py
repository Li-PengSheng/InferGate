#!/usr/bin/env python3
"""F3 实验编排器：启动观察采样、运行固定速率负载、等待排空/自动缩容并保存证据。

只读 Kubernetes 状态；不会手工扩容、缩容或修改 HPA/Gateway/Worker 配置。
所有原始数据写入 --out-dir 指定的仓库外目录；API Key 只通过环境传给负载工具，不落盘。
"""
from __future__ import annotations

import argparse
import datetime
import json
import os
import socket
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import f3load

NAMESPACE = "infergate"
MONITORING = "monitoring"
WORKER_LABEL = "app=mock-llm-worker"
GATEWAY_LABEL = "app=infergate-gateway"
WORKER_SERVICE_SELECTOR = "kubernetes.io/service-name=mock-llm-worker"
PROM_SERVICE = "infergate-monitoring-prometheus"
PROM_PORT = "9090"
POOL = "mock-chat"
WORKER_DEPLOYMENT = "mock-llm-worker"
GATEWAY_DEPLOYMENT = "infergate-gateway"
HPA_NAME = "mock-llm-worker"

PODS_WORKER_PATH = "/api/v1/namespaces/%s/pods?labelSelector=%s" % (NAMESPACE, urllib.parse.quote(WORKER_LABEL, safe=""))
PODS_GATEWAY_PATH = "/api/v1/namespaces/%s/pods?labelSelector=%s" % (NAMESPACE, urllib.parse.quote(GATEWAY_LABEL, safe=""))
ENDPOINTSLICES_PATH = "/apis/discovery.k8s.io/v1/namespaces/%s/endpointslices?labelSelector=%s" % (NAMESPACE, urllib.parse.quote(WORKER_SERVICE_SELECTOR, safe=""))
DEPLOYMENT_PATH = "/apis/apps/v1/namespaces/%s/deployments/%s" % (NAMESPACE, WORKER_DEPLOYMENT)
HPA_PATH = "/apis/autoscaling/v2/namespaces/%s/horizontalpodautoscalers/%s" % (NAMESPACE, HPA_NAME)
EVENTS_PATH = "/api/v1/namespaces/%s/events?limit=1000" % NAMESPACE


def now_iso(ts: float | None = None) -> str:
    value = time.time() if ts is None else ts
    return datetime.datetime.fromtimestamp(value, tz=datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def write_json(path: str, obj) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(obj, fh, ensure_ascii=False, indent=2)
        fh.write("\n")


def write_text(path: str, text: str) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as fh:
        fh.write(text)


def read_json(path: str):
    with open(path, encoding="utf-8") as fh:
        return json.load(fh)


def worker_metrics_path(pod_name: str) -> str:
    return "/api/v1/namespaces/%s/pods/%s:9091/proxy/metrics" % (NAMESPACE, pod_name)


def gateway_metrics_path(pod_name: str) -> str:
    return "/api/v1/namespaces/%s/pods/%s:9092/proxy/metrics" % (NAMESPACE, pod_name)


def pod_log_path(pod_name: str, container: str) -> str:
    return "/api/v1/namespaces/%s/pods/%s/log?container=%s&tailLines=10000&timestamps=true" % (
        NAMESPACE, pod_name, urllib.parse.quote(container, safe=""))


def prom_query_path(query: str) -> str:
    return ("/api/v1/namespaces/%s/services/%s:%s/proxy/api/v1/query?query=%s" %
            (MONITORING, PROM_SERVICE, PROM_PORT, urllib.parse.quote(query, safe="")))


def prom_targets_path() -> str:
    return "/api/v1/namespaces/%s/services/%s:%s/proxy/api/v1/targets" % (MONITORING, PROM_SERVICE, PROM_PORT)


def custom_metrics_path() -> str:
    return "/apis/custom.metrics.k8s.io/v1beta2/namespaces/%s/pods/*/mock_worker_active_requests" % NAMESPACE


class KubeAPI:
    """kubectl proxy 的只读客户端；所有调用在失败时抛异常，调用方自行决定是否记录。"""

    def __init__(self, base_url: str):
        self.base_url = base_url.rstrip("/")
        self.opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))

    def get_text(self, path: str, timeout: float = 5.0) -> str:
        request = urllib.request.Request(self.base_url + path, headers={"Accept": "*/*"})
        with self.opener.open(request, timeout=timeout) as response:
            return response.read().decode("utf-8", "replace")

    def get_json(self, path: str, timeout: float = 5.0):
        return json.loads(self.get_text(path, timeout))

    def try_get_json(self, path: str, timeout: float = 5.0):
        try:
            return True, self.get_json(path, timeout)
        except urllib.error.HTTPError as exc:
            if exc.code == 404:
                return False, None
            raise


def _condition_map(status: dict) -> dict:
    conditions = {}
    for condition in (status or {}).get("conditions") or []:
        if isinstance(condition, dict) and condition.get("type"):
            conditions[condition["type"]] = condition
    return conditions


def summarize_pod(pod: dict, container_name: str) -> dict:
    metadata = pod.get("metadata") or {}
    spec = pod.get("spec") or {}
    status = pod.get("status") or {}
    conditions = _condition_map(status)
    ready_condition = conditions.get("Ready") or {}
    container_statuses = status.get("containerStatuses") or []
    chosen = None
    for entry in container_statuses:
        if entry.get("name") == container_name:
            chosen = entry
            break
    if chosen is None and container_statuses:
        chosen = container_statuses[0]
    image = None
    for container in spec.get("containers") or []:
        if container.get("name") == container_name:
            image = container.get("image")
            break
    if image is None:
        containers = spec.get("containers") or []
        image = containers[0].get("image") if containers else None
    running = ((chosen or {}).get("state") or {}).get("running") or {}
    return {
        "name": metadata.get("name"),
        "uid": metadata.get("uid"),
        "ip": status.get("podIP"),
        "node": spec.get("nodeName"),
        "phase": status.get("phase"),
        "creation_timestamp": metadata.get("creationTimestamp"),
        "deletion_timestamp": metadata.get("deletionTimestamp"),
        "ready": ready_condition.get("status") == "True",
        "ready_last_transition_time": ready_condition.get("lastTransitionTime"),
        "restart_count": (chosen or {}).get("restartCount"),
        "container_ready": (chosen or {}).get("ready"),
        "container_started_at": running.get("startedAt"),
        "image": image,
    }


def list_worker_pods(api: KubeAPI) -> list:
    payload = api.get_json(PODS_WORKER_PATH)
    items = payload.get("items") or []
    result = [summarize_pod(pod, "worker") for pod in items]
    result.sort(key=lambda item: item.get("name") or "")
    return result


def list_gateway_pods(api: KubeAPI) -> list:
    payload = api.get_json(PODS_GATEWAY_PATH)
    items = payload.get("items") or []
    result = [summarize_pod(pod, "gateway") for pod in items]
    result.sort(key=lambda item: item.get("name") or "")
    return result


def summarize_deployment(deployment: dict) -> dict:
    spec = deployment.get("spec") or {}
    status = deployment.get("status") or {}
    return {
        "name": (deployment.get("metadata") or {}).get("name"),
        "generation": (deployment.get("metadata") or {}).get("generation"),
        "desired": spec.get("replicas"),
        "status_replicas": status.get("replicas"),
        "updated_replicas": status.get("updatedReplicas"),
        "ready_replicas": status.get("readyReplicas"),
        "available_replicas": status.get("availableReplicas"),
        "observed_generation": status.get("observedGeneration"),
    }


def get_deployment_summary(api: KubeAPI) -> dict:
    return summarize_deployment(api.get_json(DEPLOYMENT_PATH))


def summarize_hpa(hpa: dict | None) -> dict:
    if hpa is None:
        return {"present": False}
    spec = hpa.get("spec") or {}
    status = hpa.get("status") or {}
    conditions = []
    for condition in status.get("conditions") or []:
        if isinstance(condition, dict):
            conditions.append({key: condition.get(key) for key in (
                "type", "status", "reason", "message", "lastTransitionTime")})
    current_metrics = []
    for item in status.get("currentMetrics") or []:
        if not isinstance(item, dict):
            continue
        pods = item.get("pods") or {}
        metric = pods.get("metric") or {}
        current = pods.get("current") or {}
        target = pods.get("target") or {}
        current_metrics.append({
            "type": item.get("type"),
            "metric_name": metric.get("name"),
            "current_average_value": current.get("averageValue"),
            "current_value": current.get("value"),
            "target_average_value": target.get("averageValue"),
            "target_value": target.get("value"),
            "target_type": target.get("type"),
        })
    target_average = None
    metric_name = None
    metrics = spec.get("metrics") or []
    if metrics and isinstance(metrics[0], dict):
        pods = metrics[0].get("pods") or {}
        target = pods.get("target") or {}
        metric = pods.get("metric") or {}
        target_average = target.get("averageValue")
        metric_name = metric.get("name")
    return {
        "present": True,
        "name": (hpa.get("metadata") or {}).get("name"),
        "min_replicas": spec.get("minReplicas"),
        "max_replicas": spec.get("maxReplicas"),
        "metric_name": metric_name,
        "target_average_value": target_average,
        "current_replicas": status.get("currentReplicas"),
        "desired_replicas": status.get("desiredReplicas"),
        "last_scale_time": status.get("lastScaleTime"),
        "conditions": conditions,
        "current_metrics": current_metrics,
        "observed_generation": status.get("observedGeneration"),
        "behavior": spec.get("behavior"),
    }


def get_hpa_summary(api: KubeAPI) -> dict:
    present, hpa = api.try_get_json(HPA_PATH)
    if not present:
        return {"present": False}
    return summarize_hpa(hpa)


def parse_quantity(value) -> float | None:
    if value is None:
        return None
    text = str(value).strip()
    if not text:
        return None
    try:
        if text.endswith("m"):
            return float(text[:-1]) / 1000.0
        if text.endswith("k"):
            return float(text[:-1]) * 1000.0
        return float(text)
    except ValueError:
        return None


def hpa_average_value(hpa: dict) -> float | None:
    for metric in hpa.get("current_metrics") or []:
        if metric.get("metric_name") == "mock_worker_active_requests":
            value = metric.get("current_average_value")
            if value is None:
                value = metric.get("current_value")
            return parse_quantity(value)
    return None


def list_endpoint_slices(api: KubeAPI) -> list:
    payload = api.get_json(ENDPOINTSLICES_PATH)
    result = []
    for item in payload.get("items") or []:
        metadata = item.get("metadata") or {}
        endpoints = []
        for endpoint in item.get("endpoints") or []:
            target = endpoint.get("targetRef") or {}
            addresses = endpoint.get("addresses") or []
            conditions = endpoint.get("conditions") or {}
            endpoints.append({
                "addresses": addresses,
                "target_name": target.get("name"),
                "target_uid": target.get("uid"),
                "target_kind": target.get("kind"),
                "ready": conditions.get("ready"),
                "serving": conditions.get("serving"),
                "terminating": conditions.get("terminating"),
                "node_name": endpoint.get("nodeName"),
            })
        result.append({
            "name": metadata.get("name"),
            "creation_timestamp": metadata.get("creationTimestamp"),
            "resource_version": metadata.get("resourceVersion"),
            "endpoints": endpoints,
        })
    result.sort(key=lambda item: item.get("name") or "")
    return result


def collect_sample(api: KubeAPI, pool: str = POOL) -> dict:
    started = time.monotonic()
    errors = []
    worker_pods = list_worker_pods(api)
    gateway_pods = list_gateway_pods(api)
    deployment = get_deployment_summary(api)
    hpa = get_hpa_summary(api)
    endpoints = list_endpoint_slices(api)
    worker_metrics = []
    for pod in worker_pods:
        try:
            text = api.get_text(worker_metrics_path(pod["name"]))
            parsed = f3load.parse_worker_metrics_text(text)
            parsed.update({"name": pod["name"], "uid": pod["uid"], "ok": True})
            worker_metrics.append(parsed)
        except Exception as exc:
            errors.append("worker metrics %s: %s" % (pod.get("name"), type(exc).__name__))
            worker_metrics.append({"name": pod.get("name"), "uid": pod.get("uid"),
                                   "ok": False, "error": type(exc).__name__})
    gateway_metrics = None
    if gateway_pods:
        gateway_pod = next((pod for pod in gateway_pods if pod.get("ready")), gateway_pods[0])
        try:
            text = api.get_text(gateway_metrics_path(gateway_pod["name"]))
            gateway_metrics = f3load.parse_gateway_metrics_text(text, pool)
            gateway_metrics.update({"pod": gateway_pod["name"], "uid": gateway_pod["uid"], "ok": True})
        except Exception as exc:
            errors.append("gateway metrics: %s" % type(exc).__name__)
            gateway_metrics = {"pod": gateway_pod.get("name"), "uid": gateway_pod.get("uid"),
                               "ok": False, "error": type(exc).__name__}
    else:
        errors.append("no gateway pod")
    return {
        "errors": errors,
        "fetch_duration_ms": round((time.monotonic() - started) * 1000.0, 3),
        "worker_pods": worker_pods,
        "gateway_pods": gateway_pods,
        "deployment": deployment,
        "hpa": hpa,
        "endpoint_slices": endpoints,
        "worker_metrics": worker_metrics,
        "gateway_metrics": gateway_metrics,
    }


class Sampler(threading.Thread):
    """约 1s 周期的轻量只读采样线程；样本持续写入 JSONL，停止时写汇总。"""

    def __init__(self, api: KubeAPI, samples_path: str, summary_path: str, interval_s: float):
        super().__init__(daemon=True)
        self.api = api
        self.samples_path = samples_path
        self.summary_path = summary_path
        self.interval_s = interval_s
        self._stop_event = threading.Event()
        self._condition = threading.Condition()
        self._count = 0
        self._latest = None
        self._offsets = []
        self._errors = 0
        self._fatal = None
        self._started_at = now_iso()
        self._finished_at = None
        self._start_mono = time.monotonic()

    def run(self):
        try:
            os.makedirs(os.path.dirname(self.samples_path), exist_ok=True)
            with open(self.samples_path, "w", encoding="utf-8") as fh:
                next_at = self._start_mono
                while not self._stop_event.is_set():
                    delay = next_at - time.monotonic()
                    if delay > 0 and self._stop_event.wait(delay):
                        break
                    if self._stop_event.is_set():
                        break
                    sample_start_wall = time.time()
                    sample_start_mono = time.monotonic()
                    try:
                        sample = collect_sample(self.api)
                    except Exception as exc:
                        sample = {"errors": ["sample failed: %s" % type(exc).__name__],
                                  "worker_pods": [], "gateway_pods": [],
                                  "deployment": {}, "hpa": {"present": False},
                                  "endpoint_slices": [], "worker_metrics": [],
                                  "gateway_metrics": None, "fetch_duration_ms": 0.0}
                    sample["timestamp"] = now_iso(sample_start_wall)
                    sample["offset_ms"] = round((sample_start_mono - self._start_mono) * 1000.0, 3)
                    sample["sample_duration_ms"] = round((time.monotonic() - sample_start_mono) * 1000.0, 3)
                    fh.write(json.dumps(sample, ensure_ascii=False, separators=(",", ":")) + "\n")
                    fh.flush()
                    with self._condition:
                        self._count += 1
                        self._latest = sample
                        self._offsets.append(sample["offset_ms"])
                        if sample.get("errors"):
                            self._errors += 1
                        self._condition.notify_all()
                    next_at += self.interval_s
                    if next_at < time.monotonic():
                        next_at = time.monotonic()
        except Exception as exc:
            with self._condition:
                self._fatal = "%s: %s" % (type(exc).__name__, exc)
                self._condition.notify_all()
        finally:
            with self._condition:
                self._finished_at = now_iso()
                count = self._count
                offsets = list(self._offsets)
                errors = self._errors
                fatal = self._fatal
                started = self._started_at
                finished = self._finished_at
            intervals = [round(offsets[index] - offsets[index - 1], 3) for index in range(1, len(offsets))]
            summary = {
                "schema_version": 1,
                "target_interval_s": self.interval_s,
                "started_at": started,
                "finished_at": finished,
                "sample_count": count,
                "error_samples": errors,
                "fatal": fatal,
                "actual_interval_ms": f3load.timing_stats_ms(intervals),
                "samples_file": self.samples_path,
            }
            try:
                write_json(self.summary_path, summary)
            except Exception:
                pass

    def wait_for_count(self, count: int, timeout_s: float) -> None:
        deadline = time.monotonic() + timeout_s
        with self._condition:
            while self._count < count:
                if self._fatal is not None:
                    raise RuntimeError("sampler failed: %s" % self._fatal)
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise RuntimeError("timed out waiting for %d samples (got %d)" % (count, self._count))
                self._condition.wait(min(remaining, 0.5))

    def count(self) -> int:
        with self._condition:
            return self._count

    def latest(self):
        with self._condition:
            return self._latest

    def fatal(self):
        with self._condition:
            return self._fatal

    def stop(self) -> None:
        self._stop_event.set()
        if self.is_alive():
            self.join(timeout=10)


def wait_http(url: str, timeout_s: float, opener=None) -> None:
    deadline = time.monotonic() + timeout_s
    if opener is None:
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    last_error = None
    while time.monotonic() < deadline:
        try:
            request = urllib.request.Request(url, headers={"Accept": "*/*"})
            with opener.open(request, timeout=2.0) as response:
                if response.status == 200:
                    return
                last_error = "status %s" % response.status
        except Exception as exc:
            last_error = type(exc).__name__
        time.sleep(0.2)
    raise RuntimeError("timed out waiting for %s (%s)" % (url, last_error))


def ensure_port_free(port: int) -> None:
    with socket.socket() as sock:
        # Go 的 TCP Listener 使用 SO_REUSEADDR；预检也必须允许 TIME_WAIT，
        # 但仍会拒绝真正处于 LISTEN 的同端口进程。
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            sock.bind(("127.0.0.1", port))
        except OSError as exc:
            raise RuntimeError("127.0.0.1:%d is not free: %s" % (port, exc)) from exc


def start_process(args, log_path: str):
    os.makedirs(os.path.dirname(log_path), exist_ok=True)
    log_file = open(log_path, "w", encoding="utf-8")
    process = subprocess.Popen(args, stdout=log_file, stderr=subprocess.STDOUT, text=True)
    return process, log_file


def stop_process(process, log_file) -> None:
    if process is not None and process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=5)
    if log_file is not None:
        try:
            log_file.close()
        except Exception:
            pass


def ensure_fresh_group_dir(out_dir: str) -> None:
    os.makedirs(out_dir, exist_ok=True)
    for relative in ("metadata.json", "requests/summary.json", "metrics/observer-summary.json"):
        if os.path.exists(os.path.join(out_dir, relative)):
            raise FileExistsError("refusing to overwrite existing %s in %s" % (relative, out_dir))
    for sub in ("requests", "metrics", "snapshots", "logs", "events", "probe", "post-scale"):
        os.makedirs(os.path.join(out_dir, sub), exist_ok=True)


def probe_unary(gateway_url: str, api_key: str, prompt: str, model: str, max_tokens: int,
                out_path: str, label: str) -> dict:
    body = f3load.build_request_json(model, prompt, max_tokens, stream=False)
    started = time.monotonic()
    result = f3load.post_completion(gateway_url, api_key, body, 35.0, prompt, stream=False)
    result["elapsed_ms"] = round((time.monotonic() - started) * 1000.0, 3)
    result["timestamp"] = now_iso()
    result["label"] = label
    write_json(out_path, result)
    return result


def post_scale_check(gateway_url: str, api_key: str, prompt: str, model: str, max_tokens: int,
                     out_dir: str) -> dict:
    directory = os.path.join(out_dir, "post-scale")
    os.makedirs(directory, exist_ok=True)
    unary = probe_unary(gateway_url, api_key, prompt, model, max_tokens,
                        os.path.join(directory, "unary.json"), "post_scale_unary")
    stream_body = f3load.build_request_json(model, prompt, max_tokens, stream=True)
    started = time.monotonic()
    stream_result = f3load.post_completion(gateway_url, api_key, stream_body, 35.0, prompt, stream=True)
    stream_result["elapsed_ms"] = round((time.monotonic() - started) * 1000.0, 3)
    stream_result["timestamp"] = now_iso()
    stream_result["label"] = "post_scale_stream"
    write_json(os.path.join(directory, "stream.json"), stream_result)
    summary = {
        "unary_passed": bool(unary.get("valid_business")),
        "stream_passed": bool(stream_result.get("valid_business")),
        "unary": {key: unary.get(key) for key in ("status", "outcome", "finish_reason", "echo_match", "client_error_type")},
        "stream": stream_result.get("stream"),
    }
    write_json(os.path.join(directory, "summary.json"), summary)
    return {"unary": unary, "stream": stream_result, "summary": summary}


def collect_state(api: KubeAPI) -> dict:
    return {
        "timestamp": now_iso(),
        "deployment": get_deployment_summary(api),
        "hpa": get_hpa_summary(api),
        "worker_pods": list_worker_pods(api),
        "gateway_pods": list_gateway_pods(api),
    }


def ready_worker_count(worker_pods: list) -> int:
    return sum(1 for pod in worker_pods if pod.get("ready"))


def wait_initial_state(api: KubeAPI, hpa_expected: str, timeout_s: float) -> dict:
    deadline = time.monotonic() + timeout_s
    last = None
    while time.monotonic() < deadline:
        try:
            state = collect_state(api)
            last = state
            deployment = state["deployment"]
            hpa = state["hpa"]
            ready_workers = ready_worker_count(state["worker_pods"])
            base_ok = (deployment.get("desired") == 1
                       and deployment.get("status_replicas") == 1
                       and deployment.get("ready_replicas") == 1
                       and deployment.get("available_replicas") == 1
                       and ready_workers == 1
                       and len(state["worker_pods"]) == 1)
            if hpa_expected == "absent":
                if base_ok and not hpa.get("present"):
                    return state
            else:
                conditions = {item.get("type"): item for item in hpa.get("conditions") or []}
                active_ok = conditions.get("ScalingActive", {}).get("status") == "True"
                able_ok = conditions.get("AbleToScale", {}).get("status") == "True"
                average = hpa_average_value(hpa)
                if (base_ok and hpa.get("present")
                        and hpa.get("current_replicas") == 1
                        and hpa.get("desired_replicas") == 1
                        and active_ok and able_ok
                        and average is not None and abs(average) < 1e-9):
                    return state
        except Exception as exc:
            last = {"error": "%s: %s" % (type(exc).__name__, exc)}
        time.sleep(1.0)
    raise RuntimeError("initial state not ready within %.0fs: %s" % (timeout_s, json.dumps(last, ensure_ascii=False)[:1500]))


def sample_metrics_zero(sample: dict | None) -> tuple[bool, dict]:
    if not sample:
        return False, {"gateway_zero": False, "worker_zero": False}
    gateway = sample.get("gateway_metrics") or {}
    gateway_ok = bool(gateway.get("ok"))
    gateway_zero = gateway_ok and gateway.get("queue_depth") == 0 and gateway.get("inflight") == 0
    worker_metrics = sample.get("worker_metrics") or []
    worker_zero = bool(worker_metrics) and all(
        metric.get("ok") and metric.get("active_requests") == 0 for metric in worker_metrics
    )
    return bool(gateway_zero and worker_zero), {"gateway_zero": bool(gateway_zero), "worker_zero": bool(worker_zero)}


def wait_metrics_zero(sampler: Sampler, after_iso: str, timeout_s: float) -> dict:
    deadline = time.monotonic() + timeout_s
    zero_count = 0
    last_offset = None
    while time.monotonic() < deadline:
        if sampler.fatal() is not None:
            raise RuntimeError("sampler failed: %s" % sampler.fatal())
        sample = sampler.latest()
        if sample and sample.get("timestamp", "") > after_iso:
            is_zero, detail = sample_metrics_zero(sample)
            if is_zero:
                if last_offset != sample.get("offset_ms"):
                    zero_count += 1
                    last_offset = sample.get("offset_ms")
                if zero_count >= 2:
                    return sample
            else:
                zero_count = 0
                last_offset = None
        time.sleep(0.2)
    raise RuntimeError("metrics did not stay zero within %.0fs after %s" % (timeout_s, after_iso))


def capture_logs(api: KubeAPI, out_dir: str, label: str, worker_pods: list, gateway_pods: list) -> list:
    errors = []
    directory = os.path.join(out_dir, "logs", label)
    os.makedirs(directory, exist_ok=True)
    for pod in worker_pods:
        try:
            text = api.get_text(pod_log_path(pod["name"], "worker"))
            write_text(os.path.join(directory, "worker-%s.log" % pod["name"]), text)
        except Exception as exc:
            errors.append("worker log %s: %s" % (pod.get("name"), type(exc).__name__))
    for pod in gateway_pods:
        try:
            text = api.get_text(pod_log_path(pod["name"], "gateway"))
            write_text(os.path.join(directory, "gateway-%s.log" % pod["name"]), text)
        except Exception as exc:
            errors.append("gateway log %s: %s" % (pod.get("name"), type(exc).__name__))
    return errors


def capture_snapshot(api: KubeAPI, out_dir: str, label: str, include_logs: bool,
                     include_platform: bool) -> None:
    snap_dir = os.path.join(out_dir, "snapshots", label)
    raw_dir = os.path.join(snap_dir, "raw")
    os.makedirs(raw_dir, exist_ok=True)
    errors = []
    try:
        sample = collect_sample(api)
        sample["label"] = label
        sample["captured_at"] = now_iso()
        write_json(os.path.join(snap_dir, "snapshot.json"), sample)
    except Exception as exc:
        sample = None
        errors.append("snapshot sample: %s" % type(exc).__name__)
    try:
        write_json(os.path.join(raw_dir, "pods-worker.json"), api.get_json(PODS_WORKER_PATH))
        write_json(os.path.join(raw_dir, "pods-gateway.json"), api.get_json(PODS_GATEWAY_PATH))
        write_json(os.path.join(raw_dir, "deployment.json"), api.get_json(DEPLOYMENT_PATH))
        present, hpa_raw = api.try_get_json(HPA_PATH)
        write_json(os.path.join(raw_dir, "hpa.json"), hpa_raw if present else {"present": False})
        write_json(os.path.join(raw_dir, "endpointslices.json"), api.get_json(ENDPOINTSLICES_PATH))
        write_json(os.path.join(raw_dir, "events.json"), api.get_json(EVENTS_PATH))
    except Exception as exc:
        errors.append("snapshot raw k8s: %s" % type(exc).__name__)
    worker_pods = (sample or {}).get("worker_pods") or []
    gateway_pods = (sample or {}).get("gateway_pods") or []
    for pod in worker_pods:
        try:
            text = api.get_text(worker_metrics_path(pod["name"]))
            write_text(os.path.join(raw_dir, "worker-metrics-%s.txt" % pod["name"]), text)
        except Exception as exc:
            errors.append("worker raw metrics %s: %s" % (pod.get("name"), type(exc).__name__))
    for pod in gateway_pods:
        try:
            text = api.get_text(gateway_metrics_path(pod["name"]))
            write_text(os.path.join(raw_dir, "gateway-metrics-%s.txt" % pod["name"]), text)
        except Exception as exc:
            errors.append("gateway raw metrics %s: %s" % (pod.get("name"), type(exc).__name__))
    if include_logs:
        errors.extend(capture_logs(api, out_dir, label, worker_pods, gateway_pods))
    events = None
    try:
        events = api.get_json(EVENTS_PATH)
        write_json(os.path.join(out_dir, "events", "%s.json" % label), events)
        if include_platform:
            items = (events.get("items") or []) if isinstance(events, dict) else []
            hpa_events = [item for item in items if isinstance(item, dict)
                          and (item.get("involvedObject") or {}).get("kind") == "HorizontalPodAutoscaler"
                          and (item.get("involvedObject") or {}).get("name") == HPA_NAME]
            write_json(os.path.join(raw_dir, "hpa-events.json"), hpa_events)
    except Exception as exc:
        errors.append("snapshot events: %s" % type(exc).__name__)
    if include_platform:
        try:
            text = api.get_text(custom_metrics_path())
            write_text(os.path.join(raw_dir, "custom-metrics.json"), text)
        except Exception as exc:
            errors.append("custom metrics: %s" % type(exc).__name__)
        try:
            text = api.get_text(prom_query_path("mock_worker_active_requests"))
            write_text(os.path.join(raw_dir, "prometheus-active.json"), text)
        except Exception as exc:
            errors.append("prometheus active query: %s" % type(exc).__name__)
        try:
            text = api.get_text(prom_targets_path())
            write_text(os.path.join(raw_dir, "prometheus-targets.json"), text)
        except Exception as exc:
            errors.append("prometheus targets: %s" % type(exc).__name__)
        for version in ("v1beta1", "v1beta2"):
            try:
                text = api.get_text("/apis/apiregistration.k8s.io/v1/apiservices/%s.custom.metrics.k8s.io" % version)
                write_text(os.path.join(raw_dir, "apiservice-%s.json" % version), text)
            except Exception as exc:
                errors.append("apiservice %s: %s" % (version, type(exc).__name__))
        try:
            text = api.get_text("/apis/monitoring.coreos.com/v1/namespaces/%s/servicemonitors/mock-llm-worker" % MONITORING)
            write_text(os.path.join(raw_dir, "servicemonitor.json"), text)
        except Exception as exc:
            errors.append("servicemonitor: %s" % type(exc).__name__)
    if errors:
        write_json(os.path.join(snap_dir, "errors.json"), errors)


def wait_for_scale_down(api: KubeAPI, out_dir: str, schedule_end_wall: float,
                        max_wait_s: float) -> dict:
    deadline = schedule_end_wall + max_wait_s
    path = os.path.join(out_dir, "scale-wait.jsonl")
    with open(path, "w", encoding="utf-8") as fh:
        while time.monotonic() < deadline:
            state = collect_state(api)
            deployment = state["deployment"]
            hpa = state["hpa"]
            ready_workers = ready_worker_count(state["worker_pods"])
            line = {
                "timestamp": state["timestamp"],
                "deployment": deployment,
                "hpa": hpa,
                "worker_pods": [{"name": pod.get("name"), "uid": pod.get("uid"),
                                 "ready": pod.get("ready"),
                                 "deletion_timestamp": pod.get("deletion_timestamp")}
                                for pod in state["worker_pods"]],
                "ready_worker_count": ready_workers,
            }
            fh.write(json.dumps(line, ensure_ascii=False, separators=(",", ":")) + "\n")
            fh.flush()
            if (hpa.get("present") and hpa.get("current_replicas") == 1
                    and hpa.get("desired_replicas") == 1
                    and deployment.get("desired") == 1
                    and deployment.get("status_replicas") == 1
                    and deployment.get("ready_replicas") == 1
                    and deployment.get("available_replicas") == 1
                    and ready_workers == 1
                    and len(state["worker_pods"]) == 1):
                return state
            time.sleep(2.0)
    raise RuntimeError("HPA did not scale down to one Worker within %.0fs of schedule end" % max_wait_s)


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="F3 group runner (load + observation + drain/scale-down capture)")
    parser.add_argument("--group", required=True)
    parser.add_argument("--out-dir", required=True)
    parser.add_argument("--kubeconfig", default=os.path.expanduser("~/.kube/infergate-f1.kubeconfig"))
    parser.add_argument("--context", default="kind-infergate-f1")
    parser.add_argument("--gateway-port", type=int, default=18080)
    parser.add_argument("--proxy-port", type=int, default=18081)
    parser.add_argument("--duration", type=float, default=f3load.DEFAULT_DURATION_S)
    parser.add_argument("--rps", type=float, default=f3load.DEFAULT_RPS)
    parser.add_argument("--sample-interval", type=float, default=1.0)
    parser.add_argument("--hpa", choices=("absent", "present"), required=True)
    parser.add_argument("--probe", action="store_true", default=True)
    parser.add_argument("--no-probe", dest="probe", action="store_false")
    parser.add_argument("--post-scale-check", action="store_true")
    parser.add_argument("--initial-timeout", type=float, default=240.0)
    parser.add_argument("--drain-timeout", type=float, default=60.0)
    parser.add_argument("--scale-wait-seconds", type=float, default=600.0)
    parser.add_argument("--api-key", default=os.environ.get("F3_API_KEY", ""))
    parser.add_argument("--git-root", default=os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..")))
    return parser


def main() -> int:
    parser = build_arg_parser()
    args = parser.parse_args()
    if not args.api_key:
        print("F3_API_KEY or --api-key is required (never written to outputs)", file=sys.stderr)
        return 2
    if args.sample_interval <= 0 or args.duration <= 0 or args.rps <= 0:
        print("duration, rps and sample interval must be positive", file=sys.stderr)
        return 2
    try:
        ensure_fresh_group_dir(args.out_dir)
    except Exception as exc:
        print("output directory check failed: %s" % exc, file=sys.stderr)
        return 2
    gateway_url = "http://127.0.0.1:%d" % args.gateway_port
    proxy_url = "http://127.0.0.1:%d" % args.proxy_port
    prompt = f3load.build_prompt(f3load.DEFAULT_PROMPT_BYTES)
    api_key = args.api_key
    proxy_process = proxy_log = None
    forward_process = forward_log = None
    sampler = None
    metadata = {
        "schema_version": 1,
        "group": args.group,
        "started_at": now_iso(),
        "git_head": None,
        "kubeconfig": args.kubeconfig,
        "context": args.context,
        "namespace": NAMESPACE,
        "gateway_port": args.gateway_port,
        "proxy_port": args.proxy_port,
        "hpa_expected": args.hpa,
        "duration_s": args.duration,
        "rps": args.rps,
        "sample_interval_s": args.sample_interval,
        "outcomes": None,
        "error": None,
    }
    try:
        metadata["git_head"] = subprocess.check_output(
            ["git", "-C", args.git_root, "rev-parse", "HEAD"], text=True).strip()
    except Exception:
        pass
    try:
        ensure_port_free(args.gateway_port)
        ensure_port_free(args.proxy_port)
        proxy_process, proxy_log = start_process(
            ["kubectl", "--kubeconfig", args.kubeconfig, "--context", args.context,
             "proxy", "--address=127.0.0.1", "--port", str(args.proxy_port)],
            os.path.join(args.out_dir, "kubectl-proxy.log"))
        wait_http(proxy_url + "/api/v1/namespaces/%s" % NAMESPACE, 30.0)
        api = KubeAPI(proxy_url)
        forward_process, forward_log = start_process(
            ["kubectl", "--kubeconfig", args.kubeconfig, "--context", args.context,
             "-n", NAMESPACE, "port-forward", "--address", "127.0.0.1",
             "svc/infergate-gateway", "%d:8080" % args.gateway_port],
            os.path.join(args.out_dir, "kubectl-port-forward.log"))
        wait_http(gateway_url + "/healthz", 30.0)
        initial_state = wait_initial_state(api, args.hpa, args.initial_timeout)
        write_json(os.path.join(args.out_dir, "initial-state.json"), initial_state)
        gateway_pods_initial = initial_state["gateway_pods"]
        gateway_pod = next((pod for pod in gateway_pods_initial if pod.get("ready")),
                           gateway_pods_initial[0] if gateway_pods_initial else None)
        if gateway_pod is None:
            raise RuntimeError("no Gateway pod found")
        metadata["gateway_pod_initial"] = gateway_pod
        sampler = Sampler(api, os.path.join(args.out_dir, "metrics", "observer-samples.jsonl"),
                          os.path.join(args.out_dir, "metrics", "observer-summary.json"),
                          args.sample_interval)
        sampler.start()
        sampler.wait_for_count(3, 30.0)
        if args.probe:
            probe = probe_unary(gateway_url, api_key, prompt, f3load.DEFAULT_MODEL,
                                f3load.DEFAULT_MAX_TOKENS,
                                os.path.join(args.out_dir, "probe", "probe.json"), "probe")
            if not probe.get("valid_business"):
                raise RuntimeError("initial probe was not a valid business response: %s" % probe.get("outcome"))
            write_json(os.path.join(args.out_dir, "probe", "summary.json"), probe)
            wait_metrics_zero(sampler, probe.get("timestamp") or now_iso(), args.drain_timeout)
        sampler.wait_for_count(sampler.count() + 2, 20.0)
        capture_snapshot(api, args.out_dir, "baseline", include_logs=False, include_platform=True)
        requests_dir = os.path.join(args.out_dir, "requests")
        load_stdout = open(os.path.join(requests_dir, "load.stdout.log"), "w", encoding="utf-8")
        load_stderr = open(os.path.join(requests_dir, "load.stderr.log"), "w", encoding="utf-8")
        metrics_url = (proxy_url + "/api/v1/namespaces/%s/pods/%s:9092/proxy/metrics" %
                       (NAMESPACE, gateway_pod["name"]))
        load_env = os.environ.copy()
        load_env["F3_API_KEY"] = api_key
        load_cmd = [sys.executable, os.path.join(os.path.dirname(os.path.abspath(__file__)), "f3load.py"),
                    "--gateway-url", gateway_url,
                    "--gateway-metrics-url", metrics_url,
                    "--model", f3load.DEFAULT_MODEL,
                    "--prompt-bytes", str(f3load.DEFAULT_PROMPT_BYTES),
                    "--max-tokens", str(f3load.DEFAULT_MAX_TOKENS),
                    "--rps", str(args.rps),
                    "--duration", str(args.duration),
                    "--max-inflight", str(f3load.DEFAULT_MAX_INFLIGHT),
                    "--request-timeout", str(f3load.DEFAULT_REQUEST_TIMEOUT_S),
                    "--late-tolerance-ms", str(f3load.DEFAULT_LATE_TOLERANCE_MS),
                    "--out-dir", requests_dir]
        try:
            load_process = subprocess.run(load_cmd, env=load_env, cwd=args.git_root,
                                         stdout=load_stdout, stderr=load_stderr,
                                         timeout=args.duration + 180.0, check=False)
        finally:
            load_stdout.close()
            load_stderr.close()
        if load_process.returncode != 0:
            raise RuntimeError("load tool exited %d" % load_process.returncode)
        load_summary = read_json(os.path.join(requests_dir, "summary.json"))
        metadata["outcomes"] = load_summary.get("outcomes")
        metadata["load_summary"] = os.path.join(requests_dir, "summary.json")
        load_exit_iso = now_iso()
        metadata["load_completed_at"] = load_exit_iso
        capture_snapshot(api, args.out_dir, "post-load", include_logs=True, include_platform=False)
        wait_metrics_zero(sampler, load_exit_iso, args.drain_timeout)
        capture_snapshot(api, args.out_dir, "post-drain", include_logs=True, include_platform=False)
        if args.hpa == "present":
            schedule_end_wall = datetime.datetime.fromisoformat(
                load_summary["config"]["schedule_started_at"].replace("Z", "+00:00")).timestamp() + args.duration
            state = wait_for_scale_down(api, args.out_dir, schedule_end_wall, args.scale_wait_seconds)
            write_json(os.path.join(args.out_dir, "scale-down-final-state.json"), state)
            capture_snapshot(api, args.out_dir, "final", include_logs=True, include_platform=True)
        else:
            time.sleep(2.0)
            capture_snapshot(api, args.out_dir, "final", include_logs=True, include_platform=True)
        sampler.stop()
        if args.post_scale_check:
            if args.hpa != "present":
                raise RuntimeError("--post-scale-check requires --hpa present")
            post_scale_result = post_scale_check(gateway_url, api_key, prompt,
                                                 f3load.DEFAULT_MODEL, f3load.DEFAULT_MAX_TOKENS,
                                                 args.out_dir)
            metadata["post_scale"] = {
                "unary_passed": post_scale_result["summary"]["unary_passed"],
                "stream_passed": post_scale_result["summary"]["stream_passed"],
            }
            if not (post_scale_result["summary"]["unary_passed"] and
                    post_scale_result["summary"]["stream_passed"]):
                raise RuntimeError("post-scale Unary/SSE check failed")
        final_state = collect_state(api)
        write_json(os.path.join(args.out_dir, "final-state.json"), final_state)
        gateway_pods_final = final_state["gateway_pods"]
        gateway_pod_final = next((pod for pod in gateway_pods_final if pod.get("ready")),
                                 gateway_pods_final[0] if gateway_pods_final else None)
        metadata["gateway_pod_final"] = gateway_pod_final
        if gateway_pod_final is None or gateway_pod_final.get("uid") != gateway_pod.get("uid") or gateway_pod_final.get("restart_count") != gateway_pod.get("restart_count"):
            raise RuntimeError("Gateway pod identity/restart changed during run")
        metadata["status"] = "success"
        print(json.dumps({"group": args.group, "status": "success", "outcomes": metadata.get("outcomes"),
                          "load_summary": metadata.get("load_summary")}, ensure_ascii=False))
        return 0
    except Exception as exc:
        metadata["status"] = "failed"
        metadata["error"] = "%s: %s" % (type(exc).__name__, exc)
        print("F3 run failed: %s" % metadata["error"], file=sys.stderr)
        return 1
    finally:
        if sampler is not None:
            try:
                sampler.stop()
            except Exception:
                pass
        stop_process(forward_process, forward_log)
        stop_process(proxy_process, proxy_log)
        metadata["finished_at"] = now_iso()
        try:
            write_json(os.path.join(args.out_dir, "metadata.json"), metadata)
        except Exception as exc:
            print("failed to write metadata: %s" % exc, file=sys.stderr)


if __name__ == "__main__":
    sys.exit(main())
