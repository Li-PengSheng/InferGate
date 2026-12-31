#!/usr/bin/env python3
"""F3 离线分析：窗口统计、每 Pod 完成量、HPA/缩容时间线与守恒核对。

只读取 run_group/f3load 产出的原始 JSON/JSONL 与指标文本，不修改原始数据。
所有采样观察时间与对象/事件真实时间分别保留；队列 P95 为 histogram bucket 上界估算。
"""
from __future__ import annotations

import argparse
import glob
import json
import math
import os
import sys
from collections import Counter

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import f3load


def parse_iso(value: str) -> float:
    import datetime
    return datetime.datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()


def read_jsonl(path: str):
    items = []
    with open(path, encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if line:
                items.append(json.loads(line))
    return items


def read_json(path: str):
    with open(path, encoding="utf-8") as fh:
        return json.load(fh)


def round_ms(value: float) -> float:
    return round(float(value), 3)


def annotate_samples(samples: list, load_start_epoch: float) -> list:
    for sample in samples:
        sample["load_offset_ms"] = round_ms((parse_iso(sample["timestamp"]) - load_start_epoch) * 1000.0)
    samples.sort(key=lambda item: item.get("load_offset_ms", 0.0))
    return samples


def condition_map(hpa: dict) -> dict:
    return {item.get("type"): item for item in (hpa.get("conditions") or []) if isinstance(item, dict)}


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


def numeric_summary(values: list) -> dict:
    if not values:
        return {"count": 0, "min": None, "mean": None, "p50": None, "max": None}
    return {
        "count": len(values),
        "min": round(min(values), 6),
        "mean": round(sum(values) / len(values), 6),
        "p50": round(f3load.nearest_rank_percentile(values, 50), 6),
        "max": round(max(values), 6),
    }


def build_pod_series(samples: list, load_start_epoch: float) -> dict:
    """按 Pod UID 汇总生命周期、active、execution/rejected 计数增量。"""
    pods = {}

    def ensure(uid: str, name: str | None = None) -> dict:
        entry = pods.get(uid)
        if entry is None:
            entry = {
                "uid": uid, "name": name, "creation_timestamp": None,
                "creation_epoch": None, "ip": None, "deletion_timestamp": None,
                "ready_last_transition_time": None, "first_seen_offset_ms": None,
                "last_seen_offset_ms": None, "ready_first_observed_offset_ms": None,
                "endpoint_slice_ready": None, "points": [], "restart_counts": set(),
                "baseline_execution": {}, "baseline_rejected": {},
                "baseline_missing": False, "execution_totals": {},
                "rejected_totals": {}, "success_cumulative_at": {},
                "first_active_offset_ms": None, "first_active_timestamp": None,
                "first_success_offset_ms": None, "first_success_timestamp": None,
                "active_peak": 0.0, "counter_reset_observed": False,
                "first_observed_unary_ok": None,
            }
            pods[uid] = entry
        if name and not entry.get("name"):
            entry["name"] = name
        return entry

    for sample in samples:
        offset = sample.get("load_offset_ms", 0.0)
        for pod in sample.get("worker_pods") or []:
            uid = pod.get("uid")
            if not uid:
                continue
            entry = ensure(uid, pod.get("name"))
            if entry["creation_timestamp"] is None:
                entry["creation_timestamp"] = pod.get("creation_timestamp")
            if entry["ip"] is None:
                entry["ip"] = pod.get("ip")
            if pod.get("deletion_timestamp"):
                entry["deletion_timestamp"] = pod.get("deletion_timestamp")
            if entry["ready_last_transition_time"] is None and pod.get("ready_last_transition_time"):
                entry["ready_last_transition_time"] = pod.get("ready_last_transition_time")
            if pod.get("ready") and entry["ready_first_observed_offset_ms"] is None:
                entry["ready_first_observed_offset_ms"] = offset
            if pod.get("restart_count") is not None:
                entry["restart_counts"].add(pod.get("restart_count"))
            if entry["first_seen_offset_ms"] is None or offset < entry["first_seen_offset_ms"]:
                entry["first_seen_offset_ms"] = offset
            if entry["last_seen_offset_ms"] is None or offset > entry["last_seen_offset_ms"]:
                entry["last_seen_offset_ms"] = offset
        for metric in sample.get("worker_metrics") or []:
            uid = metric.get("uid")
            if not uid:
                continue
            entry = ensure(uid, metric.get("name"))
            if not metric.get("ok"):
                continue
            entry["points"].append({
                "offset_ms": offset,
                "timestamp": sample.get("timestamp"),
                "active": metric.get("active_requests"),
                "mock_active": metric.get("mock_active_requests"),
                "execution_counts": dict(metric.get("execution_counts") or {}),
                "rejected_counts": dict(metric.get("rejected_counts") or {}),
            })
    for sample in samples:
        offset = sample.get("load_offset_ms", 0.0)
        for endpoint_slice in sample.get("endpoint_slices") or []:
            for endpoint in endpoint_slice.get("endpoints") or []:
                uid = endpoint.get("target_uid")
                if not uid or uid not in pods:
                    continue
                if endpoint.get("ready") is True and pods[uid]["endpoint_slice_ready"] is None:
                    pods[uid]["endpoint_slice_ready"] = {
                        "offset_ms": offset, "timestamp": sample.get("timestamp"),
                        "addresses": endpoint.get("addresses") or [],
                        "slice": endpoint_slice.get("name"),
                    }
    for uid, entry in pods.items():
        if entry["creation_timestamp"]:
            try:
                entry["creation_epoch"] = parse_iso(entry["creation_timestamp"])
            except Exception:
                entry["creation_epoch"] = None
        points = sorted(entry["points"], key=lambda item: item["offset_ms"])
        pre_points = [point for point in points if point["offset_ms"] <= 0]
        created_after_start = (entry["creation_epoch"] is not None
                               and entry["creation_epoch"] > load_start_epoch)
        if pre_points:
            entry["baseline_execution"] = dict(pre_points[-1]["execution_counts"])
            entry["baseline_rejected"] = dict(pre_points[-1]["rejected_counts"])
        elif created_after_start:
            entry["baseline_execution"] = {}
            entry["baseline_rejected"] = {}
        else:
            entry["baseline_missing"] = True
        prev_execution = dict(entry["baseline_execution"])
        prev_rejected = dict(entry["baseline_rejected"])
        execution_totals = {}
        rejected_totals = {}
        cumulative_success = 0.0
        first_post_start = True
        for point in points:
            if point["offset_ms"] <= 0:
                continue
            if first_post_start:
                entry["first_observed_unary_ok"] = point["execution_counts"].get("unary|ok", 0.0)
                first_post_start = False
            for key in set(prev_execution) | set(point["execution_counts"]):
                current = float(point["execution_counts"].get(key, 0.0))
                previous = float(prev_execution.get(key, 0.0))
                if current < previous:
                    entry["counter_reset_observed"] = True
                delta = current - previous if current >= previous else current
                if delta > 0:
                    execution_totals[key] = execution_totals.get(key, 0.0) + delta
                if key == "unary|ok" and delta > 0:
                    cumulative_success += delta
            for key in set(prev_rejected) | set(point["rejected_counts"]):
                current = float(point["rejected_counts"].get(key, 0.0))
                previous = float(prev_rejected.get(key, 0.0))
                if current < previous:
                    entry["counter_reset_observed"] = True
                delta = current - previous if current >= previous else current
                if delta > 0:
                    rejected_totals[key] = rejected_totals.get(key, 0.0) + delta
            prev_execution = dict(point["execution_counts"])
            prev_rejected = dict(point["rejected_counts"])
            entry["success_cumulative_at"][point["offset_ms"]] = cumulative_success
            active = point.get("active")
            if active is not None:
                if active > 0 and entry["first_active_offset_ms"] is None:
                    entry["first_active_offset_ms"] = point["offset_ms"]
                    entry["first_active_timestamp"] = point["timestamp"]
                if active > entry["active_peak"]:
                    entry["active_peak"] = active
            if cumulative_success > 0 and entry["first_success_offset_ms"] is None:
                entry["first_success_offset_ms"] = point["offset_ms"]
                entry["first_success_timestamp"] = point["timestamp"]
        entry["execution_totals"] = execution_totals
        entry["rejected_totals"] = rejected_totals
        entry["success_completions"] = execution_totals.get("unary|ok", 0.0)
    return pods


def steady_sample_ok(sample: dict, pod_info: dict):
    deployment = sample.get("deployment") or {}
    if (deployment.get("desired") != 4 or deployment.get("ready_replicas") != 4
            or deployment.get("available_replicas") != 4):
        return False, []
    hpa = sample.get("hpa") or {}
    if (not hpa.get("present") or hpa.get("current_replicas") != 4
            or hpa.get("desired_replicas") != 4):
        return False, []
    conditions = condition_map(hpa)
    if (conditions.get("ScalingActive", {}).get("status") != "True"
            or conditions.get("AbleToScale", {}).get("status") != "True"):
        return False, []
    pods = sample.get("worker_pods") or []
    if len(pods) != 4 or not all(pod.get("ready") for pod in pods):
        return False, []
    uids = sorted(pod.get("uid") for pod in pods if pod.get("uid"))
    if len(set(uids)) != 4:
        return False, []
    gateway = sample.get("gateway_metrics") or {}
    if not gateway.get("ok") or gateway.get("queue_depth") != 0:
        return False, []
    offset = sample.get("load_offset_ms")
    for uid in uids:
        info = pod_info.get(uid)
        if not info:
            return False, []
        if info["success_cumulative_at"].get(offset, 0.0) <= 0:
            return False, []
    return True, uids


def find_steady_window(samples: list, pod_info: dict, duration_ms: float,
                       min_steady_window_ms: float = 60000.0) -> dict:
    """预注册判据：首次连续 10 个约 1s 采样满足四副本接流、queue=0、HPA 4 副本。"""
    run_start = None
    run_uids = None
    run_length = 0
    previous_offset = None
    previous_uids = None
    for sample in samples:
        offset = sample.get("load_offset_ms")
        if offset is None or offset < 0:
            continue
        if offset > duration_ms:
            break
        ok, uids = steady_sample_ok(sample, pod_info)
        if not ok:
            run_start = None
            run_uids = None
            run_length = 0
            previous_offset = None
            previous_uids = None
            continue
        restart = False
        if run_length > 0:
            if previous_offset is None or offset - previous_offset > 2000.0:
                restart = True
            if previous_uids is not None and uids != previous_uids:
                restart = True
        if restart:
            run_start = None
            run_uids = None
            run_length = 0
        if run_length == 0:
            run_start = offset
            run_uids = uids
        run_length += 1
        previous_offset = offset
        previous_uids = uids
        if run_length >= 10:
            window_ms = duration_ms - run_start
            return {
                "found": True,
                "start_offset_ms": run_start,
                "end_offset_ms": duration_ms,
                "window_ms": window_ms,
                "satisfied": window_ms >= min_steady_window_ms,
                "min_window_ms": min_steady_window_ms,
                "confirmation_samples": 10,
                "max_gap_ms": 2000.0,
                "confirmation_start_offset_ms": run_start,
                "confirmation_end_offset_ms": offset,
                "pod_uids": run_uids,
                "criteria": {
                    "deployment_desired_ready_available": 4,
                    "worker_ready_pods": 4,
                    "each_pod_has_unary_ok_completion_since_load_start": True,
                    "gateway_queue_depth": 0,
                    "hpa_current_desired": 4,
                    "hpa_conditions": ["ScalingActive=True", "AbleToScale=True"],
                    "consecutive_samples": 10,
                    "max_sample_gap_ms": 2000.0,
                    "stable_pod_set": True,
                },
            }
    return {
        "found": False,
        "start_offset_ms": None,
        "end_offset_ms": None,
        "window_ms": 0.0,
        "satisfied": False,
        "min_window_ms": min_steady_window_ms,
        "confirmation_samples": 10,
        "max_gap_ms": 2000.0,
        "pod_uids": [],
        "criteria": {"consecutive_samples": 10, "max_sample_gap_ms": 2000.0},
    }


def outcome_counts(records: list) -> tuple[dict, dict, dict]:
    outcomes = {name: 0 for name in f3load.OUTCOME_ORDER}
    statuses = Counter()
    codes = Counter()
    for record in records:
        outcome = record.get("outcome", f3load.OUTCOME_TRANSPORT_ERROR)
        outcomes[outcome] = outcomes.get(outcome, 0) + 1
        statuses[str(record.get("status", 0))] += 1
        code = record.get("error_code") or ""
        if code:
            codes[code] += 1
    return outcomes, dict(sorted(statuses.items())), dict(sorted(codes.items()))


def window_stats(records: list, unsent: list, start_ms: float, end_ms: float, label: str) -> dict:
    duration_ms = max(0.0, end_ms - start_ms)
    duration_s = duration_ms / 1000.0
    scheduled_records = [r for r in records if start_ms <= r["scheduled_offset_ms"] < end_ms]
    scheduled_unsent = [u for u in unsent if start_ms <= u["scheduled_offset_ms"] < end_ms]
    missed = sum(1 for item in scheduled_unsent if item.get("reason") == "missed")
    dropped = sum(1 for item in scheduled_unsent if item.get("reason") == "dropped")
    started = [r for r in records if start_ms <= r["actual_start_offset_ms"] < end_ms]
    outcomes, statuses, codes = outcome_counts(started)
    started_count = len(started)
    success_count = outcomes.get(f3load.OUTCOME_SUCCESS, 0)
    outcome_rates = {name: (round(count / started_count, 6) if started_count else None)
                     for name, count in outcomes.items()}
    success_rate = round(success_count / started_count, 6) if started_count else None
    failure_rate = round((started_count - success_count) / started_count, 6) if started_count else None
    latency_by_outcome = {}
    for name in f3load.OUTCOME_ORDER:
        values = [r["latency_ms"] for r in started if r.get("outcome") == name]
        if values:
            latency_by_outcome[name] = f3load.timing_stats_ms(values)
    success_latencies = [r["latency_ms"] for r in started if r.get("outcome") == f3load.OUTCOME_SUCCESS]
    completed_success = [r for r in records
                         if r.get("outcome") == f3load.OUTCOME_SUCCESS
                         and start_ms <= r["completed_offset_ms"] < end_ms]
    success_started_in_completed_after = [r for r in started
                                          if r.get("outcome") == f3load.OUTCOME_SUCCESS
                                          and r["completed_offset_ms"] >= end_ms]
    success_started_before_completed_in = [r for r in records
                                           if r.get("outcome") == f3load.OUTCOME_SUCCESS
                                           and r["actual_start_offset_ms"] < start_ms
                                           and start_ms <= r["completed_offset_ms"] < end_ms]
    completed_latencies = [r["latency_ms"] for r in completed_success]
    return {
        "label": label,
        "start_offset_ms": round_ms(start_ms),
        "end_offset_ms": round_ms(end_ms),
        "duration_ms": round_ms(duration_ms),
        "scheduled": {
            "planned": len(scheduled_records) + len(scheduled_unsent),
            "sent": len(scheduled_records),
            "missed": missed,
            "dropped": dropped,
            "conservation_ok": len(scheduled_records) + len(scheduled_unsent) == len(scheduled_records) + missed + dropped,
        },
        "started": {
            "count": started_count,
            "actual_send_rps": round(started_count / duration_s, 3) if duration_s > 0 else None,
            "outcomes": outcomes,
            "outcome_rates": outcome_rates,
            "success_rate": success_rate,
            "failure_rate": failure_rate,
            "http_429_rate": outcome_rates.get(f3load.OUTCOME_HTTP429),
            "http_504_rate": outcome_rates.get(f3load.OUTCOME_HTTP504),
            "http_status_counts": statuses,
            "error_code_counts": codes,
            "latency_ms_by_outcome": latency_by_outcome,
            "success_latency_ms": f3load.timing_stats_ms(success_latencies),
        },
        "completed": {
            "success_count": len(completed_success),
            "success_throughput_per_s": round(len(completed_success) / duration_s, 3) if duration_s > 0 else None,
            "success_latency_ms": f3load.timing_stats_ms(completed_latencies),
            "success_started_in_window_completed_after": len(success_started_in_completed_after),
            "success_started_before_window_completed_in": len(success_started_before_completed_in),
        },
    }


def gateway_from_file(path: str | None) -> dict | None:
    if not path or not os.path.exists(path):
        return None
    return f3load.parse_gateway_metrics_text(open(path, encoding="utf-8").read(), "mock-chat")


def le_value(text: str):
    if text in ("+Inf", "Inf", "inf"):
        return math.inf
    try:
        return float(text)
    except ValueError:
        return None


def p95_from_buckets(bucket_deltas: dict):
    """bucket_deltas 是从 Prometheus 累积 bucket 得到的增量，各 le 值仍是累积计数；
    P95 取首个累计样本数达到 rank 的 bucket 上界，不插值。"""
    values = []
    for le, count in bucket_deltas.items():
        numeric = le_value(le)
        if numeric is not None:
            values.append((numeric, le, float(count)))
    if not values:
        return None, None, False, []
    values.sort(key=lambda item: item[0])
    total = max(count for _, _, count in values)
    if total <= 0:
        return None, None, False, values
    rank = math.ceil(0.95 * total)
    for numeric, le, cumulative in values:
        if cumulative >= rank:
            return (None if math.isinf(numeric) else numeric), le, math.isinf(numeric), values
    return (None if math.isinf(values[-1][0]) else values[-1][0]), values[-1][1], math.isinf(values[-1][0]), values


def queue_histogram_delta(start_metrics: dict | None, end_metrics: dict | None) -> dict:
    result = {
        "samples": 0,
        "sum_seconds": 0.0,
        "p95_upper_bound_seconds": None,
        "p95_bucket": None,
        "exceeds_max_bucket": False,
        "bucket_bounds_seconds": [],
        "bucket_deltas": {},
        "outcome_counts": {},
        "outcome_sums": {},
        "anomalies": [],
    }
    if start_metrics is None or end_metrics is None:
        result["anomalies"].append("missing gateway boundary metrics")
        return result
    start_q = start_metrics.get("queue_wait") or {"buckets": {}, "counts": {}, "sums": {}}
    end_q = end_metrics.get("queue_wait") or {"buckets": {}, "counts": {}, "sums": {}}
    start_buckets = start_q.get("buckets") or {}
    end_buckets = end_q.get("buckets") or {}
    start_counts = start_q.get("counts") or {}
    end_counts = end_q.get("counts") or {}
    start_sums = start_q.get("sums") or {}
    end_sums = end_q.get("sums") or {}
    outcomes = sorted(set(start_counts) | set(end_counts))
    for outcome in outcomes:
        count_delta = float(end_counts.get(outcome, 0.0)) - float(start_counts.get(outcome, 0.0))
        sum_delta = float(end_sums.get(outcome, 0.0)) - float(start_sums.get(outcome, 0.0))
        if count_delta < 0:
            result["anomalies"].append("negative queue count delta for outcome %s" % outcome)
            count_delta = 0.0
        if sum_delta < 0:
            result["anomalies"].append("negative queue sum delta for outcome %s" % outcome)
            sum_delta = 0.0
        result["outcome_counts"][outcome] = count_delta
        result["outcome_sums"][outcome] = round(sum_delta, 6)
        result["samples"] += int(round(count_delta))
        result["sum_seconds"] += sum_delta
    all_les = set()
    for outcome in set(start_buckets) | set(end_buckets):
        all_les |= set(start_buckets.get(outcome, {})) | set(end_buckets.get(outcome, {}))
    for le in sorted(all_les, key=lambda item: (le_value(item) is None, le_value(item) if le_value(item) is not None else 0.0)):
        delta = 0.0
        for outcome in set(start_buckets) | set(end_buckets):
            current = float((end_buckets.get(outcome) or {}).get(le, 0.0))
            previous = float((start_buckets.get(outcome) or {}).get(le, 0.0))
            if current < previous:
                result["anomalies"].append("negative queue bucket delta for %s/%s" % (outcome, le))
                current = previous
            delta += current - previous
        result["bucket_deltas"][le] = delta
    numeric_bounds = sorted([le_value(le) for le in all_les if le_value(le) is not None and not math.isinf(le_value(le))])
    result["bucket_bounds_seconds"] = numeric_bounds
    bucket_total = result["bucket_deltas"].get("+Inf")
    if bucket_total is not None and abs(bucket_total - result["samples"]) > 0.5:
        result["anomalies"].append("+Inf bucket delta differs from queue count delta")
    p95, bucket, exceeds, _ = p95_from_buckets(result["bucket_deltas"])
    result["p95_upper_bound_seconds"] = p95
    result["p95_bucket"] = bucket
    result["exceeds_max_bucket"] = exceeds
    result["sum_seconds"] = round(result["sum_seconds"], 6)
    return result


def nearest_sample(samples: list, offset_ms: float):
    if not samples:
        return None
    return min(samples, key=lambda sample: abs(sample.get("load_offset_ms", 0.0) - offset_ms))


def window_peak(samples: list, start_ms: float, end_ms: float, target_interval_s: float | None) -> dict:
    selected = [s for s in samples if start_ms <= s.get("load_offset_ms", -1e18) < end_ms]
    offsets = [s.get("load_offset_ms") for s in selected if s.get("load_offset_ms") is not None]
    intervals = [round(offsets[i] - offsets[i - 1], 3) for i in range(1, len(offsets))]
    result = {
        "sample_count": len(selected),
        "target_interval_s": target_interval_s,
        "actual_interval_ms": f3load.timing_stats_ms(intervals),
        "gateway_metric_samples": 0,
        "worker_metric_samples": 0,
        "queue_depth_max": None,
        "inflight_max": None,
        "worker_active_sum_max": None,
    }
    for sample in selected:
        gateway = sample.get("gateway_metrics") or {}
        if gateway.get("ok"):
            result["gateway_metric_samples"] += 1
            for key, out_key in (("queue_depth", "queue_depth_max"), ("inflight", "inflight_max")):
                value = gateway.get(key)
                if value is not None:
                    result[out_key] = value if result[out_key] is None else max(result[out_key], value)
        metrics = sample.get("worker_metrics") or []
        active_values = [m.get("active_requests") for m in metrics if m.get("ok") and m.get("active_requests") is not None]
        if active_values:
            result["worker_metric_samples"] += 1
            total = sum(active_values)
            result["worker_active_sum_max"] = total if result["worker_active_sum_max"] is None else max(result["worker_active_sum_max"], total)
    return result


def zero_record(sample: dict | None, schedule_end_offset_ms: float) -> dict | None:
    if sample is None:
        return None
    offset = sample.get("load_offset_ms")
    return {
        "offset_ms": offset,
        "timestamp": sample.get("timestamp"),
        "time_from_schedule_end_s": round((offset - schedule_end_offset_ms) / 1000.0, 3) if offset is not None else None,
    }


def drain_times(samples: list, schedule_end_offset_ms: float, all_requests_completed_offset_ms: float) -> dict:
    def find_after(start_ms, predicate):
        for sample in samples:
            if sample.get("load_offset_ms", -1e18) < start_ms:
                continue
            if predicate(sample):
                return sample
        return None
    def gateway_ok_zero(sample, key):
        gateway = sample.get("gateway_metrics") or {}
        return bool(gateway.get("ok")) and gateway.get(key) == 0
    def worker_all_zero(sample):
        metrics = sample.get("worker_metrics") or []
        return bool(metrics) and all(m.get("ok") and m.get("active_requests") == 0 for m in metrics)
    queue_zero = find_after(schedule_end_offset_ms, lambda s: gateway_ok_zero(s, "queue_depth"))
    inflight_zero = find_after(schedule_end_offset_ms, lambda s: gateway_ok_zero(s, "inflight"))
    worker_zero = find_after(schedule_end_offset_ms, worker_all_zero)
    all_zero = find_after(all_requests_completed_offset_ms, lambda s: gateway_ok_zero(s, "queue_depth")
                          and gateway_ok_zero(s, "inflight") and worker_all_zero(s))
    return {
        "all_requests_completed_offset_ms": round_ms(all_requests_completed_offset_ms),
        "queue_depth_zero": zero_record(queue_zero, schedule_end_offset_ms),
        "gateway_inflight_zero": zero_record(inflight_zero, schedule_end_offset_ms),
        "worker_active_zero": zero_record(worker_zero, schedule_end_offset_ms),
        "all_zero_after_requests_completed": zero_record(all_zero, schedule_end_offset_ms),
        "observed_note": "zero times are first observer samples; sample time is an upper bound, not the exact event time",
    }


def hpa_observed_transitions(samples: list) -> list:
    transitions = []
    previous_key = None
    for sample in samples:
        deployment = sample.get("deployment") or {}
        hpa = sample.get("hpa") or {}
        conditions = tuple(sorted(
            (item.get("type"), item.get("status"), item.get("reason"))
            for item in hpa.get("conditions") or [] if isinstance(item, dict)
        ))
        average = hpa_average_value(hpa)
        pods = tuple(sorted((pod.get("name"), pod.get("uid"), bool(pod.get("ready")))
                            for pod in sample.get("worker_pods") or []))
        key = (
            bool(hpa.get("present")), hpa.get("current_replicas"), hpa.get("desired_replicas"),
            hpa.get("last_scale_time"), conditions, average,
            deployment.get("desired"), deployment.get("status_replicas"),
            deployment.get("ready_replicas"), deployment.get("available_replicas"), pods,
        )
        if key == previous_key:
            continue
        previous_key = key
        transitions.append({
            "timestamp": sample.get("timestamp"),
            "offset_ms": sample.get("load_offset_ms"),
            "hpa_present": bool(hpa.get("present")),
            "hpa_current_replicas": hpa.get("current_replicas"),
            "hpa_desired_replicas": hpa.get("desired_replicas"),
            "hpa_last_scale_time": hpa.get("last_scale_time"),
            "hpa_current_average": average,
            "hpa_conditions": [dict(item) for item in hpa.get("conditions") or []],
            "deployment": deployment,
            "worker_pods": [{"name": pod.get("name"), "uid": pod.get("uid"),
                              "ready": pod.get("ready"),
                              "creation_timestamp": pod.get("creation_timestamp"),
                              "deletion_timestamp": pod.get("deletion_timestamp")}
                             for pod in sample.get("worker_pods") or []],
        })
    return transitions


def gateway_pod_states(samples: list) -> list:
    states = []
    previous = None
    for sample in samples:
        for pod in sample.get("gateway_pods") or []:
            key = (pod.get("uid"), pod.get("restart_count"), pod.get("ready"))
            if key == previous:
                continue
            previous = key
            states.append({
                "timestamp": sample.get("timestamp"), "offset_ms": sample.get("load_offset_ms"),
                "name": pod.get("name"), "uid": pod.get("uid"),
                "ready": pod.get("ready"), "restart_count": pod.get("restart_count"),
            })
    return states


def gateway_instance_log_events(run_dir: str) -> list:
    events = {}
    for path in sorted(glob.glob(os.path.join(run_dir, "logs", "*", "gateway-*.log"))):
        try:
            text = open(path, encoding="utf-8").read()
        except OSError:
            continue
        for line in text.splitlines():
            brace = line.find("{")
            if brace < 0:
                continue
            try:
                record = json.loads(line[brace:])
            except Exception:
                continue
            if record.get("msg") != "worker instances reconciled from EndpointSlices":
                continue
            key = (record.get("time"), record.get("instances"), record.get("skipped_endpoints"))
            if key not in events:
                events[key] = {
                    "time": record.get("time"),
                    "instances": record.get("instances"),
                    "skipped_endpoints": record.get("skipped_endpoints"),
                    "namespace": record.get("namespace"),
                    "service": record.get("service"),
                    "source_file": os.path.relpath(path, run_dir),
                }
    return sorted(events.values(), key=lambda item: item.get("time") or "")


def load_events_file(run_dir: str) -> list:
    for relative in ("events/final.json", "events/post-load.json", "events/post-drain.json",
                     "snapshots/final/raw/events.json", "snapshots/post-drain/raw/events.json",
                     "snapshots/post-load/raw/events.json"):
        path = os.path.join(run_dir, relative)
        if os.path.exists(path):
            try:
                data = read_json(path)
                return data.get("items") or [] if isinstance(data, dict) else []
            except Exception:
                return []
    return []


def select_events(items: list, kind: str, name: str) -> list:
    selected = []
    for item in items:
        if not isinstance(item, dict):
            continue
        obj = item.get("involvedObject") or {}
        if obj.get("kind") != kind or obj.get("name") != name:
            continue
        selected.append({
            "reason": item.get("reason"),
            "message": item.get("message"),
            "type": item.get("type"),
            "count": item.get("count"),
            "firstTimestamp": item.get("firstTimestamp"),
            "lastTimestamp": item.get("lastTimestamp"),
            "eventTime": item.get("eventTime"),
            "creationTimestamp": (item.get("metadata") or {}).get("creationTimestamp"),
            "involvedObject": {"kind": obj.get("kind"), "name": obj.get("name")},
        })
    return selected


def steady_hpa_metrics(samples: list, steady: dict | None) -> dict:
    if not steady or not steady.get("found"):
        return {"available": False}
    start = steady["start_offset_ms"]
    end = steady["end_offset_ms"]
    selected = [s for s in samples if start <= s.get("load_offset_ms", -1e18) < end]
    hpa_values = []
    raw_active = []
    target = None
    for sample in selected:
        hpa = sample.get("hpa") or {}
        if hpa.get("present"):
            if hpa.get("target_average_value") is not None:
                target = hpa.get("target_average_value")
            value = hpa_average_value(hpa)
            if value is not None:
                hpa_values.append(value)
        metrics = [m for m in sample.get("worker_metrics") or [] if m.get("ok") and m.get("active_requests") is not None]
        if metrics:
            raw_active.append(sum(m["active_requests"] for m in metrics) / len(metrics))
    return {
        "available": True,
        "target_average_value": target,
        "hpa_current_average_values": numeric_summary(hpa_values),
        "raw_worker_average_active_values": numeric_summary(raw_active),
    }


def serialize_pods(pod_info: dict, load_start_epoch: float) -> list:
    result = []
    for uid, entry in sorted(pod_info.items(), key=lambda item: item[1].get("creation_timestamp") or ""):
        result.append({
            "name": entry.get("name"),
            "uid": uid,
            "ip": entry.get("ip"),
            "creation_timestamp": entry.get("creation_timestamp"),
            "created_after_load_start": bool(entry.get("creation_epoch") is not None and entry["creation_epoch"] > load_start_epoch),
            "deletion_timestamp": entry.get("deletion_timestamp"),
            "ready_condition_last_transition_time": entry.get("ready_last_transition_time"),
            "ready_first_observed_offset_ms": entry.get("ready_first_observed_offset_ms"),
            "first_seen_offset_ms": entry.get("first_seen_offset_ms"),
            "last_seen_offset_ms": entry.get("last_seen_offset_ms"),
            "endpoint_slice_ready_first_observed": entry.get("endpoint_slice_ready"),
            "first_active_offset_ms": entry.get("first_active_offset_ms"),
            "first_active_timestamp": entry.get("first_active_timestamp"),
            "first_success_offset_ms": entry.get("first_success_offset_ms"),
            "first_success_timestamp": entry.get("first_success_timestamp"),
            "active_peak": entry.get("active_peak"),
            "success_completions": entry.get("execution_totals", {}).get("unary|ok", 0.0),
            "execution_totals": entry.get("execution_totals"),
            "rejected_totals": entry.get("rejected_totals"),
            "first_observed_unary_ok": entry.get("first_observed_unary_ok"),
            "counter_reset_observed": entry.get("counter_reset_observed"),
            "baseline_missing": entry.get("baseline_missing"),
            "restart_counts": sorted(entry.get("restart_counts") or []),
            "baseline_execution": entry.get("baseline_execution"),
            "baseline_rejected": entry.get("baseline_rejected"),
        })
    return result


def analyze_run(run_dir: str, steady_from: str = "", require_steady: bool = False,
                min_steady_ms: float = 60000.0, no_steady: bool = False) -> dict:
    load_dir = os.path.join(run_dir, "requests")
    summary = read_json(os.path.join(load_dir, "summary.json"))
    records = read_jsonl(os.path.join(load_dir, "requests.jsonl"))
    unsent = read_jsonl(os.path.join(load_dir, "unsent.jsonl"))
    samples = read_jsonl(os.path.join(run_dir, "metrics", "observer-samples.jsonl"))
    observer_summary = read_json(os.path.join(run_dir, "metrics", "observer-summary.json"))
    metadata = read_json(os.path.join(run_dir, "metadata.json")) if os.path.exists(os.path.join(run_dir, "metadata.json")) else {}
    load_start_epoch = parse_iso(summary["config"]["schedule_started_at"])
    duration_s = float(summary["config"]["duration_s"])
    duration_ms = duration_s * 1000.0
    samples = annotate_samples(samples, load_start_epoch)
    pod_info = build_pod_series(samples, load_start_epoch)
    anomalies = list(summary.get("anomalies") or [])
    steady = None
    if steady_from:
        source = read_json(steady_from).get("steady_window") or {}
        if source.get("start_offset_ms") is not None:
            steady = dict(source)
            steady["source"] = steady_from
            steady.setdefault("found", True)
            steady["end_offset_ms"] = duration_ms
            steady["window_ms"] = duration_ms - steady["start_offset_ms"]
            steady["satisfied"] = steady["window_ms"] >= min_steady_ms
    elif not no_steady:
        steady = find_steady_window(samples, pod_info, duration_ms, min_steady_ms)
        steady["source"] = "detected"
    full = window_stats(records, unsent, 0.0, duration_ms, "full")
    steady_stats = window_stats(records, unsent, steady["start_offset_ms"], steady["end_offset_ms"], "steady") if steady and steady.get("found") else None
    transition_stats = window_stats(records, unsent, 0.0, steady["start_offset_ms"], "transition") if steady and steady.get("found") and steady["start_offset_ms"] > 0 else None
    baseline_metrics = gateway_from_file(summary.get("boundary_metrics", {}).get("before"))
    schedule_end_metrics = gateway_from_file(summary.get("boundary_metrics", {}).get("at_schedule_end"))
    after_drain_metrics = gateway_from_file(summary.get("boundary_metrics", {}).get("after_drain"))
    full_end_metrics = None
    if samples:
        last_gateway = samples[-1].get("gateway_metrics") or {}
        if last_gateway.get("ok"):
            full_end_metrics = last_gateway
    if full_end_metrics is None:
        full_end_metrics = after_drain_metrics
        if full_end_metrics is None:
            anomalies.append("no final gateway metrics available")
    full_cohort_queue = queue_histogram_delta(baseline_metrics, full_end_metrics)
    formal_queue = queue_histogram_delta(baseline_metrics, schedule_end_metrics)
    steady_queue = None
    transition_queue = None
    if steady and steady.get("found"):
        start_sample = nearest_sample(samples, steady["start_offset_ms"])
        end_sample = nearest_sample(samples, steady["end_offset_ms"])
        start_metrics = (start_sample or {}).get("gateway_metrics")
        end_metrics = (end_sample or {}).get("gateway_metrics")
        steady_queue = queue_histogram_delta(start_metrics, end_metrics)
        steady_queue["boundary_samples"] = {
            "start": None if start_sample is None else {"timestamp": start_sample.get("timestamp"), "offset_ms": start_sample.get("load_offset_ms")},
            "end": None if end_sample is None else {"timestamp": end_sample.get("timestamp"), "offset_ms": end_sample.get("load_offset_ms")},
        }
        transition_end_sample = nearest_sample(samples, steady["start_offset_ms"])
        transition_end_metrics = (transition_end_sample or {}).get("gateway_metrics")
        transition_queue = queue_histogram_delta(baseline_metrics, transition_end_metrics)
        transition_queue["boundary_samples"] = {
            "start": {"source": "gateway-metrics-before"},
            "end": None if transition_end_sample is None else {"timestamp": transition_end_sample.get("timestamp"), "offset_ms": transition_end_sample.get("load_offset_ms")},
        }
    target_interval = observer_summary.get("target_interval_s")
    full_peak = window_peak(samples, 0.0, duration_ms, target_interval)
    steady_peak = window_peak(samples, steady["start_offset_ms"], steady["end_offset_ms"], target_interval) if steady and steady.get("found") else None
    transition_peak = window_peak(samples, 0.0, steady["start_offset_ms"], target_interval) if steady and steady.get("found") and steady["start_offset_ms"] > 0 else None
    schedule_end_offset_ms = duration_ms
    all_completed_offset = float(summary.get("results", {}).get("all_requests_completed_offset_ms", 0.0))
    drain = drain_times(samples, schedule_end_offset_ms, all_completed_offset)
    events = load_events_file(run_dir)
    hpa_events = select_events(events, "HorizontalPodAutoscaler", "mock-llm-worker")
    deployment_events = select_events(events, "Deployment", "mock-llm-worker")
    hpa_observed = hpa_observed_transitions(samples)
    gateway_states = gateway_pod_states(samples)
    gateway_instances = gateway_instance_log_events(run_dir)
    steady_metrics = steady_hpa_metrics(samples, steady)
    pods = serialize_pods(pod_info, load_start_epoch)
    final_state = read_json(os.path.join(run_dir, "final-state.json")) if os.path.exists(os.path.join(run_dir, "final-state.json")) else None
    post_scale = None
    post_scale_path = os.path.join(run_dir, "post-scale", "summary.json")
    if os.path.exists(post_scale_path):
        post_scale = read_json(post_scale_path)
    client_outcome_counts, client_status_counts, client_error_codes = outcome_counts(records)
    client_sent = len(records)
    client_success = client_outcome_counts.get(f3load.OUTCOME_SUCCESS, 0)
    client_429 = client_outcome_counts.get(f3load.OUTCOME_HTTP429, 0)
    client_503 = client_outcome_counts.get(f3load.OUTCOME_HTTP503, 0)
    client_504 = client_outcome_counts.get(f3load.OUTCOME_HTTP504, 0)
    worker_execution_totals = {}
    worker_rejected_totals = {}
    for entry in pod_info.values():
        for key, value in (entry.get("execution_totals") or {}).items():
            worker_execution_totals[key] = worker_execution_totals.get(key, 0.0) + value
        for key, value in (entry.get("rejected_totals") or {}).items():
            worker_rejected_totals[key] = worker_rejected_totals.get(key, 0.0) + value
    worker_unary_ok = worker_execution_totals.get("unary|ok", 0.0)
    gateway_requests_delta = None
    gateway_rejected_delta = None
    if baseline_metrics is not None and full_end_metrics is not None:
        gateway_requests_delta = round(float(full_end_metrics.get("requests_total", 0.0)) - float(baseline_metrics.get("requests_total", 0.0)), 3)
        gateway_rejected_delta = round(float(full_end_metrics.get("rejected_total", 0.0)) - float(baseline_metrics.get("rejected_total", 0.0)), 3)
    conservation = {
        "client": {
            "planned": summary.get("results", {}).get("planned"),
            "sent": client_sent,
            "missed": summary.get("results", {}).get("missed"),
            "dropped": summary.get("results", {}).get("dropped"),
            "outcomes": client_outcome_counts,
            "success": client_success,
            "http_429": client_429,
            "http_503": client_503,
            "http_504": client_504,
        },
        "gateway": {
            "requests_total_delta": gateway_requests_delta,
            "rejected_total_delta": gateway_rejected_delta,
            "requests_total_matches_sent": gateway_requests_delta is not None and abs(gateway_requests_delta - client_sent) <= 0.5,
            "rejected_total_matches_429_plus_503": (gateway_rejected_delta is not None
                                                       and abs(gateway_rejected_delta - (client_429 + client_503)) <= 0.5),
        },
        "worker": {
            "unary_ok_completions": worker_unary_ok,
            "execution_totals": worker_execution_totals,
            "rejected_totals": worker_rejected_totals,
            "unary_ok_matches_client_success": abs(worker_unary_ok - client_success) <= 0.5,
        },
    }
    if not conservation["gateway"]["requests_total_matches_sent"]:
        anomalies.append("gateway requests_total delta does not match client sent")
    if not conservation["gateway"]["rejected_total_matches_429_plus_503"]:
        anomalies.append("gateway rejected_total delta does not match client 429+503")
    if not conservation["worker"]["unary_ok_matches_client_success"]:
        anomalies.append("worker unary/ok completions do not match client success")
    if full_cohort_queue.get("anomalies"):
        anomalies.extend("full cohort queue: %s" % item for item in full_cohort_queue["anomalies"])
    if formal_queue.get("anomalies"):
        anomalies.extend("formal window queue: %s" % item for item in formal_queue["anomalies"])
    if steady_queue and steady_queue.get("anomalies"):
        anomalies.extend("steady window queue: %s" % item for item in steady_queue["anomalies"])
    if transition_queue and transition_queue.get("anomalies"):
        anomalies.extend("transition window queue: %s" % item for item in transition_queue["anomalies"])
    if steady and steady.get("found") and not steady.get("satisfied"):
        anomalies.append("steady window is shorter than pre-registered minimum")
    if require_steady and (not steady or not steady.get("found")):
        anomalies.append("required steady window not found")
    return {
        "schema_version": 1,
        "run_dir": run_dir,
        "group": metadata.get("group"),
        "load": {
            "config": summary.get("config"),
            "results": summary.get("results"),
            "outcomes": summary.get("outcomes"),
            "success_latency_ms": summary.get("success_latency_ms"),
            "boundary_metrics": summary.get("boundary_metrics"),
        },
        "observer": observer_summary,
        "steady_window": steady,
        "windows": {"full": full, "transition": transition_stats, "steady": steady_stats},
        "queue": {
            "full_cohort": {"histogram": full_cohort_queue, "peak": full_peak},
            "formal_window": {"histogram": formal_queue, "peak": full_peak},
            "transition_window": None if transition_queue is None else {"histogram": transition_queue, "peak": transition_peak},
            "steady_window": None if steady_queue is None else {"histogram": steady_queue, "peak": steady_peak},
        },
        "drain": drain,
        "conservation": conservation,
        "pods": pods,
        "steady_hpa_metrics": steady_metrics,
        "hpa_timeline": {
            "observed_transitions": hpa_observed,
            "hpa_events": hpa_events,
            "deployment_events": deployment_events,
            "gateway_instance_log_events": gateway_instances,
            "gateway_pod_states": gateway_states,
        },
        "final_state": final_state,
        "post_scale": post_scale,
        "anomalies": anomalies,
        "notes": [
            "load window boundaries use the load tool's monotonic schedule; observer samples are aligned by UTC wall-clock timestamps",
            "observer timestamps are sample-start observation times; per-sample fetch_duration_ms is stored in observer-samples.jsonl",
            "Pod creation and Ready condition timestamps, HPA conditions/lastScaleTime and Kubernetes events are object/event times; first active/completion and EndpointSlice ready are observer sample times",
            "queue P95 uses cumulative queue_wait_seconds bucket deltas and bucket upper bounds, without interpolation",
            "gateway_instances are parsed from Gateway logs; logs include instance counts, not Pod names, so per-Pod Gateway discovery time is not uniquely observable",
        ],
    }


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="F3 offline analysis")
    parser.add_argument("--run-dir", required=True)
    parser.add_argument("--out", required=True)
    parser.add_argument("--steady-from", default="")
    parser.add_argument("--require-steady", action="store_true")
    parser.add_argument("--no-steady", action="store_true")
    parser.add_argument("--min-steady-ms", type=float, default=60000.0)
    return parser


def main() -> int:
    args = build_arg_parser().parse_args()
    try:
        result = analyze_run(args.run_dir, args.steady_from, args.require_steady,
                             args.min_steady_ms, args.no_steady)
        os.makedirs(os.path.dirname(os.path.abspath(args.out)), exist_ok=True)
        with open(args.out, "w", encoding="utf-8") as fh:
            json.dump(result, fh, ensure_ascii=False, indent=2)
            fh.write("\n")
        print(json.dumps({
            "out": args.out,
            "full": result["windows"]["full"]["started"]["outcomes"],
            "steady": None if result["windows"]["steady"] is None else result["windows"]["steady"]["started"]["outcomes"],
            "steady_window": result["steady_window"],
            "anomalies": result["anomalies"],
        }, ensure_ascii=False))
        if args.require_steady and (result.get("steady_window") is None or not result["steady_window"].get("found")):
            return 1
        return 0
    except Exception as exc:
        print("analysis failed: %s: %s" % (type(exc).__name__, exc), file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
