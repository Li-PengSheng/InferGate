#!/usr/bin/env python3
"""F3 实验工具针对性测试：固定速率、时间窗口、计数守恒、百分位与稳态判据。"""
import json
import math
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import analyze
import f3load


class ScheduleTests(unittest.TestCase):
    def test_14_rps_240s_has_3360_absolute_plans(self):
        planned, offsets = f3load.build_schedule(14.0, 240.0)
        self.assertEqual(planned, 3360)
        self.assertEqual(len(offsets), 3360)
        self.assertEqual(offsets[0], 0.0)
        self.assertLess(offsets[-1], 240000.0)
        self.assertEqual(offsets[1], round(1000.0 / 14.0, 6))
        for index in range(1, len(offsets)):
            self.assertGreater(offsets[index], offsets[index - 1])
            self.assertAlmostEqual(offsets[index] - offsets[index - 1], 1000.0 / 14.0, places=3)


class PercentileTests(unittest.TestCase):
    def test_nearest_rank_percentiles(self):
        values = list(range(1, 101))
        values.reverse()
        self.assertEqual(f3load.nearest_rank_percentile(values, 50), 50)
        self.assertEqual(f3load.nearest_rank_percentile(values, 95), 95)
        self.assertEqual(f3load.nearest_rank_percentile(values, 99), 99)
        self.assertEqual(f3load.nearest_rank_percentile([7], 95), 7)
        self.assertIsNone(f3load.nearest_rank_percentile([], 95))


class WindowTests(unittest.TestCase):
    def setUp(self):
        def rec(index, scheduled, start, completed, outcome, latency, status=200, code=""):
            return {
                "index": index,
                "scheduled_offset_ms": scheduled,
                "actual_start_offset_ms": start,
                "completed_offset_ms": completed,
                "latency_ms": latency,
                "outcome": outcome,
                "status": status,
                "error_code": code,
                "valid_business": outcome == f3load.OUTCOME_SUCCESS,
            }
        self.records = [
            rec(0, 0.0, 0.0, 1500.0, f3load.OUTCOME_SUCCESS, 1500.0),
            rec(1, 1000.0, 1000.0, 5000.0, f3load.OUTCOME_SUCCESS, 4000.0),
            rec(2, 2000.0, 2500.0, 3000.0, f3load.OUTCOME_HTTP504, 500.0, 504, "queue_timeout"),
            rec(3, -1000.0, -1000.0, 1000.0, f3load.OUTCOME_SUCCESS, 2000.0),
        ]
        self.unsent = [
            {"index": 4, "scheduled_offset_ms": 500.0, "reason": "missed", "lateness_ms": 30.0},
            {"index": 5, "scheduled_offset_ms": 1500.0, "reason": "dropped", "detail": "max_inflight"},
        ]

    def test_window_attribution_and_cross_window(self):
        result = analyze.window_stats(self.records, self.unsent, 0.0, 2000.0, "test")
        self.assertEqual(result["scheduled"], {
            "planned": 4, "sent": 2, "missed": 1, "dropped": 1, "conservation_ok": True,
        })
        self.assertEqual(result["started"]["count"], 2)
        self.assertEqual(result["started"]["outcomes"][f3load.OUTCOME_SUCCESS], 2)
        self.assertEqual(result["started"]["success_rate"], 1.0)
        self.assertEqual(result["started"]["actual_send_rps"], 1.0)
        self.assertEqual(result["completed"]["success_count"], 2)
        self.assertEqual(result["completed"]["success_throughput_per_s"], 1.0)
        self.assertEqual(result["completed"]["success_started_in_window_completed_after"], 1)
        self.assertEqual(result["completed"]["success_started_before_window_completed_in"], 1)
        self.assertEqual(result["started"]["success_latency_ms"]["count"], 2)
        self.assertEqual(result["updated_offset_ms"] if "updated_offset_ms" in result else result["end_offset_ms"], 2000.0)

    def test_full_schedule_conservation_and_failure_rates(self):
        result = analyze.window_stats(self.records, self.unsent, 0.0, 5001.0, "full")
        self.assertEqual(result["scheduled"]["planned"], 5)
        self.assertEqual(result["scheduled"]["sent"], 3)
        self.assertEqual(result["scheduled"]["missed"], 1)
        self.assertEqual(result["scheduled"]["dropped"], 1)
        self.assertTrue(result["scheduled"]["conservation_ok"])
        self.assertEqual(result["started"]["count"], 3)
        self.assertEqual(result["started"]["outcomes"][f3load.OUTCOME_SUCCESS], 2)
        self.assertEqual(result["started"]["outcomes"][f3load.OUTCOME_HTTP504], 1)
        self.assertEqual(result["started"]["http_504_rate"], round(1 / 3, 6))
        self.assertEqual(result["started"]["failure_rate"], round(1 / 3, 6))
        self.assertEqual(result["started"]["error_code_counts"], {"queue_timeout": 1})
        self.assertEqual(result["completed"]["success_count"], 3)


class QueueHistogramTests(unittest.TestCase):
    @staticmethod
    def gateway_text(buckets):
        lines = []
        for outcome, values in buckets.items():
            count = values.get("+Inf", 0)
            lines.append('queue_wait_seconds_count{pool="mock-chat",outcome="%s"} %s' % (outcome, count))
            lines.append('queue_wait_seconds_sum{pool="mock-chat",outcome="%s"} 1' % outcome)
            for le, value in values.items():
                lines.append('queue_wait_seconds_bucket{pool="mock-chat",outcome="%s",le="%s"} %s' % (outcome, le, value))
        return "\n".join(lines)

    def test_p95_uses_bucket_upper_bound_without_interpolation(self):
        start = f3load.parse_gateway_metrics_text("", "mock-chat")
        end = f3load.parse_gateway_metrics_text(self.gateway_text({
            "dispatched": {"0.5": 40, "1": 70, "2": 97, "5": 97, "+Inf": 97},
            "queue_timeout": {"2": 0, "5": 3, "+Inf": 3},
        }), "mock-chat")
        result = analyze.queue_histogram_delta(start, end)
        self.assertEqual(result["samples"], 100)
        self.assertEqual(result["outcome_counts"], {"dispatched": 97.0, "queue_timeout": 3.0})
        self.assertEqual(result["p95_bucket"], "2")
        self.assertEqual(result["p95_upper_bound_seconds"], 2.0)
        self.assertEqual(result["bucket_bounds_seconds"], [0.5, 1.0, 2.0, 5.0])
        self.assertFalse(result["exceeds_max_bucket"])
        self.assertEqual(result["anomalies"], [])

    def test_no_queue_samples_is_na(self):
        start = f3load.parse_gateway_metrics_text("", "mock-chat")
        end = f3load.parse_gateway_metrics_text("", "mock-chat")
        result = analyze.queue_histogram_delta(start, end)
        self.assertEqual(result["samples"], 0)
        self.assertIsNone(result["p95_upper_bound_seconds"])
        self.assertIsNone(result["p95_bucket"])

    def test_negative_delta_is_flagged(self):
        start = f3load.parse_gateway_metrics_text(self.gateway_text({"dispatched": {"2": 5, "+Inf": 5}}), "mock-chat")
        end = f3load.parse_gateway_metrics_text(self.gateway_text({"dispatched": {"2": 3, "+Inf": 3}}), "mock-chat")
        result = analyze.queue_histogram_delta(start, end)
        self.assertTrue(any("negative queue count delta" in item for item in result["anomalies"]))
        self.assertEqual(result["samples"], 0)


class PodSeriesTests(unittest.TestCase):
    @staticmethod
    def pod(uid, name, created, ready=True):
        return {
            "name": name, "uid": uid, "ip": "10.0.0.1", "ready": ready,
            "creation_timestamp": created, "ready_last_transition_time": created,
            "deletion_timestamp": None, "restart_count": 0,
        }

    @staticmethod
    def metric(uid, name, active, count, ok=True):
        return {
            "name": name, "uid": uid, "ok": ok, "active_requests": active,
            "mock_active_requests": active, "execution_counts": {"unary|ok": count},
            "rejected_counts": {},
        }

    def test_baseline_new_pod_first_scrape_and_counter_reset(self):
        load_start = analyze.parse_iso("2026-01-01T00:00:10Z")
        samples = [
            {"load_offset_ms": -1000.0, "timestamp": "2026-01-01T00:00:09Z",
             "worker_pods": [self.pod("e", "existing", "2026-01-01T00:00:01Z"),
                              self.pod("r", "reset", "2026-01-01T00:00:01Z")],
             "worker_metrics": [self.metric("e", "existing", 0, 5), self.metric("r", "reset", 0, 10)],
             "endpoint_slices": []},
            {"load_offset_ms": 0.0, "timestamp": "2026-01-01T00:00:10Z",
             "worker_pods": [self.pod("e", "existing", "2026-01-01T00:00:01Z"),
                              self.pod("r", "reset", "2026-01-01T00:00:01Z")],
             "worker_metrics": [self.metric("e", "existing", 0, 5), self.metric("r", "reset", 0, 10)],
             "endpoint_slices": []},
            {"load_offset_ms": 500.0, "timestamp": "2026-01-01T00:00:10Z",
             "worker_pods": [self.pod("e", "existing", "2026-01-01T00:00:01Z"),
                              self.pod("r", "reset", "2026-01-01T00:00:01Z")],
             "worker_metrics": [self.metric("r", "reset", 1, 12)], "endpoint_slices": []},
            {"load_offset_ms": 1000.0, "timestamp": "2026-01-01T00:00:11Z",
             "worker_pods": [self.pod("e", "existing", "2026-01-01T00:00:01Z"),
                              self.pod("r", "reset", "2026-01-01T00:00:01Z")],
             "worker_metrics": [self.metric("e", "existing", 4, 7), self.metric("r", "reset", 1, 1)],
             "endpoint_slices": []},
            {"load_offset_ms": 1500.0, "timestamp": "2026-01-01T00:00:11Z",
             "worker_pods": [self.pod("e", "existing", "2026-01-01T00:00:01Z"),
                              self.pod("r", "reset", "2026-01-01T00:00:01Z"),
                              self.pod("n", "new", "2026-01-01T00:00:11Z")],
             "worker_metrics": [self.metric("e", "existing", 0, 7), self.metric("r", "reset", 1, 4),
                                 self.metric("n", "new", 2, 3)], "endpoint_slices": []},
            {"load_offset_ms": 2500.0, "timestamp": "2026-01-01T00:00:12Z",
             "worker_pods": [self.pod("e", "existing", "2026-01-01T00:00:01Z"),
                              self.pod("r", "reset", "2026-01-01T00:00:01Z"),
                              self.pod("n", "new", "2026-01-01T00:00:11Z")],
             "worker_metrics": [self.metric("e", "existing", 0, 7), self.metric("r", "reset", 0, 4),
                                 self.metric("n", "new", 0, 3)], "endpoint_slices": []},
        ]
        info = analyze.build_pod_series(samples, load_start)
        self.assertEqual(info["e"]["success_completions"], 2.0)
        self.assertEqual(info["n"]["success_completions"], 3.0)
        self.assertTrue(info["n"]["baseline_missing"] is False)
        self.assertEqual(info["n"]["first_observed_unary_ok"], 3.0)
        self.assertTrue(info["n"]["creation_epoch"] > load_start)
        self.assertEqual(info["r"]["success_completions"], 6.0)
        self.assertTrue(info["r"]["counter_reset_observed"])
        self.assertEqual(info["e"]["execution_totals"], {"unary|ok": 2.0})


class SteadyWindowTests(unittest.TestCase):
    @staticmethod
    def sample(offset, queue_depth=0):
        pods = [{"name": "w%d" % index, "uid": "uid-%d" % index, "ready": True,
                 "creation_timestamp": "2026-01-01T00:00:00Z"} for index in range(4)]
        return {
            "load_offset_ms": offset,
            "deployment": {"desired": 4, "ready_replicas": 4, "available_replicas": 4},
            "hpa": {"present": True, "current_replicas": 4, "desired_replicas": 4,
                    "conditions": [{"type": "ScalingActive", "status": "True"},
                                   {"type": "AbleToScale", "status": "True"}]},
            "worker_pods": pods,
            "gateway_metrics": {"ok": True, "queue_depth": queue_depth},
        }

    def test_first_ten_consecutive_samples_define_start(self):
        samples = [self.sample(float(offset)) for offset in range(10)]
        pod_info = {"uid-%d" % index: {"success_cumulative_at": {offset: 1.0 for offset in range(10)}}
                    for index in range(4)}
        window = analyze.find_steady_window(samples, pod_info, 240000.0, 60000.0)
        self.assertTrue(window["found"])
        self.assertEqual(window["start_offset_ms"], 0.0)
        self.assertEqual(window["window_ms"], 240000.0)
        self.assertTrue(window["satisfied"])

    def test_queue_depth_blocks_steady_window(self):
        samples = [self.sample(float(offset), queue_depth=1) for offset in range(10)]
        pod_info = {"uid-%d" % index: {"success_cumulative_at": {offset: 1.0 for offset in range(10)}}
                    for index in range(4)}
        window = analyze.find_steady_window(samples, pod_info, 240000.0, 60000.0)
        self.assertFalse(window["found"])

    def test_short_remaining_window_is_flagged(self):
        samples = [self.sample(float(offset)) for offset in range(10)]
        pod_info = {"uid-%d" % index: {"success_cumulative_at": {offset: 1.0 for offset in range(10)}}
                    for index in range(4)}
        window = analyze.find_steady_window(samples, pod_info, 50000.0, 60000.0)
        self.assertTrue(window["found"])
        self.assertFalse(window["satisfied"])


class ResponseValidationTests(unittest.TestCase):
    def test_unary_success_and_echo_failure(self):
        prompt = "hello"
        body = json.dumps({
            "id": "x", "object": "chat.completion", "model": "mock",
            "choices": [{"message": {"role": "assistant", "content": prompt}, "finish_reason": "stop"}],
        })
        result = f3load.validate_unary_response(200, body, prompt)
        self.assertTrue(result["valid_business"])
        self.assertEqual(result["finish_reason"], "stop")
        self.assertTrue(result["echo_match"])
        self.assertFalse(f3load.validate_unary_response(200, body, "other")["valid_business"])
        self.assertFalse(f3load.validate_unary_response(504, body, prompt)["valid_business"])

    def test_stream_incremental_finish_done_and_echo(self):
        prompt = "hello"
        lines = [
            "data: " + json.dumps({"choices": [{"delta": {"role": "assistant"}}]}),
            "data: " + json.dumps({"choices": [{"delta": {"content": "hel"}}]}),
            "data: " + json.dumps({"choices": [{"delta": {"content": "lo"}}]}),
            "data: " + json.dumps({"choices": [{"delta": {}, "finish_reason": "stop"}]}),
            "data: [DONE]",
        ]
        result = f3load.validate_stream_response(200, "\n".join(lines), prompt)
        self.assertTrue(result["valid_business"])
        self.assertEqual(result["content_delta_count"], 2)
        self.assertTrue(result["done_is_last"])
        self.assertTrue(result["final_frame_before_done"])
        self.assertEqual(result["sse_error_frames"], 0)
        self.assertFalse(f3load.validate_stream_response(200, "\n".join(lines[:-1]), prompt)["valid_business"])


if __name__ == "__main__":
    unittest.main()
