package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestBuildScheduleFormalAndScaled(t *testing.T) {
	plans, windows, total, err := buildSchedule(formalPhases)
	if err != nil {
		t.Fatalf("buildSchedule() error = %v", err)
	}
	if len(plans) != 10000 || total != 45*time.Second {
		t.Fatalf("formal schedule = (%d plans, %v total), want (10000, 45s)", len(plans), total)
	}
	wantCounts := map[string]int{"warmup": 500, "normal": 1000, "overload": 4500, "burst": 3000, "recovery": 1000}
	for _, w := range windows {
		if w.Planned != wantCounts[w.Name] {
			t.Fatalf("phase %s planned = %d, want %d", w.Name, w.Planned, wantCounts[w.Name])
		}
		if w.End != w.Start+w.Duration {
			t.Fatalf("phase %s window %v-%v inconsistent with duration %v", w.Name, w.Start, w.End, w.Duration)
		}
	}
	if plans[0].Index != 0 || plans[0].Phase != "warmup" || plans[0].At != 0 {
		t.Fatalf("first plan = %+v, want warmup at 0", plans[0])
	}
	last := plans[len(plans)-1]
	if last.Phase != "recovery" || last.At >= total {
		t.Fatalf("last plan = %+v, want recovery before total %v", last, total)
	}
	if got := phaseWindowAt(windows, 15*time.Second); got != "overload" {
		t.Fatalf("phaseWindowAt(15s) = %q, want overload", got)
	}
	if got := phaseWindowAt(windows, total); got != "drain" {
		t.Fatalf("phaseWindowAt(total) = %q, want drain", got)
	}

	scaled, err := scalePhases(formalPhases, 0.2)
	if err != nil {
		t.Fatalf("scalePhases() error = %v", err)
	}
	plans, windows, total, err = buildSchedule(scaled)
	if err != nil {
		t.Fatalf("buildSchedule(scaled) error = %v", err)
	}
	if len(plans) != 2000 || total != 9*time.Second {
		t.Fatalf("scaled schedule = (%d plans, %v total), want (2000, 9s)", len(plans), total)
	}
	if windows[2].Duration != 3*time.Second {
		t.Fatalf("scaled overload duration = %v, want 3s", windows[2].Duration)
	}
	if _, err := scalePhases(formalPhases, 0); err == nil {
		t.Fatal("scalePhases(0) expected error")
	}
}

func TestParseMetricsAndQueueWaitDelta(t *testing.T) {
	gatewayText := strings.Join([]string{
		"# HELP queue_depth test",
		"inflight{pool=\"mock-chat\"} 4",
		"queue_depth{pool=\"mock-chat\"} 7",
		"queue_wait_seconds_bucket{outcome=\"dispatched\",pool=\"mock-chat\",le=\"0.005\"} 1",
		"queue_wait_seconds_bucket{outcome=\"dispatched\",pool=\"mock-chat\",le=\"0.1\"} 9",
		"queue_wait_seconds_bucket{outcome=\"dispatched\",pool=\"mock-chat\",le=\"+Inf\"} 10",
		"queue_wait_seconds_count{outcome=\"dispatched\",pool=\"mock-chat\"} 10",
		"queue_wait_seconds_sum{outcome=\"dispatched\",pool=\"mock-chat\"} 0.3",
		"queue_wait_seconds_bucket{outcome=\"queue_timeout\",pool=\"mock-chat\",le=\"0.005\"} 0",
		"queue_wait_seconds_bucket{outcome=\"queue_timeout\",pool=\"mock-chat\",le=\"0.1\"} 2",
		"queue_wait_seconds_bucket{outcome=\"queue_timeout\",pool=\"mock-chat\",le=\"+Inf\"} 2",
		"queue_wait_seconds_count{outcome=\"queue_timeout\",pool=\"mock-chat\"} 2",
		"queue_wait_seconds_sum{outcome=\"queue_timeout\",pool=\"mock-chat\"} 0.18",
		"requests_total{operation=\"unary\",pool=\"mock-chat\",status_class=\"2xx\"} 5",
		"requests_total{operation=\"unary\",pool=\"mock-chat\",status_class=\"4xx\"} 2",
		"rejected_total{pool=\"mock-chat\",reason=\"queue_full\"} 2",
		"queue_depth{pool=\"other\"} 99",
	}, "\n")
	m, err := parseGatewayMetrics(gatewayText, "mock-chat")
	if err != nil {
		t.Fatalf("parseGatewayMetrics() error = %v", err)
	}
	if m.Inflight != 4 || m.QueueDepth != 7 || m.QueueCount != 12 || m.RequestsTotal != 7 || m.RejectedTotal != 2 {
		t.Fatalf("parsed gateway metrics = %+v", m)
	}
	worker, err := parseWorkerMetrics("worker_active_requests 3\nmock_worker_active_requests 3\n")
	if err != nil || worker.ActiveRequests != 3 || worker.MockActiveRequests != 3 {
		t.Fatalf("parseWorkerMetrics() = (%+v, %v)", worker, err)
	}

	start := gatewayMetrics{QueueBuckets: map[string]float64{"0.005": 0, "0.1": 0, "+Inf": 0}}
	end := gatewayMetrics{
		QueueBuckets: map[string]float64{"0.005": 10, "0.1": 190, "+Inf": 200},
		QueueCount:   200, QueueSum: 20,
	}
	q, anomalies := queueWaitDelta(start, end)
	if len(anomalies) != 0 {
		t.Fatalf("queueWaitDelta anomalies = %v", anomalies)
	}
	if q.Count != 200 || q.P95BucketUpperBoundSeconds == nil || *q.P95BucketUpperBoundSeconds != 0.1 {
		t.Fatalf("queueWaitDelta = %+v, want count 200 p95 bucket 0.1", q)
	}
	noQueue, anomalies := queueWaitDelta(start, start)
	if len(anomalies) != 0 || noQueue.Count != 0 || noQueue.P95BucketUpperBoundSeconds != nil {
		t.Fatalf("no queue delta = (%+v, %v), want count 0 and N/A p95", noQueue, anomalies)
	}
	infiniteEnd := gatewayMetrics{QueueBuckets: map[string]float64{"0.005": 0, "0.1": 100, "+Inf": 200}, QueueCount: 200}
	overflow, _ := queueWaitDelta(start, infiniteEnd)
	if overflow.P95BucketUpperBoundSeconds == nil || *overflow.P95BucketUpperBoundSeconds != 0.1 || !overflow.P95ExceedsMaxBucket {
		t.Fatalf("overflow queue p95 = %+v, want 0.1 with exceeds flag", overflow)
	}
}

func TestResponseClassificationAndLatency(t *testing.T) {
	validBody := []byte(`{"id":"chatcmpl-1","object":"chat.completion","model":"mock-chat","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}`)
	if !validSuccessResponse(validBody) {
		t.Fatal("valid success response was rejected")
	}
	invalidBody := []byte(`{"id":"chatcmpl-1","object":"chat.completion","model":"mock-chat","choices":[]}`)
	if validSuccessResponse(invalidBody) {
		t.Fatal("invalid success response was accepted")
	}
	cases := []struct {
		name        string
		status      int
		body        string
		wantOutcome string
		wantCode    string
		wantValid   bool
	}{
		{name: "200 valid", status: 200, body: string(validBody), wantOutcome: outcomeSuccess, wantValid: true},
		{name: "200 invalid", status: 200, body: string(invalidBody), wantOutcome: outcomeInvalidResponse},
		{name: "429", status: 429, body: `{"error":{"message":"queue full","type":"overload","code":"queue_full"}}`, wantOutcome: outcomeHTTP429, wantCode: "queue_full"},
		{name: "503", status: 503, body: `{"error":{"code":"worker_unavailable"}}`, wantOutcome: outcomeHTTP503, wantCode: "worker_unavailable"},
		{name: "504", status: 504, body: `{"error":{"code":"queue_timeout"}}`, wantOutcome: outcomeHTTP504, wantCode: "queue_timeout"},
		{name: "400", status: 400, body: `{"error":{"code":"invalid_request"}}`, wantOutcome: outcomeHTTP4xxOther, wantCode: "invalid_request"},
		{name: "500", status: 500, body: `{"error":{"code":"internal_error"}}`, wantOutcome: outcomeHTTP5xxOther, wantCode: "internal_error"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			outcome, code, valid := classifyHTTPOutcome(tc.status, []byte(tc.body))
			if outcome != tc.wantOutcome || code != tc.wantCode || valid != tc.wantValid {
				t.Fatalf("classifyHTTPOutcome = (%q, %q, %v), want (%q, %q, %v)", outcome, code, valid, tc.wantOutcome, tc.wantCode, tc.wantValid)
			}
		})
	}
	if got := classifyError(context.DeadlineExceeded); got != outcomeClientTimeout {
		t.Fatalf("classifyError(deadline) = %q, want %q", got, outcomeClientTimeout)
	}
	stats := summarizeLatencies([]float64{40, 10, 30, 20})
	if stats.Count != 4 || stats.P50Ms == nil || *stats.P50Ms != 20 || stats.P95Ms == nil || *stats.P95Ms != 40 {
		t.Fatalf("summarizeLatencies = %+v, want nearest-rank p50=20 p95=40", stats)
	}
}

func TestSummariesOriginAndCompletionWindows(t *testing.T) {
	phases := []PhaseSpec{{Name: "warmup", RPS: 2, Duration: time.Second}, {Name: "normal", RPS: 2, Duration: time.Second}}
	_, windows, total, err := buildSchedule(phases)
	if err != nil {
		t.Fatalf("buildSchedule() error = %v", err)
	}
	records := []requestRecord{
		{Index: 0, OriginPhase: "warmup", ScheduledOffsetMs: 0, ActualStartOffsetMs: 1, CompletedOffsetMs: 900, LatencyMs: 899, Status: 200, Outcome: outcomeSuccess, ValidBusiness: true},
		{Index: 1, OriginPhase: "warmup", ScheduledOffsetMs: 500, ActualStartOffsetMs: 501, CompletedOffsetMs: 1200, LatencyMs: 699, Status: 429, ErrorCode: "capacity_full", Outcome: outcomeHTTP429},
		{Index: 2, OriginPhase: "normal", ScheduledOffsetMs: 1000, ActualStartOffsetMs: 1001, CompletedOffsetMs: 1100, LatencyMs: 99, Status: 504, ErrorCode: "queue_timeout", Outcome: outcomeHTTP504},
	}
	assignCompletionPhases(records, windows)
	if records[0].CompletionPhase != "warmup" || records[1].CompletionPhase != "normal" || records[2].CompletionPhase != "normal" {
		t.Fatalf("completion phases = %q/%q/%q", records[0].CompletionPhase, records[1].CompletionPhase, records[2].CompletionPhase)
	}
	unsent := []unsentRecord{{Index: 3, Phase: "normal", ScheduledOffsetMs: 1500, Reason: "dropped"}}
	byPhase := map[string]queueWaitSummary{"warmup": {Count: 0}, "normal": {Count: 0}}
	phasesOut := summarizePhases(windows, records, unsent, nil, byPhase)
	if phasesOut[0].Sent != 2 || phasesOut[0].Outcomes[outcomeSuccess] != 1 || phasesOut[0].Outcomes[outcomeHTTP429] != 1 {
		t.Fatalf("warmup summary = %+v", phasesOut[0])
	}
	if phasesOut[1].Sent != 1 || phasesOut[1].Dropped != 1 || phasesOut[1].Outcomes[outcomeHTTP504] != 1 {
		t.Fatalf("normal summary = %+v", phasesOut[1])
	}
	windowsOut := summarizeCompletionWindows(windows, records, total, total+500*time.Millisecond)
	if windowsOut[0].Success != 1 || *windowsOut[0].SuccessRPS != 1 {
		t.Fatalf("warmup completion window = %+v", windowsOut[0])
	}
	if windowsOut[1].Success != 0 || windowsOut[2].Name != "drain" {
		t.Fatalf("normal/drain completion windows = %+v", windowsOut)
	}
}

func TestExecuteRequestAndToolRunner(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/chat/completions" {
			hits.Add(1)
			body, _ := io.ReadAll(r.Body)
			if !strings.Contains(string(body), `"model":"mock-chat"`) {
				t.Errorf("request body missing model: %s", body)
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"id":"chatcmpl-1","object":"chat.completion","model":"mock-chat","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}`)
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()

	client, transport := newRequestClient(runConfig{MaxInflight: 4, RequestTimeout: time.Second})
	defer transport.CloseIdleConnections()
	payload, err := buildPayload(runConfig{Model: "mock-chat", PromptBytes: 32, MaxTokens: 8})
	if err != nil {
		t.Fatalf("buildPayload() error = %v", err)
	}
	rec := executeRequest(client, srv.URL+"/v1/chat/completions", payload, "test-key", "mock-chat", time.Now(), PlannedRequest{Index: 7, Phase: "warmup", At: 0})
	if rec.Outcome != outcomeSuccess || rec.Status != 200 || !rec.ValidBusiness || rec.Index != 7 || hits.Load() != 1 {
		t.Fatalf("executeRequest record = %+v hits=%d", rec, hits.Load())
	}

	// 小型合成运行：验证开放式调度非阻塞丢弃、摘要文件与恢复判定可运行。
	metricsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/gateway-metrics":
			_, _ = io.WriteString(w, "inflight{pool=\"mock-chat\"} 0\nqueue_depth{pool=\"mock-chat\"} 0\nqueue_wait_seconds_count{outcome=\"dispatched\",pool=\"mock-chat\"} 0\nrequests_total{operation=\"unary\",pool=\"mock-chat\",status_class=\"2xx\"} 0\n")
		case "/worker-metrics":
			_, _ = io.WriteString(w, "worker_active_requests 0\nmock_worker_active_requests 0\n")
		default:
			http.NotFound(w, r)
		}
	}))
	defer metricsSrv.Close()
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(50 * time.Millisecond)
		_, _ = io.WriteString(w, `{"id":"chatcmpl-1","object":"chat.completion","model":"mock-chat","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}`)
	}))
	defer slow.Close()
	outDir := t.TempDir()
	cfg := runConfig{
		GatewayURL: slow.URL, GatewayMetricsURL: metricsSrv.URL + "/gateway-metrics", WorkerMetricsURL: metricsSrv.URL + "/worker-metrics",
		APIKey: "test-key", Model: "mock-chat", PromptBytes: 32, MaxTokens: 8, MaxInflight: 1,
		RequestTimeout: time.Second, SampleInterval: 10 * time.Millisecond, LateTolerance: 100 * time.Millisecond,
		DurationScale: 1,
		DrainTimeout:  2 * time.Second, RecoveryWindow: 50 * time.Millisecond, OutDir: outDir, Pool: "mock-chat",
		Phases: []PhaseSpec{{Name: "warmup", RPS: 200, Duration: 50 * time.Millisecond}},
	}
	if err := executeRun(cfg, io.Discard); err != nil {
		t.Fatalf("executeRun() error = %v", err)
	}
	for _, name := range []string{"summary.json", "requests.jsonl", "samples.jsonl", "unsent.jsonl"} {
		if _, err := os.Stat(filepath.Join(outDir, name)); err != nil {
			t.Fatalf("missing output %s: %v", name, err)
		}
	}
	summaryBytes, err := os.ReadFile(filepath.Join(outDir, "summary.json"))
	if err != nil {
		t.Fatalf("read summary: %v", err)
	}
	var summary runSummary
	if err := json.Unmarshal(summaryBytes, &summary); err != nil {
		t.Fatalf("decode summary: %v", err)
	}
	if summary.Overall.Planned != summary.Overall.Sent+summary.Overall.Missed+summary.Overall.Dropped {
		t.Fatalf("overall conservation failed: %+v", summary.Overall)
	}
	if summary.Overall.Dropped == 0 {
		t.Fatalf("expected in-flight cap drops, summary = %+v", summary.Overall)
	}
	if !summary.Drain.RecoverySatisfied {
		t.Fatalf("expected recovery satisfied in synthetic run, drain = %+v", summary.Drain)
	}
}
