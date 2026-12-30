package gateway

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	inferencev1 "github.com/Li-PengSheng/InferGate/gen/inference/v1"
	"github.com/Li-PengSheng/InferGate/internal/observability"
	"github.com/Li-PengSheng/InferGate/internal/scheduler"
	dto "github.com/prometheus/client_model/go"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func gatherMetricFamilies(t *testing.T, gm *observability.GatewayMetrics) map[string]*dto.MetricFamily {
	t.Helper()
	mfs, err := gm.Registry().Gather()
	if err != nil {
		t.Fatalf("Gather() error = %v", err)
	}
	out := make(map[string]*dto.MetricFamily, len(mfs))
	for _, mf := range mfs {
		out[mf.GetName()] = mf
	}
	return out
}

func counterValue(mf *dto.MetricFamily, labels map[string]string) float64 {
	if mf == nil {
		return 0
	}
	for _, m := range mf.GetMetric() {
		matched := true
		for k, v := range labels {
			found := false
			for _, lp := range m.GetLabel() {
				if lp.GetName() == k && lp.GetValue() == v {
					found = true
					break
				}
			}
			if !found {
				matched = false
				break
			}
		}
		if matched {
			return m.GetCounter().GetValue()
		}
	}
	return 0
}

func histogramSampleCount(mf *dto.MetricFamily, labels map[string]string) uint64 {
	if mf == nil {
		return 0
	}
	for _, m := range mf.GetMetric() {
		matched := true
		for k, v := range labels {
			found := false
			for _, lp := range m.GetLabel() {
				if lp.GetName() == k && lp.GetValue() == v {
					found = true
					break
				}
			}
			if !found {
				matched = false
				break
			}
		}
		if matched {
			return m.GetHistogram().GetSampleCount()
		}
	}
	return 0
}

func TestGatewayMetricsRequestsTTFTStreamOutcomesAndNoSensitiveLabels(t *testing.T) {
	// D3-T02 / D3-T03 / D3-T06 / D3-T08 / D3-T09 / D3-T10 / D3-T16：
	//   - /healthz 不混入 requests_total；
	//   - 401 拒绝计入 rejected_total{reason="invalid_api_key"} 且不泄露密钥；
	//   - 直接派发不计入 queue_wait_seconds；
	//   - 正常文本流：忽略 role 帧与空串 ""，仅在首个非空文本增量记 ttft_seconds{kind="text"}，最终计 completed=1；
	//   - 纯工具流：仅记 ttft_seconds{kind="tool"}，不伪造 text TTFT；
	//   - 首帧后断流：HTTP 200 但 stream_outcomes_total{outcome="failed"}=1，completed 不增加，无 [DONE]；
	//   - 所有采集标签绝不包含 API Key、用户输入或 request_id。
	sched, err := scheduler.New(scheduler.Config{
		Instances: []scheduler.InstanceConfig{{ID: "w1", Capacity: 4}},
		Pools: []scheduler.PoolConfig{{
			Name:          "mock-chat",
			Capacity:      4,
			QueueCapacity: 4,
			MaxQueueWait:  time.Second,
			InstanceIDs:   []string{"w1"},
		}},
	})
	if err != nil {
		t.Fatalf("scheduler.New() error = %v", err)
	}
	defer func() { _ = sched.Close() }()

	gm, err := observability.NewGatewayMetrics(sched)
	if err != nil {
		t.Fatalf("NewGatewayMetrics() error = %v", err)
	}

	const (
		secretKey  = "synthetic-secret-api-key-d3"
		userPrompt = "SUPER_SECRET_USER_PROMPT_TEXT"
	)

	role := "assistant"
	emptyStr := ""
	textDelta := "hello"

	streamMode := "text"
	workerUnary := &fnUnaryWorker{fn: func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
		out := "ok"
		return &inferencev1.GenerateResponse{
			Model:        req.GetModel(),
			Message:      &inferencev1.Message{Role: "assistant", Content: &out},
			FinishReason: "stop",
		}, nil
	}}
	workerStream := &fnStreamWorker{fn: func(ctx context.Context, req *inferencev1.GenerateRequest) (GenerateChunkStream, error) {
		switch streamMode {
		case "text":
			return &seqChunkStream{chunks: []*inferencev1.GenerateChunk{
				{Payload: &inferencev1.GenerateChunk_Delta{Delta: &inferencev1.DeltaChunk{Role: &role}}},
				{Payload: &inferencev1.GenerateChunk_Delta{Delta: &inferencev1.DeltaChunk{Content: &emptyStr}}},
				{Payload: &inferencev1.GenerateChunk_Delta{Delta: &inferencev1.DeltaChunk{Content: &textDelta}}},
				{Payload: &inferencev1.GenerateChunk_Final{Final: &inferencev1.FinalChunk{FinishReason: "stop"}}},
			}}, nil
		case "tool":
			return &seqChunkStream{chunks: []*inferencev1.GenerateChunk{
				{Payload: &inferencev1.GenerateChunk_Delta{Delta: &inferencev1.DeltaChunk{Role: &role}}},
				{Payload: &inferencev1.GenerateChunk_Delta{Delta: &inferencev1.DeltaChunk{ToolCalls: []*inferencev1.ToolCallDelta{{Index: 0, Id: "call_1", Type: "function", FunctionName: "get_weather"}}}}},
				{Payload: &inferencev1.GenerateChunk_Final{Final: &inferencev1.FinalChunk{FinishReason: "tool_calls"}}},
			}}, nil
		default: // mid-stream fault after first text delta
			return &seqChunkStream{
				chunks: []*inferencev1.GenerateChunk{
					{Payload: &inferencev1.GenerateChunk_Delta{Delta: &inferencev1.DeltaChunk{Role: &role, Content: &textDelta}}},
				},
				err: status.Error(codes.Unavailable, "worker crashed mid-stream"),
			}, nil
		}
	}}

	limiter, _ := NewHandlerLimiter(8)
	router, err := NewRouter(RouterConfig{
		ServiceName:        "gateway",
		APIKey:             secretKey,
		Pool:               StaticPoolConfig{ModelAlias: "mock-chat", UpstreamModel: "mock", DefaultMaxTokens: 64, MaxOutputTokens: 256},
		RequestTimeout:     5 * time.Second,
		StreamWriteTimeout: time.Second,
		Limiter:            limiter,
		WorkerResolver:     fixedWorkerResolver(workerUnary, workerStream),
		Scheduler:          sched,
		Metrics:            gm,
	})
	if err != nil {
		t.Fatalf("NewRouter() error = %v", err)
	}

	srv := httptest.NewServer(router)
	defer srv.Close()

	// 1. /healthz 绝不计入 requests_total。
	resp, err := srv.Client().Get(srv.URL + "/healthz")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /healthz failed: %v", err)
	}
	_ = resp.Body.Close()

	// 2. 401 鉴权失败 -> rejected_total{reason="invalid_api_key"} = 1。
	req401, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/chat/completions", bytes.NewBufferString(`{"model":"mock-chat","messages":[{"role":"user","content":"`+userPrompt+`"}]}`))
	req401.Header.Set("Authorization", "Bearer wrong-key")
	r401, _ := srv.Client().Do(req401)
	_, _ = io.ReadAll(r401.Body)
	_ = r401.Body.Close()

	doStream := func(mode string) (int, string) {
		streamMode = mode
		req, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/chat/completions",
			bytes.NewBufferString(`{"model":"mock-chat","messages":[{"role":"user","content":"`+userPrompt+`"}],"stream":true}`))
		req.Header.Set("Authorization", "Bearer "+secretKey)
		req.Header.Set("Content-Type", "application/json")
		r, err := srv.Client().Do(req)
		if err != nil {
			t.Fatalf("stream request (%s) error = %v", mode, err)
		}
		raw, _ := io.ReadAll(r.Body)
		_ = r.Body.Close()
		return r.StatusCode, string(raw)
	}

	// 3. 正常文本流 -> HTTP 200 + [DONE] + ttft_seconds{kind="text"}=1 + completed=1。
	if code, body := doStream("text"); code != http.StatusOK || !strings.Contains(body, "[DONE]") {
		t.Fatalf("text stream = %d %s", code, body)
	}

	// 4. 纯工具流 -> HTTP 200 + [DONE] + ttft_seconds{kind="tool"}=1（text TTFT 仍为 1）。
	if code, body := doStream("tool"); code != http.StatusOK || !strings.Contains(body, "[DONE]") {
		t.Fatalf("tool stream = %d %s", code, body)
	}

	// 5. 首帧后断流 -> HTTP 200 + SSE error + 无 [DONE] + failed=1，completed 仍为 2。
	if code, body := doStream("fail"); code != http.StatusOK || strings.Contains(body, "[DONE]") || !strings.Contains(body, `"error"`) {
		t.Fatalf("failed mid-stream = %d %s", code, body)
	}

	byName := gatherMetricFamilies(t, gm)

	// 直接派发未排队 -> queue_wait_seconds 不应有任何样本。
	if _, hasQueueWait := byName["queue_wait_seconds"]; hasQueueWait {
		if n := histogramSampleCount(byName["queue_wait_seconds"], map[string]string{"pool": "mock-chat"}); n != 0 {
			t.Fatalf("direct dispatch recorded queue_wait_seconds count = %d, want 0", n)
		}
	}

	if got := counterValue(byName["rejected_total"], map[string]string{"pool": "unknown", "reason": "invalid_api_key"}); got != 1 {
		t.Fatalf("rejected_total{invalid_api_key} = %v, want 1", got)
	}
	if got := counterValue(byName["requests_total"], map[string]string{"pool": "mock-chat", "operation": "stream", "status_class": "2xx"}); got != 3 {
		t.Fatalf("requests_total{mock-chat,stream,2xx} = %v, want 3", got)
	}
	if got := counterValue(byName["stream_outcomes_total"], map[string]string{"pool": "mock-chat", "outcome": "completed"}); got != 2 {
		t.Fatalf("stream_outcomes_total{completed} = %v, want 2", got)
	}
	if got := counterValue(byName["stream_outcomes_total"], map[string]string{"pool": "mock-chat", "outcome": "failed"}); got != 1 {
		t.Fatalf("stream_outcomes_total{failed} = %v, want 1", got)
	}
	// 文本 TTFT 计 2 次（正常文本流 + 首帧后断流的首个文本帧），纯工具流不伪造文本 TTFT，仅计 tool TTFT 1 次。
	if got := histogramSampleCount(byName["ttft_seconds"], map[string]string{"pool": "mock-chat", "kind": "text"}); got != 2 {
		t.Fatalf("ttft_seconds{kind=text} count = %d, want 2", got)
	}
	if got := histogramSampleCount(byName["ttft_seconds"], map[string]string{"pool": "mock-chat", "kind": "tool"}); got != 1 {
		t.Fatalf("ttft_seconds{kind=tool} count = %d, want 1", got)
	}

	// D3-T16：检查所有标签值绝不泄露 API Key 或用户输入。
	for _, mf := range byName {
		for _, m := range mf.GetMetric() {
			for _, lp := range m.GetLabel() {
				v := lp.GetValue()
				if strings.Contains(v, secretKey) || strings.Contains(v, userPrompt) || lp.GetName() == "request_id" {
					t.Fatalf("sensitive or high-cardinality label leaked: %s=%q", lp.GetName(), v)
				}
			}
		}
	}
}
