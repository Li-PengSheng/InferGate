package gateway

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	inferencev1 "github.com/Li-PengSheng/InferGate/gen/inference/v1"
	"github.com/Li-PengSheng/InferGate/internal/observability"
	"github.com/Li-PengSheng/InferGate/internal/scheduler"
	dto "github.com/prometheus/client_model/go"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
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
	// D3-T11：本地 gRPC 建流与 Recv 生命周期分开统计，completed 与 failed 终态各自结算一次。
	if got := histogramSampleCount(byName["grpc_stream_open_seconds"], map[string]string{"pool": "mock-chat", "outcome": "ok"}); got != 3 {
		t.Fatalf("grpc_stream_open_seconds{ok} count = %d, want 3", got)
	}
	if got := histogramSampleCount(byName["grpc_stream_recv_seconds"], map[string]string{"pool": "mock-chat", "outcome": "completed"}); got != 2 {
		t.Fatalf("grpc_stream_recv_seconds{completed} count = %d, want 2", got)
	}
	if got := histogramSampleCount(byName["grpc_stream_recv_seconds"], map[string]string{"pool": "mock-chat", "outcome": "failed"}); got != 1 {
		t.Fatalf("grpc_stream_recv_seconds{failed} count = %d, want 1", got)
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

const metricsTestAPIKey = "synthetic-secret-api-key-d3"

func newMetricsTestScheduler(t *testing.T, capacity, queueCapacity int, maxQueueWait time.Duration) (*scheduler.Scheduler, *observability.GatewayMetrics) {
	t.Helper()
	sched, err := scheduler.New(scheduler.Config{
		Instances: []scheduler.InstanceConfig{{ID: "w1", Capacity: capacity}},
		Pools: []scheduler.PoolConfig{{
			Name:          "mock-chat",
			Capacity:      capacity,
			QueueCapacity: queueCapacity,
			MaxQueueWait:  maxQueueWait,
			InstanceIDs:   []string{"w1"},
		}},
	})
	if err != nil {
		t.Fatalf("scheduler.New() error = %v", err)
	}
	t.Cleanup(func() { _ = sched.Close() })
	gm, err := observability.NewGatewayMetrics(sched)
	if err != nil {
		t.Fatalf("NewGatewayMetrics() error = %v", err)
	}
	return sched, gm
}

func newMetricsTestRouter(t *testing.T, sched *scheduler.Scheduler, gm *observability.GatewayMetrics, unary UnaryWorkerClient, stream StreamWorkerClient, maxHandlers int, requestTimeout time.Duration) http.Handler {
	t.Helper()
	limiter, err := NewHandlerLimiter(maxHandlers)
	if err != nil {
		t.Fatalf("NewHandlerLimiter() error = %v", err)
	}
	router, err := NewRouter(RouterConfig{
		ServiceName:        "gateway",
		APIKey:             metricsTestAPIKey,
		Pool:               StaticPoolConfig{ModelAlias: "mock-chat", UpstreamModel: "mock", DefaultMaxTokens: 64, MaxOutputTokens: 256},
		RequestTimeout:     requestTimeout,
		StreamWriteTimeout: time.Second,
		Limiter:            limiter,
		WorkerResolver:     fixedWorkerResolver(unary, stream),
		Scheduler:          sched,
		Metrics:            gm,
		Logger:             slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("NewRouter() error = %v", err)
	}
	return router
}

func doMetricsChatTo(router http.Handler, w http.ResponseWriter, apiKey, body string) {
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+apiKey)
	router.ServeHTTP(w, req)
}

func doMetricsChat(router http.Handler, apiKey, body string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	doMetricsChatTo(router, rec, apiKey, body)
	return rec
}

func rejectedTotal(mf *dto.MetricFamily) float64 {
	if mf == nil {
		return 0
	}
	var total float64
	for _, m := range mf.GetMetric() {
		total += m.GetCounter().GetValue()
	}
	return total
}

type panicAfterChunkStream struct {
	chunks []*inferencev1.GenerateChunk
	idx    int
}

func (s *panicAfterChunkStream) Recv() (*inferencev1.GenerateChunk, error) {
	if s.idx < len(s.chunks) {
		ch := s.chunks[s.idx]
		s.idx++
		return ch, nil
	}
	panic("simulated panic after committed sse frame")
}

func TestGatewayMetricsPanicSettlementOrdering(t *testing.T) {
	// D3-01 回归：
	//   - 未提交响应时 panic 由 Recovery 写成 500，requests_total 只能结算一次 5xx；
	//   - 已提交 SSE 后 panic 不得篡改实际 HTTP 200，也不得重复结算请求。
	t.Run("未提交响应的panic只结算一次5xx", func(t *testing.T) {
		sched, gm := newMetricsTestScheduler(t, 2, 2, time.Second)
		unary := &fnUnaryWorker{fn: func(context.Context, *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
			panic("simulated handler panic")
		}}
		router := newMetricsTestRouter(t, sched, gm, unary, nil, 4, 2*time.Second)

		rec := doMetricsChat(router, metricsTestAPIKey, validChatBody())
		if rec.Code != http.StatusInternalServerError {
			t.Fatalf("panic status = %d, want 500", rec.Code)
		}
		byName := gatherMetricFamilies(t, gm)
		if got := counterValue(byName["requests_total"], map[string]string{"pool": "mock-chat", "operation": "unary", "status_class": "5xx"}); got != 1 {
			t.Fatalf("requests_total{5xx} = %v, want 1", got)
		}
		if got := counterValue(byName["requests_total"], map[string]string{"pool": "mock-chat", "operation": "unary", "status_class": "2xx"}); got != 0 {
			t.Fatalf("requests_total{2xx} = %v, want 0", got)
		}
		if got := rejectedTotal(byName["rejected_total"]); got != 0 {
			t.Fatalf("panic internal error must not be counted as rejection, got %v", got)
		}
	})

	t.Run("已提交SSE后panic不篡改200且不重复结算", func(t *testing.T) {
		sched, gm := newMetricsTestScheduler(t, 2, 2, time.Second)
		text := "hello"
		stream := &fnStreamWorker{fn: func(context.Context, *inferencev1.GenerateRequest) (GenerateChunkStream, error) {
			return &panicAfterChunkStream{chunks: []*inferencev1.GenerateChunk{
				{Payload: &inferencev1.GenerateChunk_Delta{Delta: &inferencev1.DeltaChunk{Content: &text}}},
			}}, nil
		}}
		unusedUnary := &fnUnaryWorker{fn: func(context.Context, *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
			t.Fatal("unary worker must not be called for stream request")
			return nil, nil
		}}
		router := newMetricsTestRouter(t, sched, gm, unusedUnary, stream, 4, 2*time.Second)

		body := `{"model":"mock-chat","messages":[{"role":"user","content":"hi"}],"stream":true}`
		rec := newDeadlineRecorder()
		doMetricsChatTo(router, rec, metricsTestAPIKey, body)
		if rec.Code != http.StatusOK {
			t.Fatalf("committed sse panic status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
		}
		if !strings.Contains(rec.Body.String(), "hello") {
			t.Fatalf("committed sse body = %q, want first delta preserved", rec.Body.String())
		}
		byName := gatherMetricFamilies(t, gm)
		if got := counterValue(byName["requests_total"], map[string]string{"pool": "mock-chat", "operation": "stream", "status_class": "2xx"}); got != 1 {
			t.Fatalf("requests_total{stream,2xx} = %v, want 1", got)
		}
		if got := counterValue(byName["requests_total"], map[string]string{"pool": "mock-chat", "operation": "stream", "status_class": "5xx"}); got != 0 {
			t.Fatalf("requests_total{stream,5xx} = %v, want 0", got)
		}
	})
}

func TestGatewayMetricsPublicRouterDoesNotExposeMetrics(t *testing.T) {
	// D3-T02：公开业务 Router 不注册 /metrics，且 /healthz、未知路径与错误方法不混入推理请求指标。
	sched, gm := newMetricsTestScheduler(t, 2, 2, time.Second)
	router := newMetricsTestRouter(t, sched, gm, &fnUnaryWorker{fn: func(context.Context, *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
		t.Fatal("worker must not be called for non-inference routes")
		return nil, nil
	}}, nil, 4, 2*time.Second)

	for _, tc := range []struct {
		method string
		path   string
		want   int
	}{
		{http.MethodGet, "/metrics", http.StatusNotFound},
		{http.MethodGet, "/healthz", http.StatusOK},
		{http.MethodGet, "/v1/chat/completions", http.StatusMethodNotAllowed},
		{http.MethodPost, "/v1/unknown", http.StatusNotFound},
	} {
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, httptest.NewRequest(tc.method, tc.path, nil))
		if rec.Code != tc.want {
			t.Fatalf("%s %s status = %d, want %d", tc.method, tc.path, rec.Code, tc.want)
		}
	}
	byName := gatherMetricFamilies(t, gm)
	if got := rejectedTotal(byName["requests_total"]); got != 0 {
		t.Fatalf("non-business routes recorded requests_total = %v, want 0", got)
	}
}

func TestGatewayMetricsRejectedTotalBoundary(t *testing.T) {
	// D3-02 回归：仅入口校验/鉴权/限流、调度准入与 Worker 准入拒绝计入 rejected_total；
	// 排队/请求超时、客户端取消、Worker 执行失败与 panic 内部错误均不得计入。
	t.Run("鉴权失败计入拒绝", func(t *testing.T) {
		sched, gm := newMetricsTestScheduler(t, 2, 2, time.Second)
		router := newMetricsTestRouter(t, sched, gm, &fnUnaryWorker{fn: func(context.Context, *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
			t.Fatal("worker must not be called for unauthorized request")
			return nil, nil
		}}, nil, 4, 2*time.Second)
		rec := doMetricsChat(router, "wrong-key", validChatBody())
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("status = %d, want 401", rec.Code)
		}
		byName := gatherMetricFamilies(t, gm)
		if got := counterValue(byName["rejected_total"], map[string]string{"pool": "unknown", "reason": "invalid_api_key"}); got != 1 {
			t.Fatalf("rejected_total{invalid_api_key} = %v, want 1", got)
		}
	})

	t.Run("队列满计入拒绝且排队超时不计入", func(t *testing.T) {
		sched, gm := newMetricsTestScheduler(t, 1, 1, 40*time.Millisecond)
		entered := make(chan struct{}, 1)
		release := make(chan struct{})
		var releaseOnce sync.Once
		unblock := func() { releaseOnce.Do(func() { close(release) }) }
		blocking := &fnUnaryWorker{fn: func(ctx context.Context, _ *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
			select {
			case entered <- struct{}{}:
			default:
			}
			select {
			case <-release:
				out := "ok"
				return &inferencev1.GenerateResponse{Model: "mock", Message: &inferencev1.Message{Role: "assistant", Content: &out}, FinishReason: "stop"}, nil
			case <-ctx.Done():
				return nil, status.FromContextError(ctx.Err()).Err()
			}
		}}
		router := newMetricsTestRouter(t, sched, gm, blocking, nil, 8, 2*time.Second)
		defer unblock()

		firstDone := make(chan *httptest.ResponseRecorder, 1)
		go func() { firstDone <- doMetricsChat(router, metricsTestAPIKey, validChatBody()) }()
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatal("first request did not enter worker")
		}

		// 第二个请求占满唯一队列名额并等待排队超时；第三个请求立刻因队满被拒绝。
		queuedDone := make(chan *httptest.ResponseRecorder, 1)
		go func() { queuedDone <- doMetricsChat(router, metricsTestAPIKey, validChatBody()) }()
		waitPoolQueued(t, sched, "mock-chat", 1, 2*time.Second)
		rec := doMetricsChat(router, metricsTestAPIKey, validChatBody())
		if rec.Code != http.StatusTooManyRequests || !strings.Contains(rec.Body.String(), `"code":"queue_full"`) {
			t.Fatalf("third request = %d %s, want 429 queue_full", rec.Code, rec.Body.String())
		}
		select {
		case queuedRec := <-queuedDone:
			if queuedRec.Code != http.StatusGatewayTimeout {
				t.Fatalf("queued request status = %d, want 504 queue_timeout", queuedRec.Code)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("queued request did not finish")
		}
		unblock()
		<-firstDone
		byName := gatherMetricFamilies(t, gm)
		if got := counterValue(byName["rejected_total"], map[string]string{"pool": "mock-chat", "reason": "queue_full"}); got != 1 {
			t.Fatalf("rejected_total{queue_full} = %v, want 1", got)
		}
		if got := counterValue(byName["rejected_total"], map[string]string{"pool": "mock-chat", "reason": "queue_timeout"}); got != 0 {
			t.Fatalf("rejected_total{queue_timeout} = %v, want 0 (timeout is expiry, not rejection)", got)
		}
	})

	t.Run("Worker准入拒绝计入排除上游执行失败", func(t *testing.T) {
		sched, gm := newMetricsTestScheduler(t, 2, 2, time.Second)
		capFull, _ := status.New(codes.ResourceExhausted, "full").WithDetails(&errdetails.ErrorInfo{Reason: "CAPACITY_FULL"})
		unary := &fnUnaryWorker{fn: func(context.Context, *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
			return nil, capFull.Err()
		}}
		router := newMetricsTestRouter(t, sched, gm, unary, nil, 4, 2*time.Second)
		rec := doMetricsChat(router, metricsTestAPIKey, validChatBody())
		if rec.Code != http.StatusTooManyRequests || !strings.Contains(rec.Body.String(), `"code":"capacity_full"`) {
			t.Fatalf("worker capacity full = %d %s", rec.Code, rec.Body.String())
		}
		byName := gatherMetricFamilies(t, gm)
		if got := counterValue(byName["rejected_total"], map[string]string{"pool": "mock-chat", "reason": "capacity_full"}); got != 1 {
			t.Fatalf("rejected_total{capacity_full} = %v, want 1", got)
		}
	})

	t.Run("Worker执行失败与请求超时客户端取消均不计入拒绝", func(t *testing.T) {
		sched, gm := newMetricsTestScheduler(t, 2, 2, time.Second)
		unary := &fnUnaryWorker{fn: func(context.Context, *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
			return nil, status.Error(codes.Internal, "execution failed")
		}}
		router := newMetricsTestRouter(t, sched, gm, unary, nil, 4, 2*time.Second)
		if rec := doMetricsChat(router, metricsTestAPIKey, validChatBody()); rec.Code != http.StatusInternalServerError {
			t.Fatalf("worker internal error status = %d, want 500", rec.Code)
		}

		// 请求超时属于 expired，不是拒绝。
		timeoutSched, timeoutGM := newMetricsTestScheduler(t, 2, 2, time.Second)
		blocking := &fnUnaryWorker{fn: func(ctx context.Context, _ *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
			<-ctx.Done()
			return nil, status.FromContextError(ctx.Err()).Err()
		}}
		timeoutRouter := newMetricsTestRouter(t, timeoutSched, timeoutGM, blocking, nil, 4, 40*time.Millisecond)
		if rec := doMetricsChat(timeoutRouter, metricsTestAPIKey, validChatBody()); rec.Code != http.StatusGatewayTimeout {
			t.Fatalf("timeout status = %d, want 504", rec.Code)
		}

		// 客户端主动取消不写响应，也不得计入拒绝。
		cancelSched, cancelGM := newMetricsTestScheduler(t, 2, 2, time.Second)
		cancelRouter := newMetricsTestRouter(t, cancelSched, cancelGM, &fnUnaryWorker{fn: func(context.Context, *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
			t.Fatal("worker must not be called for cancelled request")
			return nil, nil
		}}, nil, 4, 2*time.Second)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(validChatBody())).WithContext(ctx)
		req.Header.Set("Authorization", "Bearer "+metricsTestAPIKey)
		cancelRouter.ServeHTTP(httptest.NewRecorder(), req)

		for name, gc := range map[string]*observability.GatewayMetrics{
			"worker_internal": gm,
			"request_timeout": timeoutGM,
			"client_cancel":   cancelGM,
		} {
			byName := gatherMetricFamilies(t, gc)
			if got := rejectedTotal(byName["rejected_total"]); got != 0 {
				t.Fatalf("%s rejected_total = %v, want 0", name, got)
			}
		}
	})

	t.Run("普通Unavailable执行失败不计拒绝而结构化准入与调度无实例仍计数", func(t *testing.T) {
		// D3-06 回归：普通 Unavailable（传输失败、ErrUpstreamUnavailable、执行期间强停等）
		// 不得仅凭错误码计为 Worker 准入拒绝；只有携带明确 ErrorInfo 原因的准入拒绝才计数。
		const streamBody = `{"model":"mock-chat","messages":[{"role":"user","content":"hi"}],"stream":true}`
		unavailable := status.Error(codes.Unavailable, "backend execution unavailable")
		noopUnary := func() *fnUnaryWorker {
			return &fnUnaryWorker{fn: func(context.Context, *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
				t.Fatal("unary worker must not be called for stream request")
				return nil, nil
			}}
		}
		failureCases := []struct {
			name      string
			unary     UnaryWorkerClient
			stream    StreamWorkerClient
			body      string
			operation string
		}{
			{
				name: "Unary传输或执行失败",
				unary: &fnUnaryWorker{fn: func(context.Context, *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
					return nil, unavailable
				}},
				body:      validChatBody(),
				operation: "unary",
			},
			{
				name:  "Stream建流失败",
				unary: noopUnary(),
				stream: &fnStreamWorker{fn: func(context.Context, *inferencev1.GenerateRequest) (GenerateChunkStream, error) {
					return nil, unavailable
				}},
				body:      streamBody,
				operation: "stream",
			},
			{
				name:  "Stream首帧前Recv失败",
				unary: noopUnary(),
				stream: &fnStreamWorker{fn: func(context.Context, *inferencev1.GenerateRequest) (GenerateChunkStream, error) {
					return &seqChunkStream{err: unavailable}, nil
				}},
				body:      streamBody,
				operation: "stream",
			},
		}
		for _, tc := range failureCases {
			t.Run(tc.name, func(t *testing.T) {
				sched, gm := newMetricsTestScheduler(t, 2, 2, time.Second)
				router := newMetricsTestRouter(t, sched, gm, tc.unary, tc.stream, 4, 2*time.Second)
				rec := doMetricsChat(router, metricsTestAPIKey, tc.body)
				if rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), `"code":"worker_unavailable"`) {
					t.Fatalf("status = %d body=%s, want 503 worker_unavailable", rec.Code, rec.Body.String())
				}
				byName := gatherMetricFamilies(t, gm)
				if got := rejectedTotal(byName["rejected_total"]); got != 0 {
					t.Fatalf("plain Unavailable must not count as rejection, rejected_total = %v", got)
				}
				if got := counterValue(byName["requests_total"], map[string]string{"pool": "mock-chat", "operation": tc.operation, "status_class": "5xx"}); got != 1 {
					t.Fatalf("requests_total{%s,5xx} = %v, want 1", tc.operation, got)
				}
			})
		}

		t.Run("结构化DRAINING准入拒绝计一次", func(t *testing.T) {
			drainStatus, err := status.New(codes.Unavailable, "worker is not accepting requests").WithDetails(&errdetails.ErrorInfo{
				Reason: "DRAINING",
				Domain: "infergate.worker",
			})
			if err != nil {
				t.Fatalf("WithDetails: %v", err)
			}
			drainErr := drainStatus.Err()
			drainCases := []struct {
				name      string
				unary     UnaryWorkerClient
				stream    StreamWorkerClient
				body      string
				operation string
			}{
				{
					name: "Unary",
					unary: &fnUnaryWorker{fn: func(context.Context, *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
						return nil, drainErr
					}},
					body:      validChatBody(),
					operation: "unary",
				},
				{
					name:  "Stream建流",
					unary: noopUnary(),
					stream: &fnStreamWorker{fn: func(context.Context, *inferencev1.GenerateRequest) (GenerateChunkStream, error) {
						return nil, drainErr
					}},
					body:      streamBody,
					operation: "stream",
				},
				{
					name:  "Stream首帧前Recv",
					unary: noopUnary(),
					stream: &fnStreamWorker{fn: func(context.Context, *inferencev1.GenerateRequest) (GenerateChunkStream, error) {
						return &seqChunkStream{err: drainErr}, nil
					}},
					body:      streamBody,
					operation: "stream",
				},
			}
			for _, tc := range drainCases {
				t.Run(tc.name, func(t *testing.T) {
					sched, gm := newMetricsTestScheduler(t, 2, 2, time.Second)
					router := newMetricsTestRouter(t, sched, gm, tc.unary, tc.stream, 4, 2*time.Second)
					rec := doMetricsChat(router, metricsTestAPIKey, tc.body)
					if rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), `"code":"worker_unavailable"`) {
						t.Fatalf("draining status = %d body=%s, want 503 worker_unavailable", rec.Code, rec.Body.String())
					}
					byName := gatherMetricFamilies(t, gm)
					if got := counterValue(byName["rejected_total"], map[string]string{"pool": "mock-chat", "reason": "worker_unavailable"}); got != 1 {
						t.Fatalf("rejected_total{worker_unavailable} = %v, want 1", got)
					}
					if got := rejectedTotal(byName["rejected_total"]); got != 1 {
						t.Fatalf("rejected_total total = %v, want 1", got)
					}
					if got := counterValue(byName["requests_total"], map[string]string{"pool": "mock-chat", "operation": tc.operation, "status_class": "5xx"}); got != 1 {
						t.Fatalf("requests_total{%s,5xx} = %v, want 1", tc.operation, got)
					}
				})
			}
		})

		t.Run("调度器无可用实例仍计为拒绝", func(t *testing.T) {
			downSched, err := scheduler.New(scheduler.Config{
				Instances: []scheduler.InstanceConfig{{ID: "w1", Capacity: 1, Unavailable: true}},
				Pools: []scheduler.PoolConfig{{
					Name:          "mock-chat",
					Capacity:      1,
					QueueCapacity: 1,
					MaxQueueWait:  time.Second,
					InstanceIDs:   []string{"w1"},
				}},
			})
			if err != nil {
				t.Fatalf("scheduler.New() error = %v", err)
			}
			t.Cleanup(func() { _ = downSched.Close() })
			downGM, err := observability.NewGatewayMetrics(downSched)
			if err != nil {
				t.Fatalf("NewGatewayMetrics() error = %v", err)
			}
			router := newMetricsTestRouter(t, downSched, downGM, &fnUnaryWorker{fn: func(context.Context, *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
				t.Fatal("worker must not be called when no instance is available")
				return nil, nil
			}}, nil, 4, 2*time.Second)
			rec := doMetricsChat(router, metricsTestAPIKey, validChatBody())
			if rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), `"code":"worker_unavailable"`) {
				t.Fatalf("no backend status = %d body=%s, want 503 worker_unavailable", rec.Code, rec.Body.String())
			}
			byName := gatherMetricFamilies(t, downGM)
			if got := counterValue(byName["rejected_total"], map[string]string{"pool": "mock-chat", "reason": "worker_unavailable"}); got != 1 {
				t.Fatalf("rejected_total{worker_unavailable} = %v, want 1", got)
			}
		})
	})
}
