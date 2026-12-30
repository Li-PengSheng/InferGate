package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	inferencev1 "github.com/Li-PengSheng/InferGate/gen/inference/v1"
	"github.com/Li-PengSheng/InferGate/internal/scheduler"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const testRouterAPIKey = "synthetic-router-key-a4"

type stubWorkerClient struct {
	calls      atomic.Int32
	generateFn func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error)
}

func (s *stubWorkerClient) Generate(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
	s.calls.Add(1)
	if s.generateFn != nil {
		return s.generateFn(ctx, req)
	}
	content := "ok"
	if len(req.Messages) > 0 && req.Messages[len(req.Messages)-1].Content != nil {
		content = *req.Messages[len(req.Messages)-1].Content
	}
	return &inferencev1.GenerateResponse{
		Model: req.GetModel(),
		Message: &inferencev1.Message{
			Role:    "assistant",
			Content: &content,
		},
		FinishReason: "stop",
	}, nil
}

func newTestLocalScheduler(t *testing.T, capacity int) *scheduler.Scheduler {
	t.Helper()
	if capacity <= 0 {
		capacity = 64
	}
	sched, err := scheduler.New(scheduler.Config{
		Instances: []scheduler.InstanceConfig{{ID: "test-worker-1", Capacity: capacity}},
		Pools: []scheduler.PoolConfig{{
			Name:          "mock-chat",
			Capacity:      capacity,
			QueueCapacity: 0,
			InstanceIDs:   []string{"test-worker-1"},
		}},
	})
	if err != nil {
		t.Fatalf("scheduler.New: %v", err)
	}
	t.Cleanup(func() { _ = sched.Close() })
	return sched
}

func newTestDualPoolScheduler(t *testing.T, localCap, remoteCap, remoteQueueCap int) *scheduler.Scheduler {
	t.Helper()
	if localCap <= 0 {
		localCap = 64
	}
	if remoteCap <= 0 {
		remoteCap = 64
	}
	remoteWait := time.Duration(0)
	if remoteQueueCap > 0 {
		remoteWait = 2 * time.Second
	}
	sched, err := scheduler.New(scheduler.Config{
		Instances: []scheduler.InstanceConfig{{ID: "test-worker-1", Capacity: localCap}},
		Pools: []scheduler.PoolConfig{
			{
				Name:          "mock-chat",
				Capacity:      localCap,
				QueueCapacity: 0,
				InstanceIDs:   []string{"test-worker-1"},
			},
			{
				Name:          "remote-chat",
				Capacity:      remoteCap,
				QueueCapacity: remoteQueueCap,
				MaxQueueWait:  remoteWait,
				Direct:        true,
			},
		},
	})
	if err != nil {
		t.Fatalf("scheduler.New(dual): %v", err)
	}
	t.Cleanup(func() { _ = sched.Close() })
	return sched
}

func waitPoolZero(t *testing.T, sched *scheduler.Scheduler, pool string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		snap, ok := sched.PoolSnapshot(pool)
		if ok && snap.Running == 0 && snap.Queued == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("scheduler pool %q did not drain to 0 within %v: %+v", pool, timeout, snap)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func waitPoolRunning(t *testing.T, sched *scheduler.Scheduler, pool string, want int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		snap, ok := sched.PoolSnapshot(pool)
		if ok && snap.Running == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("scheduler pool %q Running = %d, want %d within %v", pool, snap.Running, want, timeout)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func newTestRouter(t *testing.T, maxHandlers int, timeout time.Duration, client UnaryWorkerClient) (http.Handler, *HandlerLimiter, *bytes.Buffer) {
	t.Helper()
	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))
	limiter, err := NewHandlerLimiter(maxHandlers)
	if err != nil {
		t.Fatalf("NewHandlerLimiter: %v", err)
	}
	sched := newTestLocalScheduler(t, maxHandlers)
	router, err := NewRouter(RouterConfig{
		ServiceName:    "gateway",
		APIKey:         testRouterAPIKey,
		Pool:           testPoolConfig(),
		RequestTimeout: timeout,
		Limiter:        limiter,
		WorkerResolver: fixedWorkerResolver(client, nil),
		Scheduler:      sched,
		Logger:         logger,
	})
	if err != nil {
		t.Fatalf("NewRouter: %v", err)
	}
	return router, limiter, &logBuf
}

func validChatBody() string {
	return `{"model":"mock-chat","messages":[{"role":"user","content":"你好 InferGate"}]}`
}

func decodeErrorEnvelope(t *testing.T, body []byte) ErrorResponse {
	t.Helper()
	var env ErrorResponse
	if err := json.Unmarshal(body, &env); err != nil {
		t.Fatalf("unmarshal error envelope %q: %v", string(body), err)
	}
	if env.Error.Message == "" || env.Error.Type == "" || env.Error.Code == "" {
		t.Fatalf("error envelope missing required fields: %+v", env)
	}
	return env
}

func TestRouterAuthAndRequestID(t *testing.T) {
	stub := &stubWorkerClient{}
	router, limiter, logBuf := newTestRouter(t, 4, 2*time.Second, stub)

	authFailCases := []struct {
		name   string
		header string
		query  string
	}{
		{"缺失 Authorization Header", "", ""},
		{"错误方案 Basic", "Basic dXNlcjpwYXNz", ""},
		{"缺少 Bearer 空格分隔", "Bearer" + testRouterAPIKey, ""},
		{"空 Bearer Token", "Bearer ", ""},
		{"错误 Key", "Bearer wrong-key", ""},
		{"禁止通过 URL Query 传 Key", "", "?api_key=" + testRouterAPIKey},
	}

	for _, tc := range authFailCases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions"+tc.query, strings.NewReader(validChatBody()))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("X-Request-ID", "client-spoofed-id")
			if tc.header != "" {
				req.Header.Set("Authorization", tc.header)
			}

			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, req)

			if rec.Code != http.StatusUnauthorized {
				t.Fatalf("status = %d, want 401 (body=%s)", rec.Code, rec.Body.String())
			}
			reqID := rec.Header().Get("X-Request-ID")
			if reqID == "" || reqID == "client-spoofed-id" {
				t.Fatalf("X-Request-ID = %q, must be newly generated by gateway", reqID)
			}
			env := decodeErrorEnvelope(t, rec.Body.Bytes())
			if env.Error.Code != "invalid_api_key" {
				t.Fatalf("error code = %q, want invalid_api_key", env.Error.Code)
			}
		})
	}

	// 鉴权失败绝不能进入 RPC，也不得泄漏入口名额。
	if got := stub.calls.Load(); got != 0 {
		t.Fatalf("worker RPC calls = %d, want 0 after auth failures", got)
	}
	if got := limiter.Active(); got != 0 {
		t.Fatalf("limiter.Active() = %d, want 0", got)
	}
	if strings.Contains(logBuf.String(), testRouterAPIKey) {
		t.Fatalf("logs must never contain API key: %s", logBuf.String())
	}
}

func TestRouterSuccessCapturesGenerateRequestAndUniqueRequestIDs(t *testing.T) {
	// 触发条件：合法 Bearer 鉴权并发起请求，同时检查捕获到的真实 GenerateRequest 字段与并发 Request ID 唯一性。
	var capturedMu sync.Mutex
	var captured *inferencev1.GenerateRequest

	stub := &stubWorkerClient{
		generateFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
			capturedMu.Lock()
			captured = req
			capturedMu.Unlock()
			out := "响应文本"
			return &inferencev1.GenerateResponse{
				Model:        "mock",
				Message:      &inferencev1.Message{Role: "assistant", Content: &out},
				FinishReason: "stop",
			}, nil
		},
	}

	router, limiter, _ := newTestRouter(t, 16, 2*time.Second, stub)

	body := `{"model":"mock-chat","messages":[{"role":"user","content":"测试提示词"}],"max_tokens":256}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
	req.Header.Set("X-Request-ID", "untrusted-client-id")

	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	reqID := rec.Header().Get("X-Request-ID")
	if reqID == "" || reqID == "untrusted-client-id" {
		t.Fatalf("X-Request-ID = %q, must be newly generated", reqID)
	}

	capturedMu.Lock()
	gotReq := captured
	capturedMu.Unlock()
	if gotReq == nil {
		t.Fatal("worker did not receive GenerateRequest")
	}
	if gotReq.GetRequestId() != reqID {
		t.Fatalf("GenerateRequest.request_id = %q, want response X-Request-ID %q", gotReq.GetRequestId(), reqID)
	}
	if gotReq.GetModel() != "mock" {
		t.Fatalf("GenerateRequest.model = %q, want upstream model mock", gotReq.GetModel())
	}
	if gotReq.GetMaxTokens() != 256 {
		t.Fatalf("GenerateRequest.max_tokens = %d, want 256", gotReq.GetMaxTokens())
	}

	var resp ChatCompletionResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal response: %v", err)
	}
	if resp.Model != "mock-chat" {
		t.Fatalf("response model = %q, want alias mock-chat", resp.Model)
	}
	if len(resp.Choices) != 1 || resp.Choices[0].Message.Content == nil || *resp.Choices[0].Message.Content != "响应文本" {
		t.Fatalf("unexpected response choices: %+v", resp.Choices)
	}

	// 并发请求生成的 X-Request-ID 必须全部唯一。
	const n = 32
	ids := make(chan string, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(validChatBody()))
			r.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
			w := httptest.NewRecorder()
			router.ServeHTTP(w, r)
			ids <- w.Header().Get("X-Request-ID")
		}()
	}
	wg.Wait()
	close(ids)

	seen := make(map[string]struct{}, n)
	for id := range ids {
		if id == "" {
			t.Fatal("empty X-Request-ID in concurrent response")
		}
		if _, dup := seen[id]; dup {
			t.Fatalf("duplicate X-Request-ID %q", id)
		}
		seen[id] = struct{}{}
	}
	if got := limiter.Active(); got != 0 {
		t.Fatalf("limiter.Active() = %d, want 0", got)
	}
}

func TestRouterBodySizeLimit(t *testing.T) {
	stub := &stubWorkerClient{}
	router, limiter, _ := newTestRouter(t, 4, 2*time.Second, stub)

	prefix := `{"model":"mock-chat","messages":[{"role":"user","content":"`
	suffix := `"}]}`
	overhead := len(prefix) + len(suffix)

	t.Run("恰好等于 1 MiB 的合法 JSON 成功通过", func(t *testing.T) {
		exactLen := int(MaxRequestBodyBytes) - overhead
		payload := prefix + strings.Repeat("a", exactLen) + suffix
		if int64(len(payload)) != MaxRequestBodyBytes {
			t.Fatalf("payload len = %d, want %d", len(payload), MaxRequestBodyBytes)
		}

		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(payload))
		req.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("exact 1 MiB status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
		}
	})

	t.Run("声明 Content-Length 超过 1 MiB 返回 413", func(t *testing.T) {
		overLen := int(MaxRequestBodyBytes) - overhead + 1
		payload := prefix + strings.Repeat("a", overLen) + suffix

		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(payload))
		req.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("status = %d, want 413", rec.Code)
		}
		env := decodeErrorEnvelope(t, rec.Body.Bytes())
		if env.Error.Code != "request_too_large" {
			t.Fatalf("code = %q, want request_too_large", env.Error.Code)
		}
	})

	t.Run("缺失 Content-Length（chunked）超限返回 413", func(t *testing.T) {
		overLen := int(MaxRequestBodyBytes) - overhead + 16
		payload := prefix + strings.Repeat("b", overLen) + suffix

		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", io.NopCloser(strings.NewReader(payload)))
		req.ContentLength = -1
		req.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("chunked oversized status = %d, want 413 (body=%s)", rec.Code, rec.Body.String())
		}
		if rec.Header().Get("X-Request-ID") == "" {
			t.Fatal("413 response missing X-Request-ID")
		}
	})

	t.Run("合法小 JSON 后尾随超限空白仍触发 413", func(t *testing.T) {
		payload := validChatBody() + strings.Repeat(" ", int(MaxRequestBodyBytes))
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", io.NopCloser(strings.NewReader(payload)))
		req.ContentLength = -1
		req.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("trailing oversized status = %d, want 413 (body=%s)", rec.Code, rec.Body.String())
		}
	})

	if got := limiter.Active(); got != 0 {
		t.Fatalf("limiter.Active() = %d, want 0", got)
	}
}

func TestRouterEntryHandlerLimitAndHealthzExempt(t *testing.T) {
	// 触发条件：Gateway 入口上限为 1，首个请求阻塞在 RPC 中；第二个业务请求到达时立即返回 429，
	// 同时 /healthz 不受鉴权和入口容量影响，继续返回 200。
	entered := make(chan struct{})
	release := make(chan struct{})

	stub := &stubWorkerClient{
		generateFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
			close(entered)
			select {
			case <-release:
				out := "done"
				return &inferencev1.GenerateResponse{
					Model:        "mock",
					Message:      &inferencev1.Message{Role: "assistant", Content: &out},
					FinishReason: "stop",
				}, nil
			case <-ctx.Done():
				return nil, status.FromContextError(ctx.Err()).Err()
			}
		},
	}

	router, limiter, _ := newTestRouter(t, 1, 5*time.Second, stub)

	firstDone := make(chan int, 1)
	go func() {
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(validChatBody()))
		req.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		firstDone <- rec.Code
	}()

	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("first request did not enter RPC")
	}

	// 第二个业务请求必须立即返回 429，且绝不调用 Worker RPC。
	req2 := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(validChatBody()))
	req2.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
	rec2 := httptest.NewRecorder()
	router.ServeHTTP(rec2, req2)

	if rec2.Code != http.StatusTooManyRequests {
		t.Fatalf("second request status = %d, want 429 (body=%s)", rec2.Code, rec2.Body.String())
	}
	env := decodeErrorEnvelope(t, rec2.Body.Bytes())
	if env.Error.Code != "max_handlers_reached" {
		t.Fatalf("429 code = %q, want max_handlers_reached", env.Error.Code)
	}
	if rec2.Header().Get("X-Request-ID") == "" {
		t.Fatal("429 response missing X-Request-ID")
	}
	if got := stub.calls.Load(); got != 1 {
		t.Fatalf("rejected request must not reach RPC: calls = %d, want 1", got)
	}

	// /healthz 不受鉴权和入口容量满载影响。
	hReq := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	hRec := httptest.NewRecorder()
	router.ServeHTTP(hRec, hReq)
	if hRec.Code != http.StatusOK {
		t.Fatalf("/healthz status = %d, want 200", hRec.Code)
	}

	close(release)
	select {
	case code := <-firstDone:
		if code != http.StatusOK {
			t.Fatalf("first request status = %d, want 200", code)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("first request did not complete after release")
	}

	if got := limiter.Active(); got != 0 {
		t.Fatalf("limiter.Active() after completion = %d, want 0", got)
	}
}

func TestRouterPanicRecoveryReleasesSlotWithoutLeakingSecrets(t *testing.T) {
	// 触发条件：下游客户端内部发生 panic。
	// 可观察结果：SafeRecovery 捕获并返回 500 JSON 信封与 X-Request-ID，入口名额归零，
	// 日志绝不泄露 Authorization Key 或用户提示词。
	stub := &stubWorkerClient{
		generateFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
			panic("simulated downstream panic")
		},
	}

	router, limiter, logBuf := newTestRouter(t, 1, 2*time.Second, stub)

	secretPrompt := "SENSITIVE_PROMPT_SHOULD_NOT_BE_LOGGED"
	body := `{"model":"mock-chat","messages":[{"role":"user","content":"` + secretPrompt + `"}]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+testRouterAPIKey)

	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("panic status = %d, want 500", rec.Code)
	}
	if rec.Header().Get("X-Request-ID") == "" {
		t.Fatal("500 panic response missing X-Request-ID")
	}
	decodeErrorEnvelope(t, rec.Body.Bytes())

	if got := limiter.Active(); got != 0 {
		t.Fatalf("limiter.Active() after panic = %d, want 0", got)
	}
	logs := logBuf.String()
	if strings.Contains(logs, testRouterAPIKey) || strings.Contains(logs, secretPrompt) {
		t.Fatalf("panic logs leaked sensitive content: %s", logs)
	}
}

func TestRouterErrorMappingAndDeadlinePropagation(t *testing.T) {
	t.Run("Worker 返回 CAPACITY_FULL 映射为 429", func(t *testing.T) {
		st, _ := status.New(codes.ResourceExhausted, "full").WithDetails(&errdetails.ErrorInfo{
			Reason: "CAPACITY_FULL",
		})
		stub := &stubWorkerClient{
			generateFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
				return nil, st.Err()
			},
		}
		router, limiter, _ := newTestRouter(t, 4, 2*time.Second, stub)
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(validChatBody()))
		req.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusTooManyRequests {
			t.Fatalf("status = %d, want 429", rec.Code)
		}
		env := decodeErrorEnvelope(t, rec.Body.Bytes())
		if env.Error.Code != "capacity_full" {
			t.Fatalf("code = %q, want capacity_full", env.Error.Code)
		}
		if limiter.Active() != 0 {
			t.Fatalf("limiter leaked: %d", limiter.Active())
		}
	})

	t.Run("遵守调用方更早的 Context Deadline 且入口超时返回 504", func(t *testing.T) {
		var observedRemaining time.Duration
		stub := &stubWorkerClient{
			generateFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
				dl, ok := ctx.Deadline()
				if !ok {
					t.Error("RPC context missing deadline")
				} else {
					observedRemaining = time.Until(dl)
				}
				<-ctx.Done()
				return nil, status.FromContextError(ctx.Err()).Err()
			},
		}
		// Gateway 配置较长超时 10s，但调用方上下文仅剩 80ms。
		router, limiter, _ := newTestRouter(t, 4, 10*time.Second, stub)
		reqCtx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
		defer cancel()

		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(validChatBody())).WithContext(reqCtx)
		req.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusGatewayTimeout {
			t.Fatalf("status = %d, want 504", rec.Code)
		}
		if observedRemaining > 500*time.Millisecond {
			t.Fatalf("RPC deadline (%v) did not honor earlier caller deadline", observedRemaining)
		}
		if limiter.Active() != 0 {
			t.Fatalf("limiter leaked after timeout: %d", limiter.Active())
		}
	})

	t.Run("HTTP 客户端取消不伪造 200 且释放入口名额", func(t *testing.T) {
		entered := make(chan struct{})
		stub := &stubWorkerClient{
			generateFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
				close(entered)
				<-ctx.Done()
				return nil, status.FromContextError(ctx.Err()).Err()
			},
		}
		router, limiter, logBuf := newTestRouter(t, 1, 5*time.Second, stub)
		reqCtx, cancel := context.WithCancel(context.Background())

		done := make(chan *httptest.ResponseRecorder, 1)
		go func() {
			req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(validChatBody())).WithContext(reqCtx)
			req.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, req)
			done <- rec
		}()

		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatal("request did not enter RPC")
		}
		cancel()

		select {
		case rec := <-done:
			if rec.Body.Len() != 0 && rec.Code == http.StatusOK {
				t.Fatalf("canceled request must not write 200 OK body: %s", rec.Body.String())
			}
		case <-time.After(2 * time.Second):
			t.Fatal("handler did not exit after client cancel")
		}

		if limiter.Active() != 0 {
			t.Fatalf("limiter leaked after client cancel: %d", limiter.Active())
		}
		if !strings.Contains(logBuf.String(), "cancelled") {
			t.Fatalf("expected cancellation log, got: %s", logBuf.String())
		}
	})
}

func TestRouterNoAutoRedirectAndUniformRouteErrors(t *testing.T) {
	// 触发条件：在真实 TCP HTTP 服务上关闭客户端自动跟随重定向，检查尾斜杠路径、未知路径与错误方法。
	// 可观察结果：不发生 301/307 自动重定向，不绕开全局 RequestID 中间件，均返回统一 JSON 错误信封。
	stub := &stubWorkerClient{}
	addr, limiter := startRealHTTPGateway(t, 4, 2*time.Second, stub)

	client := &http.Client{
		Timeout: 2 * time.Second,
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	defer client.CloseIdleConnections()

	tests := []struct {
		name       string
		method     string
		path       string
		wantStatus int
		wantCode   string
	}{
		{
			name:       "POST 尾斜杠 /v1/chat/completions/ 不应 307 重定向",
			method:     http.MethodPost,
			path:       "/v1/chat/completions/",
			wantStatus: http.StatusNotFound,
			wantCode:   "route_not_found",
		},
		{
			name:       "GET 尾斜杠 /healthz/ 不应 301 重定向",
			method:     http.MethodGet,
			path:       "/healthz/",
			wantStatus: http.StatusNotFound,
			wantCode:   "route_not_found",
		},
		{
			name:       "未知 API 路径返回统一 404",
			method:     http.MethodPost,
			path:       "/v1/unknown",
			wantStatus: http.StatusNotFound,
			wantCode:   "route_not_found",
		},
		{
			name:       "已注册路径使用错误 HTTP 方法返回统一 405",
			method:     http.MethodGet,
			path:       "/v1/chat/completions",
			wantStatus: http.StatusMethodNotAllowed,
			wantCode:   "method_not_allowed",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var body io.Reader
			if tc.method == http.MethodPost {
				body = strings.NewReader(validChatBody())
			}
			req, err := http.NewRequest(tc.method, "http://"+addr+tc.path, body)
			if err != nil {
				t.Fatalf("new request: %v", err)
			}
			req.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
			resp, err := client.Do(req)
			if err != nil {
				t.Fatalf("do request: %v", err)
			}
			raw, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()

			if resp.StatusCode != tc.wantStatus {
				t.Fatalf("status = %d (Location=%q), want %d (body=%q)",
					resp.StatusCode, resp.Header.Get("Location"), tc.wantStatus, string(raw))
			}
			if resp.Header.Get(HeaderRequestID) == "" {
				t.Fatalf("missing X-Request-ID on %s %s (status=%d)", tc.method, tc.path, resp.StatusCode)
			}
			env := decodeErrorEnvelope(t, raw)
			if env.Error.Code != tc.wantCode {
				t.Fatalf("error code = %q, want %q", env.Error.Code, tc.wantCode)
			}
		})
	}

	// 正常路径不受影响。
	hResp, err := client.Get("http://" + addr + "/healthz")
	if err != nil {
		t.Fatalf("GET /healthz: %v", err)
	}
	_, _ = io.Copy(io.Discard, hResp.Body)
	_ = hResp.Body.Close()
	if hResp.StatusCode != http.StatusOK || hResp.Header.Get(HeaderRequestID) == "" {
		t.Fatalf("GET /healthz status=%d reqID=%q, want 200 with X-Request-ID", hResp.StatusCode, hResp.Header.Get(HeaderRequestID))
	}

	if got := stub.calls.Load(); got != 0 {
		t.Fatalf("worker RPC calls = %d, want 0", got)
	}
	if got := limiter.Active(); got != 0 {
		t.Fatalf("limiter.Active() = %d, want 0", got)
	}
}

func TestRouterDuplicateAndAmbiguousAuthorizationHeaders(t *testing.T) {
	// 触发条件：向同一请求注入单个正确/错误 Bearer、重复 Authorization Header 或逗号拼接凭据。
	// 可观察结果：仅单个合法 Bearer 返回 200；所有重复、歧义或空 Authorization Header 均返回 401，
	// 不发起 Worker RPC，不向日志或响应泄露密钥。
	stub := &stubWorkerClient{}
	router, limiter, logBuf := newTestRouter(t, 4, 2*time.Second, stub)

	t.Run("单个正确 Bearer 成功", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(validChatBody()))
		req.Header.Add("Authorization", "Bearer "+testRouterAPIKey)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", rec.Code)
		}
	})
	if got := stub.calls.Load(); got != 1 {
		t.Fatalf("calls = %d, want 1", got)
	}

	rejectCases := []struct {
		name    string
		headers []string
	}{
		{"单个错误 Bearer", []string{"Bearer wrong-key"}},
		{"两个完全相同的正确 Bearer", []string{"Bearer " + testRouterAPIKey, "Bearer " + testRouterAPIKey}},
		{"正确 Bearer 加错误 Bearer", []string{"Bearer " + testRouterAPIKey, "Bearer wrong-key"}},
		{"错误 Bearer 加正确 Bearer", []string{"Bearer wrong-key", "Bearer " + testRouterAPIKey}},
		{"逗号拼接凭据（带空格）", []string{"Bearer " + testRouterAPIKey + ", Bearer wrong-key"}},
		{"逗号拼接凭据（无空格）", []string{"Bearer " + testRouterAPIKey + ",Bearer wrong-key"}},
		{"空 Authorization Header", []string{""}},
		{"正确 Bearer 加空 Authorization Header", []string{"Bearer " + testRouterAPIKey, ""}},
	}

	for _, tc := range rejectCases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(validChatBody()))
			for _, h := range tc.headers {
				req.Header.Add("Authorization", h)
			}
			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, req)

			if rec.Code != http.StatusUnauthorized {
				t.Fatalf("status = %d, want 401 (body=%s)", rec.Code, rec.Body.String())
			}
			if rec.Header().Get(HeaderRequestID) == "" {
				t.Fatal("401 response missing X-Request-ID")
			}
			env := decodeErrorEnvelope(t, rec.Body.Bytes())
			if env.Error.Code != "invalid_api_key" {
				t.Fatalf("error code = %q, want invalid_api_key", env.Error.Code)
			}
			if strings.Contains(rec.Body.String(), testRouterAPIKey) {
				t.Fatalf("401 body leaked API key: %s", rec.Body.String())
			}
		})
	}

	if got := stub.calls.Load(); got != 1 {
		t.Fatalf("rejected auth requests must not invoke RPC: calls = %d, want 1", got)
	}
	if got := limiter.Active(); got != 0 {
		t.Fatalf("limiter.Active() = %d, want 0", got)
	}
	if strings.Contains(logBuf.String(), testRouterAPIKey) {
		t.Fatalf("logs leaked API key: %s", logBuf.String())
	}
}

type testSingleWorkerResolver struct {
	unary  UnaryWorkerClient
	stream StreamWorkerClient
}

func (r testSingleWorkerResolver) Resolve(_ string) (UnaryWorkerClient, StreamWorkerClient, bool) {
	return r.unary, r.stream, r.unary != nil
}

func fixedWorkerResolver(unary UnaryWorkerClient, stream StreamWorkerClient) WorkerClientResolver {
	if stream == nil {
		if sc, ok := unary.(StreamWorkerClient); ok {
			stream = sc
		}
	}
	return testSingleWorkerResolver{unary: unary, stream: stream}
}
