package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	inferencev1 "github.com/Li-PengSheng/InferGate/gen/inference/v1"
	"github.com/Li-PengSheng/InferGate/internal/backend"
	"github.com/Li-PengSheng/InferGate/internal/scheduler"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type gatewayRemoteClientAdapter struct {
	*backend.OpenAICompatClient
}

func (a gatewayRemoteClientAdapter) GenerateStream(ctx context.Context, req *inferencev1.GenerateRequest, includeUsage bool) (GenerateChunkStream, error) {
	return a.OpenAICompatClient.GenerateStream(ctx, req, includeUsage)
}

func newDualPoolRouterForTest(
	t *testing.T,
	maxHandlers int,
	remoteMaxConc int,
	workerClient UnaryWorkerClient,
	streamClient StreamWorkerClient,
	remoteClient RemotePoolClient,
) (http.Handler, *HandlerLimiter, *scheduler.Scheduler) {
	t.Helper()
	limiter, err := NewHandlerLimiter(maxHandlers)
	if err != nil {
		t.Fatalf("NewHandlerLimiter: %v", err)
	}
	// B2 回归用例显式使用 QueueCapacity=0，验证禁用排队时满载立即返回 429 remote_capacity_full。
	sched := newTestDualPoolScheduler(t, maxHandlers, remoteMaxConc, 0)
	r, err := NewRouter(RouterConfig{
		ServiceName: "gateway",
		APIKey:      testRouterAPIKey,
		Pool: StaticPoolConfig{
			ModelAlias:       "mock-chat",
			UpstreamModel:    "mock",
			DefaultMaxTokens: 512,
			MaxOutputTokens:  4096,
		},
		RequestTimeout:     5 * time.Second,
		StreamWriteTimeout: 2 * time.Second,
		MaxSSEEventBytes:   DefaultMaxSSEEventBytes,
		Limiter:            limiter,
		Scheduler:          sched,
		WorkerClient:       workerClient,
		StreamClient:       streamClient,
		RemotePool: &StaticPoolConfig{
			ModelAlias:       "remote-chat",
			UpstreamModel:    "upstream-chat-v1",
			DefaultMaxTokens: 2048,
			MaxOutputTokens:  4096,
		},
		RemoteRequestTimeout: 5 * time.Second,
		RemoteClient:         remoteClient,
		Logger:               slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("NewRouter: %v", err)
	}
	return r, limiter, sched
}

func TestGatewayRemotePoolWorksWhenWorkerOfflineAndIsolatesCredentials(t *testing.T) {
	// 触发条件：Worker 客户端始终返回 Unavailable（模拟 Worker 完全离线），
	// 客户端分别向 remote-chat 发起 Unary（含合成工具调用/null content）与 Streaming 请求。
	// 可观察结果：
	//   - 远程池完全不依赖 Worker 在线，Unary 与 SSE 均返回 200；
	//   - 对外响应保留配置别名 remote-chat，绝不暴露上游模型名 upstream-chat-v1；
	//   - 上游收到的是独立远程凭据而非调用方 Gateway API Key；
	//   - 直接提交上游模型名返回 404；本地池返回 503；两端限流计数最终归零。
	const remoteSecret = "synthetic-remote-provider-key"
	var workerCalls atomic.Int32
	var lastAuth atomic.Value

	remoteSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lastAuth.Store(r.Header.Get("Authorization"))
		var req struct {
			Model     string `json:"model"`
			Stream    bool   `json:"stream"`
			MaxTokens int32  `json:"max_tokens"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req.Model != "upstream-chat-v1" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if !req.Stream {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{
				"id":"up-1",
				"model":"upstream-chat-v1",
				"choices":[{
					"index":0,
					"message":{
						"role":"assistant",
						"content":null,
						"tool_calls":[{
							"id":"call_1",
							"type":"function",
							"function":{"name":"get_status","arguments":"{\"svc\":\"api\"}"}
						}]
					},
					"finish_reason":"tool_calls"
				}],
				"usage":{"prompt_tokens":10,"completion_tokens":0,"total_tokens":10}
			}`))
			return
		}

		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		flusher := w.(http.Flusher)
		events := []string{
			`data: {"choices":[{"index":0,"delta":{"role":"assistant","content":"你好，"},"finish_reason":null}]}` + "\n\n",
			`data: {"choices":[{"index":0,"delta":{"content":"远程流"},"finish_reason":null}]}` + "\n\n",
			`data: {"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}` + "\n\n",
			`data: {"choices":[],"usage":{"prompt_tokens":8,"completion_tokens":3,"total_tokens":11}}` + "\n\n",
			"data: [DONE]\n\n",
		}
		for _, ev := range events {
			_, _ = w.Write([]byte(ev))
			flusher.Flush()
		}
	}))
	defer remoteSrv.Close()

	remoteClient, err := backend.NewOpenAICompatClient(remoteSrv.URL+"/v1", remoteSecret)
	if err != nil {
		t.Fatalf("NewOpenAICompatClient: %v", err)
	}
	defer remoteClient.Close()

	offlineWorker := &stubStreamWorkerClient{
		generateFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
			workerCalls.Add(1)
			return nil, status.Error(codes.Unavailable, "worker offline")
		},
		streamFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (GenerateChunkStream, error) {
			workerCalls.Add(1)
			return nil, status.Error(codes.Unavailable, "worker offline")
		},
	}

	router, lim, sched := newDualPoolRouterForTest(
		t, 8, 2, offlineWorker, offlineWorker, gatewayRemoteClientAdapter{OpenAICompatClient: remoteClient},
	)

	// 1. 远程 Unary：带合成工具回填，验证 null content、显式零 usage、别名保留与凭据隔离。
	req1 := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{
		"model":"remote-chat",
		"messages":[
			{"role":"user","content":"查状态"},
			{"role":"assistant","content":null,"tool_calls":[{"id":"call_0","type":"function","function":{"name":"get_status","arguments":"{\"svc\":\"db\"}"}}]},
			{"role":"tool","tool_call_id":"call_0","content":"ok"}
		]
	}`))
	req1.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
	w1 := httptest.NewRecorder()
	router.ServeHTTP(w1, req1)

	if w1.Code != http.StatusOK {
		t.Fatalf("remote unary status = %d, want 200 (body=%s)", w1.Code, w1.Body.String())
	}
	if workerCalls.Load() != 0 {
		t.Fatalf("workerCalls = %d, want 0 for remote pool request", workerCalls.Load())
	}
	if gotAuth, _ := lastAuth.Load().(string); gotAuth != "Bearer "+remoteSecret {
		t.Fatalf("upstream auth = %q, want Bearer <remoteSecret> (never caller key)", gotAuth)
	}
	if !strings.Contains(w1.Body.String(), `"model":"remote-chat"`) || strings.Contains(w1.Body.String(), "upstream-chat-v1") {
		t.Fatalf("response model alias leak: %s", w1.Body.String())
	}
	if !strings.Contains(w1.Body.String(), `"content":null`) || !strings.Contains(w1.Body.String(), `"completion_tokens":0`) {
		t.Fatalf("expected null content and explicit zero completion_tokens, got %s", w1.Body.String())
	}

	// 2. 远程 SSE 流式（复用 B1 唯一 SSE 状态机）。
	req2 := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{
		"model":"remote-chat",
		"messages":[{"role":"user","content":"流式测试"}],
		"stream":true,
		"stream_options":{"include_usage":true}
	}`))
	req2.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
	w2 := newDeadlineRecorder()
	router.ServeHTTP(w2, req2)

	if w2.Code != http.StatusOK {
		t.Fatalf("remote stream status = %d, want 200 (body=%s)", w2.Code, w2.Body.String())
	}
	events := parseSSEDataEvents(t, w2.Body.String())
	if len(events) != 5 || events[len(events)-1] != "[DONE]" {
		t.Fatalf("events = %v, want 5 events ending with [DONE]", events)
	}
	if !strings.Contains(events[0], `"model":"remote-chat"`) || strings.Contains(w2.Body.String(), "upstream-chat-v1") {
		t.Fatalf("SSE response exposed upstream model: %s", w2.Body.String())
	}

	// 3. 直接提交上游模型名返回 404；请求离线本地池返回 503。
	req3 := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"upstream-chat-v1","messages":[{"role":"user","content":"hi"}]}`))
	req3.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
	w3 := httptest.NewRecorder()
	router.ServeHTTP(w3, req3)
	if w3.Code != http.StatusNotFound {
		t.Fatalf("raw upstream model status = %d, want 404", w3.Code)
	}

	req4 := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"mock-chat","messages":[{"role":"user","content":"hi"}]}`))
	req4.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
	w4 := httptest.NewRecorder()
	router.ServeHTTP(w4, req4)
	if w4.Code != http.StatusServiceUnavailable {
		t.Fatalf("offline worker local pool status = %d, want 503", w4.Code)
	}

	if lim.Active() != 0 {
		t.Fatalf("entry limiter not drained: entry=%d", lim.Active())
	}
	waitPoolZero(t, sched, "mock-chat", time.Second)
	waitPoolZero(t, sched, "remote-chat", time.Second)
}

func TestGatewayRemoteAndLocalPoolConcurrencyIsolation(t *testing.T) {
	// 触发条件：
	//   1. 远程池并发上限为 1 且被一个长请求占满 -> 第二条远程请求立即 429 remote_capacity_full（不触碰 Worker），
	//      同时本地池请求依然正常返回 200；
	//   2. 本地池 Worker 返回 CAPACITY_FULL -> 本地池返回 429 capacity_full，同时远程池请求依然正常返回 200。
	remoteEntered := make(chan struct{})
	remoteRelease := make(chan struct{})
	var blockRemote atomic.Bool
	blockRemote.Store(true)

	remoteSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if blockRemote.Load() {
			select {
			case <-remoteEntered:
			default:
				close(remoteEntered)
			}
			select {
			case <-remoteRelease:
			case <-r.Context().Done():
				return
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"choices":[{"index":0,"message":{"role":"assistant","content":"remote-ok"},"finish_reason":"stop"}]}`))
	}))
	defer remoteSrv.Close()

	remoteClient, err := backend.NewOpenAICompatClient(remoteSrv.URL+"/v1", "synthetic-remote-key")
	if err != nil {
		t.Fatalf("NewOpenAICompatClient: %v", err)
	}
	defer remoteClient.Close()

	var workerFull atomic.Bool
	workerStub := &stubStreamWorkerClient{
		generateFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
			if workerFull.Load() {
				st, _ := status.New(codes.ResourceExhausted, "full").WithDetails(&errdetails.ErrorInfo{
					Reason: "CAPACITY_FULL",
					Domain: "infergate.worker",
				})
				return nil, st.Err()
			}
			return &inferencev1.GenerateResponse{
				Model:        req.Model,
				Message:      &inferencev1.Message{Role: "assistant", Content: proto.String("local-ok")},
				FinishReason: "stop",
			}, nil
		},
	}

	router, lim, sched := newDualPoolRouterForTest(
		t, 8, 1, workerStub, workerStub, gatewayRemoteClientAdapter{OpenAICompatClient: remoteClient},
	)

	// 占满远程池（容量 1）。
	firstDone := make(chan int, 1)
	go func() {
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"remote-chat","messages":[{"role":"user","content":"slow"}]}`))
		req.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
		w := httptest.NewRecorder()
		router.ServeHTTP(w, req)
		firstDone <- w.Code
	}()
	<-remoteEntered

	// 场景 1a：远程池满载，第二条远程请求立即 429 remote_capacity_full。
	reqRemote2 := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"remote-chat","messages":[{"role":"user","content":"second"}]}`))
	reqRemote2.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
	wRemote2 := httptest.NewRecorder()
	router.ServeHTTP(wRemote2, reqRemote2)
	if wRemote2.Code != http.StatusTooManyRequests || !strings.Contains(wRemote2.Body.String(), `"code":"remote_capacity_full"`) {
		t.Fatalf("second remote resp = (%d, %s), want 429 remote_capacity_full", wRemote2.Code, wRemote2.Body.String())
	}

	// 场景 1b：远程池满载期间，本地池请求不受影响返回 200。
	reqLocal := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"mock-chat","messages":[{"role":"user","content":"local"}]}`))
	reqLocal.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
	wLocal := httptest.NewRecorder()
	router.ServeHTTP(wLocal, reqLocal)
	if wLocal.Code != http.StatusOK {
		t.Fatalf("local pool while remote full = (%d, %s), want 200", wLocal.Code, wLocal.Body.String())
	}

	// 释放第一条远程请求并等待归零。
	blockRemote.Store(false)
	close(remoteRelease)
	if code := <-firstDone; code != http.StatusOK {
		t.Fatalf("first remote status = %d, want 200", code)
	}

	// 场景 2：本地 Worker 满载（CAPACITY_FULL）返回 429，远程池依然正常返回 200。
	workerFull.Store(true)
	reqLocalFull := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"mock-chat","messages":[{"role":"user","content":"local"}]}`))
	reqLocalFull.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
	wLocalFull := httptest.NewRecorder()
	router.ServeHTTP(wLocalFull, reqLocalFull)
	if wLocalFull.Code != http.StatusTooManyRequests || !strings.Contains(wLocalFull.Body.String(), `"code":"capacity_full"`) {
		t.Fatalf("local full resp = (%d, %s), want 429 capacity_full", wLocalFull.Code, wLocalFull.Body.String())
	}

	reqRemoteAfter := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"remote-chat","messages":[{"role":"user","content":"remote"}]}`))
	reqRemoteAfter.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
	wRemoteAfter := httptest.NewRecorder()
	router.ServeHTTP(wRemoteAfter, reqRemoteAfter)
	if wRemoteAfter.Code != http.StatusOK {
		t.Fatalf("remote pool while local full = (%d, %s), want 200", wRemoteAfter.Code, wRemoteAfter.Body.String())
	}

	if lim.Active() != 0 {
		t.Fatalf("entry limiter not zero: entry=%d", lim.Active())
	}
	waitPoolZero(t, sched, "mock-chat", time.Second)
	waitPoolZero(t, sched, "remote-chat", time.Second)
}

func TestGatewayRemoteUpstreamErrorsAndMidStreamAbort(t *testing.T) {
	t.Run("首帧前上游 401/429/500/503/畸形 JSON 映射正确且不泄露上游正文", func(t *testing.T) {
		cases := []struct {
			name       string
			statusCode int
			body       string
			wantStatus int
			wantCode   string
		}{
			{name: "上游 401 -> 502 upstream_auth_error", statusCode: http.StatusUnauthorized, body: `{"error":"raw secret key error"}`, wantStatus: http.StatusBadGateway, wantCode: "upstream_auth_error"},
			{name: "上游 429 -> 429 upstream_rate_limited", statusCode: http.StatusTooManyRequests, body: `{"error":"quota exceeded"}`, wantStatus: http.StatusTooManyRequests, wantCode: "upstream_rate_limited"},
			{name: "上游 503 -> 503 upstream_unavailable", statusCode: http.StatusServiceUnavailable, body: `{"error":"down"}`, wantStatus: http.StatusServiceUnavailable, wantCode: "upstream_unavailable"},
			{name: "上游 500 -> 502 upstream_protocol_error", statusCode: http.StatusInternalServerError, body: `{"error":"stacktrace"}`, wantStatus: http.StatusBadGateway, wantCode: "upstream_protocol_error"},
			{name: "上游 200 畸形 JSON -> 502", statusCode: http.StatusOK, body: `{malformed`, wantStatus: http.StatusBadGateway, wantCode: "upstream_protocol_error"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(tc.statusCode)
					_, _ = w.Write([]byte(tc.body))
				}))
				defer srv.Close()

				rc, err := backend.NewOpenAICompatClient(srv.URL+"/v1", "synthetic-remote-key")
				if err != nil {
					t.Fatalf("NewOpenAICompatClient: %v", err)
				}
				defer rc.Close()

				workerStub := &stubStreamWorkerClient{}
				router, lim, sched := newDualPoolRouterForTest(
					t, 4, 2, workerStub, workerStub, gatewayRemoteClientAdapter{OpenAICompatClient: rc},
				)
				for _, streamFlag := range []bool{false, true} {
					body := fmt.Sprintf(`{"model":"remote-chat","messages":[{"role":"user","content":"hi"}],"stream":%t}`, streamFlag)
					req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
					req.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
					w := newDeadlineRecorder()
					router.ServeHTTP(w, req)

					if w.Code != tc.wantStatus {
						t.Fatalf("stream=%t status = %d, want %d (body=%s)", streamFlag, w.Code, tc.wantStatus, w.Body.String())
					}
					if !strings.Contains(w.Body.String(), `"code":"`+tc.wantCode+`"`) {
						t.Fatalf("stream=%t body = %s, want code %s", streamFlag, w.Body.String(), tc.wantCode)
					}
					if strings.Contains(w.Body.String(), "raw secret key error") || strings.Contains(w.Body.String(), "stacktrace") {
						t.Fatalf("response leaked raw upstream error body: %s", w.Body.String())
					}
				}
				if lim.Active() != 0 {
					t.Fatalf("entry limiter not zero: entry=%d", lim.Active())
				}
				waitPoolZero(t, sched, "remote-chat", time.Second)
			})
		}
	})

	t.Run("首帧后远程流异常断流发出 SSE error 且绝不补发 DONE 并释放名额", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			flusher := w.(http.Flusher)
			_, _ = w.Write([]byte(`data: {"choices":[{"index":0,"delta":{"role":"assistant","content":"前半段"},"finish_reason":null}]}` + "\n\n"))
			flusher.Flush()
			// 未发 finish_reason 与 [DONE] 直接关闭连接模拟断流。
		}))
		defer srv.Close()

		rc, err := backend.NewOpenAICompatClient(srv.URL+"/v1", "synthetic-remote-key")
		if err != nil {
			t.Fatalf("NewOpenAICompatClient: %v", err)
		}
		defer rc.Close()

		workerStub := &stubStreamWorkerClient{}
		router, lim, sched := newDualPoolRouterForTest(
			t, 4, 2, workerStub, workerStub, gatewayRemoteClientAdapter{OpenAICompatClient: rc},
		)
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(
			`{"model":"remote-chat","messages":[{"role":"user","content":"hi"}],"stream":true}`,
		))
		req.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
		w := newDeadlineRecorder()
		router.ServeHTTP(w, req)

		if w.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200 after first SSE delta committed", w.Code)
		}
		events := parseSSEDataEvents(t, w.Body.String())
		if len(events) != 2 {
			t.Fatalf("events = %v, want [delta, sse_error]", events)
		}
		if strings.Contains(w.Body.String(), "[DONE]") {
			t.Fatalf("must not emit [DONE] on truncated remote stream: %s", w.Body.String())
		}
		var env ErrorResponse
		if err := json.Unmarshal([]byte(events[1]), &env); err != nil || env.Error.Code != "upstream_protocol_error" {
			t.Fatalf("last event = (%+v, %v), raw=%s", env, err, events[1])
		}
		if lim.Active() != 0 {
			t.Fatalf("entry limiter not zero: entry=%d", lim.Active())
		}
		waitPoolZero(t, sched, "remote-chat", time.Second)
	})

	t.Run("真实 TCP 客户端中途断开远程 SSE 流触发上游取消并归还两层名额", func(t *testing.T) {
		firstSent := make(chan struct{})
		upstreamCanceled := make(chan struct{})
		remoteSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
			flusher := w.(http.Flusher)
			_, _ = w.Write([]byte(`data: {"choices":[{"index":0,"delta":{"role":"assistant","content":"hi"},"finish_reason":null}]}` + "\n\n"))
			flusher.Flush()
			select {
			case <-firstSent:
			default:
				close(firstSent)
			}
			<-r.Context().Done()
			close(upstreamCanceled)
		}))
		defer remoteSrv.Close()

		rc, err := backend.NewOpenAICompatClient(remoteSrv.URL+"/v1", "synthetic-remote-key")
		if err != nil {
			t.Fatalf("NewOpenAICompatClient: %v", err)
		}
		defer rc.Close()

		workerStub := &stubStreamWorkerClient{}
		router, lim, sched := newDualPoolRouterForTest(
			t, 4, 2, workerStub, workerStub, gatewayRemoteClientAdapter{OpenAICompatClient: rc},
		)
		gwSrv := httptest.NewServer(router)
		defer gwSrv.Close()

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		req, err := http.NewRequestWithContext(ctx, http.MethodPost, gwSrv.URL+"/v1/chat/completions", strings.NewReader(
			`{"model":"remote-chat","messages":[{"role":"user","content":"hi"}],"stream":true}`,
		))
		if err != nil {
			t.Fatalf("NewRequestWithContext: %v", err)
		}
		req.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
		req.Header.Set("Content-Type", "application/json")

		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("Do: %v", err)
		}
		if resp.StatusCode != http.StatusOK {
			_ = resp.Body.Close()
			t.Fatalf("status = %d, want 200", resp.StatusCode)
		}
		<-firstSent
		// 读到首帧后立即断开客户端连接。
		buf := make([]byte, 256)
		if _, err := resp.Body.Read(buf); err != nil {
			_ = resp.Body.Close()
			t.Fatalf("read first chunk: %v", err)
		}
		cancel()
		_ = resp.Body.Close()

		select {
		case <-upstreamCanceled:
		case <-time.After(3 * time.Second):
			t.Fatal("remote upstream did not observe cancellation after client disconnect")
		}

		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			snap, _ := sched.PoolSnapshot("remote-chat")
			if lim.Active() == 0 && snap.Running == 0 && snap.Queued == 0 {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		snap, _ := sched.PoolSnapshot("remote-chat")
		t.Fatalf("limiters did not drain after client disconnect: entry=%d remote=%+v", lim.Active(), snap)
	})
}

func TestGatewayMultiPoolDifferentTimeoutsSlowBodyBudgets(t *testing.T) {
	// P2-03 回归：本地池 RequestTimeout=180ms、远程池 RemoteRequestTimeout=700ms。
	// 验证真实 TCP 慢请求体下：
	//   1. 慢体耗时 260ms（未超 maxBodyTimeout=700ms，但已超本地池 180ms）请求本地池 -> 选池后立即 504 且不调用 Worker；
	//   2. 慢体耗时 260ms 请求远程池 -> 200 成功且远程 ctx 剩余 deadline 已扣除读体耗时；
	//   3. 永久停滞慢体超过 maxBodyTimeout=700ms -> 读体阶段被 SetReadDeadline 截断返回 504 且名额归零；
	//   4. 远程 SSE 遇到无尾空行的 data:[DONE] -> 首帧后仅发 SSE error，绝不补发 [DONE]。
	var workerCalls atomic.Int32
	workerStub := &stubStreamWorkerClient{
		generateFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
			workerCalls.Add(1)
			return &inferencev1.GenerateResponse{
				Model:        req.Model,
				Message:      &inferencev1.Message{Role: "assistant", Content: proto.String("local-ok")},
				FinishReason: "stop",
			}, nil
		},
	}

	var observedRemaining atomic.Int64
	remoteStub := &stubRemotePoolClient{
		generateFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
			if dl, ok := ctx.Deadline(); ok {
				observedRemaining.Store(int64(time.Until(dl)))
			}
			return &inferencev1.GenerateResponse{
				Model:        req.Model,
				Message:      &inferencev1.Message{Role: "assistant", Content: proto.String("remote-ok")},
				FinishReason: "stop",
			}, nil
		},
	}

	lim, err := NewHandlerLimiter(4)
	if err != nil {
		t.Fatalf("NewHandlerLimiter: %v", err)
	}
	sched := newTestDualPoolScheduler(t, 4, 4, 0)
	router, err := NewRouter(RouterConfig{
		ServiceName: "gateway",
		APIKey:      testRouterAPIKey,
		Pool: StaticPoolConfig{
			ModelAlias:       "mock-chat",
			UpstreamModel:    "mock",
			DefaultMaxTokens: 512,
			MaxOutputTokens:  4096,
		},
		RequestTimeout:     180 * time.Millisecond,
		StreamWriteTimeout: 2 * time.Second,
		MaxSSEEventBytes:   DefaultMaxSSEEventBytes,
		Limiter:            lim,
		Scheduler:          sched,
		WorkerClient:       workerStub,
		StreamClient:       workerStub,
		RemotePool: &StaticPoolConfig{
			ModelAlias:       "remote-chat",
			UpstreamModel:    "upstream-chat-v1",
			DefaultMaxTokens: 2048,
			MaxOutputTokens:  4096,
		},
		RemoteRequestTimeout: 700 * time.Millisecond,
		RemoteClient:         remoteStub,
		Logger:               slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("NewRouter: %v", err)
	}
	gwSrv := httptest.NewServer(router)
	defer gwSrv.Close()

	sendSlowBody := func(t *testing.T, payload string, delay time.Duration) (int, string) {
		t.Helper()
		pr, pw := io.Pipe()
		go func() {
			half := len(payload) / 2
			_, _ = pw.Write([]byte(payload[:half]))
			time.Sleep(delay)
			_, _ = pw.Write([]byte(payload[half:]))
			_ = pw.Close()
		}()
		req, err := http.NewRequest(http.MethodPost, gwSrv.URL+"/v1/chat/completions", pr)
		if err != nil {
			t.Fatalf("NewRequest: %v", err)
		}
		req.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
		req.Header.Set("Content-Type", "application/json")
		resp, err := gwSrv.Client().Do(req)
		if err != nil {
			t.Fatalf("Do: %v", err)
		}
		defer resp.Body.Close()
		raw, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(raw)
	}

	t.Run("慢体耗时 260ms 超过本地池 180ms 预算 -> 选池后立即 504 且不调 Worker", func(t *testing.T) {
		workerCalls.Store(0)
		code, body := sendSlowBody(t, `{"model":"mock-chat","messages":[{"role":"user","content":"slow-local"}]}`, 260*time.Millisecond)
		if code != http.StatusGatewayTimeout || !strings.Contains(body, `"code":"request_timeout"`) {
			t.Fatalf("resp = (%d, %s), want 504 request_timeout", code, body)
		}
		if workerCalls.Load() != 0 {
			t.Fatalf("workerCalls = %d, want 0 after local pool budget already exhausted", workerCalls.Load())
		}
	})

	t.Run("慢体耗时 260ms 在远程池 700ms 预算内 -> 200 成功且扣除读体耗时", func(t *testing.T) {
		observedRemaining.Store(0)
		code, body := sendSlowBody(t, `{"model":"remote-chat","messages":[{"role":"user","content":"slow-remote"}]}`, 260*time.Millisecond)
		if code != http.StatusOK {
			t.Fatalf("resp = (%d, %s), want 200", code, body)
		}
		rem := time.Duration(observedRemaining.Load())
		if rem <= 0 || rem > 520*time.Millisecond {
			t.Fatalf("remote remaining deadline = %v, want within (0, 520ms] after ~260ms body read", rem)
		}
	})

	t.Run("永久停滞慢体超过 maxBodyTimeout=700ms -> 504 且释放入口名额", func(t *testing.T) {
		pr, pw := io.Pipe()
		defer pw.Close()
		go func() {
			_, _ = pw.Write([]byte(`{"model":"remote-chat","messages":`))
		}()
		req, err := http.NewRequest(http.MethodPost, gwSrv.URL+"/v1/chat/completions", pr)
		if err != nil {
			t.Fatalf("NewRequest: %v", err)
		}
		req.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
		req.Header.Set("Content-Type", "application/json")
		resp, err := gwSrv.Client().Do(req)
		if err != nil {
			t.Fatalf("Do: %v", err)
		}
		defer resp.Body.Close()
		raw, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != http.StatusGatewayTimeout || !strings.Contains(string(raw), `"code":"request_timeout"`) {
			t.Fatalf("stalled body resp = (%d, %s), want 504 request_timeout", resp.StatusCode, string(raw))
		}
	})

	if lim.Active() != 0 {
		t.Fatalf("entry limiter not zero: entry=%d", lim.Active())
	}
	waitPoolZero(t, sched, "mock-chat", time.Second)
	waitPoolZero(t, sched, "remote-chat", time.Second)
}

type stubRemotePoolClient struct {
	generateFn func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error)
	streamFn   func(ctx context.Context, req *inferencev1.GenerateRequest, includeUsage bool) (GenerateChunkStream, error)
}

func (s *stubRemotePoolClient) Generate(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
	return s.generateFn(ctx, req)
}

func (s *stubRemotePoolClient) GenerateStream(ctx context.Context, req *inferencev1.GenerateRequest, includeUsage bool) (GenerateChunkStream, error) {
	return s.streamFn(ctx, req, includeUsage)
}

func TestGatewayRemoteSSETruncatedDoneEmitsSSEErrorNotDone(t *testing.T) {
	// P1-03 端到端回归：远程上游在 finish_reason 后输出未以空行结束的 data: [DONE] 即 EOF，
	// Gateway 首帧已提交后必须发出 SSE error 且绝不补发 [DONE]，同时释放两层名额。
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		_, _ = w.Write([]byte(
			`data: {"choices":[{"index":0,"delta":{"role":"assistant","content":"hi"},"finish_reason":"stop"}]}` + "\n\n" +
				`data: [DONE]`,
		))
	}))
	defer srv.Close()

	rc, err := backend.NewOpenAICompatClient(srv.URL+"/v1", "synthetic-remote-key")
	if err != nil {
		t.Fatalf("NewOpenAICompatClient: %v", err)
	}
	defer rc.Close()

	workerStub := &stubStreamWorkerClient{}
	router, lim, sched := newDualPoolRouterForTest(
		t, 4, 2, workerStub, workerStub, gatewayRemoteClientAdapter{OpenAICompatClient: rc},
	)
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(
		`{"model":"remote-chat","messages":[{"role":"user","content":"hi"}],"stream":true}`,
	))
	req.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
	w := newDeadlineRecorder()
	router.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 after first delta committed", w.Code)
	}
	if strings.Contains(w.Body.String(), "[DONE]") {
		t.Fatalf("must not emit [DONE] on unterminated upstream [DONE]: %s", w.Body.String())
	}
	events := parseSSEDataEvents(t, w.Body.String())
	if len(events) != 2 || !strings.Contains(events[1], `"code":"upstream_protocol_error"`) {
		t.Fatalf("events = %v, want [delta, upstream_protocol_error]", events)
	}
	if lim.Active() != 0 {
		t.Fatalf("entry limiter not zero: entry=%d", lim.Active())
	}
	waitPoolZero(t, sched, "remote-chat", time.Second)
}
