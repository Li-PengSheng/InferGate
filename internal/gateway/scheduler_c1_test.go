package gateway

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	inferencev1 "github.com/Li-PengSheng/InferGate/gen/inference/v1"
	"github.com/Li-PengSheng/InferGate/internal/scheduler"
	"google.golang.org/protobuf/proto"
)

func newC1TestRouter(
	t *testing.T,
	maxHandlers int,
	reqTimeout time.Duration,
	sched *scheduler.Scheduler,
	worker *stubStreamWorkerClient,
	remote RemotePoolClient,
) (http.Handler, *HandlerLimiter) {
	t.Helper()
	lim, err := NewHandlerLimiter(maxHandlers)
	if err != nil {
		t.Fatalf("NewHandlerLimiter: %v", err)
	}
	cfg := RouterConfig{
		ServiceName:        "gateway",
		APIKey:             testRouterAPIKey,
		Pool:               testPoolConfig(),
		RequestTimeout:     reqTimeout,
		StreamWriteTimeout: 2 * time.Second,
		MaxSSEEventBytes:   DefaultMaxSSEEventBytes,
		Limiter:            lim,
		Scheduler:          sched,
		WorkerClient:       worker,
		StreamClient:       worker,
		Logger:             slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	if remote != nil {
		cfg.RemotePool = &StaticPoolConfig{
			ModelAlias:       "remote-chat",
			UpstreamModel:    "remote-v1",
			DefaultMaxTokens: 256,
			MaxOutputTokens:  1024,
		}
		cfg.RemoteRequestTimeout = reqTimeout
		cfg.RemoteClient = remote
	}
	router, err := NewRouter(cfg)
	if err != nil {
		t.Fatalf("NewRouter: %v", err)
	}
	return router, lim
}

func doC1Chat(router http.Handler, auth, body string) *deadlineResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Authorization", auth)
	w := newDeadlineRecorder()
	router.ServeHTTP(w, req)
	return w
}

func postC1ChatAsync(router http.Handler, body string) <-chan *deadlineResponseRecorder {
	ch := make(chan *deadlineResponseRecorder, 1)
	go func() {
		ch <- doC1Chat(router, "Bearer "+testRouterAPIKey, body)
	}()
	return ch
}

func assertC1ErrorJSON(t *testing.T, w *deadlineResponseRecorder, wantStatus int, wantCode string) {
	t.Helper()
	if w.Code != wantStatus {
		t.Fatalf("status = %d, want %d (body=%s)", w.Code, wantStatus, w.Body.String())
	}
	if w.Header().Get(HeaderRequestID) == "" {
		t.Fatalf("status %d response missing X-Request-ID", wantStatus)
	}
	if strings.Contains(w.Header().Get("Content-Type"), "text/event-stream") {
		t.Fatalf("pre-commit error must not set SSE content-type, got %q", w.Header().Get("Content-Type"))
	}
	var env ErrorResponse
	if err := json.Unmarshal(w.Body.Bytes(), &env); err != nil || env.Error.Code != wantCode {
		t.Fatalf("error body = (%+v, %v), want code %q (raw=%s)", env, err, wantCode, w.Body.String())
	}
}

func waitPoolQueued(t *testing.T, sched *scheduler.Scheduler, pool string, want int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		snap, ok := sched.PoolSnapshot(pool)
		if ok && snap.Queued == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("scheduler pool %q Queued = %d (ok=%v), want %d within %v", pool, snap.Queued, ok, want, timeout)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func assertHealthz200(t *testing.T, router http.Handler) {
	t.Helper()
	hw := httptest.NewRecorder()
	router.ServeHTTP(hw, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if hw.Code != http.StatusOK {
		t.Fatalf("/healthz status = %d, want 200", hw.Code)
	}
}

func TestC1GatewayDistinct429RejectionBoundariesAndHealthz(t *testing.T) {
	// 覆盖 C1-T05、C1-T06、C1-T09 及 C1 各类 429 边界语义：
	//   - 401/400/404 均不进入调度器、不占后端容量；
	//   - 入口满返回 429 max_handlers_reached（不入队），队列满返回 429 queue_full（不触碰后端），
	//     禁用排队返回 429 capacity_full，满载期间 /healthz 始终保持 200。
	t.Run("鉴权参数未知模型与队列满均不占后端容量且healthz保持200", func(t *testing.T) {
		enteredA, releaseA := make(chan struct{}), make(chan struct{})
		var releaseOnce sync.Once
		unblockA := func() { releaseOnce.Do(func() { close(releaseA) }) }
		defer unblockA()

		var workerCalls atomic.Int32
		workerStub := &stubStreamWorkerClient{
			generateFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
				if workerCalls.Add(1) == 1 {
					close(enteredA)
					select {
					case <-releaseA:
					case <-ctx.Done():
						return nil, ctx.Err()
					}
				}
				return &inferencev1.GenerateResponse{
					Model:        req.Model,
					Message:      &inferencev1.Message{Role: "assistant", Content: proto.String("ok")},
					FinishReason: "stop",
				}, nil
			},
		}

		sched, err := scheduler.New(scheduler.Config{
			Instances: []scheduler.InstanceConfig{{ID: "worker-1", Capacity: 1}},
			Pools:     []scheduler.PoolConfig{{Name: "mock-chat", Capacity: 1, QueueCapacity: 2, MaxQueueWait: 5 * time.Second, InstanceIDs: []string{"worker-1"}}},
		})
		if err != nil {
			t.Fatalf("scheduler.New: %v", err)
		}
		t.Cleanup(func() { _ = sched.Close() })
		router, lim := newC1TestRouter(t, 8, 5*time.Second, sched, workerStub, nil)

		// 1. 401 / 400 / 404 不进入调度器且后端零调用。
		for _, tc := range []struct {
			auth, body string
			wantStatus int
		}{
			{"Bearer wrong-key", `{"model":"mock-chat","messages":[{"role":"user","content":"hi"}]}`, http.StatusUnauthorized},
			{"Bearer " + testRouterAPIKey, `{bad`, http.StatusBadRequest},
			{"Bearer " + testRouterAPIKey, `{"model":"unknown-model","messages":[{"role":"user","content":"hi"}]}`, http.StatusNotFound},
		} {
			if w := doC1Chat(router, tc.auth, tc.body); w.Code != tc.wantStatus {
				t.Fatalf("pre-check (%s) status = %d, want %d", tc.body, w.Code, tc.wantStatus)
			}
		}
		if workerCalls.Load() != 0 {
			t.Fatalf("workerCalls after 401/400/404 = %d, want 0", workerCalls.Load())
		}
		waitPoolZero(t, sched, "mock-chat", time.Second)

		// 2. 占满运行槽 A 并通过 PoolSnapshot 确定性确认 B、C 依次填满 2 个队列槽。
		resA := postC1ChatAsync(router, `{"model":"mock-chat","messages":[{"role":"user","content":"A"}]}`)
		waitGatewaySignalOrResult(t, "A-entered", enteredA, resA, 3*time.Second)

		resB := postC1ChatAsync(router, `{"model":"mock-chat","messages":[{"role":"user","content":"B"}]}`)
		waitPoolQueued(t, sched, "mock-chat", 1, 3*time.Second)
		resC := postC1ChatAsync(router, `{"model":"mock-chat","messages":[{"role":"user","content":"C"}]}`)
		waitPoolQueued(t, sched, "mock-chat", 2, 3*time.Second)

		// 3. 队满时 Unary 与 Stream 均立即返回 429 queue_full（绝不提交 HTTP 200），且 /healthz=200。
		for _, streamFlag := range []bool{false, true} {
			body := fmt.Sprintf(`{"model":"mock-chat","messages":[{"role":"user","content":"D"}],"stream":%t}`, streamFlag)
			assertC1ErrorJSON(t, doC1Chat(router, "Bearer "+testRouterAPIKey, body), http.StatusTooManyRequests, "queue_full")
		}
		assertHealthz200(t, router)
		if workerCalls.Load() != 1 {
			t.Fatalf("workerCalls while queue full = %d, want 1", workerCalls.Load())
		}

		// 4. 放行 A，A/B/C 全部成功，计数与 local_reserved 归零。
		unblockA()
		for name, ch := range map[string]<-chan *deadlineResponseRecorder{"A": resA, "B": resB, "C": resC} {
			if w := waitGatewayChan(t, name+"-done", ch, 3*time.Second); w.Code != http.StatusOK {
				t.Fatalf("%s status = %d, want 200 (body=%s)", name, w.Code, w.Body.String())
			}
		}
		if workerCalls.Load() != 3 {
			t.Fatalf("total workerCalls = %d, want 3", workerCalls.Load())
		}
		waitForLimiterActive(t, lim, 0, 2*time.Second)
		waitPoolZero(t, sched, "mock-chat", 2*time.Second)
		if snap, _ := sched.InstanceSnapshot("worker-1"); snap.LocalReserved != 0 {
			t.Fatalf("worker-1 LocalReserved = %d, want 0", snap.LocalReserved)
		}
	})

	t.Run("入口满载与禁用排队满载区分429错误码", func(t *testing.T) {
		cases := []struct {
			name        string
			maxHandlers int
			poolCap     int
			queueCap    int
			wantCode    string
		}{
			{name: "入口满载返回max_handlers_reached", maxHandlers: 1, poolCap: 4, queueCap: 4, wantCode: "max_handlers_reached"},
			{name: "禁用排队本地满载返回capacity_full", maxHandlers: 4, poolCap: 1, queueCap: 0, wantCode: "capacity_full"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				entered, release := make(chan struct{}), make(chan struct{})
				var once sync.Once
				unblock := func() { once.Do(func() { close(release) }) }
				defer unblock()

				workerStub := &stubStreamWorkerClient{
					generateFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
						close(entered)
						select {
						case <-release:
							return &inferencev1.GenerateResponse{
								Model:        req.Model,
								Message:      &inferencev1.Message{Role: "assistant", Content: proto.String("ok")},
								FinishReason: "stop",
							}, nil
						case <-ctx.Done():
							return nil, ctx.Err()
						}
					},
				}

				maxWait := time.Duration(0)
				if tc.queueCap > 0 {
					maxWait = 5 * time.Second
				}
				sched, err := scheduler.New(scheduler.Config{
					Instances: []scheduler.InstanceConfig{{ID: "worker-1", Capacity: tc.poolCap}},
					Pools:     []scheduler.PoolConfig{{Name: "mock-chat", Capacity: tc.poolCap, QueueCapacity: tc.queueCap, MaxQueueWait: maxWait, InstanceIDs: []string{"worker-1"}}},
				})
				if err != nil {
					t.Fatalf("scheduler.New: %v", err)
				}
				t.Cleanup(func() { _ = sched.Close() })
				router, lim := newC1TestRouter(t, tc.maxHandlers, 5*time.Second, sched, workerStub, nil)

				res1 := postC1ChatAsync(router, `{"model":"mock-chat","messages":[{"role":"user","content":"1"}]}`)
				waitGatewaySignalOrResult(t, tc.name+"-1", entered, res1, 3*time.Second)

				assertC1ErrorJSON(t, doC1Chat(router, "Bearer "+testRouterAPIKey, `{"model":"mock-chat","messages":[{"role":"user","content":"2"}]}`), http.StatusTooManyRequests, tc.wantCode)
				assertHealthz200(t, router)
				if snap, _ := sched.PoolSnapshot("mock-chat"); snap.Running != 1 || snap.Queued != 0 {
					t.Fatalf("snapshot during reject = %+v, want Running=1 Queued=0", snap)
				}

				unblock()
				if w1 := waitGatewayChan(t, tc.name+"-done", res1, 3*time.Second); w1.Code != http.StatusOK {
					t.Fatalf("first req status = %d, want 200", w1.Code)
				}
				waitForLimiterActive(t, lim, 0, 2*time.Second)
				waitPoolZero(t, sched, "mock-chat", 2*time.Second)
			})
		}
	})
}

func TestC1GatewayUnaryAndStreamSharePoolCapacityFullLifetime(t *testing.T) {
	// C1-T11：SSE 输出首帧后仍持有唯一 Lease，后续 Unary 必须排队直到 SSE 完成 [DONE] 后再派发。
	firstDeltaSent, releaseStream := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblockStream := func() { once.Do(func() { close(releaseStream) }) }
	defer unblockStream()

	var unaryEntered atomic.Bool
	workerStub := &stubStreamWorkerClient{
		streamFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (GenerateChunkStream, error) {
			return &scriptedChunkStream{
				ctx: ctx,
				steps: []streamStep{
					{chunk: &inferencev1.GenerateChunk{Payload: &inferencev1.GenerateChunk_Delta{Delta: &inferencev1.DeltaChunk{Role: proto.String("assistant"), Content: proto.String("part1")}}}},
					{
						hook: func(c context.Context) {
							close(firstDeltaSent)
							select {
							case <-releaseStream:
							case <-c.Done():
							}
						},
						chunk: &inferencev1.GenerateChunk{Payload: &inferencev1.GenerateChunk_Final{Final: &inferencev1.FinalChunk{FinishReason: "stop"}}},
					},
					{err: io.EOF},
				},
			}, nil
		},
		generateFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
			unaryEntered.Store(true)
			return &inferencev1.GenerateResponse{
				Model:        req.Model,
				Message:      &inferencev1.Message{Role: "assistant", Content: proto.String("unary-after-stream")},
				FinishReason: "stop",
			}, nil
		},
	}

	sched, err := scheduler.New(scheduler.Config{
		Instances: []scheduler.InstanceConfig{{ID: "worker-1", Capacity: 1}},
		Pools:     []scheduler.PoolConfig{{Name: "mock-chat", Capacity: 1, QueueCapacity: 2, MaxQueueWait: 5 * time.Second, InstanceIDs: []string{"worker-1"}}},
	})
	if err != nil {
		t.Fatalf("scheduler.New: %v", err)
	}
	t.Cleanup(func() { _ = sched.Close() })
	router, lim := newC1TestRouter(t, 8, 5*time.Second, sched, workerStub, nil)

	srv := httptest.NewServer(router)
	defer srv.Close()

	streamReq, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/chat/completions",
		strings.NewReader(`{"model":"mock-chat","messages":[{"role":"user","content":"stream"}],"stream":true}`))
	streamReq.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
	streamResp, err := srv.Client().Do(streamReq)
	if err != nil {
		t.Fatalf("Do stream: %v", err)
	}
	defer streamResp.Body.Close()

	br := bufio.NewReader(streamResp.Body)
	if firstLine, err := br.ReadString('\n'); streamResp.StatusCode != http.StatusOK || err != nil || !strings.Contains(firstLine, "part1") {
		t.Fatalf("first SSE = (%d, %q, %v), want 200 part1", streamResp.StatusCode, firstLine, err)
	}
	waitGatewayChan(t, "stream-paused-after-delta", firstDeltaSent, 3*time.Second)

	unaryCh := make(chan int, 1)
	go func() {
		req, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/chat/completions",
			strings.NewReader(`{"model":"mock-chat","messages":[{"role":"user","content":"unary"}]}`))
		req.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
		resp, err := srv.Client().Do(req)
		if err != nil {
			unaryCh <- -1
			return
		}
		_, _ = io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		unaryCh <- resp.StatusCode
	}()

	waitPoolQueued(t, sched, "mock-chat", 1, 3*time.Second)
	if unaryEntered.Load() {
		t.Fatal("Unary entered Worker while SSE stream still held sole pool slot")
	}

	unblockStream()
	if rest, err := io.ReadAll(br); err != nil || !strings.Contains(string(rest), "data: [DONE]") {
		t.Fatalf("stream tail = (%q, %v), want data: [DONE]", string(rest), err)
	}
	if code := waitGatewayChan(t, "unary-finished", unaryCh, 3*time.Second); code != http.StatusOK {
		t.Fatalf("queued Unary status = %d, want 200", code)
	}
	waitForLimiterActive(t, lim, 0, 2*time.Second)
	waitPoolZero(t, sched, "mock-chat", 2*time.Second)
}

func TestC1GatewayQueueTimeoutVsRequestTimeoutAndNoPrematureHTTP200(t *testing.T) {
	// C1-T08：区分排队超时（504 queue_timeout）与总超时（504 request_timeout），且排队流式绝不提前提交 HTTP 200。
	cases := []struct {
		name           string
		requestTimeout time.Duration
		maxQueueWait   time.Duration
		stream         bool
		wantCode       string
	}{
		{name: "Unary_排队超时", requestTimeout: 5 * time.Second, maxQueueWait: 80 * time.Millisecond, stream: false, wantCode: "queue_timeout"},
		{name: "Stream_排队超时不提交200", requestTimeout: 5 * time.Second, maxQueueWait: 80 * time.Millisecond, stream: true, wantCode: "queue_timeout"},
		{name: "Unary_总预算先到期", requestTimeout: 100 * time.Millisecond, maxQueueWait: 5 * time.Second, stream: false, wantCode: "request_timeout"},
		{name: "Stream_总预算先到期不提交200", requestTimeout: 100 * time.Millisecond, maxQueueWait: 5 * time.Second, stream: true, wantCode: "request_timeout"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sched, err := scheduler.New(scheduler.Config{
				Instances: []scheduler.InstanceConfig{{ID: "worker-1", Capacity: 1}},
				Pools:     []scheduler.PoolConfig{{Name: "mock-chat", Capacity: 1, QueueCapacity: 2, MaxQueueWait: tc.maxQueueWait, InstanceIDs: []string{"worker-1"}}},
			})
			if err != nil {
				t.Fatalf("scheduler.New: %v", err)
			}
			t.Cleanup(func() { _ = sched.Close() })
			router, lim := newC1TestRouter(t, 8, tc.requestTimeout, sched, &stubStreamWorkerClient{}, nil)

			holderLease, err := sched.Submit(context.Background(), "mock-chat", time.Time{})
			if err != nil {
				t.Fatalf("holder Submit: %v", err)
			}
			defer holderLease.Release()

			body := fmt.Sprintf(`{"model":"mock-chat","messages":[{"role":"user","content":"wait"}],"stream":%t}`, tc.stream)
			assertC1ErrorJSON(t, doC1Chat(router, "Bearer "+testRouterAPIKey, body), http.StatusGatewayTimeout, tc.wantCode)

			holderLease.Release()
			waitForLimiterActive(t, lim, 0, 2*time.Second)
			waitPoolZero(t, sched, "mock-chat", 2*time.Second)
		})
	}
}

func TestC1GatewayLocalAndRemoteQueuesIsolatedAndUnavailableFastFail(t *testing.T) {
	t.Run("本地与远程池各自队列与容量完全隔离", func(t *testing.T) {
		workerStub := &stubStreamWorkerClient{
			generateFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
				return &inferencev1.GenerateResponse{Model: req.Model, Message: &inferencev1.Message{Role: "assistant", Content: proto.String("local-ok")}, FinishReason: "stop"}, nil
			},
		}
		remoteStub := &stubRemotePoolClient{
			generateFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
				return &inferencev1.GenerateResponse{Model: req.Model, Message: &inferencev1.Message{Role: "assistant", Content: proto.String("remote-ok")}, FinishReason: "stop"}, nil
			},
		}
		sched, err := scheduler.New(scheduler.Config{
			Instances: []scheduler.InstanceConfig{{ID: "worker-1", Capacity: 1}},
			Pools: []scheduler.PoolConfig{
				{Name: "mock-chat", Capacity: 1, QueueCapacity: 1, MaxQueueWait: 2 * time.Second, InstanceIDs: []string{"worker-1"}},
				{Name: "remote-chat", Capacity: 1, QueueCapacity: 1, MaxQueueWait: 2 * time.Second, Direct: true},
			},
		})
		if err != nil {
			t.Fatalf("scheduler.New: %v", err)
		}
		t.Cleanup(func() { _ = sched.Close() })
		router, _ := newC1TestRouter(t, 8, 5*time.Second, sched, workerStub, remoteStub)

		for _, tc := range []struct {
			busyPool, probeModel string
		}{
			{"mock-chat", "remote-chat"},
			{"remote-chat", "mock-chat"},
		} {
			lease, err := sched.Submit(context.Background(), tc.busyPool, time.Time{})
			if err != nil {
				t.Fatalf("hold %s: %v", tc.busyPool, err)
			}
			body := fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":"hi"}]}`, tc.probeModel)
			if w := doC1Chat(router, "Bearer "+testRouterAPIKey, body); w.Code != http.StatusOK {
				lease.Release()
				t.Fatalf("%s while %s busy = (%d, %s), want 200", tc.probeModel, tc.busyPool, w.Code, w.Body.String())
			}
			lease.Release()
		}
		waitPoolZero(t, sched, "mock-chat", time.Second)
		waitPoolZero(t, sched, "remote-chat", time.Second)
	})

	t.Run("后端已知不可用直接503_worker_unavailable不进入等待队列", func(t *testing.T) {
		sched, err := scheduler.New(scheduler.Config{
			Instances: []scheduler.InstanceConfig{{ID: "worker-down", Capacity: 1, Unavailable: true}},
			Pools:     []scheduler.PoolConfig{{Name: "mock-chat", Capacity: 1, QueueCapacity: 4, MaxQueueWait: 5 * time.Second, InstanceIDs: []string{"worker-down"}}},
		})
		if err != nil {
			t.Fatalf("scheduler.New: %v", err)
		}
		t.Cleanup(func() { _ = sched.Close() })
		router, _ := newC1TestRouter(t, 4, 5*time.Second, sched, &stubStreamWorkerClient{}, nil)

		for _, streamFlag := range []bool{false, true} {
			start := time.Now()
			body := fmt.Sprintf(`{"model":"mock-chat","messages":[{"role":"user","content":"hi"}],"stream":%t}`, streamFlag)
			assertC1ErrorJSON(t, doC1Chat(router, "Bearer "+testRouterAPIKey, body), http.StatusServiceUnavailable, "worker_unavailable")
			if time.Since(start) > time.Second {
				t.Fatalf("stream=%t unavailable fast-fail waited instead of rejecting immediately", streamFlag)
			}
		}
		waitPoolZero(t, sched, "mock-chat", time.Second)
	})
}

func TestC1GatewayRealTCPPoolSnapshotFIFOAndQueueFull(t *testing.T) {
	// 真实 TCP 环回下的 Gateway 包级严格 FIFO 与队列深度验证（直接由 Scheduler.PoolSnapshot 观测）：
	//   - 容量 1、队列 2：A 进入 Worker（Running=1, Queued=0）；
	//   - 依次发送 B（等待 Queued=1）与 C（等待 Queued=2）；
	//   - D（Unary 与 Stream）立即返回 429 queue_full（不提交 HTTP 200，不触碰 Worker），/healthz=200；
	//   - 放行 A 后 Worker 观察到的严格 FIFO 顺序为 [A, B, C]，两端与实例预留全部归零。
	enteredA, releaseA := make(chan struct{}), make(chan struct{})
	var relOnce sync.Once
	unblockA := func() { relOnce.Do(func() { close(releaseA) }) }
	defer unblockA()

	var (
		orderMu sync.Mutex
		order   []string
	)
	workerStub := &stubStreamWorkerClient{
		generateFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
			tok := req.Messages[len(req.Messages)-1].GetContent()
			orderMu.Lock()
			order = append(order, tok)
			orderMu.Unlock()
			if tok == "A" {
				close(enteredA)
				select {
				case <-releaseA:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			return &inferencev1.GenerateResponse{
				Model:        req.Model,
				Message:      &inferencev1.Message{Role: "assistant", Content: proto.String("ok:" + tok)},
				FinishReason: "stop",
			}, nil
		},
	}

	sched, err := scheduler.New(scheduler.Config{
		Instances: []scheduler.InstanceConfig{{ID: "worker-1", Capacity: 1}},
		Pools:     []scheduler.PoolConfig{{Name: "mock-chat", Capacity: 1, QueueCapacity: 2, MaxQueueWait: 5 * time.Second, InstanceIDs: []string{"worker-1"}}},
	})
	if err != nil {
		t.Fatalf("scheduler.New: %v", err)
	}
	t.Cleanup(func() { _ = sched.Close() })
	router, lim := newC1TestRouter(t, 16, 5*time.Second, sched, workerStub, nil)

	srv := httptest.NewServer(router)
	defer srv.Close()

	sendTCP := func(tok string, stream bool) <-chan int {
		ch := make(chan int, 1)
		go func() {
			body := fmt.Sprintf(`{"model":"mock-chat","messages":[{"role":"user","content":%q}],"stream":%t}`, tok, stream)
			req, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/chat/completions", strings.NewReader(body))
			req.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
			resp, err := srv.Client().Do(req)
			if err != nil {
				ch <- -1
				return
			}
			_, _ = io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			ch <- resp.StatusCode
		}()
		return ch
	}

	resA := sendTCP("A", false)
	waitGatewaySignalOrResult(t, "tcp-A-entered", enteredA, resA, 3*time.Second)
	if snap, _ := sched.PoolSnapshot("mock-chat"); snap.Running != 1 || snap.Queued != 0 {
		t.Fatalf("snapshot after A = %+v, want Running=1 Queued=0", snap)
	}

	resB := sendTCP("B", false)
	waitPoolQueued(t, sched, "mock-chat", 1, 3*time.Second)
	resC := sendTCP("C", false)
	waitPoolQueued(t, sched, "mock-chat", 2, 3*time.Second)

	for _, streamFlag := range []bool{false, true} {
		body := fmt.Sprintf(`{"model":"mock-chat","messages":[{"role":"user","content":"D"}],"stream":%t}`, streamFlag)
		req, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/chat/completions", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
		resp, err := srv.Client().Do(req)
		if err != nil {
			t.Fatalf("tcp D (stream=%t) Do: %v", streamFlag, err)
		}
		raw, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusTooManyRequests || !strings.Contains(string(raw), `"code":"queue_full"`) || strings.Contains(resp.Header.Get("Content-Type"), "text/event-stream") {
			t.Fatalf("tcp D (stream=%t) = (%d, ct=%q, body=%s), want 429 queue_full JSON", streamFlag, resp.StatusCode, resp.Header.Get("Content-Type"), string(raw))
		}
	}

	unblockA()
	for name, ch := range map[string]<-chan int{"A": resA, "B": resB, "C": resC} {
		if code := waitGatewayChan(t, "tcp-"+name, ch, 3*time.Second); code != http.StatusOK {
			t.Fatalf("tcp %s status = %d, want 200", name, code)
		}
	}

	orderMu.Lock()
	gotOrder := append([]string(nil), order...)
	orderMu.Unlock()
	if !reflect.DeepEqual(gotOrder, []string{"A", "B", "C"}) {
		t.Fatalf("real TCP FIFO order = %v, want [A B C]", gotOrder)
	}
	waitForLimiterActive(t, lim, 0, 2*time.Second)
	waitPoolZero(t, sched, "mock-chat", 2*time.Second)
	if is, _ := sched.InstanceSnapshot("worker-1"); is.LocalReserved != 0 {
		t.Fatalf("worker-1 LocalReserved = %d, want 0", is.LocalReserved)
	}
}
