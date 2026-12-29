package gateway

import (
	"bufio"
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
	"google.golang.org/protobuf/proto"
)

func TestC1GatewayDistinct429RejectionBoundariesAndHealthz(t *testing.T) {
	// 覆盖 C1-T05、C1-T06、C1-T09 及 C1 各类 429 边界语义：
	//   1. 401 鉴权失败、400 参数非法、404 未知模型均不进入调度器、不占后端容量；
	//   2. 入口 Handler 上限打满时立即 429 max_handlers_reached（不入等待队列、不占后端容量）；
	//   3. 等待队列打满时立即 429 queue_full（携带 X-Request-ID），绝不触碰后端；
	//   4. 队列满与入口满期间 /healthz 始终返回 200；
	//   5. QueueCapacity=0 显式禁用排队时，本地满载返回 429 capacity_full，远程满载返回 429 remote_capacity_full。
	t.Run("鉴权/参数/未知模型与队列满均不占后端容量且healthz保持200", func(t *testing.T) {
		enteredA := make(chan struct{})
		releaseA := make(chan struct{})
		var releaseOnce sync.Once
		unblockA := func() { releaseOnce.Do(func() { close(releaseA) }) }
		defer unblockA()

		var workerCalls atomic.Int32
		workerStub := &stubStreamWorkerClient{
			generateFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
				call := workerCalls.Add(1)
				if call == 1 {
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

		enqCh := make(chan scheduler.EnqueueEvent, 8)
		sched, err := scheduler.New(scheduler.Config{
			Instances: []scheduler.InstanceConfig{{ID: "worker-1", Capacity: 1}},
			Pools: []scheduler.PoolConfig{{
				Name:          "mock-chat",
				Capacity:      1,
				QueueCapacity: 2,
				MaxQueueWait:  5 * time.Second,
				InstanceIDs:   []string{"worker-1"},
			}},
			EnqueueEvents: enqCh,
		})
		if err != nil {
			t.Fatalf("scheduler.New: %v", err)
		}
		t.Cleanup(func() { _ = sched.Close() })

		lim, err := NewHandlerLimiter(8)
		if err != nil {
			t.Fatalf("NewHandlerLimiter: %v", err)
		}
		router, err := NewRouter(RouterConfig{
			ServiceName:        "gateway",
			APIKey:             testRouterAPIKey,
			Pool:               testPoolConfig(),
			RequestTimeout:     5 * time.Second,
			StreamWriteTimeout: 2 * time.Second,
			MaxSSEEventBytes:   DefaultMaxSSEEventBytes,
			Limiter:            lim,
			Scheduler:          sched,
			WorkerClient:       workerStub,
			StreamClient:       workerStub,
			Logger:             slog.New(slog.NewTextHandler(io.Discard, nil)),
		})
		if err != nil {
			t.Fatalf("NewRouter: %v", err)
		}

		// 1. 401 / 400 / 404 在进入调度器前拦截，后端与队列均零占用。
		preChecks := []struct {
			name       string
			auth       string
			body       string
			wantStatus int
		}{
			{name: "401 无效密钥", auth: "Bearer wrong-key", body: `{"model":"mock-chat","messages":[{"role":"user","content":"hi"}]}`, wantStatus: http.StatusUnauthorized},
			{name: "400 非法JSON", auth: "Bearer " + testRouterAPIKey, body: `{bad`, wantStatus: http.StatusBadRequest},
			{name: "404 未知模型", auth: "Bearer " + testRouterAPIKey, body: `{"model":"unknown-model","messages":[{"role":"user","content":"hi"}]}`, wantStatus: http.StatusNotFound},
		}
		for _, pc := range preChecks {
			req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(pc.body))
			req.Header.Set("Authorization", pc.auth)
			w := httptest.NewRecorder()
			router.ServeHTTP(w, req)
			if w.Code != pc.wantStatus {
				t.Fatalf("%s status = %d, want %d", pc.name, w.Code, pc.wantStatus)
			}
		}
		if workerCalls.Load() != 0 {
			t.Fatalf("workerCalls after 401/400/404 = %d, want 0", workerCalls.Load())
		}
		waitPoolZero(t, sched, "mock-chat", time.Second)

		// 2. 占满运行槽（A）+ 填满 2 个排队槽（B, C）。
		postAsync := func(content string) <-chan *httptest.ResponseRecorder {
			ch := make(chan *httptest.ResponseRecorder, 1)
			go func() {
				req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
					strings.NewReader(`{"model":"mock-chat","messages":[{"role":"user","content":"`+content+`"}]}`))
				req.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
				w := httptest.NewRecorder()
				router.ServeHTTP(w, req)
				ch <- w
			}()
			return ch
		}

		resA := postAsync("A")
		waitGatewaySignalOrResult(t, "A-entered", enteredA, resA, 3*time.Second)

		resB := postAsync("B")
		if ev := waitGatewayChan(t, "B-enqueued", enqCh, 3*time.Second); ev.QueueDepth != 1 {
			t.Fatalf("queue depth after B = %d, want 1", ev.QueueDepth)
		}
		resC := postAsync("C")
		if ev := waitGatewayChan(t, "C-enqueued", enqCh, 3*time.Second); ev.QueueDepth != 2 {
			t.Fatalf("queue depth after C = %d, want 2", ev.QueueDepth)
		}

		// 3. D（Unary 与 Stream）均在队满时立即 429 queue_full，且不提交 HTTP 200。
		for _, streamFlag := range []bool{false, true} {
			body := `{"model":"mock-chat","messages":[{"role":"user","content":"D"}],"stream":false}`
			if streamFlag {
				body = `{"model":"mock-chat","messages":[{"role":"user","content":"D"}],"stream":true}`
			}
			reqD := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
			reqD.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
			wD := newDeadlineRecorder()
			router.ServeHTTP(wD, reqD)
			if wD.Code != http.StatusTooManyRequests {
				t.Fatalf("stream=%t queue-full status = %d, want 429 (body=%s)", streamFlag, wD.Code, wD.Body.String())
			}
			if wD.Header().Get(HeaderRequestID) == "" {
				t.Fatal("queue-full 429 missing X-Request-ID")
			}
			var env ErrorResponse
			if err := json.Unmarshal(wD.Body.Bytes(), &env); err != nil || env.Error.Code != "queue_full" {
				t.Fatalf("stream=%t queue-full body = (%+v, %v), want code queue_full", streamFlag, env, err)
			}
		}

		// 4. 队列满时 /healthz 仍然保持 200。
		hw := httptest.NewRecorder()
		router.ServeHTTP(hw, httptest.NewRequest(http.MethodGet, "/healthz", nil))
		if hw.Code != http.StatusOK {
			t.Fatalf("/healthz while queue full = %d, want 200", hw.Code)
		}
		if workerCalls.Load() != 1 {
			t.Fatalf("workerCalls before releasing A = %d, want 1", workerCalls.Load())
		}

		// 5. 放行 A，A/B/C 全部成功，计数归零。
		unblockA()
		for name, ch := range map[string]<-chan *httptest.ResponseRecorder{"A": resA, "B": resB, "C": resC} {
			w := waitGatewayChan(t, name+"-done", ch, 3*time.Second)
			if w.Code != http.StatusOK {
				t.Fatalf("%s status = %d, want 200 (body=%s)", name, w.Code, w.Body.String())
			}
		}
		if workerCalls.Load() != 3 {
			t.Fatalf("total workerCalls = %d, want 3 (A, B, C only)", workerCalls.Load())
		}
		waitForLimiterActive(t, lim, 0, 2*time.Second)
		waitPoolZero(t, sched, "mock-chat", 2*time.Second)
		instSnap, _ := sched.InstanceSnapshot("worker-1")
		if instSnap.LocalReserved != 0 {
			t.Fatalf("worker-1 LocalReserved = %d, want 0", instSnap.LocalReserved)
		}
	})

	t.Run("入口满载返回max_handlers_reached而不进入调度队列且healthz保持200", func(t *testing.T) {
		entered := make(chan struct{})
		release := make(chan struct{})
		var releaseOnce sync.Once
		unblock := func() { releaseOnce.Do(func() { close(release) }) }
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

		sched, err := scheduler.New(scheduler.Config{
			Instances: []scheduler.InstanceConfig{{ID: "worker-1", Capacity: 4}},
			Pools: []scheduler.PoolConfig{{
				Name:          "mock-chat",
				Capacity:      4,
				QueueCapacity: 4,
				MaxQueueWait:  5 * time.Second,
				InstanceIDs:   []string{"worker-1"},
			}},
		})
		if err != nil {
			t.Fatalf("scheduler.New: %v", err)
		}
		t.Cleanup(func() { _ = sched.Close() })

		lim, err := NewHandlerLimiter(1)
		if err != nil {
			t.Fatalf("NewHandlerLimiter: %v", err)
		}
		router, err := NewRouter(RouterConfig{
			ServiceName:        "gateway",
			APIKey:             testRouterAPIKey,
			Pool:               testPoolConfig(),
			RequestTimeout:     5 * time.Second,
			StreamWriteTimeout: 2 * time.Second,
			MaxSSEEventBytes:   DefaultMaxSSEEventBytes,
			Limiter:            lim,
			Scheduler:          sched,
			WorkerClient:       workerStub,
			StreamClient:       workerStub,
			Logger:             slog.New(slog.NewTextHandler(io.Discard, nil)),
		})
		if err != nil {
			t.Fatalf("NewRouter: %v", err)
		}

		res1 := make(chan *httptest.ResponseRecorder, 1)
		go func() {
			req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"mock-chat","messages":[{"role":"user","content":"1"}]}`))
			req.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
			w := httptest.NewRecorder()
			router.ServeHTTP(w, req)
			res1 <- w
		}()
		waitGatewaySignalOrResult(t, "entry-1-entered", entered, res1, 3*time.Second)

		// 即使调度器还有 3 个空闲运行名额 + 4 个队列名额，入口上限=1 仍立即拒绝 max_handlers_reached。
		req2 := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"mock-chat","messages":[{"role":"user","content":"2"}]}`))
		req2.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
		w2 := httptest.NewRecorder()
		router.ServeHTTP(w2, req2)
		if w2.Code != http.StatusTooManyRequests || !strings.Contains(w2.Body.String(), `"code":"max_handlers_reached"`) {
			t.Fatalf("entry-full resp = (%d, %s), want 429 max_handlers_reached", w2.Code, w2.Body.String())
		}
		snap, _ := sched.PoolSnapshot("mock-chat")
		if snap.Running != 1 || snap.Queued != 0 {
			t.Fatalf("scheduler snapshot during entry reject = %+v, want Running=1 Queued=0", snap)
		}

		hw := httptest.NewRecorder()
		router.ServeHTTP(hw, httptest.NewRequest(http.MethodGet, "/healthz", nil))
		if hw.Code != http.StatusOK {
			t.Fatalf("/healthz while entry full = %d, want 200", hw.Code)
		}

		unblock()
		if w1 := waitGatewayChan(t, "entry-1-done", res1, 3*time.Second); w1.Code != http.StatusOK {
			t.Fatalf("first req status = %d, want 200", w1.Code)
		}
		waitForLimiterActive(t, lim, 0, 2*time.Second)
		waitPoolZero(t, sched, "mock-chat", 2*time.Second)
	})

	t.Run("禁用排队时本地满载返回capacity_full", func(t *testing.T) {
		entered := make(chan struct{})
		release := make(chan struct{})
		defer close(release)

		workerStub := &stubStreamWorkerClient{
			generateFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
				close(entered)
				<-release
				return &inferencev1.GenerateResponse{
					Model:        req.Model,
					Message:      &inferencev1.Message{Role: "assistant", Content: proto.String("ok")},
					FinishReason: "stop",
				}, nil
			},
		}
		sched := newTestLocalScheduler(t, 1) // QueueCapacity == 0
		lim, _ := NewHandlerLimiter(4)
		router, err := NewRouter(RouterConfig{
			ServiceName:        "gateway",
			APIKey:             testRouterAPIKey,
			Pool:               testPoolConfig(),
			RequestTimeout:     5 * time.Second,
			StreamWriteTimeout: 2 * time.Second,
			MaxSSEEventBytes:   DefaultMaxSSEEventBytes,
			Limiter:            lim,
			Scheduler:          sched,
			WorkerClient:       workerStub,
			StreamClient:       workerStub,
			Logger:             slog.New(slog.NewTextHandler(io.Discard, nil)),
		})
		if err != nil {
			t.Fatalf("NewRouter: %v", err)
		}

		res1 := make(chan int, 1)
		go func() {
			req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"mock-chat","messages":[{"role":"user","content":"1"}]}`))
			req.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
			w := httptest.NewRecorder()
			router.ServeHTTP(w, req)
			res1 <- w.Code
		}()
		waitGatewaySignalOrResult(t, "noqueue-1-entered", entered, res1, 3*time.Second)

		req2 := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"mock-chat","messages":[{"role":"user","content":"2"}]}`))
		req2.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
		w2 := httptest.NewRecorder()
		router.ServeHTTP(w2, req2)
		if w2.Code != http.StatusTooManyRequests || !strings.Contains(w2.Body.String(), `"code":"capacity_full"`) {
			t.Fatalf("disabled-queue local full resp = (%d, %s), want 429 capacity_full", w2.Code, w2.Body.String())
		}
	})
}

func TestC1GatewayUnaryAndStreamSharePoolCapacityFullLifetime(t *testing.T) {
	// 覆盖 C1-T11：同一模型池中 SSE 流式请求与 Unary 请求共享同一份并发容量。
	// 关键验证：SSE 建流并输出首个 delta 后绝不提前释放 Lease，后续 Unary 必须排队等待，
	// 直到 SSE 完成 [DONE] 并退出后 Unary 才被派发执行。
	firstDeltaSent := make(chan struct{})
	releaseStream := make(chan struct{})
	var releaseOnce sync.Once
	unblockStream := func() { releaseOnce.Do(func() { close(releaseStream) }) }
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

	enqCh := make(chan scheduler.EnqueueEvent, 4)
	sched, err := scheduler.New(scheduler.Config{
		Instances: []scheduler.InstanceConfig{{ID: "worker-1", Capacity: 1}},
		Pools: []scheduler.PoolConfig{{
			Name:          "mock-chat",
			Capacity:      1,
			QueueCapacity: 2,
			MaxQueueWait:  5 * time.Second,
			InstanceIDs:   []string{"worker-1"},
		}},
		EnqueueEvents: enqCh,
	})
	if err != nil {
		t.Fatalf("scheduler.New: %v", err)
	}
	t.Cleanup(func() { _ = sched.Close() })

	lim, _ := NewHandlerLimiter(8)
	router, err := NewRouter(RouterConfig{
		ServiceName:        "gateway",
		APIKey:             testRouterAPIKey,
		Pool:               testPoolConfig(),
		RequestTimeout:     5 * time.Second,
		StreamWriteTimeout: 2 * time.Second,
		MaxSSEEventBytes:   DefaultMaxSSEEventBytes,
		Limiter:            lim,
		Scheduler:          sched,
		WorkerClient:       workerStub,
		StreamClient:       workerStub,
		Logger:             slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("NewRouter: %v", err)
	}

	srv := httptest.NewServer(router)
	defer srv.Close()

	// 1. 发起 SSE 流式请求并确认客户端已经收到首帧 HTTP 200 + delta。
	streamReq, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/chat/completions",
		strings.NewReader(`{"model":"mock-chat","messages":[{"role":"user","content":"stream"}],"stream":true}`))
	streamReq.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
	streamResp, err := srv.Client().Do(streamReq)
	if err != nil {
		t.Fatalf("Do stream: %v", err)
	}
	defer streamResp.Body.Close()
	if streamResp.StatusCode != http.StatusOK {
		t.Fatalf("stream status = %d, want 200", streamResp.StatusCode)
	}
	br := bufio.NewReader(streamResp.Body)
	firstLine, err := br.ReadString('\n')
	if err != nil || !strings.Contains(firstLine, "part1") {
		t.Fatalf("first SSE line = (%q, %v), want part1", firstLine, err)
	}
	waitGatewayChan(t, "stream-paused-after-delta", firstDeltaSent, 3*time.Second)

	// 2. 此时 SSE 仍持有唯一容量，发起 Unary 必须进入队列且不能触碰 Worker。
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

	if ev := waitGatewayChan(t, "unary-queued-behind-stream", enqCh, 3*time.Second); ev.QueueDepth != 1 {
		t.Fatalf("queue depth = %d, want 1", ev.QueueDepth)
	}
	if unaryEntered.Load() {
		t.Fatal("Unary entered Worker while SSE stream still held the sole pool slot")
	}
	snap, _ := sched.PoolSnapshot("mock-chat")
	if snap.Running != 1 || snap.Queued != 1 {
		t.Fatalf("pool snapshot = %+v, want Running=1 Queued=1", snap)
	}

	// 3. 放行 SSE，读完 [DONE]，随后 Unary 获得槽位成功返回 200。
	unblockStream()
	rest, err := io.ReadAll(br)
	if err != nil || !strings.Contains(string(rest), "data: [DONE]") {
		t.Fatalf("stream tail = (%q, %v), want data: [DONE]", string(rest), err)
	}
	if code := waitGatewayChan(t, "unary-finished", unaryCh, 3*time.Second); code != http.StatusOK {
		t.Fatalf("queued Unary status = %d, want 200", code)
	}
	waitForLimiterActive(t, lim, 0, 2*time.Second)
	waitPoolZero(t, sched, "mock-chat", 2*time.Second)
}

func TestC1GatewayQueueTimeoutVsRequestTimeoutAndNoPrematureHTTP200(t *testing.T) {
	// 覆盖 C1-T08 及排队超时与总超时区分：
	//   - MaxQueueWait < RequestTimeout -> 排队超时返回 504 queue_timeout（流式绝不提前提交 HTTP 200）；
	//   - MaxQueueWait > RequestTimeout -> 受总截止时间约束，返回 504 request_timeout（不延长总超时）。
	cases := []struct {
		name           string
		requestTimeout time.Duration
		maxQueueWait   time.Duration
		stream         bool
		wantCode       string
	}{
		{name: "Unary_排队超时返回504_queue_timeout", requestTimeout: 5 * time.Second, maxQueueWait: 80 * time.Millisecond, stream: false, wantCode: "queue_timeout"},
		{name: "Stream_排队超时返回504_queue_timeout不提交200", requestTimeout: 5 * time.Second, maxQueueWait: 80 * time.Millisecond, stream: true, wantCode: "queue_timeout"},
		{name: "Unary_总预算先到期返回504_request_timeout", requestTimeout: 100 * time.Millisecond, maxQueueWait: 5 * time.Second, stream: false, wantCode: "request_timeout"},
		{name: "Stream_总预算先到期返回504_request_timeout不提交200", requestTimeout: 100 * time.Millisecond, maxQueueWait: 5 * time.Second, stream: true, wantCode: "request_timeout"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			workerStub := &stubStreamWorkerClient{}

			sched, err := scheduler.New(scheduler.Config{
				Instances: []scheduler.InstanceConfig{{ID: "worker-1", Capacity: 1}},
				Pools: []scheduler.PoolConfig{{
					Name:          "mock-chat",
					Capacity:      1,
					QueueCapacity: 2,
					MaxQueueWait:  tc.maxQueueWait,
					InstanceIDs:   []string{"worker-1"},
				}},
			})
			if err != nil {
				t.Fatalf("scheduler.New: %v", err)
			}
			t.Cleanup(func() { _ = sched.Close() })

			lim, _ := NewHandlerLimiter(8)
			router, err := NewRouter(RouterConfig{
				ServiceName:        "gateway",
				APIKey:             testRouterAPIKey,
				Pool:               testPoolConfig(),
				RequestTimeout:     tc.requestTimeout,
				StreamWriteTimeout: 2 * time.Second,
				MaxSSEEventBytes:   DefaultMaxSSEEventBytes,
				Limiter:            lim,
				Scheduler:          sched,
				WorkerClient:       workerStub,
				StreamClient:       workerStub,
				Logger:             slog.New(slog.NewTextHandler(io.Discard, nil)),
			})
			if err != nil {
				t.Fatalf("NewRouter: %v", err)
			}

			// 占位请求 A（长请求，超时时间需保证在测试完成前不自己超时；用独立路由或仅在短超时前检查 B）。
			// 当 RequestTimeout=100ms 时，A 也会在 100ms 到期；因此通过先持有直接 lease 占位最确定。
			// 直接通过 Scheduler.Submit 拿走唯一槽位，完全不依赖占位请求的 RequestTimeout！
			holderLease, err := sched.Submit(context.Background(), "mock-chat", time.Time{})
			if err != nil {
				t.Fatalf("holder Submit: %v", err)
			}
			defer holderLease.Release()

			body := `{"model":"mock-chat","messages":[{"role":"user","content":"wait"}],"stream":false}`
			if tc.stream {
				body = `{"model":"mock-chat","messages":[{"role":"user","content":"wait"}],"stream":true}`
			}
			req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
			req.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
			w := newDeadlineRecorder()
			router.ServeHTTP(w, req)

			if w.Code != http.StatusGatewayTimeout {
				t.Fatalf("status = %d, want 504 (body=%s)", w.Code, w.Body.String())
			}
			if ct := w.Header().Get("Content-Type"); strings.Contains(ct, "text/event-stream") {
				t.Fatalf("queued timeout must not set SSE content-type, got %q", ct)
			}
			var env ErrorResponse
			if err := json.Unmarshal(w.Body.Bytes(), &env); err != nil || env.Error.Code != tc.wantCode {
				t.Fatalf("error = (%+v, %v), want code %q (raw=%s)", env, err, tc.wantCode, w.Body.String())
			}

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
				return &inferencev1.GenerateResponse{
					Model:        req.Model,
					Message:      &inferencev1.Message{Role: "assistant", Content: proto.String("local-ok")},
					FinishReason: "stop",
				}, nil
			},
		}
		remoteStub := &stubRemotePoolClient{
			generateFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
				return &inferencev1.GenerateResponse{
					Model:        req.Model,
					Message:      &inferencev1.Message{Role: "assistant", Content: proto.String("remote-ok")},
					FinishReason: "stop",
				}, nil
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

		lim, _ := NewHandlerLimiter(8)
		router, err := NewRouter(RouterConfig{
			ServiceName:        "gateway",
			APIKey:             testRouterAPIKey,
			Pool:               testPoolConfig(),
			RequestTimeout:     5 * time.Second,
			StreamWriteTimeout: 2 * time.Second,
			MaxSSEEventBytes:   DefaultMaxSSEEventBytes,
			Limiter:            lim,
			Scheduler:          sched,
			WorkerClient:       workerStub,
			StreamClient:       workerStub,
			RemotePool: &StaticPoolConfig{
				ModelAlias:       "remote-chat",
				UpstreamModel:    "remote-v1",
				DefaultMaxTokens: 256,
				MaxOutputTokens:  1024,
			},
			RemoteRequestTimeout: 5 * time.Second,
			RemoteClient:         remoteStub,
			Logger:               slog.New(slog.NewTextHandler(io.Discard, nil)),
		})
		if err != nil {
			t.Fatalf("NewRouter: %v", err)
		}

		// 占满本地池运行槽，远程池依然立刻返回 200。
		localLease, err := sched.Submit(context.Background(), "mock-chat", time.Time{})
		if err != nil {
			t.Fatalf("local Submit: %v", err)
		}
		reqRemote := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"remote-chat","messages":[{"role":"user","content":"hi"}]}`))
		reqRemote.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
		wRemote := httptest.NewRecorder()
		router.ServeHTTP(wRemote, reqRemote)
		if wRemote.Code != http.StatusOK {
			t.Fatalf("remote while local busy = (%d, %s), want 200", wRemote.Code, wRemote.Body.String())
		}
		localLease.Release()

		// 占满远程池运行槽，本地池依然立刻返回 200。
		remoteLease, err := sched.Submit(context.Background(), "remote-chat", time.Time{})
		if err != nil {
			t.Fatalf("remote Submit: %v", err)
		}
		reqLocal := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"mock-chat","messages":[{"role":"user","content":"hi"}]}`))
		reqLocal.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
		wLocal := httptest.NewRecorder()
		router.ServeHTTP(wLocal, reqLocal)
		if wLocal.Code != http.StatusOK {
			t.Fatalf("local while remote busy = (%d, %s), want 200", wLocal.Code, wLocal.Body.String())
		}
		remoteLease.Release()

		waitPoolZero(t, sched, "mock-chat", time.Second)
		waitPoolZero(t, sched, "remote-chat", time.Second)
	})

	t.Run("后端已知不可用时直接503_worker_unavailable不进入等待队列", func(t *testing.T) {
		sched, err := scheduler.New(scheduler.Config{
			Instances: []scheduler.InstanceConfig{{ID: "worker-down", Capacity: 1, Unavailable: true}},
			Pools: []scheduler.PoolConfig{{
				Name:          "mock-chat",
				Capacity:      1,
				QueueCapacity: 4,
				MaxQueueWait:  5 * time.Second,
				InstanceIDs:   []string{"worker-down"},
			}},
		})
		if err != nil {
			t.Fatalf("scheduler.New: %v", err)
		}
		t.Cleanup(func() { _ = sched.Close() })

		workerStub := &stubStreamWorkerClient{}
		lim, _ := NewHandlerLimiter(4)
		router, err := NewRouter(RouterConfig{
			ServiceName:        "gateway",
			APIKey:             testRouterAPIKey,
			Pool:               testPoolConfig(),
			RequestTimeout:     5 * time.Second,
			StreamWriteTimeout: 2 * time.Second,
			MaxSSEEventBytes:   DefaultMaxSSEEventBytes,
			Limiter:            lim,
			Scheduler:          sched,
			WorkerClient:       workerStub,
			StreamClient:       workerStub,
			Logger:             slog.New(slog.NewTextHandler(io.Discard, nil)),
		})
		if err != nil {
			t.Fatalf("NewRouter: %v", err)
		}

		for _, streamFlag := range []bool{false, true} {
			body := `{"model":"mock-chat","messages":[{"role":"user","content":"hi"}],"stream":false}`
			if streamFlag {
				body = `{"model":"mock-chat","messages":[{"role":"user","content":"hi"}],"stream":true}`
			}
			start := time.Now()
			req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
			req.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
			w := newDeadlineRecorder()
			router.ServeHTTP(w, req)
			elapsed := time.Since(start)

			if w.Code != http.StatusServiceUnavailable || !strings.Contains(w.Body.String(), `"code":"worker_unavailable"`) {
				t.Fatalf("stream=%t unavailable resp = (%d, %s), want 503 worker_unavailable", streamFlag, w.Code, w.Body.String())
			}
			if elapsed > time.Second {
				t.Fatalf("stream=%t unavailable fast-fail took %v, expected immediate return without queueing", streamFlag, elapsed)
			}
		}
		waitPoolZero(t, sched, "mock-chat", time.Second)
	})
}
