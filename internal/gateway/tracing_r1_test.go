package gateway

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	inferencev1 "github.com/Li-PengSheng/InferGate/gen/inference/v1"
	"github.com/Li-PengSheng/InferGate/internal/backend"
	"github.com/Li-PengSheng/InferGate/internal/scheduler"
	"go.opentelemetry.io/otel"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	tracingSecretPrompt = "TRACE_SECRET_PROMPT_MARKER"
	tracingSecretOutput = "TRACE_SECRET_OUTPUT_MARKER"
	tracingSecretError  = "TRACE_SECRET_ERROR_BODY_MARKER"
)

func installTracingRecorder(t *testing.T) *tracetest.SpanRecorder {
	t.Helper()
	recorder := tracetest.NewSpanRecorder()
	tp := trace.NewTracerProvider(trace.WithSpanProcessor(recorder))
	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(tp)
	t.Cleanup(func() {
		otel.SetTracerProvider(prev)
		_ = tp.Shutdown(context.Background())
	})
	return recorder
}

func endedSpanByName(t *testing.T, recorder *tracetest.SpanRecorder, name string) trace.ReadOnlySpan {
	t.Helper()
	var found []trace.ReadOnlySpan
	for _, sp := range recorder.Ended() {
		if sp.Name() == name {
			found = append(found, sp)
		}
	}
	if len(found) != 1 {
		t.Fatalf("ended spans named %q = %d, want 1", name, len(found))
	}
	return found[0]
}

func spanStringAttrs(sp trace.ReadOnlySpan) map[string]string {
	out := make(map[string]string, len(sp.Attributes()))
	for _, kv := range sp.Attributes() {
		out[string(kv.Key)] = kv.Value.Emit()
	}
	return out
}

func assertUnaryRootOutcome(t *testing.T, sp trace.ReadOnlySpan, wantOutcome, wantCode string) {
	t.Helper()
	attrs := spanStringAttrs(sp)
	if got := attrs["outcome"]; got != wantOutcome {
		t.Fatalf("span %q outcome = %q, want %q (attrs=%v)", sp.Name(), got, wantOutcome, attrs)
	}
	if wantCode == "" {
		if got, ok := attrs["error_code"]; ok {
			t.Fatalf("span %q unexpected error_code = %q", sp.Name(), got)
		}
	} else if got := attrs["error_code"]; got != wantCode {
		t.Fatalf("span %q error_code = %q, want %q (attrs=%v)", sp.Name(), got, wantCode, attrs)
	}
	if wantOutcome == "completed" {
		if sp.Status().Code == otelcodes.Error {
			t.Fatalf("span %q completed must not have Error status: %+v", sp.Name(), sp.Status())
		}
		return
	}
	if sp.Status().Code != otelcodes.Error {
		t.Fatalf("span %q status = %v, want Error", sp.Name(), sp.Status().Code)
	}
	wantDesc := wantCode
	if wantDesc == "" {
		wantDesc = wantOutcome
	}
	if sp.Status().Description != wantDesc {
		t.Fatalf("span %q status description = %q, want %q", sp.Name(), sp.Status().Description, wantDesc)
	}
}

func assertStreamRootOutcome(t *testing.T, sp trace.ReadOnlySpan, wantOutcome string) {
	t.Helper()
	attrs := spanStringAttrs(sp)
	if got := attrs["stream.outcome"]; got != wantOutcome {
		t.Fatalf("span %q stream.outcome = %q, want %q (attrs=%v)", sp.Name(), got, wantOutcome, attrs)
	}
	if wantOutcome == "completed" {
		if sp.Status().Code == otelcodes.Error {
			t.Fatalf("completed stream span must not have Error status: %+v", sp.Status())
		}
		return
	}
	if sp.Status().Code != otelcodes.Error || sp.Status().Description != wantOutcome {
		t.Fatalf("span %q status = %+v, want Error/%q", sp.Name(), sp.Status(), wantOutcome)
	}
}

func assertNoSensitiveSpanContent(t *testing.T, recorder *tracetest.SpanRecorder, secrets ...string) {
	t.Helper()
	for _, sp := range recorder.Ended() {
		var parts []string
		parts = append(parts, sp.Name(), sp.Status().Description)
		for _, kv := range sp.Attributes() {
			parts = append(parts, string(kv.Key), kv.Value.Emit())
		}
		for _, ev := range sp.Events() {
			parts = append(parts, ev.Name)
			for _, kv := range ev.Attributes {
				parts = append(parts, string(kv.Key), kv.Value.Emit())
			}
		}
		joined := strings.Join(parts, "\x00")
		for _, secret := range secrets {
			if strings.Contains(joined, secret) {
				t.Fatalf("span %q leaked sensitive marker %q: %s", sp.Name(), secret, joined)
			}
		}
	}
}

func tracingChatRequest(ctx context.Context, model string) *http.Request {
	body := `{"model":"` + model + `","messages":[{"role":"user","content":"` + tracingSecretPrompt + `"}]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	req = req.WithContext(ctx)
	req.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
	req.Header.Set("Content-Type", "application/json")
	return req
}

func tracingStreamRequest(ctx context.Context, model string) *http.Request {
	body := `{"model":"` + model + `","messages":[{"role":"user","content":"` + tracingSecretPrompt + `"}],"stream":true}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	req = req.WithContext(ctx)
	req.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
	req.Header.Set("Content-Type", "application/json")
	return req
}

func newTracingLocalRouter(t *testing.T, sched *scheduler.Scheduler, resolver WorkerClientResolver) http.Handler {
	t.Helper()
	limiter, err := NewHandlerLimiter(8)
	if err != nil {
		t.Fatalf("NewHandlerLimiter: %v", err)
	}
	r, err := NewRouter(RouterConfig{
		ServiceName:    "gateway",
		APIKey:         testRouterAPIKey,
		Pool:           testPoolConfig(),
		RequestTimeout: 5 * time.Second,
		Limiter:        limiter,
		WorkerResolver: resolver,
		Scheduler:      sched,
		Logger:         slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("NewRouter: %v", err)
	}
	return r
}

func newTracingStreamRouter(t *testing.T, worker StreamWorkerClient) http.Handler {
	t.Helper()
	limiter, err := NewHandlerLimiter(8)
	if err != nil {
		t.Fatalf("NewHandlerLimiter: %v", err)
	}
	r, err := NewRouter(RouterConfig{
		ServiceName:        "gateway",
		APIKey:             testRouterAPIKey,
		Pool:               testPoolConfig(),
		RequestTimeout:     5 * time.Second,
		StreamWriteTimeout: time.Second,
		MaxSSEEventBytes:   DefaultMaxSSEEventBytes,
		Limiter:            limiter,
		WorkerResolver:     fixedWorkerResolver(&stubWorkerClient{}, worker),
		Scheduler:          newTestLocalScheduler(t, 4),
		Logger:             slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("NewRouter: %v", err)
	}
	return r
}

type tracingRemoteClient struct {
	generateFn func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error)
	streamFn   func(ctx context.Context, req *inferencev1.GenerateRequest, includeUsage bool) (GenerateChunkStream, error)
}

func (c *tracingRemoteClient) Generate(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
	return c.generateFn(ctx, req)
}

func (c *tracingRemoteClient) GenerateStream(ctx context.Context, req *inferencev1.GenerateRequest, includeUsage bool) (GenerateChunkStream, error) {
	return c.streamFn(ctx, req, includeUsage)
}

func TestGatewayTracingUnaryTerminalOutcomes(t *testing.T) {
	const rootSpanName = "gateway.chat_completions"

	t.Run("正常 Unary", func(t *testing.T) {
		recorder := installTracingRecorder(t)
		sched := newTestLocalScheduler(t, 4)
		worker := &fnUnaryWorker{fn: func(_ context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
			out := tracingSecretOutput
			return &inferencev1.GenerateResponse{
				Model:        req.GetModel(),
				Message:      &inferencev1.Message{Role: "assistant", Content: &out},
				FinishReason: "stop",
			}, nil
		}}
		router := newTracingLocalRouter(t, sched, fixedWorkerResolver(worker, nil))
		rec := newDeadlineRecorder()
		router.ServeHTTP(rec, tracingChatRequest(context.Background(), "mock-chat"))
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200 body=%s", rec.Code, rec.Body.String())
		}
		root := endedSpanByName(t, recorder, rootSpanName)
		assertUnaryRootOutcome(t, root, "completed", "")
		wait := endedSpanByName(t, recorder, "gateway.scheduler.wait")
		if wait.Parent().SpanID() != root.SpanContext().SpanID() {
			t.Fatal("gateway.scheduler.wait parent is not root span")
		}
		assertNoSensitiveSpanContent(t, recorder, tracingSecretPrompt, tracingSecretOutput, testRouterAPIKey)
	})

	t.Run("调度失败", func(t *testing.T) {
		recorder := installTracingRecorder(t)
		sched, err := scheduler.New(scheduler.Config{
			Pools: []scheduler.PoolConfig{{
				Name:             "mock-chat",
				Capacity:         1,
				QueueCapacity:    0,
				MaxQueueWait:     time.Second,
				DynamicInstances: true,
			}},
		})
		if err != nil {
			t.Fatalf("scheduler.New: %v", err)
		}
		t.Cleanup(func() { _ = sched.Close() })
		router := newTracingLocalRouter(t, sched, fixedWorkerResolver(&stubWorkerClient{}, nil))
		rec := newDeadlineRecorder()
		router.ServeHTTP(rec, tracingChatRequest(context.Background(), "mock-chat"))
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("status = %d, want 503 body=%s", rec.Code, rec.Body.String())
		}
		root := endedSpanByName(t, recorder, rootSpanName)
		assertUnaryRootOutcome(t, root, "failed", "worker_unavailable")
		assertNoSensitiveSpanContent(t, recorder, tracingSecretPrompt, testRouterAPIKey)
	})

	t.Run("Worker 实例查找失败", func(t *testing.T) {
		recorder := installTracingRecorder(t)
		sched := newTestLocalScheduler(t, 4)
		router := newTracingLocalRouter(t, sched, &mapWorkerResolver{workers: map[string]stubWorkerPair{}})
		rec := newDeadlineRecorder()
		router.ServeHTTP(rec, tracingChatRequest(context.Background(), "mock-chat"))
		if rec.Code != http.StatusInternalServerError {
			t.Fatalf("status = %d, want 500 body=%s", rec.Code, rec.Body.String())
		}
		root := endedSpanByName(t, recorder, rootSpanName)
		assertUnaryRootOutcome(t, root, "failed", "worker_instance_not_found")
	})

	t.Run("本地后端失败", func(t *testing.T) {
		recorder := installTracingRecorder(t)
		sched := newTestLocalScheduler(t, 4)
		worker := &fnUnaryWorker{fn: func(context.Context, *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
			return nil, status.Error(codes.Internal, tracingSecretError)
		}}
		router := newTracingLocalRouter(t, sched, fixedWorkerResolver(worker, nil))
		rec := newDeadlineRecorder()
		router.ServeHTTP(rec, tracingChatRequest(context.Background(), "mock-chat"))
		if rec.Code != http.StatusInternalServerError {
			t.Fatalf("status = %d, want 500 body=%s", rec.Code, rec.Body.String())
		}
		root := endedSpanByName(t, recorder, rootSpanName)
		assertUnaryRootOutcome(t, root, "failed", "worker_internal_error")
		assertNoSensitiveSpanContent(t, recorder, tracingSecretPrompt, tracingSecretError, testRouterAPIKey)
	})

	t.Run("响应转换失败", func(t *testing.T) {
		recorder := installTracingRecorder(t)
		sched := newTestLocalScheduler(t, 4)
		worker := &fnUnaryWorker{fn: func(context.Context, *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
			return &inferencev1.GenerateResponse{Model: "mock"}, nil
		}}
		router := newTracingLocalRouter(t, sched, fixedWorkerResolver(worker, nil))
		rec := newDeadlineRecorder()
		router.ServeHTTP(rec, tracingChatRequest(context.Background(), "mock-chat"))
		if rec.Code != http.StatusBadGateway {
			t.Fatalf("status = %d, want 502 body=%s", rec.Code, rec.Body.String())
		}
		root := endedSpanByName(t, recorder, rootSpanName)
		assertUnaryRootOutcome(t, root, "failed", "invalid_upstream_response")
	})

	t.Run("远程后端失败", func(t *testing.T) {
		recorder := installTracingRecorder(t)
		remote := &tracingRemoteClient{
			generateFn: func(context.Context, *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
				return nil, &backend.UpstreamError{Kind: backend.UpstreamErrUnavailable, Message: tracingSecretError}
			},
			streamFn: func(context.Context, *inferencev1.GenerateRequest, bool) (GenerateChunkStream, error) {
				return nil, &backend.UpstreamError{Kind: backend.UpstreamErrUnavailable, Message: tracingSecretError}
			},
		}
		router, _, _ := newDualPoolRouterForTest(t, 8, 2, nil, nil, remote)
		rec := newDeadlineRecorder()
		router.ServeHTTP(rec, tracingChatRequest(context.Background(), "remote-chat"))
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("status = %d, want 503 body=%s", rec.Code, rec.Body.String())
		}
		root := endedSpanByName(t, recorder, rootSpanName)
		assertUnaryRootOutcome(t, root, "failed", "upstream_unavailable")
		remoteSpan := endedSpanByName(t, recorder, "gateway.remote.generate")
		assertUnaryRootOutcome(t, remoteSpan, "failed", "upstream_unavailable")
		if remoteSpan.Parent().SpanID() != root.SpanContext().SpanID() {
			t.Fatal("gateway.remote.generate parent is not root span")
		}
		assertNoSensitiveSpanContent(t, recorder, tracingSecretPrompt, tracingSecretError, testRouterAPIKey)
	})

	t.Run("远程 Unary 成功", func(t *testing.T) {
		recorder := installTracingRecorder(t)
		remote := &tracingRemoteClient{
			generateFn: func(_ context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
				out := tracingSecretOutput
				return &inferencev1.GenerateResponse{
					Model:        req.GetModel(),
					Message:      &inferencev1.Message{Role: "assistant", Content: &out},
					FinishReason: "stop",
				}, nil
			},
			streamFn: func(context.Context, *inferencev1.GenerateRequest, bool) (GenerateChunkStream, error) {
				return nil, &backend.UpstreamError{Kind: backend.UpstreamErrUnavailable}
			},
		}
		router, _, _ := newDualPoolRouterForTest(t, 8, 2, nil, nil, remote)
		rec := newDeadlineRecorder()
		router.ServeHTTP(rec, tracingChatRequest(context.Background(), "remote-chat"))
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200 body=%s", rec.Code, rec.Body.String())
		}
		root := endedSpanByName(t, recorder, rootSpanName)
		assertUnaryRootOutcome(t, root, "completed", "")
		remoteSpan := endedSpanByName(t, recorder, "gateway.remote.generate")
		assertUnaryRootOutcome(t, remoteSpan, "completed", "")
		assertNoSensitiveSpanContent(t, recorder, tracingSecretPrompt, tracingSecretOutput, testRouterAPIKey)
	})

	t.Run("请求截止时间耗尽", func(t *testing.T) {
		recorder := installTracingRecorder(t)
		sched := newTestLocalScheduler(t, 4)
		entered := make(chan struct{})
		worker := &fnUnaryWorker{fn: func(ctx context.Context, _ *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
			close(entered)
			<-ctx.Done()
			return nil, ctx.Err()
		}}
		router := newTracingLocalRouter(t, sched, fixedWorkerResolver(worker, nil))
		// 使用手动 deadline 上下文：先确认请求已进入 Worker，再触发 DeadlineExceeded，
		// 避免真实短计时在慢调度或 -race 下提前超时、误走入口阶段分支。
		reqCtx := newManualDeadlineContext()
		rec := newDeadlineRecorder()
		done := make(chan struct{})
		go func() {
			defer close(done)
			router.ServeHTTP(rec, tracingChatRequest(reqCtx, "mock-chat"))
		}()
		t.Cleanup(func() {
			reqCtx.triggerDeadline()
			waitDoneDuringCleanup(t, done)
		})
		waitClosed(t, entered, "request did not reach worker")
		reqCtx.triggerDeadline()
		waitClosed(t, done, "request did not finish after deadline exceeded")
		if rec.Code != http.StatusGatewayTimeout {
			t.Fatalf("status = %d, want 504 body=%s", rec.Code, rec.Body.String())
		}
		root := endedSpanByName(t, recorder, rootSpanName)
		assertUnaryRootOutcome(t, root, "expired", "request_timeout")
		assertNoSensitiveSpanContent(t, recorder, tracingSecretPrompt, tracingSecretOutput, testRouterAPIKey)
	})

	t.Run("客户端取消", func(t *testing.T) {
		recorder := installTracingRecorder(t)
		sched := newTestLocalScheduler(t, 4)
		entered := make(chan struct{})
		worker := &fnUnaryWorker{fn: func(ctx context.Context, _ *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
			close(entered)
			<-ctx.Done()
			return nil, ctx.Err()
		}}
		router := newTracingLocalRouter(t, sched, fixedWorkerResolver(worker, nil))
		reqCtx, cancel := context.WithCancel(context.Background())
		rec := newDeadlineRecorder()
		done := make(chan struct{})
		go func() {
			defer close(done)
			router.ServeHTTP(rec, tracingChatRequest(reqCtx, "mock-chat"))
		}()
		t.Cleanup(func() {
			cancel()
			waitDoneDuringCleanup(t, done)
		})
		waitClosed(t, entered, "request did not reach worker")
		cancel()
		waitClosed(t, done, "request did not finish after client cancel")
		root := endedSpanByName(t, recorder, rootSpanName)
		assertUnaryRootOutcome(t, root, "cancelled", "")
		assertNoSensitiveSpanContent(t, recorder, tracingSecretPrompt, testRouterAPIKey)
	})
}

func TestGatewayTracingStreamTerminalOutcomes(t *testing.T) {
	const rootSpanName = "gateway.chat_completions"
	content := func(s string) *inferencev1.GenerateChunk {
		return &inferencev1.GenerateChunk{Payload: &inferencev1.GenerateChunk_Delta{Delta: &inferencev1.DeltaChunk{Content: &s}}}
	}
	finalChunk := &inferencev1.GenerateChunk{Payload: &inferencev1.GenerateChunk_Final{Final: &inferencev1.FinalChunk{FinishReason: "stop"}}}

	t.Run("SSE 正常完成", func(t *testing.T) {
		recorder := installTracingRecorder(t)
		worker := &fnStreamWorker{fn: func(ctx context.Context, _ *inferencev1.GenerateRequest) (GenerateChunkStream, error) {
			return &scriptedChunkStream{ctx: ctx, steps: []streamStep{
				{chunk: content(tracingSecretOutput)},
				{chunk: finalChunk},
				{err: io.EOF},
			}}, nil
		}}
		r := newTracingStreamRouter(t, worker)
		rec := newDeadlineRecorder()
		r.ServeHTTP(rec, tracingStreamRequest(context.Background(), "mock-chat"))
		if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "[DONE]") {
			t.Fatalf("stream response = %d %s", rec.Code, rec.Body.String())
		}
		root := endedSpanByName(t, recorder, rootSpanName)
		assertStreamRootOutcome(t, root, "completed")
		assertNoSensitiveSpanContent(t, recorder, tracingSecretPrompt, tracingSecretOutput, testRouterAPIKey)
	})

	t.Run("SSE 建流失败", func(t *testing.T) {
		recorder := installTracingRecorder(t)
		worker := &fnStreamWorker{fn: func(context.Context, *inferencev1.GenerateRequest) (GenerateChunkStream, error) {
			return nil, status.Error(codes.Unavailable, tracingSecretError)
		}}
		r := newTracingStreamRouter(t, worker)
		rec := newDeadlineRecorder()
		r.ServeHTTP(rec, tracingStreamRequest(context.Background(), "mock-chat"))
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("status = %d, want 503 body=%s", rec.Code, rec.Body.String())
		}
		root := endedSpanByName(t, recorder, rootSpanName)
		assertStreamRootOutcome(t, root, "failed")
		assertNoSensitiveSpanContent(t, recorder, tracingSecretPrompt, tracingSecretError, testRouterAPIKey)
	})

	t.Run("SSE 首帧前失败", func(t *testing.T) {
		recorder := installTracingRecorder(t)
		worker := &fnStreamWorker{fn: func(ctx context.Context, _ *inferencev1.GenerateRequest) (GenerateChunkStream, error) {
			return &scriptedChunkStream{ctx: ctx, steps: []streamStep{{err: status.Error(codes.Internal, tracingSecretError)}}}, nil
		}}
		r := newTracingStreamRouter(t, worker)
		rec := newDeadlineRecorder()
		r.ServeHTTP(rec, tracingStreamRequest(context.Background(), "mock-chat"))
		if rec.Code != http.StatusInternalServerError {
			t.Fatalf("status = %d, want 500 body=%s", rec.Code, rec.Body.String())
		}
		root := endedSpanByName(t, recorder, rootSpanName)
		assertStreamRootOutcome(t, root, "failed")
		assertNoSensitiveSpanContent(t, recorder, tracingSecretPrompt, tracingSecretError, testRouterAPIKey)
	})

	t.Run("SSE 首帧后失败", func(t *testing.T) {
		recorder := installTracingRecorder(t)
		worker := &fnStreamWorker{fn: func(ctx context.Context, _ *inferencev1.GenerateRequest) (GenerateChunkStream, error) {
			return &seqChunkStream{chunks: []*inferencev1.GenerateChunk{content(tracingSecretOutput)}, err: status.Error(codes.Unavailable, tracingSecretError)}, nil
		}}
		r := newTracingStreamRouter(t, worker)
		rec := newDeadlineRecorder()
		r.ServeHTTP(rec, tracingStreamRequest(context.Background(), "mock-chat"))
		if rec.Code != http.StatusOK || strings.Contains(rec.Body.String(), "[DONE]") || !strings.Contains(rec.Body.String(), `"error"`) {
			t.Fatalf("stream response = %d %s", rec.Code, rec.Body.String())
		}
		root := endedSpanByName(t, recorder, rootSpanName)
		assertStreamRootOutcome(t, root, "failed")
		assertNoSensitiveSpanContent(t, recorder, tracingSecretPrompt, tracingSecretOutput, tracingSecretError, testRouterAPIKey)
	})

	t.Run("远程 SSE Span 覆盖完整生命周期", func(t *testing.T) {
		recorder := installTracingRecorder(t)
		var mu sync.Mutex
		var streamCtx context.Context
		entered := make(chan struct{})
		release := make(chan struct{})
		var releaseOnce sync.Once
		closeRelease := func() { releaseOnce.Do(func() { close(release) }) }
		remote := &tracingRemoteClient{
			generateFn: func(context.Context, *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
				return nil, &backend.UpstreamError{Kind: backend.UpstreamErrUnavailable}
			},
			streamFn: func(ctx context.Context, _ *inferencev1.GenerateRequest, _ bool) (GenerateChunkStream, error) {
				mu.Lock()
				streamCtx = ctx
				mu.Unlock()
				return &scriptedChunkStream{ctx: ctx, steps: []streamStep{
					{chunk: content(tracingSecretOutput)},
					{chunk: finalChunk, hook: func(hookCtx context.Context) {
						close(entered)
						// 阻塞点同时响应显式放行与请求 Context 取消，测试异常退出时不会永久占用 Handler/Lease。
						select {
						case <-release:
						case <-hookCtx.Done():
						}
					}},
					{err: io.EOF},
				}}, nil
			},
		}
		router, _, _ := newDualPoolRouterForTest(t, 8, 2, nil, nil, remote)
		reqCtx, cancel := context.WithCancel(context.Background())
		rec := newDeadlineRecorder()
		done := make(chan struct{})
		go func() {
			defer close(done)
			router.ServeHTTP(rec, tracingStreamRequest(reqCtx, "remote-chat"))
		}()
		t.Cleanup(func() {
			cancel()
			closeRelease()
			waitDoneDuringCleanup(t, done)
		})
		waitClosed(t, entered, "remote stream did not reach second Recv")
		mu.Lock()
		ctx := streamCtx
		mu.Unlock()
		if ctx == nil {
			t.Fatal("remote stream did not receive request context")
		}
		for _, sp := range recorder.Ended() {
			if sp.Name() == "gateway.remote.stream" {
				t.Fatal("remote stream span ended before upstream stream completed")
			}
		}
		closeRelease()
		waitClosed(t, done, "remote stream request did not finish")
		if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "[DONE]") {
			t.Fatalf("stream response = %d %s", rec.Code, rec.Body.String())
		}
		root := endedSpanByName(t, recorder, rootSpanName)
		assertStreamRootOutcome(t, root, "completed")
		remoteSpan := endedSpanByName(t, recorder, "gateway.remote.stream")
		assertUnaryRootOutcome(t, remoteSpan, "completed", "")
		if remoteSpan.Parent().SpanID() != root.SpanContext().SpanID() {
			t.Fatal("gateway.remote.stream parent is not root span")
		}
		assertNoSensitiveSpanContent(t, recorder, tracingSecretPrompt, tracingSecretOutput, testRouterAPIKey)
	})

	t.Run("SSE 客户端取消", func(t *testing.T) {
		recorder := installTracingRecorder(t)
		entered := make(chan struct{})
		worker := &fnStreamWorker{fn: func(ctx context.Context, _ *inferencev1.GenerateRequest) (GenerateChunkStream, error) {
			return &ctxBlockingStream{ctx: ctx, first: content(tracingSecretOutput), entered: entered}, nil
		}}
		r := newTracingStreamRouter(t, worker)
		reqCtx, cancel := context.WithCancel(context.Background())
		rec := newDeadlineRecorder()
		done := make(chan struct{})
		go func() {
			defer close(done)
			r.ServeHTTP(rec, tracingStreamRequest(reqCtx, "mock-chat"))
		}()
		t.Cleanup(func() {
			cancel()
			waitDoneDuringCleanup(t, done)
		})
		waitClosed(t, entered, "stream did not deliver first frame")
		cancel()
		waitClosed(t, done, "stream did not finish after client cancel")
		root := endedSpanByName(t, recorder, rootSpanName)
		assertStreamRootOutcome(t, root, "cancelled")
		assertNoSensitiveSpanContent(t, recorder, tracingSecretPrompt, tracingSecretOutput, testRouterAPIKey)
	})
}

func TestGatewayTracingRemoteUpstreamSpanLifecycle(t *testing.T) {
	const (
		rootSpanName   = "gateway.chat_completions"
		unarySpanName  = "gateway.remote.generate"
		streamSpanName = "gateway.remote.stream"
	)
	content := func(s string) *inferencev1.GenerateChunk {
		return &inferencev1.GenerateChunk{Payload: &inferencev1.GenerateChunk_Delta{Delta: &inferencev1.DeltaChunk{Content: &s}}}
	}
	finalChunk := &inferencev1.GenerateChunk{Payload: &inferencev1.GenerateChunk_Final{Final: &inferencev1.FinalChunk{FinishReason: "stop"}}}

	t.Run("远程 Unary 上游完成后下游写入阻塞仍结束上游 Span", func(t *testing.T) {
		recorder := installTracingRecorder(t)
		remote := &tracingRemoteClient{
			generateFn: func(_ context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
				out := tracingSecretOutput
				return &inferencev1.GenerateResponse{
					Model:        req.GetModel(),
					Message:      &inferencev1.Message{Role: "assistant", Content: &out},
					FinishReason: "stop",
				}, nil
			},
			streamFn: func(context.Context, *inferencev1.GenerateRequest, bool) (GenerateChunkStream, error) {
				return nil, &backend.UpstreamError{Kind: backend.UpstreamErrUnavailable}
			},
		}
		router, _, _ := newDualPoolRouterForTest(t, 8, 2, nil, nil, remote)
		reqCtx, cancel := context.WithCancel(context.Background())
		writer := newBlockingWriteResponseWriter(reqCtx)
		done := make(chan struct{})
		go func() {
			defer close(done)
			router.ServeHTTP(writer, tracingChatRequest(reqCtx, "remote-chat"))
		}()
		t.Cleanup(func() {
			cancel()
			writer.releaseWrite()
			waitDoneDuringCleanup(t, done)
		})
		waitClosed(t, writer.entered, "downstream write did not start")

		// 上游调用已返回且 Handler 正阻塞在下游写入时，上游 Span 必须已经结束。
		remoteSpan := endedSpanByName(t, recorder, unarySpanName)
		assertUnaryRootOutcome(t, remoteSpan, "completed", "")
		for _, sp := range recorder.Ended() {
			if sp.Name() == rootSpanName {
				t.Fatal("root span ended before downstream write completed")
			}
		}

		writer.releaseWrite()
		waitClosed(t, done, "request did not finish after releasing downstream write")
		if got := writer.status(); got != http.StatusOK {
			t.Fatalf("status = %d, want 200 body=%s", got, writer.bodyString())
		}
		root := endedSpanByName(t, recorder, rootSpanName)
		assertUnaryRootOutcome(t, root, "completed", "")
		assertNoSensitiveSpanContent(t, recorder, tracingSecretPrompt, tracingSecretOutput, testRouterAPIKey)
	})

	t.Run("远程 SSE 合法完成后 DONE 写入失败", func(t *testing.T) {
		recorder := installTracingRecorder(t)
		remote := &tracingRemoteClient{
			generateFn: func(context.Context, *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
				return nil, &backend.UpstreamError{Kind: backend.UpstreamErrUnavailable}
			},
			streamFn: func(ctx context.Context, _ *inferencev1.GenerateRequest, _ bool) (GenerateChunkStream, error) {
				return &scriptedChunkStream{ctx: ctx, steps: []streamStep{
					{chunk: content(tracingSecretOutput)},
					{chunk: finalChunk},
					{err: io.EOF},
				}}, nil
			},
		}
		router, _, _ := newDualPoolRouterForTest(t, 8, 2, nil, nil, remote)
		writer := &flushErrorResponseWriter{
			failOnFlush: 3,
			flushErr:    errors.New("simulated done flush failure"),
		}
		router.ServeHTTP(writer, tracingStreamRequest(context.Background(), "remote-chat"))

		root := endedSpanByName(t, recorder, rootSpanName)
		assertStreamRootOutcome(t, root, "failed")
		remoteSpan := endedSpanByName(t, recorder, streamSpanName)
		assertUnaryRootOutcome(t, remoteSpan, "completed", "")
		if remoteSpan.Parent().SpanID() != root.SpanContext().SpanID() {
			t.Fatal("gateway.remote.stream parent is not root span")
		}
		assertNoSensitiveSpanContent(t, recorder, tracingSecretPrompt, tracingSecretOutput, testRouterAPIKey)
	})

	t.Run("远程 SSE 建流失败记录上游错误", func(t *testing.T) {
		recorder := installTracingRecorder(t)
		remote := &tracingRemoteClient{
			generateFn: func(context.Context, *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
				return nil, &backend.UpstreamError{Kind: backend.UpstreamErrUnavailable}
			},
			streamFn: func(context.Context, *inferencev1.GenerateRequest, bool) (GenerateChunkStream, error) {
				return nil, &backend.UpstreamError{Kind: backend.UpstreamErrUnavailable, Message: tracingSecretError}
			},
		}
		router, _, _ := newDualPoolRouterForTest(t, 8, 2, nil, nil, remote)
		rec := newDeadlineRecorder()
		router.ServeHTTP(rec, tracingStreamRequest(context.Background(), "remote-chat"))
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("status = %d, want 503 body=%s", rec.Code, rec.Body.String())
		}
		root := endedSpanByName(t, recorder, rootSpanName)
		assertStreamRootOutcome(t, root, "failed")
		remoteSpan := endedSpanByName(t, recorder, streamSpanName)
		assertUnaryRootOutcome(t, remoteSpan, "failed", "upstream_unavailable")
		assertNoSensitiveSpanContent(t, recorder, tracingSecretPrompt, tracingSecretError, testRouterAPIKey)
	})

	t.Run("远程 SSE Recv 错误记录上游错误", func(t *testing.T) {
		recorder := installTracingRecorder(t)
		remote := &tracingRemoteClient{
			generateFn: func(context.Context, *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
				return nil, &backend.UpstreamError{Kind: backend.UpstreamErrUnavailable}
			},
			streamFn: func(ctx context.Context, _ *inferencev1.GenerateRequest, _ bool) (GenerateChunkStream, error) {
				return &scriptedChunkStream{ctx: ctx, steps: []streamStep{
					{chunk: content(tracingSecretOutput)},
					{err: &backend.UpstreamError{Kind: backend.UpstreamErrProtocol, Message: tracingSecretError}},
				}}, nil
			},
		}
		router, _, _ := newDualPoolRouterForTest(t, 8, 2, nil, nil, remote)
		rec := newDeadlineRecorder()
		router.ServeHTTP(rec, tracingStreamRequest(context.Background(), "remote-chat"))
		if rec.Code != http.StatusOK || strings.Contains(rec.Body.String(), "[DONE]") {
			t.Fatalf("stream response = %d %s", rec.Code, rec.Body.String())
		}
		root := endedSpanByName(t, recorder, rootSpanName)
		assertStreamRootOutcome(t, root, "failed")
		remoteSpan := endedSpanByName(t, recorder, streamSpanName)
		assertUnaryRootOutcome(t, remoteSpan, "failed", "upstream_protocol_error")
		assertNoSensitiveSpanContent(t, recorder, tracingSecretPrompt, tracingSecretOutput, tracingSecretError, testRouterAPIKey)
	})

	t.Run("远程 SSE 上游未完成时下游写失败记为提前终止", func(t *testing.T) {
		recorder := installTracingRecorder(t)
		remote := &tracingRemoteClient{
			generateFn: func(context.Context, *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
				return nil, &backend.UpstreamError{Kind: backend.UpstreamErrUnavailable}
			},
			streamFn: func(ctx context.Context, _ *inferencev1.GenerateRequest, _ bool) (GenerateChunkStream, error) {
				return &scriptedChunkStream{ctx: ctx, steps: []streamStep{
					{chunk: content(tracingSecretOutput)},
					{chunk: finalChunk},
					{err: io.EOF},
				}}, nil
			},
		}
		router, _, _ := newDualPoolRouterForTest(t, 8, 2, nil, nil, remote)
		writer := &flushErrorResponseWriter{
			failOnFlush: 1,
			flushErr:    errors.New("simulated first-frame flush failure"),
		}
		router.ServeHTTP(writer, tracingStreamRequest(context.Background(), "remote-chat"))

		root := endedSpanByName(t, recorder, rootSpanName)
		assertStreamRootOutcome(t, root, "failed")
		remoteSpan := endedSpanByName(t, recorder, streamSpanName)
		assertUnaryRootOutcome(t, remoteSpan, "cancelled", "")
		assertNoSensitiveSpanContent(t, recorder, tracingSecretPrompt, tracingSecretOutput, testRouterAPIKey)
	})

	t.Run("远程 SSE 上游未完成时客户端取消记为提前终止", func(t *testing.T) {
		recorder := installTracingRecorder(t)
		entered := make(chan struct{})
		remote := &tracingRemoteClient{
			generateFn: func(context.Context, *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
				return nil, &backend.UpstreamError{Kind: backend.UpstreamErrUnavailable}
			},
			streamFn: func(ctx context.Context, _ *inferencev1.GenerateRequest, _ bool) (GenerateChunkStream, error) {
				return &ctxBlockingStream{ctx: ctx, first: content(tracingSecretOutput), entered: entered}, nil
			},
		}
		router, _, _ := newDualPoolRouterForTest(t, 8, 2, nil, nil, remote)
		reqCtx, cancel := context.WithCancel(context.Background())
		rec := newDeadlineRecorder()
		done := make(chan struct{})
		go func() {
			defer close(done)
			router.ServeHTTP(rec, tracingStreamRequest(reqCtx, "remote-chat"))
		}()
		t.Cleanup(func() {
			cancel()
			waitDoneDuringCleanup(t, done)
		})
		waitClosed(t, entered, "remote stream did not block before final")
		cancel()
		waitClosed(t, done, "remote stream did not finish after cancel")

		root := endedSpanByName(t, recorder, rootSpanName)
		assertStreamRootOutcome(t, root, "cancelled")
		remoteSpan := endedSpanByName(t, recorder, streamSpanName)
		assertUnaryRootOutcome(t, remoteSpan, "cancelled", "")
		assertNoSensitiveSpanContent(t, recorder, tracingSecretPrompt, tracingSecretOutput, testRouterAPIKey)
	})
}

// blockingWriteResponseWriter 在 Write 阶段阻塞，同时响应测试显式放行与请求 Context 取消；
// 用于在 Handler 已收到上游结果但尚未完成下游写入时观察 Span 生命周期。
type blockingWriteResponseWriter struct {
	ctx         context.Context
	entered     chan struct{}
	release     chan struct{}
	enteredOnce sync.Once
	releaseOnce sync.Once

	mu     sync.Mutex
	header http.Header
	code   int
	buf    bytes.Buffer
}

func newBlockingWriteResponseWriter(ctx context.Context) *blockingWriteResponseWriter {
	return &blockingWriteResponseWriter{
		ctx:     ctx,
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
}

func (w *blockingWriteResponseWriter) Header() http.Header {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.header == nil {
		w.header = make(http.Header)
	}
	return w.header
}

func (w *blockingWriteResponseWriter) WriteHeader(code int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.code == 0 {
		w.code = code
	}
}

func (w *blockingWriteResponseWriter) Write(p []byte) (int, error) {
	w.enteredOnce.Do(func() { close(w.entered) })
	select {
	case <-w.release:
	case <-w.ctx.Done():
		return 0, w.ctx.Err()
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.code == 0 {
		w.code = http.StatusOK
	}
	return w.buf.Write(p)
}

func (w *blockingWriteResponseWriter) releaseWrite() {
	w.releaseOnce.Do(func() { close(w.release) })
}

func (w *blockingWriteResponseWriter) status() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.code == 0 {
		return http.StatusOK
	}
	return w.code
}

func (w *blockingWriteResponseWriter) bodyString() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.String()
}

func waitClosed(t *testing.T, ch <-chan struct{}, failure string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(2 * time.Second):
		t.Fatal(failure)
	}
}

// waitDoneDuringCleanup 在 t.Cleanup 中等待 Handler goroutine 有界退出；
// 调用方必须在 installTracingRecorder 之后注册 Cleanup，保证先等请求退出再恢复全局 TracerProvider。
func waitDoneDuringCleanup(t *testing.T, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Errorf("request goroutine did not exit during cleanup")
	}
}

// manualDeadlineContext 允许测试先同步确认请求已进入 Worker，再确定性触发 DeadlineExceeded，
// 避免依赖真实短计时在慢调度环境下提前命中入口检查。
type manualDeadlineContext struct {
	context.Context
	done chan struct{}
	once sync.Once
}

func newManualDeadlineContext() *manualDeadlineContext {
	return &manualDeadlineContext{
		Context: context.Background(),
		done:    make(chan struct{}),
	}
}

func (c *manualDeadlineContext) Deadline() (time.Time, bool) { return time.Time{}, false }
func (c *manualDeadlineContext) Done() <-chan struct{}       { return c.done }
func (c *manualDeadlineContext) Err() error {
	select {
	case <-c.done:
		return context.DeadlineExceeded
	default:
		return nil
	}
}

func (c *manualDeadlineContext) triggerDeadline() {
	c.once.Do(func() { close(c.done) })
}

type ctxBlockingStream struct {
	ctx         context.Context
	first       *inferencev1.GenerateChunk
	entered     chan struct{}
	enteredOnce sync.Once
	idx         int
}

func (s *ctxBlockingStream) Recv() (*inferencev1.GenerateChunk, error) {
	if s.idx == 0 {
		s.idx++
		return s.first, nil
	}
	s.enteredOnce.Do(func() { close(s.entered) })
	<-s.ctx.Done()
	return nil, s.ctx.Err()
}
