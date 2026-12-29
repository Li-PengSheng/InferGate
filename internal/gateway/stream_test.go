package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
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
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type streamStep struct {
	chunk *inferencev1.GenerateChunk
	err   error
	hook  func(ctx context.Context)
}

type scriptedChunkStream struct {
	ctx   context.Context
	steps []streamStep
	idx   int
}

func (s *scriptedChunkStream) Recv() (*inferencev1.GenerateChunk, error) {
	if s.idx >= len(s.steps) {
		return nil, io.EOF
	}
	step := s.steps[s.idx]
	s.idx++
	if step.hook != nil {
		step.hook(s.ctx)
	}
	return step.chunk, step.err
}

type stubStreamWorkerClient struct {
	stubWorkerClient
	streamFn    func(ctx context.Context, req *inferencev1.GenerateRequest) (GenerateChunkStream, error)
	streamCalls atomic.Int32
}

func (s *stubStreamWorkerClient) GenerateStream(ctx context.Context, req *inferencev1.GenerateRequest) (GenerateChunkStream, error) {
	s.streamCalls.Add(1)
	if s.streamFn != nil {
		return s.streamFn(ctx, req)
	}
	return &scriptedChunkStream{
		ctx: ctx,
		steps: []streamStep{
			{chunk: &inferencev1.GenerateChunk{Payload: &inferencev1.GenerateChunk_Delta{Delta: &inferencev1.DeltaChunk{Role: proto.String("assistant")}}}},
			{chunk: &inferencev1.GenerateChunk{Payload: &inferencev1.GenerateChunk_Delta{Delta: &inferencev1.DeltaChunk{Content: proto.String("hello")}}}},
			{chunk: &inferencev1.GenerateChunk{Payload: &inferencev1.GenerateChunk_Final{Final: &inferencev1.FinalChunk{FinishReason: "stop"}}}},
			{err: io.EOF},
		},
	}, nil
}

func newStreamTestRouter(
	t *testing.T,
	maxHandlers int,
	reqTimeout time.Duration,
	writeTimeout time.Duration,
	maxEventBytes int,
	client *stubStreamWorkerClient,
) (http.Handler, *HandlerLimiter) {
	t.Helper()
	limiter, err := NewHandlerLimiter(maxHandlers)
	if err != nil {
		t.Fatalf("NewHandlerLimiter: %v", err)
	}
	r, err := NewRouter(RouterConfig{
		ServiceName:        "gateway",
		APIKey:             testRouterAPIKey,
		Pool:               testPoolConfig(),
		RequestTimeout:     reqTimeout,
		StreamWriteTimeout: writeTimeout,
		MaxSSEEventBytes:   maxEventBytes,
		Limiter:            limiter,
		WorkerClient:       client,
		StreamClient:       client,
		Scheduler:          newTestLocalScheduler(t, maxHandlers),
		Logger:             slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("NewRouter: %v", err)
	}
	return r, limiter
}

// deadlineResponseRecorder 在 httptest.ResponseRecorder 之上补齐 SetWriteDeadline 与 FlushError 能力，
// 模拟真实 net/http.response 的接口契约，避免单测需要放松生产代码的 fail-closed 写超时保护。
type deadlineResponseRecorder struct {
	*httptest.ResponseRecorder
	deadlines []time.Time
}

func newDeadlineRecorder() *deadlineResponseRecorder {
	return &deadlineResponseRecorder{ResponseRecorder: httptest.NewRecorder()}
}

func (r *deadlineResponseRecorder) SetWriteDeadline(t time.Time) error {
	r.deadlines = append(r.deadlines, t)
	return nil
}

func (r *deadlineResponseRecorder) FlushError() error {
	r.ResponseRecorder.Flush()
	return nil
}

// parseSSEDataEvents 解析标准 SSE 响应正文（以 "\n\n" 分隔，每个事件单行 "data: ..."）。
func parseSSEDataEvents(t *testing.T, raw string) []string {
	t.Helper()
	if !strings.HasSuffix(raw, "\n\n") {
		t.Fatalf("SSE body does not terminate with blank line: %q", raw)
	}
	blocks := strings.Split(strings.TrimSuffix(raw, "\n\n"), "\n\n")
	events := make([]string, 0, len(blocks))
	for i, blk := range blocks {
		if !strings.HasPrefix(blk, "data: ") {
			t.Fatalf("SSE block #%d missing 'data: ' prefix: %q", i, blk)
		}
		if strings.Contains(blk, "\n") {
			t.Fatalf("SSE block #%d contains unexpected embedded newline: %q", i, blk)
		}
		events = append(events, strings.TrimPrefix(blk, "data: "))
	}
	return events
}

func TestStreamNormalSSEToolCallsAndUsageSemantics(t *testing.T) {
	t.Run("正常文本流、对外别名一致、缺失 usage 不伪造、唯一 DONE", func(t *testing.T) {
		var capturedReq *inferencev1.GenerateRequest
		client := &stubStreamWorkerClient{
			streamFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (GenerateChunkStream, error) {
				capturedReq = req
				return &scriptedChunkStream{
					ctx: ctx,
					steps: []streamStep{
						{chunk: &inferencev1.GenerateChunk{Payload: &inferencev1.GenerateChunk_Delta{Delta: &inferencev1.DeltaChunk{Role: proto.String("assistant")}}}},
						{chunk: &inferencev1.GenerateChunk{Payload: &inferencev1.GenerateChunk_Delta{Delta: &inferencev1.DeltaChunk{Content: proto.String("你好，")}}}},
						{chunk: &inferencev1.GenerateChunk{Payload: &inferencev1.GenerateChunk_Delta{Delta: &inferencev1.DeltaChunk{Content: proto.String("")}}}},
						{chunk: &inferencev1.GenerateChunk{Payload: &inferencev1.GenerateChunk_Delta{Delta: &inferencev1.DeltaChunk{Content: proto.String("InferGate\n🚀")}}}},
						{chunk: &inferencev1.GenerateChunk{Payload: &inferencev1.GenerateChunk_Final{Final: &inferencev1.FinalChunk{FinishReason: "stop", Usage: nil}}}},
						{err: io.EOF},
					},
				}, nil
			},
		}

		r, lim := newStreamTestRouter(t, 4, 5*time.Second, 2*time.Second, DefaultMaxSSEEventBytes, client)
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(
			`{"model":"mock-chat","messages":[{"role":"user","content":"hi"}],"stream":true,"stream_options":{"include_usage":true}}`,
		))
		req.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
		w := newDeadlineRecorder()
		r.ServeHTTP(w, req)

		if w.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200 (body=%s)", w.Code, w.Body.String())
		}
		if len(w.deadlines) == 0 || !w.deadlines[len(w.deadlines)-1].IsZero() {
			t.Fatalf("expected non-empty SetWriteDeadline calls ending with zero reset, got %v", w.deadlines)
		}
		if ct := w.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
			t.Fatalf("Content-Type = %q, want text/event-stream", ct)
		}
		reqID := w.Header().Get(HeaderRequestID)
		if reqID == "" {
			t.Fatal("missing X-Request-ID")
		}
		if capturedReq == nil || capturedReq.Model != "mock" || capturedReq.MaxTokens != 512 {
			t.Fatalf("capturedReq = %+v, want model=mock max_tokens=512", capturedReq)
		}

		events := parseSSEDataEvents(t, w.Body.String())
		// 预期：role 帧 + 3 个 content 帧（含显式空串）+ finish_reason 帧 + [DONE]（无 usage 尾帧）。
		if len(events) != 6 {
			t.Fatalf("len(events) = %d, want 6; events=%v", len(events), events)
		}
		if events[len(events)-1] != "[DONE]" {
			t.Fatalf("last event = %q, want [DONE]", events[len(events)-1])
		}

		var joined string
		var sawEmptyContent bool
		wantID := "chatcmpl-" + reqID
		for i := 0; i < len(events)-1; i++ {
			var obj map[string]any
			if err := json.Unmarshal([]byte(events[i]), &obj); err != nil {
				t.Fatalf("event #%d invalid JSON: %v (%s)", i, err, events[i])
			}
			if obj["id"] != wantID || obj["model"] != "mock-chat" || obj["object"] != "chat.completion.chunk" {
				t.Fatalf("event #%d metadata = %v, want id=%s model=mock-chat", i, obj, wantID)
			}
			if _, hasUsage := obj["usage"]; hasUsage {
				t.Fatalf("event #%d unexpectedly fabricated usage: %s", i, events[i])
			}
			choices := obj["choices"].([]any)
			choice := choices[0].(map[string]any)
			delta := choice["delta"].(map[string]any)
			if i == 0 {
				if delta["role"] != "assistant" {
					t.Fatalf("event #0 role = %v, want assistant", delta["role"])
				}
				if _, hasContent := delta["content"]; hasContent {
					t.Fatalf("role-only event #0 should omit content: %s", events[i])
				}
				if choice["finish_reason"] != nil {
					t.Fatalf("event #0 finish_reason = %v, want null", choice["finish_reason"])
				}
			}
			if cVal, ok := delta["content"]; ok {
				s := cVal.(string)
				if s == "" {
					sawEmptyContent = true
				}
				joined += s
			}
			if i == 4 {
				if choice["finish_reason"] != "stop" {
					t.Fatalf("final event finish_reason = %v, want stop", choice["finish_reason"])
				}
			}
		}
		if !sawEmptyContent {
			t.Fatal("explicit empty string content delta was dropped")
		}
		if joined != "你好，InferGate\n🚀" {
			t.Fatalf("joined content = %q, want %q", joined, "你好，InferGate\n🚀")
		}
		if lim.Active() != 0 {
			t.Fatalf("limiter.Active() = %d, want 0", lim.Active())
		}
	})

	t.Run("工具调用参数跨帧不完整 JSON 分片 + usage 显式零值与缺失字段区分", func(t *testing.T) {
		client := &stubStreamWorkerClient{
			streamFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (GenerateChunkStream, error) {
				return &scriptedChunkStream{
					ctx: ctx,
					steps: []streamStep{
						{chunk: &inferencev1.GenerateChunk{Payload: &inferencev1.GenerateChunk_Delta{Delta: &inferencev1.DeltaChunk{
							Role: proto.String("assistant"),
							ToolCalls: []*inferencev1.ToolCallDelta{
								{Index: 0, Id: "call_7", Type: "function", FunctionName: "get_status", ArgumentsDelta: `{"service":`},
							},
						}}}},
						{chunk: &inferencev1.GenerateChunk{Payload: &inferencev1.GenerateChunk_Delta{Delta: &inferencev1.DeltaChunk{
							ToolCalls: []*inferencev1.ToolCallDelta{
								{Index: 0, ArgumentsDelta: `"api"}`},
							},
						}}}},
						{chunk: &inferencev1.GenerateChunk{Payload: &inferencev1.GenerateChunk_Final{Final: &inferencev1.FinalChunk{
							FinishReason: "tool_calls",
							Usage: &inferencev1.Usage{
								PromptTokens:     proto.Int64(12),
								CompletionTokens: proto.Int64(0),
								TotalTokens:      nil,
							},
						}}}},
						{err: io.EOF},
					},
				}, nil
			},
		}

		r, _ := newStreamTestRouter(t, 4, 5*time.Second, 2*time.Second, DefaultMaxSSEEventBytes, client)
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(
			`{"model":"mock-chat","messages":[{"role":"user","content":"check"}],"stream":true,"stream_options":{"include_usage":true}}`,
		))
		req.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
		w := newDeadlineRecorder()
		r.ServeHTTP(w, req)

		if w.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200 (body=%s)", w.Code, w.Body.String())
		}
		events := parseSSEDataEvents(t, w.Body.String())
		// 预期：2 个 tool_calls delta + 1 个 finish_reason + 1 个 usage 尾帧 + [DONE]。
		if len(events) != 5 {
			t.Fatalf("len(events) = %d, want 5; events=%v", len(events), events)
		}

		var argsBuf strings.Builder
		for i := 0; i < 2; i++ {
			var obj map[string]any
			if err := json.Unmarshal([]byte(events[i]), &obj); err != nil {
				t.Fatalf("unmarshal delta #%d: %v", i, err)
			}
			delta := obj["choices"].([]any)[0].(map[string]any)["delta"].(map[string]any)
			tc := delta["tool_calls"].([]any)[0].(map[string]any)
			if tc["index"].(float64) != 0 {
				t.Fatalf("tool_call index = %v, want 0", tc["index"])
			}
			fn := tc["function"].(map[string]any)
			argsBuf.WriteString(fn["arguments"].(string))
			if i == 0 {
				if tc["id"] != "call_7" || tc["type"] != "function" || fn["name"] != "get_status" {
					t.Fatalf("first tool_call metadata = %v", tc)
				}
			}
		}
		if argsBuf.String() != `{"service":"api"}` {
			t.Fatalf("reassembled tool arguments = %q, want %q", argsBuf.String(), `{"service":"api"}`)
		}

		// 检查 usage 尾帧：prompt_tokens=12、completion_tokens=0 保留，total_tokens 缺失省略，choices 为空数组 []。
		var usageObj map[string]any
		if err := json.Unmarshal([]byte(events[3]), &usageObj); err != nil {
			t.Fatalf("unmarshal usage event: %v", err)
		}
		if choices, ok := usageObj["choices"].([]any); !ok || len(choices) != 0 {
			t.Fatalf("usage event choices = %#v, want empty []", usageObj["choices"])
		}
		usageMap := usageObj["usage"].(map[string]any)
		if usageMap["prompt_tokens"].(float64) != 12 {
			t.Fatalf("prompt_tokens = %v, want 12", usageMap["prompt_tokens"])
		}
		if ct, ok := usageMap["completion_tokens"]; !ok || ct.(float64) != 0 {
			t.Fatalf("completion_tokens = %v (present=%v), want explicit 0", ct, ok)
		}
		if _, hasTotal := usageMap["total_tokens"]; hasTotal {
			t.Fatalf("total_tokens must be omitted when nil: %s", events[3])
		}
		if events[4] != "[DONE]" {
			t.Fatalf("last event = %q, want [DONE]", events[4])
		}
	})
}

func TestStreamPreFirstFrameErrorsReturnJSONNot200(t *testing.T) {
	capacityFullErr := func() error {
		st, _ := status.New(codes.ResourceExhausted, "full").WithDetails(&errdetails.ErrorInfo{
			Reason: "CAPACITY_FULL",
			Domain: "infergate.worker",
		})
		return st.Err()
	}()

	cases := []struct {
		name       string
		streamFn   func(ctx context.Context, req *inferencev1.GenerateRequest) (GenerateChunkStream, error)
		wantStatus int
		wantCode   string
	}{
		{
			name: "建流阶段返回 Unavailable -> 503 JSON",
			streamFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (GenerateChunkStream, error) {
				return nil, status.Error(codes.Unavailable, "worker down")
			},
			wantStatus: http.StatusServiceUnavailable,
			wantCode:   "worker_unavailable",
		},
		{
			name: "建流成功但首次 Recv 返回 CAPACITY_FULL -> 429 JSON",
			streamFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (GenerateChunkStream, error) {
				return &scriptedChunkStream{ctx: ctx, steps: []streamStep{{err: capacityFullErr}}}, nil
			},
			wantStatus: http.StatusTooManyRequests,
			wantCode:   "capacity_full",
		},
		{
			name: "首次 Recv 即 io.EOF（缺 final）-> 502 JSON",
			streamFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (GenerateChunkStream, error) {
				return &scriptedChunkStream{ctx: ctx, steps: []streamStep{{err: io.EOF}}}, nil
			},
			wantStatus: http.StatusBadGateway,
			wantCode:   "upstream_unexpected_eof",
		},
		{
			name: "零增量仅收 final 后遇 RPC 错误 -> 未提交 200，返回 503 JSON",
			streamFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (GenerateChunkStream, error) {
				return &scriptedChunkStream{
					ctx: ctx,
					steps: []streamStep{
						{chunk: &inferencev1.GenerateChunk{Payload: &inferencev1.GenerateChunk_Final{Final: &inferencev1.FinalChunk{FinishReason: "stop"}}}},
						{err: status.Error(codes.Unavailable, "reset after final")},
					},
				}, nil
			},
			wantStatus: http.StatusServiceUnavailable,
			wantCode:   "worker_unavailable",
		},
		{
			name: "首帧即超过单 SSE 事件大小上限 -> 502 JSON",
			streamFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (GenerateChunkStream, error) {
				return &scriptedChunkStream{
					ctx: ctx,
					steps: []streamStep{
						{chunk: &inferencev1.GenerateChunk{Payload: &inferencev1.GenerateChunk_Delta{Delta: &inferencev1.DeltaChunk{Content: proto.String(strings.Repeat("a", 512))}}}},
					},
				}, nil
			},
			wantStatus: http.StatusBadGateway,
			wantCode:   "sse_event_too_large",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			client := &stubStreamWorkerClient{streamFn: tc.streamFn}
			r, lim := newStreamTestRouter(t, 4, 5*time.Second, 2*time.Second, 256, client)

			req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(
				`{"model":"mock-chat","messages":[{"role":"user","content":"hi"}],"stream":true}`,
			))
			req.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
			w := newDeadlineRecorder()
			r.ServeHTTP(w, req)

			if w.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d (body=%s)", w.Code, tc.wantStatus, w.Body.String())
			}
			if ct := w.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
				t.Fatalf("Content-Type = %q, want application/json", ct)
			}
			var env ErrorResponse
			if err := json.Unmarshal(w.Body.Bytes(), &env); err != nil {
				t.Fatalf("unmarshal error JSON: %v (%s)", err, w.Body.String())
			}
			if env.Error.Code != tc.wantCode {
				t.Fatalf("error.code = %q, want %q", env.Error.Code, tc.wantCode)
			}
			if lim.Active() != 0 {
				t.Fatalf("limiter.Active() = %d, want 0", lim.Active())
			}
		})
	}
}

func TestStreamPostFirstFrameProtocolAndUpstreamErrorsEmitSSEErrorWithoutDone(t *testing.T) {
	firstDelta := streamStep{
		chunk: &inferencev1.GenerateChunk{
			Payload: &inferencev1.GenerateChunk_Delta{Delta: &inferencev1.DeltaChunk{Content: proto.String("part1")}},
		},
	}
	validFinal := streamStep{
		chunk: &inferencev1.GenerateChunk{
			Payload: &inferencev1.GenerateChunk_Final{Final: &inferencev1.FinalChunk{FinishReason: "stop"}},
		},
	}

	cases := []struct {
		name     string
		steps    []streamStep
		wantCode string
	}{
		{
			name:     "首帧后上游返回 Unavailable",
			steps:    []streamStep{firstDelta, {err: status.Error(codes.Unavailable, "worker crashed")}},
			wantCode: "worker_unavailable",
		},
		{
			name:     "缺失 final 提前 EOF",
			steps:    []streamStep{firstDelta, {err: io.EOF}},
			wantCode: "upstream_unexpected_eof",
		},
		{
			name:     "重复 final",
			steps:    []streamStep{firstDelta, validFinal, validFinal},
			wantCode: "upstream_protocol_error",
		},
		{
			name:     "final 后再发 delta",
			steps:    []streamStep{firstDelta, validFinal, firstDelta},
			wantCode: "upstream_protocol_error",
		},
		{
			name:     "final 后遇到非 EOF RPC 错误（不得提前发出 finish_reason 或 DONE）",
			steps:    []streamStep{firstDelta, validFinal, {err: status.Error(codes.Internal, "trailer error")}},
			wantCode: "worker_internal_error",
		},
		{
			name:     "空 payload 非法帧",
			steps:    []streamStep{firstDelta, {chunk: &inferencev1.GenerateChunk{}}},
			wantCode: "upstream_protocol_error",
		},
		{
			name:     "空 DeltaChunk 非法帧",
			steps:    []streamStep{firstDelta, {chunk: &inferencev1.GenerateChunk{Payload: &inferencev1.GenerateChunk_Delta{Delta: &inferencev1.DeltaChunk{}}}}},
			wantCode: "upstream_protocol_error",
		},
		{
			name:     "首帧后第二帧超过单 SSE 事件大小上限",
			steps:    []streamStep{firstDelta, {chunk: &inferencev1.GenerateChunk{Payload: &inferencev1.GenerateChunk_Delta{Delta: &inferencev1.DeltaChunk{Content: proto.String(strings.Repeat("x", 512))}}}}},
			wantCode: "sse_event_too_large",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var capturedRPCCtx context.Context
			client := &stubStreamWorkerClient{
				streamFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (GenerateChunkStream, error) {
					capturedRPCCtx = ctx
					return &scriptedChunkStream{ctx: ctx, steps: tc.steps}, nil
				},
			}
			r, lim := newStreamTestRouter(t, 4, 5*time.Second, 2*time.Second, 256, client)

			req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(
				`{"model":"mock-chat","messages":[{"role":"user","content":"hi"}],"stream":true}`,
			))
			req.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
			w := newDeadlineRecorder()
			r.ServeHTTP(w, req)

			if w.Code != http.StatusOK {
				t.Fatalf("status = %d, want 200 (already committed)", w.Code)
			}
			raw := w.Body.String()
			if strings.Contains(raw, "[DONE]") {
				t.Fatalf("error stream must never emit [DONE]: %s", raw)
			}
			if strings.Contains(raw, `"finish_reason":"stop"`) {
				t.Fatalf("error after final must not emit finish_reason before EOF: %s", raw)
			}
			events := parseSSEDataEvents(t, raw)
			if len(events) != 2 {
				t.Fatalf("len(events) = %d, want 2 (part1 + error); events=%v", len(events), events)
			}
			var errEnv ErrorResponse
			if err := json.Unmarshal([]byte(events[1]), &errEnv); err != nil {
				t.Fatalf("unmarshal SSE error event: %v (%s)", err, events[1])
			}
			if errEnv.Error.Code != tc.wantCode {
				t.Fatalf("SSE error.code = %q, want %q", errEnv.Error.Code, tc.wantCode)
			}
			if capturedRPCCtx == nil || !errors.Is(capturedRPCCtx.Err(), context.Canceled) {
				t.Fatalf("upstream rpcCtx err = %v, want context.Canceled", capturedRPCCtx.Err())
			}
			if lim.Active() != 0 {
				t.Fatalf("limiter.Active() = %d, want 0", lim.Active())
			}
		})
	}
}

// failingWriteResponseWriter 模拟下游在写入第 N 次后失败，用于验证立即取消上游 RPC 且不补发 DONE。
type failingWriteResponseWriter struct {
	header      http.Header
	code        int
	buf         bytes.Buffer
	writeCount  int
	failOnWrite int
	writeErr    error
}

func (w *failingWriteResponseWriter) Header() http.Header {
	if w.header == nil {
		w.header = make(http.Header)
	}
	return w.header
}
func (w *failingWriteResponseWriter) WriteHeader(code int) { w.code = code }
func (w *failingWriteResponseWriter) Write(p []byte) (int, error) {
	w.writeCount++
	if w.writeCount >= w.failOnWrite {
		return 0, w.writeErr
	}
	return w.buf.Write(p)
}
func (w *failingWriteResponseWriter) SetWriteDeadline(time.Time) error { return nil }
func (w *failingWriteResponseWriter) Flush()                           {}

func TestStreamDownstreamWriteFailureCancelsRPCImmediately(t *testing.T) {
	// 触发条件：第 2 次下游 Write 返回 broken pipe。
	// 可观察结果：立即取消上游 rpcCtx、停止继续 Recv、绝不补发 [DONE]、HandlerLimiter 归零。
	var capturedRPCCtx context.Context
	var recvCalls atomic.Int32
	client := &stubStreamWorkerClient{
		streamFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (GenerateChunkStream, error) {
			capturedRPCCtx = ctx
			return &scriptedChunkStream{
				ctx: ctx,
				steps: []streamStep{
					{
						chunk: &inferencev1.GenerateChunk{Payload: &inferencev1.GenerateChunk_Delta{Delta: &inferencev1.DeltaChunk{Content: proto.String("chunk1")}}},
						hook:  func(context.Context) { recvCalls.Add(1) },
					},
					{
						chunk: &inferencev1.GenerateChunk{Payload: &inferencev1.GenerateChunk_Delta{Delta: &inferencev1.DeltaChunk{Content: proto.String("chunk2")}}},
						hook:  func(context.Context) { recvCalls.Add(1) },
					},
					{
						chunk: &inferencev1.GenerateChunk{Payload: &inferencev1.GenerateChunk_Final{Final: &inferencev1.FinalChunk{FinishReason: "stop"}}},
						hook:  func(context.Context) { recvCalls.Add(1) },
					},
					{err: io.EOF},
				},
			}, nil
		},
	}

	r, lim := newStreamTestRouter(t, 2, 5*time.Second, 2*time.Second, DefaultMaxSSEEventBytes, client)
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(
		`{"model":"mock-chat","messages":[{"role":"user","content":"hi"}],"stream":true}`,
	))
	req.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
	fw := &failingWriteResponseWriter{failOnWrite: 2, writeErr: errors.New("broken pipe")}
	r.ServeHTTP(fw, req)

	if capturedRPCCtx == nil || !errors.Is(capturedRPCCtx.Err(), context.Canceled) {
		t.Fatalf("rpcCtx err = %v, want context.Canceled after downstream write failure", capturedRPCCtx.Err())
	}
	if recvCalls.Load() != 2 {
		t.Fatalf("recvCalls = %d, want 2 (must stop immediately after write failure)", recvCalls.Load())
	}
	if strings.Contains(fw.buf.String(), "[DONE]") {
		t.Fatalf("failed downstream write must not emit [DONE]: %s", fw.buf.String())
	}
	if lim.Active() != 0 {
		t.Fatalf("limiter.Active() = %d, want 0", lim.Active())
	}
}

// flushErrorResponseWriter 模拟底层 net/http.response：Write 正常写入缓冲成功，
// 仅在指定次数的 FlushError() 时返回网络错误，且实现 SetWriteDeadline 与 http.Flusher。
// 经真实 Gin Engine（gin.responseWriter 包装）路由时，可用于验证 FlushError 未被 Gin 的 Flusher 吞掉。
type flushErrorResponseWriter struct {
	header      http.Header
	code        int
	buf         bytes.Buffer
	flushCount  int
	failOnFlush int
	flushErr    error
	flushedOld  int
}

func (w *flushErrorResponseWriter) Header() http.Header {
	if w.header == nil {
		w.header = make(http.Header)
	}
	return w.header
}

func (w *flushErrorResponseWriter) WriteHeader(code int) {
	if w.code == 0 {
		w.code = code
	}
}

func (w *flushErrorResponseWriter) Write(p []byte) (int, error) {
	if w.code == 0 {
		w.code = http.StatusOK
	}
	return w.buf.Write(p)
}

func (w *flushErrorResponseWriter) SetWriteDeadline(time.Time) error {
	return nil
}

// Flush 实现 http.Flusher（模拟 net/http.response 同时实现 Flush 和 FlushError）；
// 若调用方走了 Gin 的 Flusher 路径而非穿透调用 FlushError，将无法感知错误。
func (w *flushErrorResponseWriter) Flush() {
	w.flushedOld++
}

func (w *flushErrorResponseWriter) FlushError() error {
	w.flushCount++
	if w.flushCount == w.failOnFlush {
		return w.flushErr
	}
	return nil
}

func TestStreamFlushErrorPropagatesThroughGinWrapper(t *testing.T) {
	// 触发条件：通过真实 Gin NewRouter 处理 stream=true，底层 Writer 的 Write 始终成功，
	// 仅在第 N 次 FlushError() 返回网络错误（分别覆盖 delta、终态 finish_reason 与 [DONE] 阶段）。
	// 可观察结果：
	//   - Gin 包装层不得吞掉底层 FlushError；
	//   - delta 阶段 Flush 失败后立即取消 rpcCtx、停止继续 Recv、绝不补发 [DONE]；
	//   - 终态帧阶段 Flush 失败后不继续发 usage/[DONE]，且取消 rpcCtx；
	//   - [DONE] 阶段 Flush 失败后被调用方感知（记录失败日志），并释放 HandlerLimiter；
	//   - 所有路径下 HandlerLimiter 均归零。
	cases := []struct {
		name           string
		failOnFlush    int
		includeUsage   bool
		wantMaxRecvs   int32
		wantNoDoneSent bool
	}{
		{
			name:           "delta 帧 FlushError 立即取消 RPC 且不补发 DONE",
			failOnFlush:    1,
			includeUsage:   false,
			wantMaxRecvs:   1,
			wantNoDoneSent: true,
		},
		{
			name:           "终态 finish_reason 帧 FlushError 后不再发送 usage 与 DONE",
			failOnFlush:    2,
			includeUsage:   true,
			wantMaxRecvs:   3,
			wantNoDoneSent: true,
		},
		{
			name:           "DONE 帧 FlushError 被正确感知并记为失败",
			failOnFlush:    4,
			includeUsage:   true,
			wantMaxRecvs:   3,
			wantNoDoneSent: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var capturedRPCCtx context.Context
			var recvCalls atomic.Int32
			var logBuf bytes.Buffer
			client := &stubStreamWorkerClient{
				streamFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (GenerateChunkStream, error) {
					capturedRPCCtx = ctx
					return &scriptedChunkStream{
						ctx: ctx,
						steps: []streamStep{
							{
								chunk: &inferencev1.GenerateChunk{Payload: &inferencev1.GenerateChunk_Delta{Delta: &inferencev1.DeltaChunk{Content: proto.String("delta-1")}}},
								hook:  func(context.Context) { recvCalls.Add(1) },
							},
							{
								chunk: &inferencev1.GenerateChunk{Payload: &inferencev1.GenerateChunk_Final{Final: &inferencev1.FinalChunk{
									FinishReason: "stop",
									Usage:        &inferencev1.Usage{PromptTokens: proto.Int64(5), CompletionTokens: proto.Int64(2), TotalTokens: proto.Int64(7)},
								}}},
								hook: func(context.Context) { recvCalls.Add(1) },
							},
							{
								err:  io.EOF,
								hook: func(context.Context) { recvCalls.Add(1) },
							},
						},
					}, nil
				},
			}

			limiter, err := NewHandlerLimiter(2)
			if err != nil {
				t.Fatalf("NewHandlerLimiter: %v", err)
			}
			r, err := NewRouter(RouterConfig{
				ServiceName:        "gateway",
				APIKey:             testRouterAPIKey,
				Pool:               testPoolConfig(),
				RequestTimeout:     5 * time.Second,
				StreamWriteTimeout: 2 * time.Second,
				MaxSSEEventBytes:   DefaultMaxSSEEventBytes,
				Limiter:            limiter,
				WorkerClient:       client,
				StreamClient:       client,
				Scheduler:          newTestLocalScheduler(t, 2),
				Logger:             slog.New(slog.NewJSONHandler(&logBuf, nil)),
			})
			if err != nil {
				t.Fatalf("NewRouter: %v", err)
			}

			body := `{"model":"mock-chat","messages":[{"role":"user","content":"hi"}],"stream":true}`
			if tc.includeUsage {
				body = `{"model":"mock-chat","messages":[{"role":"user","content":"hi"}],"stream":true,"stream_options":{"include_usage":true}}`
			}
			req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
			req.Header.Set("Authorization", "Bearer "+testRouterAPIKey)

			fw := &flushErrorResponseWriter{
				failOnFlush: tc.failOnFlush,
				flushErr:    errors.New("simulated socket flush timeout"),
			}
			r.ServeHTTP(fw, req)

			if fw.flushedOld != 0 {
				t.Fatalf("fallback Flusher.Flush() was called %d times; FlushError() was bypassed by Gin wrapper", fw.flushedOld)
			}
			if fw.flushCount != tc.failOnFlush {
				t.Fatalf("FlushError() calls = %d, want %d", fw.flushCount, tc.failOnFlush)
			}
			if capturedRPCCtx == nil || !errors.Is(capturedRPCCtx.Err(), context.Canceled) {
				t.Fatalf("rpcCtx err = %v, want context.Canceled after FlushError", capturedRPCCtx.Err())
			}
			if recvCalls.Load() > tc.wantMaxRecvs {
				t.Fatalf("recvCalls = %d, want <= %d (must stop immediately on FlushError)", recvCalls.Load(), tc.wantMaxRecvs)
			}
			if tc.wantNoDoneSent && strings.Contains(fw.buf.String(), "[DONE]") {
				t.Fatalf("FlushError before DONE must not emit [DONE]: %s", fw.buf.String())
			}
			if !strings.Contains(logBuf.String(), "simulated socket flush timeout") {
				t.Fatalf("expected failure log recording flush error, got: %s", logBuf.String())
			}
			if limiter.Active() != 0 {
				t.Fatalf("limiter.Active() = %d, want 0", limiter.Active())
			}
		})
	}
}

// controllableClock 为单测提供线程安全的可控时间源，零 Sleep 确定性触发截止时间边界。
type controllableClock struct {
	mu  sync.Mutex
	cur time.Time
}

func newControllableClock(start time.Time) *controllableClock {
	return &controllableClock{cur: start}
}

func (c *controllableClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.cur
}

func (c *controllableClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.cur = c.cur.Add(d)
	c.mu.Unlock()
}

// hookableResponseWriter 允许在指定次数的 Write 完成后执行钩子（例如推进假时钟），
// 精确复现 finish_reason 或 usage 刚写出后、下一终态事件写入前总预算耗尽的边界。
type hookableResponseWriter struct {
	header      http.Header
	code        int
	buf         bytes.Buffer
	writeCount  int
	afterWrite  func(writeNum int)
	writeErrAt  int
	writeErr    error
	deadlineErr error
}

func (w *hookableResponseWriter) Header() http.Header {
	if w.header == nil {
		w.header = make(http.Header)
	}
	return w.header
}

func (w *hookableResponseWriter) WriteHeader(code int) {
	if w.code == 0 {
		w.code = code
	}
}

func (w *hookableResponseWriter) Write(p []byte) (int, error) {
	if w.code == 0 {
		w.code = http.StatusOK
	}
	w.writeCount++
	if w.writeErrAt > 0 && w.writeCount == w.writeErrAt {
		return 0, w.writeErr
	}
	n, err := w.buf.Write(p)
	if w.afterWrite != nil {
		w.afterWrite(w.writeCount)
	}
	return n, err
}

func (w *hookableResponseWriter) SetWriteDeadline(time.Time) error {
	return w.deadlineErr
}

func (w *hookableResponseWriter) FlushError() error {
	return nil
}

func TestStreamPreWriteDeadlineExhaustionErrorBoundaries(t *testing.T) {
	// 确定性可控时钟回归测试（零 Sleep），逐项覆盖 5 类写入前预算耗尽场景及 2 类对照场景：
	//   1. 首次 Recv 返回合法 delta，但首次写入前总预算耗尽 -> 504 JSON（绝不能返回空 200）；
	//   2. 已提交 delta 后，下一次 Recv 返回 delta 但写入前预算耗尽 -> 有界 SSE request_timeout error，无 DONE；
	//   3. 已提交 delta 且收到 final + EOF，准备写 finish_reason 前预算耗尽 -> SSE request_timeout error，无 finish_reason、无 DONE；
	//   4. finish_reason（或 usage）已写出，后续终态事件写入前预算耗尽 -> SSE request_timeout error，无 DONE；
	//   5. 零 delta 仅 final + EOF 的流在首次终态写入前超时 -> 504 JSON（绝不能返回空 200）；
	//   6. 客户端在写入前主动取消 reqCtx -> 静默取消，不写 504 JSON 或 SSE error；
	//   7. 真实下游 Write 失败 -> 不向损坏连接二次写 SSE error。
	delta1 := &inferencev1.GenerateChunk{Payload: &inferencev1.GenerateChunk_Delta{Delta: &inferencev1.DeltaChunk{Content: proto.String("d1")}}}
	delta2 := &inferencev1.GenerateChunk{Payload: &inferencev1.GenerateChunk_Delta{Delta: &inferencev1.DeltaChunk{Content: proto.String("d2")}}}
	finalWithUsage := &inferencev1.GenerateChunk{Payload: &inferencev1.GenerateChunk_Final{Final: &inferencev1.FinalChunk{
		FinishReason: "stop",
		Usage:        &inferencev1.Usage{PromptTokens: proto.Int64(10), CompletionTokens: proto.Int64(3), TotalTokens: proto.Int64(13)},
	}}}

	buildRouter := func(t *testing.T, clock *controllableClock, client *stubStreamWorkerClient) (http.Handler, *HandlerLimiter) {
		t.Helper()
		lim, err := NewHandlerLimiter(2)
		if err != nil {
			t.Fatalf("NewHandlerLimiter: %v", err)
		}
		r, err := NewRouter(RouterConfig{
			ServiceName:        "gateway",
			APIKey:             testRouterAPIKey,
			Pool:               testPoolConfig(),
			RequestTimeout:     10 * time.Second,
			StreamWriteTimeout: 2 * time.Second,
			MaxSSEEventBytes:   DefaultMaxSSEEventBytes,
			Limiter:            lim,
			WorkerClient:       client,
			StreamClient:       client,
			Scheduler:          newTestLocalScheduler(t, 2),
			Now:                clock.Now,
			Logger:             slog.New(slog.NewTextHandler(io.Discard, nil)),
		})
		if err != nil {
			t.Fatalf("NewRouter: %v", err)
		}
		return r, lim
	}

	t.Run("1. 首次 Recv 成功但首次写入前总预算耗尽 -> 返回 504 JSON 而非空 200", func(t *testing.T) {
		clock := newControllableClock(time.Now())
		var capturedRPCCtx context.Context
		client := &stubStreamWorkerClient{
			streamFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (GenerateChunkStream, error) {
				capturedRPCCtx = ctx
				return &scriptedChunkStream{
					ctx: ctx,
					steps: []streamStep{
						{chunk: delta1, hook: func(context.Context) { clock.Advance(11 * time.Second) }},
					},
				}, nil
			},
		}
		r, lim := buildRouter(t, clock, client)
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(
			`{"model":"mock-chat","messages":[{"role":"user","content":"hi"}],"stream":true}`,
		))
		req.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
		rw := &hookableResponseWriter{}
		r.ServeHTTP(rw, req)

		if rw.code != http.StatusGatewayTimeout {
			t.Fatalf("status = %d, want 504 (body=%q)", rw.code, rw.buf.String())
		}
		if ct := rw.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
			t.Fatalf("Content-Type = %q, want application/json", ct)
		}
		var env ErrorResponse
		if err := json.Unmarshal(rw.buf.Bytes(), &env); err != nil || env.Error.Code != "request_timeout" {
			t.Fatalf("error envelope = (%+v, %v), body=%q", env, err, rw.buf.String())
		}
		if capturedRPCCtx == nil || !errors.Is(capturedRPCCtx.Err(), context.Canceled) {
			t.Fatalf("rpcCtx err = %v, want Canceled", capturedRPCCtx.Err())
		}
		if lim.Active() != 0 {
			t.Fatalf("limiter.Active() = %d, want 0", lim.Active())
		}
	})

	t.Run("2. 已提交 delta 后下一 delta 写入前预算耗尽 -> 发送 SSE request_timeout 且无 DONE", func(t *testing.T) {
		clock := newControllableClock(time.Now())
		client := &stubStreamWorkerClient{
			streamFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (GenerateChunkStream, error) {
				return &scriptedChunkStream{
					ctx: ctx,
					steps: []streamStep{
						{chunk: delta1},
						{chunk: delta2, hook: func(context.Context) { clock.Advance(11 * time.Second) }},
					},
				}, nil
			},
		}
		r, lim := buildRouter(t, clock, client)
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(
			`{"model":"mock-chat","messages":[{"role":"user","content":"hi"}],"stream":true}`,
		))
		req.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
		rw := &hookableResponseWriter{}
		r.ServeHTTP(rw, req)

		if rw.code != http.StatusOK {
			t.Fatalf("status = %d, want 200", rw.code)
		}
		raw := rw.buf.String()
		if strings.Contains(raw, "[DONE]") {
			t.Fatalf("must not emit [DONE]: %s", raw)
		}
		events := parseSSEDataEvents(t, raw)
		if len(events) != 2 {
			t.Fatalf("len(events) = %d, want 2 (delta1 + timeout error); events=%v", len(events), events)
		}
		var env ErrorResponse
		if err := json.Unmarshal([]byte(events[1]), &env); err != nil || env.Error.Code != "request_timeout" {
			t.Fatalf("SSE error = (%+v, %v), raw=%s", env, err, events[1])
		}
		if lim.Active() != 0 {
			t.Fatalf("limiter.Active() = %d, want 0", lim.Active())
		}
	})

	t.Run("3. 收到 final 与 EOF 后准备写 finish_reason 前预算耗尽 -> 发送 SSE request_timeout 且无 finish_reason/DONE", func(t *testing.T) {
		clock := newControllableClock(time.Now())
		client := &stubStreamWorkerClient{
			streamFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (GenerateChunkStream, error) {
				return &scriptedChunkStream{
					ctx: ctx,
					steps: []streamStep{
						{chunk: delta1},
						{chunk: finalWithUsage},
						{err: io.EOF, hook: func(context.Context) { clock.Advance(11 * time.Second) }},
					},
				}, nil
			},
		}
		r, lim := buildRouter(t, clock, client)
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(
			`{"model":"mock-chat","messages":[{"role":"user","content":"hi"}],"stream":true,"stream_options":{"include_usage":true}}`,
		))
		req.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
		rw := &hookableResponseWriter{}
		r.ServeHTTP(rw, req)

		raw := rw.buf.String()
		if strings.Contains(raw, "[DONE]") || strings.Contains(raw, `"finish_reason":"stop"`) {
			t.Fatalf("must not emit finish_reason or [DONE]: %s", raw)
		}
		events := parseSSEDataEvents(t, raw)
		if len(events) != 2 {
			t.Fatalf("len(events) = %d, want 2; events=%v", len(events), events)
		}
		var env ErrorResponse
		if err := json.Unmarshal([]byte(events[1]), &env); err != nil || env.Error.Code != "request_timeout" {
			t.Fatalf("SSE error = (%+v, %v), raw=%s", env, err, events[1])
		}
		if lim.Active() != 0 {
			t.Fatalf("limiter.Active() = %d, want 0", lim.Active())
		}
	})

	t.Run("4. finish_reason 写出后写 usage 前以及 usage 写出后写 DONE 前预算耗尽 -> 发送 SSE request_timeout 无 DONE", func(t *testing.T) {
		for _, sub := range []struct {
			name            string
			expireAfterCall int
			wantEvents      int
		}{
			{name: "finish_reason 后、usage 前超时", expireAfterCall: 2, wantEvents: 3}, // delta1 + finish + error
			{name: "usage 后、DONE 前超时", expireAfterCall: 3, wantEvents: 4},          // delta1 + finish + usage + error
		} {
			t.Run(sub.name, func(t *testing.T) {
				clock := newControllableClock(time.Now())
				client := &stubStreamWorkerClient{
					streamFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (GenerateChunkStream, error) {
						return &scriptedChunkStream{
							ctx:   ctx,
							steps: []streamStep{{chunk: delta1}, {chunk: finalWithUsage}, {err: io.EOF}},
						}, nil
					},
				}
				r, lim := buildRouter(t, clock, client)
				req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(
					`{"model":"mock-chat","messages":[{"role":"user","content":"hi"}],"stream":true,"stream_options":{"include_usage":true}}`,
				))
				req.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
				rw := &hookableResponseWriter{
					afterWrite: func(n int) {
						if n == sub.expireAfterCall {
							clock.Advance(11 * time.Second)
						}
					},
				}
				r.ServeHTTP(rw, req)

				raw := rw.buf.String()
				if strings.Contains(raw, "[DONE]") {
					t.Fatalf("must not emit [DONE]: %s", raw)
				}
				events := parseSSEDataEvents(t, raw)
				if len(events) != sub.wantEvents {
					t.Fatalf("len(events) = %d, want %d; events=%v", len(events), sub.wantEvents, events)
				}
				var env ErrorResponse
				if err := json.Unmarshal([]byte(events[len(events)-1]), &env); err != nil || env.Error.Code != "request_timeout" {
					t.Fatalf("last SSE event = (%+v, %v), raw=%s", env, err, events[len(events)-1])
				}
				if lim.Active() != 0 {
					t.Fatalf("limiter.Active() = %d, want 0", lim.Active())
				}
			})
		}
	})

	t.Run("5. 零 delta 仅 final+EOF 流在首次终态写入前预算耗尽 -> 504 JSON 而非空 200", func(t *testing.T) {
		clock := newControllableClock(time.Now())
		client := &stubStreamWorkerClient{
			streamFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (GenerateChunkStream, error) {
				return &scriptedChunkStream{
					ctx: ctx,
					steps: []streamStep{
						{chunk: finalWithUsage},
						{err: io.EOF, hook: func(context.Context) { clock.Advance(11 * time.Second) }},
					},
				}, nil
			},
		}
		r, lim := buildRouter(t, clock, client)
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(
			`{"model":"mock-chat","messages":[{"role":"user","content":"hi"}],"stream":true}`,
		))
		req.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
		rw := &hookableResponseWriter{}
		r.ServeHTTP(rw, req)

		if rw.code != http.StatusGatewayTimeout {
			t.Fatalf("status = %d, want 504 (body=%q)", rw.code, rw.buf.String())
		}
		var env ErrorResponse
		if err := json.Unmarshal(rw.buf.Bytes(), &env); err != nil || env.Error.Code != "request_timeout" {
			t.Fatalf("error envelope = (%+v, %v), body=%q", env, err, rw.buf.String())
		}
		if lim.Active() != 0 {
			t.Fatalf("limiter.Active() = %d, want 0", lim.Active())
		}
	})

	t.Run("6. 客户端在写入前主动取消 reqCtx -> 静默取消不写 504 或 SSE error", func(t *testing.T) {
		clock := newControllableClock(time.Now())
		reqCtx, cancelReq := context.WithCancel(context.Background())
		client := &stubStreamWorkerClient{
			streamFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (GenerateChunkStream, error) {
				return &scriptedChunkStream{
					ctx: ctx,
					steps: []streamStep{
						{chunk: delta1, hook: func(context.Context) { cancelReq() }},
					},
				}, nil
			},
		}
		r, lim := buildRouter(t, clock, client)
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(
			`{"model":"mock-chat","messages":[{"role":"user","content":"hi"}],"stream":true}`,
		)).WithContext(reqCtx)
		req.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
		rw := &hookableResponseWriter{}
		r.ServeHTTP(rw, req)

		if rw.writeCount != 0 {
			t.Fatalf("canceled client before write should not receive body writes, got %d writes (%q)", rw.writeCount, rw.buf.String())
		}
		if lim.Active() != 0 {
			t.Fatalf("limiter.Active() = %d, want 0", lim.Active())
		}
	})

	t.Run("7. 真实下游 Write 失败后不再向损坏连接补写 SSE error", func(t *testing.T) {
		clock := newControllableClock(time.Now())
		client := &stubStreamWorkerClient{
			streamFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (GenerateChunkStream, error) {
				return &scriptedChunkStream{
					ctx:   ctx,
					steps: []streamStep{{chunk: delta1}, {chunk: delta2}, {chunk: finalWithUsage}, {err: io.EOF}},
				}, nil
			},
		}
		r, lim := buildRouter(t, clock, client)
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(
			`{"model":"mock-chat","messages":[{"role":"user","content":"hi"}],"stream":true}`,
		))
		req.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
		rw := &hookableResponseWriter{writeErrAt: 2, writeErr: errors.New("connection reset by peer")}
		r.ServeHTTP(rw, req)

		if rw.writeCount != 2 {
			t.Fatalf("writeCount = %d, want 2 (must not write error frame onto broken writer)", rw.writeCount)
		}
		if lim.Active() != 0 {
			t.Fatalf("limiter.Active() = %d, want 0", lim.Active())
		}
	})
}

func TestStreamSetWriteDeadlineFailureFailsClosed(t *testing.T) {
	// 触发条件：
	//   1. 底层 Writer 不支持 SetWriteDeadline（如原生 httptest.ResponseRecorder 返回 http.ErrNotSupported）；
	//   2. 底层 Writer 的 SetWriteDeadline 在首帧前返回真实套接字错误；
	//   3. 底层 Writer 的 SetWriteDeadline 在首帧成功后的第二帧返回真实错误。
	// 可观察结果：生产路径绝不静默跳过写截止时间继续 Write；立即取消上游 RPC、拒绝或中止流并归还名额。
	delta1 := &inferencev1.GenerateChunk{Payload: &inferencev1.GenerateChunk_Delta{Delta: &inferencev1.DeltaChunk{Content: proto.String("d1")}}}
	delta2 := &inferencev1.GenerateChunk{Payload: &inferencev1.GenerateChunk_Delta{Delta: &inferencev1.DeltaChunk{Content: proto.String("d2")}}}
	finalChunk := &inferencev1.GenerateChunk{Payload: &inferencev1.GenerateChunk_Final{Final: &inferencev1.FinalChunk{FinishReason: "stop"}}}

	t.Run("Writer 不支持 SetWriteDeadline 时首帧前 fail-closed 返回 500 JSON", func(t *testing.T) {
		var capturedRPCCtx context.Context
		client := &stubStreamWorkerClient{
			streamFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (GenerateChunkStream, error) {
				capturedRPCCtx = ctx
				return &scriptedChunkStream{ctx: ctx, steps: []streamStep{{chunk: delta1}, {chunk: finalChunk}, {err: io.EOF}}}, nil
			},
		}
		r, lim := newStreamTestRouter(t, 2, 5*time.Second, 2*time.Second, DefaultMaxSSEEventBytes, client)
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(
			`{"model":"mock-chat","messages":[{"role":"user","content":"hi"}],"stream":true}`,
		))
		req.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
		// 原生 httptest.ResponseRecorder 不支持 SetWriteDeadline（返回 http.ErrNotSupported）。
		w := httptest.NewRecorder()
		r.ServeHTTP(w, req)

		if w.Code != http.StatusInternalServerError {
			t.Fatalf("status = %d, want 500 when SetWriteDeadline unsupported (body=%s)", w.Code, w.Body.String())
		}
		var env ErrorResponse
		if err := json.Unmarshal(w.Body.Bytes(), &env); err != nil || env.Error.Code != "sse_write_deadline_unsupported" {
			t.Fatalf("error envelope = (%+v, %v), body=%s", env, err, w.Body.String())
		}
		if capturedRPCCtx == nil || !errors.Is(capturedRPCCtx.Err(), context.Canceled) {
			t.Fatalf("rpcCtx err = %v, want Canceled", capturedRPCCtx.Err())
		}
		if lim.Active() != 0 {
			t.Fatalf("limiter.Active() = %d, want 0", lim.Active())
		}
	})

	t.Run("SetWriteDeadline 首帧返回真实错误时不执行 Write 并立即取消 RPC", func(t *testing.T) {
		var capturedRPCCtx context.Context
		var recvCalls atomic.Int32
		client := &stubStreamWorkerClient{
			streamFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (GenerateChunkStream, error) {
				capturedRPCCtx = ctx
				return &scriptedChunkStream{
					ctx: ctx,
					steps: []streamStep{
						{chunk: delta1, hook: func(context.Context) { recvCalls.Add(1) }},
						{chunk: delta2, hook: func(context.Context) { recvCalls.Add(1) }},
						{chunk: finalChunk, hook: func(context.Context) { recvCalls.Add(1) }},
					},
				}, nil
			},
		}
		r, lim := newStreamTestRouter(t, 2, 5*time.Second, 2*time.Second, DefaultMaxSSEEventBytes, client)
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(
			`{"model":"mock-chat","messages":[{"role":"user","content":"hi"}],"stream":true}`,
		))
		req.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
		rw := &hookableResponseWriter{deadlineErr: errors.New("use of closed network connection")}
		r.ServeHTTP(rw, req)

		if rw.code != http.StatusInternalServerError {
			t.Fatalf("status = %d, want 500 (must not fall back to Gin default empty 200)", rw.code)
		}
		if rw.writeCount != 0 || rw.buf.Len() != 0 {
			t.Fatalf("writeCount=%d body=%q, want 0 writes and empty body when SetWriteDeadline fails", rw.writeCount, rw.buf.String())
		}
		if recvCalls.Load() != 1 {
			t.Fatalf("recvCalls = %d, want 1 (must stop immediately)", recvCalls.Load())
		}
		if capturedRPCCtx == nil || !errors.Is(capturedRPCCtx.Err(), context.Canceled) {
			t.Fatalf("rpcCtx err = %v, want Canceled", capturedRPCCtx.Err())
		}
		if lim.Active() != 0 {
			t.Fatalf("limiter.Active() = %d, want 0", lim.Active())
		}
	})

	t.Run("首帧后 SetWriteDeadline 返回错误时中止流且不发 DONE", func(t *testing.T) {
		var capturedRPCCtx context.Context
		client := &stubStreamWorkerClient{
			streamFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (GenerateChunkStream, error) {
				capturedRPCCtx = ctx
				return &scriptedChunkStream{ctx: ctx, steps: []streamStep{{chunk: delta1}, {chunk: delta2}, {chunk: finalChunk}, {err: io.EOF}}}, nil
			},
		}
		r, lim := newStreamTestRouter(t, 2, 5*time.Second, 2*time.Second, DefaultMaxSSEEventBytes, client)
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(
			`{"model":"mock-chat","messages":[{"role":"user","content":"hi"}],"stream":true}`,
		))
		req.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
		rw := &hookableResponseWriter{}
		rw.afterWrite = func(n int) {
			if n == 1 {
				rw.deadlineErr = errors.New("socket broken before chunk 2")
			}
		}
		r.ServeHTTP(rw, req)

		if rw.code != http.StatusOK {
			t.Fatalf("status = %d, want 200 after first SSE frame already committed", rw.code)
		}
		if rw.writeCount != 1 {
			t.Fatalf("writeCount = %d, want 1 (must not write chunk 2 or DONE)", rw.writeCount)
		}
		if strings.Contains(rw.buf.String(), "[DONE]") {
			t.Fatalf("must not emit [DONE]: %s", rw.buf.String())
		}
		if capturedRPCCtx == nil || !errors.Is(capturedRPCCtx.Err(), context.Canceled) {
			t.Fatalf("rpcCtx err = %v, want Canceled", capturedRPCCtx.Err())
		}
		if lim.Active() != 0 {
			t.Fatalf("limiter.Active() = %d, want 0", lim.Active())
		}
	})
}

func TestStreamPreCommitSetWriteDeadlineErrorNeverReturns200(t *testing.T) {
	// 触发条件：在真实 Gin Engine 下，底层 Writer 支持记录 WriteHeader，
	// 但 SetWriteDeadline 在首帧前返回普通错误（非 http.ErrNotSupported）。
	// 可观察结果：
	//   - 首帧前绝不能因直接返回导致 Gin 默认 WriteHeaderNow() 提交空 HTTP 200；
	//   - 仅提交明确 500 状态头、绝不执行无界阻塞正文写入（writeCount == 0）；
	//   - HTTP/1.1 附带 Connection: close，HTTP/2 绝不设置 Connection 头；
	//   - 立即取消上游 RPC、停止后续 Recv，并归还 HandlerLimiter 名额。
	delta1 := &inferencev1.GenerateChunk{Payload: &inferencev1.GenerateChunk_Delta{Delta: &inferencev1.DeltaChunk{Content: proto.String("d1")}}}
	delta2 := &inferencev1.GenerateChunk{Payload: &inferencev1.GenerateChunk_Delta{Delta: &inferencev1.DeltaChunk{Content: proto.String("d2")}}}
	finalChunk := &inferencev1.GenerateChunk{Payload: &inferencev1.GenerateChunk_Final{Final: &inferencev1.FinalChunk{FinishReason: "stop"}}}

	t.Run("HTTP/1.1 首帧 delta 写前 SetWriteDeadline 普通错误返回 500 无正文并关闭连接", func(t *testing.T) {
		var capturedRPCCtx context.Context
		var recvCalls atomic.Int32
		client := &stubStreamWorkerClient{
			streamFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (GenerateChunkStream, error) {
				capturedRPCCtx = ctx
				return &scriptedChunkStream{
					ctx: ctx,
					steps: []streamStep{
						{chunk: delta1, hook: func(context.Context) { recvCalls.Add(1) }},
						{chunk: delta2, hook: func(context.Context) { recvCalls.Add(1) }},
						{chunk: finalChunk, hook: func(context.Context) { recvCalls.Add(1) }},
					},
				}, nil
			},
		}
		r, lim := newStreamTestRouter(t, 2, 5*time.Second, 2*time.Second, DefaultMaxSSEEventBytes, client)
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(
			`{"model":"mock-chat","messages":[{"role":"user","content":"hi"}],"stream":true}`,
		))
		req.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
		rw := &hookableResponseWriter{deadlineErr: errors.New("simulated set write deadline failure")}
		r.ServeHTTP(rw, req)

		if rw.code != http.StatusInternalServerError {
			t.Fatalf("status = %d, want 500 (must not commit Gin default 200)", rw.code)
		}
		if rw.writeCount != 0 || rw.buf.Len() != 0 {
			t.Fatalf("writeCount=%d body=%q, want 0 body writes (no unbounded error body write)", rw.writeCount, rw.buf.String())
		}
		if ct := rw.Header().Get("Content-Type"); ct != "" {
			t.Fatalf("Content-Type = %q, want empty (SSE headers must not be committed)", ct)
		}
		if conn := rw.Header().Get("Connection"); conn != "close" {
			t.Fatalf("Connection = %q, want close for HTTP/1.1", conn)
		}
		if rw.Header().Get("X-Request-ID") == "" {
			t.Fatal("expected X-Request-ID header on 500 response")
		}
		if recvCalls.Load() != 1 {
			t.Fatalf("recvCalls = %d, want 1", recvCalls.Load())
		}
		if capturedRPCCtx == nil || !errors.Is(capturedRPCCtx.Err(), context.Canceled) {
			t.Fatalf("rpcCtx err = %v, want Canceled", capturedRPCCtx.Err())
		}
		if lim.Active() != 0 {
			t.Fatalf("limiter.Active() = %d, want 0", lim.Active())
		}
	})

	t.Run("零 delta 仅 final+EOF 流在首帧终态写前 SetWriteDeadline 普通错误返回 500 无正文", func(t *testing.T) {
		var capturedRPCCtx context.Context
		client := &stubStreamWorkerClient{
			streamFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (GenerateChunkStream, error) {
				capturedRPCCtx = ctx
				return &scriptedChunkStream{
					ctx:   ctx,
					steps: []streamStep{{chunk: finalChunk}, {err: io.EOF}},
				}, nil
			},
		}
		r, lim := newStreamTestRouter(t, 2, 5*time.Second, 2*time.Second, DefaultMaxSSEEventBytes, client)
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(
			`{"model":"mock-chat","messages":[{"role":"user","content":"hi"}],"stream":true}`,
		))
		req.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
		rw := &hookableResponseWriter{deadlineErr: errors.New("deadline error before final frame")}
		r.ServeHTTP(rw, req)

		if rw.code != http.StatusInternalServerError {
			t.Fatalf("status = %d, want 500 (must not commit Gin default 200)", rw.code)
		}
		if rw.writeCount != 0 || rw.buf.Len() != 0 {
			t.Fatalf("writeCount=%d body=%q, want 0 writes and empty body", rw.writeCount, rw.buf.String())
		}
		if rw.Header().Get("Connection") != "close" {
			t.Fatalf("Connection = %q, want close", rw.Header().Get("Connection"))
		}
		if capturedRPCCtx == nil || !errors.Is(capturedRPCCtx.Err(), context.Canceled) {
			t.Fatalf("rpcCtx err = %v, want Canceled", capturedRPCCtx.Err())
		}
		if lim.Active() != 0 {
			t.Fatalf("limiter.Active() = %d, want 0", lim.Active())
		}
	})

	t.Run("HTTP/2 首帧前 SetWriteDeadline 普通错误返回 500 且不设置 Connection 头", func(t *testing.T) {
		var capturedRPCCtx context.Context
		client := &stubStreamWorkerClient{
			streamFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (GenerateChunkStream, error) {
				capturedRPCCtx = ctx
				return &scriptedChunkStream{
					ctx:   ctx,
					steps: []streamStep{{chunk: delta1}, {chunk: finalChunk}, {err: io.EOF}},
				}, nil
			},
		}
		r, lim := newStreamTestRouter(t, 2, 5*time.Second, 2*time.Second, DefaultMaxSSEEventBytes, client)
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(
			`{"model":"mock-chat","messages":[{"role":"user","content":"hi"}],"stream":true}`,
		))
		req.Proto = "HTTP/2.0"
		req.ProtoMajor = 2
		req.ProtoMinor = 0
		req.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
		rw := &hookableResponseWriter{deadlineErr: errors.New("http2 deadline error")}
		r.ServeHTTP(rw, req)

		if rw.code != http.StatusInternalServerError {
			t.Fatalf("status = %d, want 500", rw.code)
		}
		if rw.writeCount != 0 || rw.buf.Len() != 0 {
			t.Fatalf("writeCount=%d body=%q, want 0 writes and empty body", rw.writeCount, rw.buf.String())
		}
		if conn := rw.Header().Get("Connection"); conn != "" {
			t.Fatalf("Connection = %q, must be empty on HTTP/2 (RFC 9113)", conn)
		}
		if capturedRPCCtx == nil || !errors.Is(capturedRPCCtx.Err(), context.Canceled) {
			t.Fatalf("rpcCtx err = %v, want Canceled", capturedRPCCtx.Err())
		}
		if lim.Active() != 0 {
			t.Fatalf("limiter.Active() = %d, want 0", lim.Active())
		}
	})
}
