package gateway

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	inferencev1 "github.com/Li-PengSheng/InferGate/gen/inference/v1"
	"github.com/Li-PengSheng/InferGate/internal/httpserver"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// smallBufListener 为服务端接收的真实 TCP 连接调小内核发送缓冲，确保慢客户端在回环网络上
// 迅速触发真实的内核 TCP 背压（Write/Flush 阻塞），避免依赖超大内存写入或假装测试慢读。
type smallBufListener struct {
	net.Listener
	writeBufBytes int
	accepts       atomic.Int32
}

func (l *smallBufListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	l.accepts.Add(1)
	if tc, ok := conn.(*net.TCPConn); ok && l.writeBufBytes > 0 {
		_ = tc.SetWriteBuffer(l.writeBufBytes)
	}
	return conn, nil
}

func startRealTCPStreamGateway(
	t *testing.T,
	maxHandlers int,
	reqTimeout time.Duration,
	writeTimeout time.Duration,
	maxEventBytes int,
	writeBufBytes int,
	client *stubStreamWorkerClient,
) (string, *HandlerLimiter, *smallBufListener) {
	t.Helper()
	limiter, err := NewHandlerLimiter(maxHandlers)
	if err != nil {
		t.Fatalf("NewHandlerLimiter: %v", err)
	}
	router, err := NewRouter(RouterConfig{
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

	rawLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen tcp: %v", err)
	}
	ln := &smallBufListener{Listener: rawLn, writeBufBytes: writeBufBytes}
	addr := ln.Addr().String()

	ctx, cancel := context.WithCancel(context.Background())
	serveErrCh := make(chan error, 1)
	go func() {
		serveErrCh <- httpserver.Serve(ctx, ln, router, slog.New(slog.NewTextHandler(io.Discard, nil)), 2*time.Second)
	}()

	t.Cleanup(func() {
		cancel()
		select {
		case err := <-serveErrCh:
			if err != nil {
				t.Errorf("httpserver.Serve cleanup error: %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Errorf("httpserver.Serve did not exit during cleanup")
		}
	})

	return addr, limiter, ln
}

// continuousBackpressureStream 持续产生合法的 16 KiB SSE 增量直到上游 ctx 被取消，
// 用于在真实 loopback TCP 上填满内核缓冲并验证有界写超时能中断阻塞写入并立即取消上游 RPC。
type continuousBackpressureStream struct {
	ctx      context.Context
	payload  string
	canceled chan struct{}
	emitted  *atomic.Int32
}

func (s *continuousBackpressureStream) Recv() (*inferencev1.GenerateChunk, error) {
	if err := s.ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	s.emitted.Add(1)
	return &inferencev1.GenerateChunk{
		Payload: &inferencev1.GenerateChunk_Delta{
			Delta: &inferencev1.DeltaChunk{
				Content: proto.String(s.payload),
			},
		},
	}, nil
}

func TestStreamRealTCPSlowReaderTriggersWriteTimeoutAndCancelsRPC(t *testing.T) {
	// 触发条件：真实 loopback TCP 连接，Gateway RequestTimeout=10s、StreamWriteTimeout=150ms；
	// 客户端读完首条事件后停止读取但保持 TCP 连接不断开，上游持续输出 16 KiB 增量直至打满 TCP 发送缓冲。
	// 可观察结果：
	//   1. 远早于 10s 总超时，单次写超时（150ms）即中断阻塞的 Write/Flush；
	//   2. 上游 rpcCtx 被立即取消，不再继续 Recv；
	//   3. Gateway HandlerLimiter 名额归零，后续正常流式请求立即恢复成功。
	rpcCanceled := make(chan struct{})
	var emitted atomic.Int32
	var slowMode atomic.Bool
	slowMode.Store(true)

	client := &stubStreamWorkerClient{
		streamFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (GenerateChunkStream, error) {
			if !slowMode.Load() {
				return &scriptedChunkStream{
					ctx: ctx,
					steps: []streamStep{
						{chunk: &inferencev1.GenerateChunk{Payload: &inferencev1.GenerateChunk_Delta{Delta: &inferencev1.DeltaChunk{Content: proto.String("recovered")}}}},
						{chunk: &inferencev1.GenerateChunk{Payload: &inferencev1.GenerateChunk_Final{Final: &inferencev1.FinalChunk{FinishReason: "stop"}}}},
						{err: io.EOF},
					},
				}, nil
			}
			context.AfterFunc(ctx, func() { close(rpcCanceled) })
			return &continuousBackpressureStream{
				ctx:      ctx,
				payload:  strings.Repeat("B", 16*1024),
				canceled: rpcCanceled,
				emitted:  &emitted,
			}, nil
		},
	}

	addr, limiter, _ := startRealTCPStreamGateway(t, 1, 10*time.Second, 150*time.Millisecond, 64*1024, 4096, client)

	rawConn, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatalf("dial gateway: %v", err)
	}
	defer rawConn.Close()
	if tc, ok := rawConn.(*net.TCPConn); ok {
		_ = tc.SetReadBuffer(4096)
	}

	body := `{"model":"mock-chat","messages":[{"role":"user","content":"slow"}],"stream":true}`
	rawReq := fmt.Sprintf(
		"POST /v1/chat/completions HTTP/1.1\r\nHost: %s\r\nAuthorization: Bearer %s\r\nContent-Type: application/json\r\nContent-Length: %d\r\n\r\n%s",
		addr, testRouterAPIKey, len(body), body,
	)
	if _, err := io.WriteString(rawConn, rawReq); err != nil {
		t.Fatalf("write request: %v", err)
	}

	// 读取响应头并确认已提交 HTTP 200 SSE，随后刻意不再读取任何正文以制造真实 TCP 背压。
	br := bufio.NewReaderSize(rawConn, 1024)
	_ = rawConn.SetReadDeadline(time.Now().Add(2 * time.Second))
	resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodPost})
	if err != nil {
		t.Fatalf("ReadResponse: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}

	startWait := time.Now()
	select {
	case <-rpcCanceled:
	case <-time.After(4 * time.Second):
		t.Fatalf("slow reader did not trigger bounded write timeout and cancel RPC (emitted=%d, active=%d)", emitted.Load(), limiter.Active())
	}
	if elapsed := time.Since(startWait); elapsed >= 4*time.Second {
		t.Fatalf("write timeout took %v, expected well below 10s request timeout", elapsed)
	}

	// 验证 Gateway 入口名额归零，并确认后续正常流式请求能立即成功。
	waitForLimiterActive(t, limiter, 0, 2*time.Second)
	slowMode.Store(false)

	httpClient := &http.Client{Timeout: 3 * time.Second}
	defer httpClient.CloseIdleConnections()
	req2, err := http.NewRequest(http.MethodPost, "http://"+addr+"/v1/chat/completions", strings.NewReader(body))
	if err != nil {
		t.Fatalf("build recovery request: %v", err)
	}
	req2.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
	resp2, err := httpClient.Do(req2)
	if err != nil {
		t.Fatalf("recovery request failed: %v", err)
	}
	raw2, _ := io.ReadAll(resp2.Body)
	_ = resp2.Body.Close()
	if resp2.StatusCode != http.StatusOK || !strings.Contains(string(raw2), "[DONE]") {
		t.Fatalf("recovery stream = (%d, %q), want 200 with [DONE]", resp2.StatusCode, string(raw2))
	}
	waitForLimiterActive(t, limiter, 0, 2*time.Second)
}

func TestStreamRealTCPClientDisconnectMidStreamCancelsRPCAndReleasesSlot(t *testing.T) {
	// 触发条件：真实 TCP 客户端读到首帧 SSE 事件后立即关闭连接，上游阻塞等待第 2 帧。
	// 可观察结果：net/http 后台断连探测立即取消 reqCtx -> rpcCtx，HandlerLimiter 名额归零。
	rpcCanceled := make(chan struct{})
	client := &stubStreamWorkerClient{
		streamFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (GenerateChunkStream, error) {
			context.AfterFunc(ctx, func() { close(rpcCanceled) })
			return &scriptedChunkStream{
				ctx: ctx,
				steps: []streamStep{
					{chunk: &inferencev1.GenerateChunk{Payload: &inferencev1.GenerateChunk_Delta{Delta: &inferencev1.DeltaChunk{Content: proto.String("first-token")}}}},
					{
						hook: func(c context.Context) { <-c.Done() },
						err:  status.Error(codes.Canceled, "client disconnected"),
					},
				},
			}, nil
		},
	}

	addr, limiter, _ := startRealTCPStreamGateway(t, 1, 10*time.Second, 2*time.Second, DefaultMaxSSEEventBytes, 0, client)

	reqCtx, cancelReq := context.WithCancel(context.Background())
	httpClient := &http.Client{}
	defer httpClient.CloseIdleConnections()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, "http://"+addr+"/v1/chat/completions", strings.NewReader(
		`{"model":"mock-chat","messages":[{"role":"user","content":"cancel"}],"stream":true}`,
	))
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+testRouterAPIKey)

	resp, err := httpClient.Do(req)
	if err != nil {
		t.Fatalf("Do: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}

	// 必须能在整个流结束前读到首个增量事件。
	reader := bufio.NewReader(resp.Body)
	line, err := reader.ReadString('\n')
	if err != nil {
		t.Fatalf("read first SSE line: %v", err)
	}
	if !strings.Contains(line, "first-token") {
		t.Fatalf("first SSE line = %q, want first-token", line)
	}
	if limiter.Active() != 1 {
		t.Fatalf("limiter.Active() while stream open = %d, want 1", limiter.Active())
	}

	// 客户端主动取消并关闭连接。
	cancelReq()
	_ = resp.Body.Close()

	select {
	case <-rpcCanceled:
	case <-time.After(2 * time.Second):
		t.Fatal("upstream rpcCtx was not canceled after client disconnect")
	}
	waitForLimiterActive(t, limiter, 0, 2*time.Second)
}

func TestStreamRealTCPKeepAliveReuseAndHandlerLimiterFullLifetime(t *testing.T) {
	// 触发条件：
	//   1. MaxHandlers=1 时流式请求占据唯一入口名额期间，第二个流式请求立即被拒为 429 JSON；
	//   2. 第一条流式请求正常完成后（清除写截止时间），同一 Keep-Alive 连接上的后续流式与 Unary 请求均成功复用。
	firstSent := make(chan struct{})
	releaseFirst := make(chan struct{})
	var streamNum atomic.Int32

	client := &stubStreamWorkerClient{
		streamFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (GenerateChunkStream, error) {
			n := streamNum.Add(1)
			if n == 1 {
				return &scriptedChunkStream{
					ctx: ctx,
					steps: []streamStep{
						{chunk: &inferencev1.GenerateChunk{Payload: &inferencev1.GenerateChunk_Delta{Delta: &inferencev1.DeltaChunk{Content: proto.String("s1")}}}},
						{
							hook: func(c context.Context) {
								close(firstSent)
								select {
								case <-releaseFirst:
								case <-c.Done():
								}
							},
							chunk: &inferencev1.GenerateChunk{Payload: &inferencev1.GenerateChunk_Final{Final: &inferencev1.FinalChunk{FinishReason: "stop"}}},
						},
						{err: io.EOF},
					},
				}, nil
			}
			return &scriptedChunkStream{
				ctx: ctx,
				steps: []streamStep{
					{chunk: &inferencev1.GenerateChunk{Payload: &inferencev1.GenerateChunk_Delta{Delta: &inferencev1.DeltaChunk{Content: proto.String("s2")}}}},
					{chunk: &inferencev1.GenerateChunk{Payload: &inferencev1.GenerateChunk_Final{Final: &inferencev1.FinalChunk{FinishReason: "stop"}}}},
					{err: io.EOF},
				},
			}, nil
		},
	}

	addr, limiter, ln := startRealTCPStreamGateway(t, 1, 5*time.Second, 2*time.Second, DefaultMaxSSEEventBytes, 0, client)

	sharedTransport := &http.Transport{MaxIdleConnsPerHost: 1}
	defer sharedTransport.CloseIdleConnections()
	httpClient := &http.Client{Transport: sharedTransport, Timeout: 5 * time.Second}

	// 启动流 1（将在发出首帧后等待放行）。
	type streamRes struct {
		status int
		body   string
		err    error
	}
	res1Ch := make(chan streamRes, 1)
	go func() {
		req, _ := http.NewRequest(http.MethodPost, "http://"+addr+"/v1/chat/completions", strings.NewReader(
			`{"model":"mock-chat","messages":[{"role":"user","content":"one"}],"stream":true}`,
		))
		req.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
		resp, err := httpClient.Do(req)
		if err != nil {
			res1Ch <- streamRes{err: err}
			return
		}
		raw, rErr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		res1Ch <- streamRes{status: resp.StatusCode, body: string(raw), err: rErr}
	}()

	<-firstSent

	// 流 1 尚未结束期间，第 2 个流式请求必须立即被入口限流为 429 JSON，不进入 Worker。
	otherClient := &http.Client{Timeout: 3 * time.Second}
	defer otherClient.CloseIdleConnections()
	reqOverflow, _ := http.NewRequest(http.MethodPost, "http://"+addr+"/v1/chat/completions", strings.NewReader(
		`{"model":"mock-chat","messages":[{"role":"user","content":"overflow"}],"stream":true}`,
	))
	reqOverflow.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
	respOverflow, err := otherClient.Do(reqOverflow)
	if err != nil {
		t.Fatalf("overflow request failed: %v", err)
	}
	overflowBody, _ := io.ReadAll(respOverflow.Body)
	_ = respOverflow.Body.Close()
	if respOverflow.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("overflow status = %d, want 429 (body=%s)", respOverflow.StatusCode, string(overflowBody))
	}
	var env ErrorResponse
	if err := json.Unmarshal(overflowBody, &env); err != nil || env.Error.Code != "max_handlers_reached" {
		t.Fatalf("overflow error envelope = (%+v, %v), want max_handlers_reached", env, err)
	}
	if client.streamCalls.Load() != 1 {
		t.Fatalf("overflow stream reached worker: streamCalls=%d, want 1", client.streamCalls.Load())
	}

	// 放行流 1 并等待结束。
	close(releaseFirst)
	r1 := <-res1Ch
	if r1.err != nil || r1.status != http.StatusOK || !strings.Contains(r1.body, "[DONE]") {
		t.Fatalf("stream 1 result = %+v, want 200 with [DONE]", r1)
	}
	waitForLimiterActive(t, limiter, 0, 2*time.Second)

	// 在同一个 Keep-Alive Transport 上顺序执行流 2 和 Unary，验证写截止时间已清除且连接成功复用。
	acceptsBefore := ln.accepts.Load()
	for _, body := range []string{
		`{"model":"mock-chat","messages":[{"role":"user","content":"two"}],"stream":true}`,
		`{"model":"mock-chat","messages":[{"role":"user","content":"three"}],"stream":false}`,
	} {
		req, _ := http.NewRequest(http.MethodPost, "http://"+addr+"/v1/chat/completions", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
		resp, err := httpClient.Do(req)
		if err != nil {
			t.Fatalf("keep-alive follow-up failed: %v", err)
		}
		raw, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("keep-alive follow-up status = %d, want 200 (body=%s)", resp.StatusCode, string(raw))
		}
	}
	if ln.accepts.Load() != acceptsBefore {
		t.Fatalf("Keep-Alive connection was not reused after SSE completion: accepts before=%d after=%d", acceptsBefore, ln.accepts.Load())
	}
}

func TestStreamRealTCPDeadlineExceededAfterCommitEmitsSSEError(t *testing.T) {
	// 触发条件：RequestTimeout=200ms，StreamWriteTimeout=5s；上游发出首帧后阻塞等待，总截止时间到期。
	// 可观察结果：已提交 HTTP 200 SSE 后收到 SSE error(code=request_timeout)，绝不补发 [DONE]，入口名额归零。
	client := &stubStreamWorkerClient{
		streamFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (GenerateChunkStream, error) {
			return &scriptedChunkStream{
				ctx: ctx,
				steps: []streamStep{
					{chunk: &inferencev1.GenerateChunk{Payload: &inferencev1.GenerateChunk_Delta{Delta: &inferencev1.DeltaChunk{Content: proto.String("before-timeout")}}}},
					{
						hook: func(c context.Context) { <-c.Done() },
						err:  status.FromContextError(context.DeadlineExceeded).Err(),
					},
				},
			}, nil
		},
	}

	addr, limiter, _ := startRealTCPStreamGateway(t, 1, 200*time.Millisecond, 5*time.Second, DefaultMaxSSEEventBytes, 0, client)
	httpClient := &http.Client{Timeout: 3 * time.Second}
	defer httpClient.CloseIdleConnections()

	req, err := http.NewRequest(http.MethodPost, "http://"+addr+"/v1/chat/completions", strings.NewReader(
		`{"model":"mock-chat","messages":[{"role":"user","content":"timeout"}],"stream":true}`,
	))
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+testRouterAPIKey)

	resp, err := httpClient.Do(req)
	if err != nil {
		t.Fatalf("Do: %v", err)
	}
	raw, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200 (already committed)", resp.StatusCode)
	}
	if strings.Contains(string(raw), "[DONE]") {
		t.Fatalf("timed-out stream must not emit [DONE]: %s", string(raw))
	}
	events := parseSSEDataEvents(t, string(raw))
	if len(events) != 2 {
		t.Fatalf("len(events) = %d, want 2; events=%v", len(events), events)
	}
	var errEnv ErrorResponse
	if err := json.Unmarshal([]byte(events[1]), &errEnv); err != nil {
		t.Fatalf("unmarshal SSE error: %v (%s)", err, events[1])
	}
	if errEnv.Error.Code != "request_timeout" {
		t.Fatalf("SSE error.code = %q, want request_timeout", errEnv.Error.Code)
	}
	waitForLimiterActive(t, limiter, 0, 2*time.Second)
}
