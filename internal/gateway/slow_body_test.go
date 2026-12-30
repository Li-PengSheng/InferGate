package gateway

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	inferencev1 "github.com/Li-PengSheng/InferGate/gen/inference/v1"
	"github.com/Li-PengSheng/InferGate/internal/httpserver"
)

func startRealHTTPGateway(t *testing.T, maxHandlers int, timeout time.Duration, client UnaryWorkerClient) (string, *HandlerLimiter) {
	t.Helper()
	limiter, err := NewHandlerLimiter(maxHandlers)
	if err != nil {
		t.Fatalf("NewHandlerLimiter: %v", err)
	}
	router, err := NewRouter(RouterConfig{
		ServiceName:    "gateway",
		APIKey:         testRouterAPIKey,
		Pool:           testPoolConfig(),
		RequestTimeout: timeout,
		Limiter:        limiter,
		WorkerResolver: fixedWorkerResolver(client, nil),
		Scheduler:      newTestLocalScheduler(t, maxHandlers),
		Logger:         slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("NewRouter: %v", err)
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen tcp: %v", err)
	}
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

	return addr, limiter
}

func waitForLimiterActive(t *testing.T, lim *HandlerLimiter, want int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if lim.Active() == want {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("limiter.Active() = %d, did not reach %d within %v", lim.Active(), want, timeout)
}

func TestRouterSlowRequestBodyBoundedByRequestTimeout(t *testing.T) {
	// 触发条件：启动真实 TCP HTTP Server，Gateway 入口容量为 1、RequestTimeout 为 150ms；
	// 客户端发送完整请求头与部分合法请求体后保持连接不发送剩余字节。
	// 可观察结果：
	//   1. 入口名额先实际被占用（Active == 1）；
	//   2. 超过总超时预算后请求及时结束并返回 504 JSON 统一错误信封；
	//   3. 未调用 Worker RPC；
	//   4. 入口名额归零，后续正常请求与 Keep-Alive 复用请求均成功。
	stub := &stubWorkerClient{}
	addr, limiter := startRealHTTPGateway(t, 1, 150*time.Millisecond, stub)

	conn, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatalf("dial gateway: %v", err)
	}
	defer conn.Close()

	// 发送完整 HTTP 请求头，声明 Content-Length 为 120，但只发送前 18 字节并保持连接打开。
	partialBody := `{"model":"mock-cha`
	rawReq := fmt.Sprintf(
		"POST /v1/chat/completions HTTP/1.1\r\n"+
			"Host: %s\r\n"+
			"Authorization: Bearer %s\r\n"+
			"Content-Type: application/json\r\n"+
			"Content-Length: 120\r\n"+
			"\r\n%s",
		addr, testRouterAPIKey, partialBody,
	)
	if _, err := io.WriteString(conn, rawReq); err != nil {
		t.Fatalf("write partial request: %v", err)
	}

	// 确认入口名额已被该慢请求占用（已完成 Header 读取并阻塞在 Body 读取阶段）。
	waitForLimiterActive(t, limiter, 1, time.Second)

	// 在合理时间窗口内，服务端应因总超时预算耗尽而中断 Body 读取并返回 504。
	_ = conn.SetReadDeadline(time.Now().Add(1 * time.Second))
	resp, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: http.MethodPost})
	if err != nil {
		t.Fatalf("expected 504 response after slow-body timeout, got read error: %v (limiter active=%d)", err, limiter.Active())
	}
	bodyBytes, readErr := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if readErr != nil {
		t.Fatalf("read 504 response body: %v", readErr)
	}

	if resp.StatusCode != http.StatusGatewayTimeout {
		t.Fatalf("status = %d, want 504 (body=%s)", resp.StatusCode, string(bodyBytes))
	}
	if resp.Header.Get(HeaderRequestID) == "" {
		t.Fatal("504 slow-body response missing X-Request-ID")
	}
	env := decodeErrorEnvelope(t, bodyBytes)
	if env.Error.Code != "request_timeout" {
		t.Fatalf("error code = %q, want request_timeout", env.Error.Code)
	}

	// 超时后绝不能发起 Worker RPC，且入口名额必须归零。
	if got := stub.calls.Load(); got != 0 {
		t.Fatalf("worker RPC calls = %d, want 0 after body timeout", got)
	}
	waitForLimiterActive(t, limiter, 0, time.Second)

	// 后续在同一 Keep-Alive 客户端上连续发起两次正常请求，确认不被之前的 ReadDeadline 污染。
	httpClient := &http.Client{
		Timeout: 2 * time.Second,
		Transport: &http.Transport{
			MaxIdleConnsPerHost: 1,
		},
	}
	defer httpClient.CloseIdleConnections()

	for i := 0; i < 2; i++ {
		if i == 1 {
			// 等待超过单次 RequestTimeout（150ms），验证前一次请求的 ReadDeadline 已清除、不会污染复用的 Keep-Alive 连接。
			time.Sleep(200 * time.Millisecond)
		}
		req, err := http.NewRequest(http.MethodPost, "http://"+addr+"/v1/chat/completions", strings.NewReader(validChatBody()))
		if err != nil {
			t.Fatalf("build normal request #%d: %v", i, err)
		}
		req.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
		req.Header.Set("Content-Type", "application/json")
		r, err := httpClient.Do(req)
		if err != nil {
			t.Fatalf("normal request #%d failed: %v", i, err)
		}
		rb, err := io.ReadAll(r.Body)
		_ = r.Body.Close()
		if err != nil {
			t.Fatalf("read normal response #%d: %v", i, err)
		}
		if r.StatusCode != http.StatusOK {
			t.Fatalf("normal request #%d status = %d, want 200 (body=%s)", i, r.StatusCode, string(rb))
		}
	}
	waitForLimiterActive(t, limiter, 0, time.Second)
}

func TestRouterSlowBodyClientDisconnectCancelsAndReleasesSlot(t *testing.T) {
	// 触发条件：客户端发送部分请求体后主动断开 TCP 连接（未到 RequestTimeout）。
	// 可观察结果：请求按取消/断连退出，不调用 Worker RPC，入口名额归零。
	stub := &stubWorkerClient{}
	addr, limiter := startRealHTTPGateway(t, 1, 2*time.Second, stub)

	conn, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatalf("dial gateway: %v", err)
	}

	rawReq := fmt.Sprintf(
		"POST /v1/chat/completions HTTP/1.1\r\n"+
			"Host: %s\r\n"+
			"Authorization: Bearer %s\r\n"+
			"Content-Length: 100\r\n"+
			"\r\n{\"model\":",
		addr, testRouterAPIKey,
	)
	if _, err := io.WriteString(conn, rawReq); err != nil {
		_ = conn.Close()
		t.Fatalf("write partial request: %v", err)
	}

	waitForLimiterActive(t, limiter, 1, time.Second)
	_ = conn.Close()

	waitForLimiterActive(t, limiter, 0, time.Second)
	if got := stub.calls.Load(); got != 0 {
		t.Fatalf("worker RPC calls = %d, want 0 after client disconnect", got)
	}
}

func TestRouterSlowChunkedBodyTimeout(t *testing.T) {
	// 触发条件：客户端采用 chunked 传输发送首个不完整分片后停发终止块 0\r\n\r\n。
	// 可观察结果：超过 RequestTimeout 后中断读流返回 504，不发起 RPC 且归还入口名额。
	stub := &stubWorkerClient{}
	addr, limiter := startRealHTTPGateway(t, 1, 150*time.Millisecond, stub)

	conn, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatalf("dial gateway: %v", err)
	}
	defer conn.Close()

	rawReq := fmt.Sprintf(
		"POST /v1/chat/completions HTTP/1.1\r\n"+
			"Host: %s\r\n"+
			"Authorization: Bearer %s\r\n"+
			"Transfer-Encoding: chunked\r\n"+
			"\r\n"+
			"a\r\n{\"model\":\"\r\n",
		addr, testRouterAPIKey,
	)
	if _, err := io.WriteString(conn, rawReq); err != nil {
		t.Fatalf("write partial chunked request: %v", err)
	}

	waitForLimiterActive(t, limiter, 1, time.Second)

	_ = conn.SetReadDeadline(time.Now().Add(1 * time.Second))
	resp, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: http.MethodPost})
	if err != nil {
		t.Fatalf("expected 504 for slow chunked body, got: %v", err)
	}
	bodyBytes, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()

	if resp.StatusCode != http.StatusGatewayTimeout {
		t.Fatalf("status = %d, want 504 (body=%s)", resp.StatusCode, string(bodyBytes))
	}
	decodeErrorEnvelope(t, bodyBytes)
	if got := stub.calls.Load(); got != 0 {
		t.Fatalf("worker RPC calls = %d, want 0", got)
	}
	waitForLimiterActive(t, limiter, 0, time.Second)
}

func TestRouterOversizedContentLengthStalledBodyReturns413Promptly(t *testing.T) {
	// 触发条件：客户端声明 Content-Length 为 2 MiB，但发送请求头后停发请求体。
	// 可观察结果：由于响应设置 Connection: close，net/http 不会阻塞排空未读请求体，
	// 服务端立即返回 413 并归还入口 Handler 名额。
	stub := &stubWorkerClient{}
	addr, limiter := startRealHTTPGateway(t, 1, 2*time.Second, stub)

	conn, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatalf("dial gateway: %v", err)
	}
	defer conn.Close()

	rawReq := fmt.Sprintf(
		"POST /v1/chat/completions HTTP/1.1\r\n"+
			"Host: %s\r\n"+
			"Authorization: Bearer %s\r\n"+
			"Content-Length: %d\r\n"+
			"\r\n",
		addr, testRouterAPIKey, 2*MaxRequestBodyBytes,
	)
	if _, err := io.WriteString(conn, rawReq); err != nil {
		t.Fatalf("write oversized header: %v", err)
	}

	_ = conn.SetReadDeadline(time.Now().Add(1 * time.Second))
	start := time.Now()
	resp, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: http.MethodPost})
	if err != nil {
		t.Fatalf("expected immediate 413 response, got: %v", err)
	}
	bodyBytes, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()

	if resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d, want 413 (body=%s)", resp.StatusCode, string(bodyBytes))
	}
	if time.Since(start) > 500*time.Millisecond {
		t.Fatalf("413 took %v; net/http may have stalled draining unread body", time.Since(start))
	}
	waitForLimiterActive(t, limiter, 0, time.Second)
	if got := stub.calls.Load(); got != 0 {
		t.Fatalf("worker RPC calls = %d, want 0", got)
	}
}

func TestRouterBodyReadDurationDeductedFromRPCDeadline(t *testing.T) {
	// 触发条件：总超时预算为 300ms，客户端故意延迟 120ms 后再发完合法请求体。
	// 可观察结果：进入 Worker RPC 时剩余 deadline 小于 240ms（说明 Body 读取耗时计入了总预算，
	// 而非进入 RPC 时重新获得完整 300ms），且请求在总预算内正常返回 200。
	var observedRemaining time.Duration
	stub := &stubWorkerClient{
		generateFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
			dl, ok := ctx.Deadline()
			if !ok {
				t.Error("RPC context missing deadline")
			} else {
				observedRemaining = time.Until(dl)
			}
			out := "budget-ok"
			return &inferencev1.GenerateResponse{
				Model:        req.GetModel(),
				Message:      &inferencev1.Message{Role: "assistant", Content: &out},
				FinishReason: "stop",
			}, nil
		},
	}

	addr, limiter := startRealHTTPGateway(t, 1, 300*time.Millisecond, stub)

	conn, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatalf("dial gateway: %v", err)
	}
	defer conn.Close()

	fullBody := validChatBody()
	part1 := fullBody[:10]
	part2 := fullBody[10:]

	rawHead := fmt.Sprintf(
		"POST /v1/chat/completions HTTP/1.1\r\n"+
			"Host: %s\r\n"+
			"Authorization: Bearer %s\r\n"+
			"Content-Type: application/json\r\n"+
			"Content-Length: %d\r\n"+
			"\r\n%s",
		addr, testRouterAPIKey, len(fullBody), part1,
	)
	if _, err := io.WriteString(conn, rawHead); err != nil {
		t.Fatalf("write head+part1: %v", err)
	}

	waitForLimiterActive(t, limiter, 1, time.Second)
	time.Sleep(120 * time.Millisecond)

	if _, err := io.WriteString(conn, part2); err != nil {
		t.Fatalf("write part2: %v", err)
	}

	_ = conn.SetReadDeadline(time.Now().Add(time.Second))
	resp, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: http.MethodPost})
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	if observedRemaining <= 0 || observedRemaining > 230*time.Millisecond {
		t.Fatalf("RPC remaining deadline = %v, expected <= 230ms after 120ms body delay on 300ms budget", observedRemaining)
	}
	waitForLimiterActive(t, limiter, 0, time.Second)
}
