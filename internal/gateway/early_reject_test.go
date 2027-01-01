package gateway

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	inferencev1 "github.com/Li-PengSheng/InferGate/gen/inference/v1"
	"github.com/Li-PengSheng/InferGate/internal/httpserver"
)

// trackedConn 包装服务端接受到的 net.Conn，在服务端真正调用 Close 时关闭 closedCh，
// 用于证明服务端连接协程已结束收尾，而非仅凭客户端收到响应猜测资源已释放。
type trackedConn struct {
	net.Conn
	closedCh chan struct{}
	once     sync.Once
}

func (c *trackedConn) Close() error {
	err := c.Conn.Close()
	c.once.Do(func() { close(c.closedCh) })
	return err
}

// trackedListener 记录每次 Accept 的连接及其服务端关闭信号，并统计总 Accept 次数。
type trackedListener struct {
	net.Listener
	accepts atomic.Int32
	mu      sync.Mutex
	conns   []*trackedConn
}

func (l *trackedListener) Accept() (net.Conn, error) {
	raw, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	tc := &trackedConn{
		Conn:     raw,
		closedCh: make(chan struct{}),
	}
	l.accepts.Add(1)
	l.mu.Lock()
	l.conns = append(l.conns, tc)
	l.mu.Unlock()
	return tc, nil
}

func (l *trackedListener) latestConn(t *testing.T, timeout time.Duration) *trackedConn {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		l.mu.Lock()
		n := len(l.conns)
		if n > 0 {
			c := l.conns[n-1]
			l.mu.Unlock()
			return c
		}
		l.mu.Unlock()
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("server did not accept connection within timeout")
	return nil
}

func (l *trackedListener) connAt(t *testing.T, idx int, timeout time.Duration) *trackedConn {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		l.mu.Lock()
		if len(l.conns) > idx {
			c := l.conns[idx]
			l.mu.Unlock()
			return c
		}
		l.mu.Unlock()
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("server did not accept connection #%d within timeout", idx)
	return nil
}

func serveTestGatewayHTTP(t *testing.T, ln net.Listener, router http.Handler) {
	t.Helper()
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
}

func startTrackedHTTPGateway(t *testing.T, maxHandlers int, timeout time.Duration, client UnaryWorkerClient) (string, *HandlerLimiter, *trackedListener) {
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

	rawLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen tcp: %v", err)
	}
	ln := &trackedListener{Listener: rawLn}
	addr := ln.Addr().String()
	serveTestGatewayHTTP(t, ln, router)

	return addr, limiter, ln
}

func waitServerConnClosed(t *testing.T, tc *trackedConn, timeout time.Duration) {
	t.Helper()
	select {
	case <-tc.closedCh:
	case <-time.After(timeout):
		t.Fatalf("server-side TCP connection was NOT closed within %v (likely blocked draining unread request body)", timeout)
	}
}

func TestEarlyReject401WithUnreadBodyContentLengthAndChunked(t *testing.T) {
	// 触发条件：鉴权失败（错误或缺失 Bearer），但客户端在发送完整请求头后仅发送部分请求体并保持连接打开。
	// 可观察结果：
	//   1. 客户端在 400ms 内立即收到 401 JSON 统一错误与 X-Request-ID；
	//   2. 服务端连接在 500ms 内真正关闭（未在 finishRequest 中阻塞排空未读请求体）；
	//   3. 未调用 Worker RPC，入口名额保持为 0。
	cases := []struct {
		name   string
		rawReq func(addr string) string
	}{
		{
			name: "Content-Length 未完成请求体 + 错误 Bearer",
			rawReq: func(addr string) string {
				return fmt.Sprintf(
					"POST /v1/chat/completions HTTP/1.1\r\n"+
						"Host: %s\r\n"+
						"Authorization: Bearer wrong-key\r\n"+
						"Content-Type: application/json\r\n"+
						"Content-Length: 64\r\n"+
						"\r\n{\"model\":",
					addr,
				)
			},
		},
		{
			name: "Content-Length 未完成请求体 + 缺失 Authorization",
			rawReq: func(addr string) string {
				return fmt.Sprintf(
					"POST /v1/chat/completions HTTP/1.1\r\n"+
						"Host: %s\r\n"+
						"Content-Type: application/json\r\n"+
						"Content-Length: 64\r\n"+
						"\r\n{\"model\":",
					addr,
				)
			},
		},
		{
			name: "Chunked 未完成请求体 + 错误 Bearer",
			rawReq: func(addr string) string {
				return fmt.Sprintf(
					"POST /v1/chat/completions HTTP/1.1\r\n"+
						"Host: %s\r\n"+
						"Authorization: Bearer wrong-key\r\n"+
						"Transfer-Encoding: chunked\r\n"+
						"\r\n"+
						"9\r\n{\"model\":\r\n",
					addr,
				)
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stub := &stubWorkerClient{}
			addr, limiter, ln := startTrackedHTTPGateway(t, 4, 2*time.Second, stub)

			conn, err := net.DialTimeout("tcp", addr, time.Second)
			if err != nil {
				t.Fatalf("dial gateway: %v", err)
			}
			defer conn.Close()

			if _, err := io.WriteString(conn, tc.rawReq(addr)); err != nil {
				t.Fatalf("write partial request: %v", err)
			}
			srvConn := ln.latestConn(t, time.Second)

			_ = conn.SetReadDeadline(time.Now().Add(400 * time.Millisecond))
			resp, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: http.MethodPost})
			if err != nil {
				t.Fatalf("did not receive 401 within 400ms (blocked on unread body): %v", err)
			}
			body, readErr := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if readErr != nil {
				t.Fatalf("read 401 response body: %v", readErr)
			}

			if resp.StatusCode != http.StatusUnauthorized {
				t.Fatalf("status = %d, want 401 (body=%s)", resp.StatusCode, string(body))
			}
			if resp.Header.Get(HeaderRequestID) == "" {
				t.Fatal("401 response missing X-Request-ID")
			}
			env := decodeErrorEnvelope(t, body)
			if env.Error.Code != "invalid_api_key" {
				t.Fatalf("error code = %q, want invalid_api_key", env.Error.Code)
			}

			// 关键验证：即使客户端仍保持 TCP 句柄未关闭，服务端也必须在有界时间内真正关闭底层连接
			// （包含 Go net/http 为避免 TCP RST 而执行的 500ms rstAvoidanceDelay），绝不卡死在 finishRequest。
			waitServerConnClosed(t, srvConn, 1200*time.Millisecond)

			if got := stub.calls.Load(); got != 0 {
				t.Fatalf("worker RPC calls = %d, want 0", got)
			}
			if got := limiter.Active(); got != 0 {
				t.Fatalf("limiter.Active() = %d, want 0", got)
			}
		})
	}
}

func TestEarlyReject429WithUnreadBodyContentLengthAndChunked(t *testing.T) {
	// 触发条件：Gateway MaxHandlers=1，请求 1 阻塞在 Worker 执行器中；
	// 请求 2 携带合法鉴权但只发送部分请求体并保持连接打开。
	// 可观察结果：
	//   1. 请求 2 在 400ms 内立即收到 429 max_handlers_reached 与 X-Request-ID（不等待请求 1）；
	//   2. 请求 2 对应的服务端连接在 500ms 内关闭（未阻塞排空未读请求体）；
	//   3. 未增加 Worker RPC 调用次数，请求 1 持有的入口名额不受影响且放行后返回 200。
	cases := []struct {
		name   string
		rawReq func(addr string) string
	}{
		{
			name: "Content-Length 未完成请求体触发入口 429",
			rawReq: func(addr string) string {
				return fmt.Sprintf(
					"POST /v1/chat/completions HTTP/1.1\r\n"+
						"Host: %s\r\n"+
						"Authorization: Bearer %s\r\n"+
						"Content-Type: application/json\r\n"+
						"Content-Length: 64\r\n"+
						"\r\n{\"model\":",
					addr, testRouterAPIKey,
				)
			},
		},
		{
			name: "Chunked 未完成请求体触发入口 429",
			rawReq: func(addr string) string {
				return fmt.Sprintf(
					"POST /v1/chat/completions HTTP/1.1\r\n"+
						"Host: %s\r\n"+
						"Authorization: Bearer %s\r\n"+
						"Transfer-Encoding: chunked\r\n"+
						"\r\n"+
						"9\r\n{\"model\":\r\n",
					addr, testRouterAPIKey,
				)
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			entered := make(chan struct{})
			release := make(chan struct{})
			var releaseOnce sync.Once
			releaseFirst := func() { releaseOnce.Do(func() { close(release) }) }
			t.Cleanup(releaseFirst)
			stub := &stubWorkerClient{
				generateFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
					close(entered)
					select {
					case <-release:
						out := "first-ok"
						return &inferencev1.GenerateResponse{
							Model:        req.GetModel(),
							Message:      &inferencev1.Message{Role: "assistant", Content: &out},
							FinishReason: "stop",
						}, nil
					case <-ctx.Done():
						return nil, ctx.Err()
					}
				},
			}

			addr, limiter, ln := startTrackedHTTPGateway(t, 1, 5*time.Second, stub)

			// 发起请求 1 并等待其真正进入 Worker 执行器。
			firstDone := make(chan int, 1)
			httpClient := &http.Client{Timeout: 5 * time.Second}
			defer httpClient.CloseIdleConnections()
			go func() {
				req, err := http.NewRequest(http.MethodPost, "http://"+addr+"/v1/chat/completions", strings.NewReader(validChatBody()))
				if err != nil {
					firstDone <- 0
					return
				}
				req.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
				resp, err := httpClient.Do(req)
				if err != nil {
					firstDone <- 0
					return
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
				firstDone <- resp.StatusCode
			}()

			select {
			case <-entered:
			case <-time.After(2 * time.Second):
				t.Fatal("first request did not enter worker")
			}
			if got := limiter.Active(); got != 1 {
				t.Fatalf("limiter.Active() = %d, want 1", got)
			}

			// 发起请求 2（未完成请求体），必须在请求 1 未释放前立即收到 429 并完成服务端连接关闭。
			conn2, err := net.DialTimeout("tcp", addr, time.Second)
			if err != nil {
				t.Fatalf("dial second connection: %v", err)
			}
			defer conn2.Close()

			if _, err := io.WriteString(conn2, tc.rawReq(addr)); err != nil {
				t.Fatalf("write partial second request: %v", err)
			}
			srvConn2 := ln.connAt(t, 1, time.Second)

			_ = conn2.SetReadDeadline(time.Now().Add(400 * time.Millisecond))
			resp2, err := http.ReadResponse(bufio.NewReader(conn2), &http.Request{Method: http.MethodPost})
			if err != nil {
				t.Fatalf("did not receive 429 within 400ms (blocked on unread body): %v", err)
			}
			body2, readErr := io.ReadAll(resp2.Body)
			_ = resp2.Body.Close()
			if readErr != nil {
				t.Fatalf("read 429 body: %v", readErr)
			}

			if resp2.StatusCode != http.StatusTooManyRequests {
				t.Fatalf("status = %d, want 429 (body=%s)", resp2.StatusCode, string(body2))
			}
			if resp2.Header.Get(HeaderRequestID) == "" {
				t.Fatal("429 response missing X-Request-ID")
			}
			env2 := decodeErrorEnvelope(t, body2)
			if env2.Error.Code != "max_handlers_reached" {
				t.Fatalf("error code = %q, want max_handlers_reached", env2.Error.Code)
			}

			// 验证服务端真正完成请求 2 的连接关闭与协程收尾（含 Go net/http 500ms rstAvoidanceDelay），
			// 且此时请求 1 仍在运行中，说明请求 2 的清理完全不依赖请求 1 完成或客户端断开。
			waitServerConnClosed(t, srvConn2, 1200*time.Millisecond)

			// 请求 2 不得影响请求 1 持有的名额，也不得触发 Worker RPC。
			if got := stub.calls.Load(); got != 1 {
				t.Fatalf("worker RPC calls = %d, want 1", got)
			}
			if got := limiter.Active(); got != 1 {
				t.Fatalf("limiter.Active() while first still running = %d, want 1", got)
			}

			releaseFirst()
			select {
			case code := <-firstDone:
				if code != http.StatusOK {
					t.Fatalf("first request status = %d, want 200", code)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("first request did not finish")
			}
			waitForLimiterActive(t, limiter, 0, time.Second)
		})
	}
}

func TestEarlyRejectUnmatchedRouteAndMethodWithUnreadBody(t *testing.T) {
	// 触发条件：未知 POST 路径（404）与错误 HTTP 方法（405）携带未完成请求体。
	// 可观察结果：400ms 内收到统一错误信封与 X-Request-ID，服务端连接及时关闭。
	tests := []struct {
		name       string
		method     string
		path       string
		wantStatus int
		wantCode   string
	}{
		{
			name:       "未知 POST 路径 + 未完成请求体",
			method:     http.MethodPost,
			path:       "/v1/unknown",
			wantStatus: http.StatusNotFound,
			wantCode:   "route_not_found",
		},
		{
			name:       "错误 HTTP 方法 PUT + 未完成请求体",
			method:     http.MethodPut,
			path:       "/v1/chat/completions",
			wantStatus: http.StatusMethodNotAllowed,
			wantCode:   "method_not_allowed",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			stub := &stubWorkerClient{}
			addr, _, ln := startTrackedHTTPGateway(t, 4, 2*time.Second, stub)

			conn, err := net.DialTimeout("tcp", addr, time.Second)
			if err != nil {
				t.Fatalf("dial gateway: %v", err)
			}
			defer conn.Close()

			rawReq := fmt.Sprintf(
				"%s %s HTTP/1.1\r\n"+
					"Host: %s\r\n"+
					"Authorization: Bearer %s\r\n"+
					"Content-Length: 64\r\n"+
					"\r\n{\"partial\":",
				tc.method, tc.path, addr, testRouterAPIKey,
			)
			if _, err := io.WriteString(conn, rawReq); err != nil {
				t.Fatalf("write partial request: %v", err)
			}
			srvConn := ln.latestConn(t, time.Second)

			_ = conn.SetReadDeadline(time.Now().Add(400 * time.Millisecond))
			resp, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: tc.method})
			if err != nil {
				t.Fatalf("did not receive %d within 400ms: %v", tc.wantStatus, err)
			}
			body, readErr := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if readErr != nil {
				t.Fatalf("read response body: %v", readErr)
			}

			if resp.StatusCode != tc.wantStatus {
				t.Fatalf("status = %d, want %d (body=%s)", resp.StatusCode, tc.wantStatus, string(body))
			}
			if resp.Header.Get(HeaderRequestID) == "" {
				t.Fatal("missing X-Request-ID")
			}
			env := decodeErrorEnvelope(t, body)
			if env.Error.Code != tc.wantCode {
				t.Fatalf("code = %q, want %q", env.Error.Code, tc.wantCode)
			}
			waitServerConnClosed(t, srvConn, 1200*time.Millisecond)
			if got := stub.calls.Load(); got != 0 {
				t.Fatalf("worker RPC calls = %d, want 0", got)
			}
		})
	}
}

func TestNormalRequestsReuseKeepAliveConnectionAndNoHTTP2ConnectionHeader(t *testing.T) {
	// 验证正常合法请求仍可在同一个 TCP Keep-Alive 连接上连续执行（Accept 计数保持为 1）。
	stub := &stubWorkerClient{}
	addr, limiter, ln := startTrackedHTTPGateway(t, 4, 2*time.Second, stub)

	httpClient := &http.Client{
		Timeout: 2 * time.Second,
		Transport: &http.Transport{
			MaxIdleConnsPerHost: 1,
		},
	}
	defer httpClient.CloseIdleConnections()

	for i := 0; i < 3; i++ {
		req, err := http.NewRequest(http.MethodPost, "http://"+addr+"/v1/chat/completions", strings.NewReader(validChatBody()))
		if err != nil {
			t.Fatalf("build req #%d: %v", i, err)
		}
		req.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
		req.Header.Set("Content-Type", "application/json")

		resp, err := httpClient.Do(req)
		if err != nil {
			t.Fatalf("req #%d failed: %v", i, err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("req #%d status = %d, want 200", i, resp.StatusCode)
		}
		if strings.EqualFold(resp.Header.Get("Connection"), "close") {
			t.Fatalf("req #%d unexpectedly set Connection: close", i)
		}
	}

	if got := ln.accepts.Load(); got != 1 {
		t.Fatalf("TCP Accept count = %d, want 1 (Keep-Alive must remain intact)", got)
	}
	if got := limiter.Active(); got != 0 {
		t.Fatalf("limiter.Active() = %d, want 0", got)
	}

	// 验证 HTTP/2 请求提前拒绝时绝不写入禁止的连接级 Header（Connection: close）。
	router, _, _ := newTestRouter(t, 4, 2*time.Second, stub)
	h2Req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(validChatBody()))
	h2Req.Proto = "HTTP/2.0"
	h2Req.ProtoMajor = 2
	h2Req.ProtoMinor = 0
	h2Req.Header.Set("Authorization", "Bearer wrong-key")
	h2Rec := httptest.NewRecorder()
	router.ServeHTTP(h2Rec, h2Req)

	if h2Rec.Code != http.StatusUnauthorized {
		t.Fatalf("HTTP/2 auth failure status = %d, want 401", h2Rec.Code)
	}
	if got := h2Rec.Header().Get("Connection"); got != "" {
		t.Fatalf("HTTP/2 response must not include Connection header, got %q", got)
	}
}
