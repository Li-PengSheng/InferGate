package httpserver

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// notifyCloseListener 包装真实 TCP Listener，在 Close 实际完成后关闭 closed 通道。
// 测试借此确定性地观测到 http.Server.Shutdown 已经停止接受新连接，无需使用固定 sleep 猜测。
type notifyCloseListener struct {
	net.Listener
	closeOnce sync.Once
	closed    chan struct{}
}

func newNotifyCloseListener(t *testing.T) *notifyCloseListener {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen tcp: %v", err)
	}
	return &notifyCloseListener{
		Listener: ln,
		closed:   make(chan struct{}),
	}
}

func (l *notifyCloseListener) Close() error {
	err := l.Listener.Close()
	l.closeOnce.Do(func() { close(l.closed) })
	return err
}

func TestNewHealthMux(t *testing.T) {
	mux := NewHealthMux("gateway")

	t.Run("GET /healthz 返回 200 JSON", func(t *testing.T) {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
		mux.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", rec.Code)
		}
		if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
			t.Fatalf("Content-Type = %q, want application/json", ct)
		}
		if body := strings.TrimSpace(rec.Body.String()); body != `{"status":"ok","service":"gateway"}` {
			t.Fatalf("body = %q, want ok gateway json", body)
		}
	})

	t.Run("POST /healthz 返回 405", func(t *testing.T) {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/healthz", nil)
		mux.ServeHTTP(rec, req)

		if rec.Code != http.StatusMethodNotAllowed {
			t.Fatalf("status = %d, want 405", rec.Code)
		}
	})

	t.Run("A1 不伪造 /readyz 成功", func(t *testing.T) {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/readyz", nil)
		mux.ServeHTTP(rec, req)

		if rec.Code == http.StatusOK {
			t.Fatal("/readyz should not return 200 in A1")
		}
	})
}

func TestServeDiagnosticsImmediateCloseOnShutdown(t *testing.T) {
	// 触发条件：诊断 Handler 通过 entered 通道确定性确认已进入执行，并无限期阻塞直至停机断言完成
	// （release 只在断言结束后关闭，因此阻塞窗口显著长于 500ms 停机断言上界，模拟长时间诊断请求）。
	// 可观察结果：停机信号到达后 ServeDiagnostics 有界返回、端口可重新绑定、客户端连接被立即解除；
	// 本测试使用受控阻塞 Handler 验证停机边界，不声称真实 CPU profile 已启动；真实采集由 pprof 用例覆盖。
	ln := newNotifyCloseListener(t)
	entered := make(chan struct{})
	release := make(chan struct{})
	handlerDone := make(chan struct{})
	var (
		enteredOnce sync.Once
		releaseOnce sync.Once
	)
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(unblock)
	handler := http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		enteredOnce.Do(func() { close(entered) })
		<-release
		close(handlerDone)
	})

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	done := make(chan error, 1)
	go func() { done <- ServeDiagnostics(ctx, ln, handler, discardLogger()) }()

	client := &http.Client{Timeout: 2 * time.Second}
	reqDone := make(chan error, 1)
	go func() {
		resp, err := client.Get("http://" + ln.Addr().String() + "/debug/pprof/")
		if err == nil {
			_ = resp.Body.Close()
		}
		reqDone <- err
	}()
	select {
	case <-entered:
	case err := <-done:
		t.Fatalf("ServeDiagnostics exited prematurely: %v", err)
	case <-time.After(2 * time.Second):
		t.Fatal("diagnostics handler did not start")
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("ServeDiagnostics() error = %v", err)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("ServeDiagnostics did not exit promptly while handler blocked")
	}

	rebind, err := net.Listen("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("diagnostics port was not released: %v", err)
	}
	_ = rebind.Close()

	select {
	case err := <-reqDone:
		if err == nil {
			t.Fatal("diagnostics client unexpectedly received response after connection close")
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("blocked diagnostics client did not observe connection release after shutdown")
	}

	unblock()
	select {
	case <-handlerDone:
	case <-time.After(2 * time.Second):
		t.Fatal("blocked diagnostics handler did not exit after release")
	}
}

func TestHealthMuxDoesNotExposePProf(t *testing.T) {
	mux := NewHealthMux("gateway")
	for _, path := range []string{"/debug/pprof/", "/debug/pprof/heap", "/debug/pprof/goroutine"} {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		if rec.Code != http.StatusNotFound {
			t.Fatalf("GET %s status = %d, want 404 on management mux", path, rec.Code)
		}
	}
}

func TestServeGracefulDrain(t *testing.T) {
	// 并发测试通过 entered、ln.closed、handlerCanceled 与 release 固定以下执行顺序：
	// 1. 请求进入 Handler 并阻塞；
	// 2. 触发 ctx 取消进入 Shutdown；
	// 3. 通过 ln.closed 确认 Listener 已关闭且新 TCP 连接被拒绝；
	// 4. 确认在途请求尚未被错误取消，且 Serve 仍在等待排空；
	// 5. 放行在途请求，验证客户端收到 200 且 Serve 以 nil 正常退出。
	ln := newNotifyCloseListener(t)
	addr := ln.Addr().String()

	entered := make(chan struct{})
	release := make(chan struct{})
	handlerCanceled := make(chan struct{})
	var releaseOnce sync.Once
	releaseHandler := func() { releaseOnce.Do(func() { close(release) }) }

	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(entered)
		select {
		case <-release:
			w.WriteHeader(http.StatusOK)
		case <-r.Context().Done():
			close(handlerCanceled)
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	})

	ctx, cancel := context.WithCancel(context.Background())
	serveDone := make(chan error, 1)
	// 服务协程在测试结束前由 t.Cleanup 保证取消并等待退出。
	go func() {
		serveDone <- Serve(ctx, ln, handler, discardLogger(), 2*time.Second)
	}()

	type reqResult struct {
		status int
		err    error
	}
	client := &http.Client{
		Timeout:   3 * time.Second,
		Transport: &http.Transport{DisableKeepAlives: true},
	}
	reqDone := make(chan reqResult, 1)
	// 客户端请求协程在测试结束前由 t.Cleanup 保证回收。
	go func() {
		resp, err := client.Get("http://" + addr + "/slow")
		if err != nil {
			reqDone <- reqResult{err: err}
			return
		}
		_ = resp.Body.Close()
		reqDone <- reqResult{status: resp.StatusCode}
	}()

	var serveWaited bool
	var reqWaited bool
	t.Cleanup(func() {
		releaseHandler()
		cancel()
		_ = ln.Close()
		client.CloseIdleConnections()
		if !reqWaited {
			<-reqDone
		}
		if !serveWaited {
			<-serveDone
		}
	})

	// 步骤 1：协同等待 Handler 进入，避免客户端提前失败或服务提前退出导致永久阻塞。
	select {
	case <-entered:
	case res := <-reqDone:
		reqWaited = true
		t.Fatalf("client finished before entering handler (status=%d, err=%v)", res.status, res.err)
	case err := <-serveDone:
		serveWaited = true
		t.Fatalf("Serve exited before request entered handler: %v", err)
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for request to enter handler")
	}

	// 步骤 2：触发停机信号。
	cancel()

	// 步骤 3：等待 Listener.Close 完成，确认 Shutdown 已开始并停止接受新连接。
	select {
	case <-ln.closed:
	case err := <-serveDone:
		serveWaited = true
		t.Fatalf("Serve exited before closing listener: %v", err)
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for shutdown to close listener")
	}

	conn, dialErr := net.DialTimeout("tcp", addr, 500*time.Millisecond)
	if dialErr == nil {
		_ = conn.Close()
		t.Fatalf("expected new TCP connection to %s to fail after Shutdown closed listener", addr)
	}

	// 步骤 4：确认在途请求未被错误取消，且 Serve 尚未提前返回。
	select {
	case <-handlerCanceled:
		t.Fatal("in-flight request context was canceled prematurely during graceful drain")
	default:
	}
	select {
	case err := <-serveDone:
		serveWaited = true
		t.Fatalf("Serve exited prematurely while in-flight request was still active: %v", err)
	default:
	}

	// 步骤 5：放行在途请求，验证返回 HTTP 200 且 Serve 正常退出。
	releaseHandler()

	select {
	case res := <-reqDone:
		reqWaited = true
		if res.err != nil {
			t.Fatalf("in-flight request failed during drain: %v", res.err)
		}
		if res.status != http.StatusOK {
			t.Fatalf("in-flight request status = %d, want 200", res.status)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for in-flight request response")
	}

	select {
	case err := <-serveDone:
		serveWaited = true
		if err != nil {
			t.Fatalf("Serve() = %v, want nil", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for Serve to exit cleanly")
	}
}

func TestServeShutdownTimeout(t *testing.T) {
	// 并发测试验证超过停机排空期限时：
	// 1. Listener 被关闭，停止接收新连接；
	// 2. Serve 返回 context.DeadlineExceeded；
	// 3. 卡住的 Handler 收到请求上下文取消并正常退出，无 goroutine 或连接残留。
	ln := newNotifyCloseListener(t)
	addr := ln.Addr().String()

	entered := make(chan struct{})
	handlerDone := make(chan struct{})
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(handlerDone)
		close(entered)
		<-r.Context().Done()
	})

	ctx, cancel := context.WithCancel(context.Background())
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- Serve(ctx, ln, handler, discardLogger(), 50*time.Millisecond)
	}()

	client := &http.Client{
		Timeout:   2 * time.Second,
		Transport: &http.Transport{DisableKeepAlives: true},
	}
	reqDone := make(chan error, 1)
	go func() {
		resp, err := client.Get("http://" + addr + "/stuck")
		if err == nil {
			_ = resp.Body.Close()
		}
		reqDone <- err
	}()

	var serveWaited bool
	var reqWaited bool
	t.Cleanup(func() {
		cancel()
		_ = ln.Close()
		client.CloseIdleConnections()
		if !reqWaited {
			<-reqDone
		}
		if !serveWaited {
			<-serveDone
		}
	})

	// 协同等待 Handler 进入，防止客户端提前失败或服务提前退出导致死等。
	select {
	case <-entered:
	case err := <-reqDone:
		reqWaited = true
		t.Fatalf("client exited before entering handler: %v", err)
	case err := <-serveDone:
		serveWaited = true
		t.Fatalf("Serve exited before request entered handler: %v", err)
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for stuck request to enter handler")
	}

	cancel()

	select {
	case <-ln.closed:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for shutdown to close listener")
	}

	select {
	case err := <-serveDone:
		serveWaited = true
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Serve() error = %v, want DeadlineExceeded", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Serve did not exit after shutdown timeout")
	}

	select {
	case <-handlerDone:
	case <-time.After(3 * time.Second):
		t.Fatal("stuck handler was not canceled on forced close")
	}

	select {
	case <-reqDone:
		reqWaited = true
	case <-time.After(3 * time.Second):
		t.Fatal("client goroutine did not exit after forced close")
	}
}

type failingListener struct {
	err error
}

func (l failingListener) Accept() (net.Conn, error) { return nil, l.err }
func (l failingListener) Close() error              { return nil }
func (l failingListener) Addr() net.Addr            { return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 8080} }

func TestServeRuntimeListenError(t *testing.T) {
	// 触发条件：未收到退出信号时底层 Listener.Accept 返回错误。
	// 可观察结果：Serve 必须返回非 nil 错误，不得误判为正常关闭。
	boom := errors.New("synthetic accept failure")
	err := Serve(context.Background(), failingListener{err: boom}, NewHealthMux("gateway"), discardLogger(), time.Second)
	if !errors.Is(err, boom) {
		t.Fatalf("Serve() error = %v, want %v", err, boom)
	}
}

func TestServeAlreadyCanceledContext(t *testing.T) {
	// 触发条件：传入已取消的上下文调用 Serve。
	// 可观察结果：Listener 被关闭，Serve 正常返回 nil 且不泄漏 goroutine。
	ln := newNotifyCloseListener(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := Serve(ctx, ln, NewHealthMux("worker"), discardLogger(), time.Second); err != nil {
		t.Fatalf("Serve() with canceled ctx = %v, want nil", err)
	}
	select {
	case <-ln.closed:
	default:
		t.Fatal("expected listener to be closed on canceled ctx")
	}
}
