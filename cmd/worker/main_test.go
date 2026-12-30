package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	inferencev1 "github.com/Li-PengSheng/InferGate/gen/inference/v1"
	"github.com/Li-PengSheng/InferGate/internal/config"
	"github.com/Li-PengSheng/InferGate/internal/gpuguard"
	"github.com/Li-PengSheng/InferGate/internal/httpserver"
	"github.com/Li-PengSheng/InferGate/internal/worker"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func TestWorkerRunInvalidConfig(t *testing.T) {
	// 触发条件：环境变量配置非法。
	// 可观察结果：run 立即返回包含出错字段名的错误，不尝试监听端口。
	t.Setenv(config.EnvWorkerAdminAddr, "[]:9091")
	t.Setenv(config.EnvWorkerGRPCAddr, ":50051")
	t.Setenv(config.EnvWorkerMaxConcurrency, "4")
	t.Setenv(config.EnvWorkerMockDelay, "0s")
	t.Setenv(config.EnvWorkerShutdownTimeout, "1s")

	err := run(context.Background(), discardLogger())
	if err == nil {
		t.Fatal("run() expected error for invalid config, got nil")
	}
	if !strings.Contains(err.Error(), config.EnvWorkerAdminAddr) {
		t.Fatalf("error %q should mention %s", err.Error(), config.EnvWorkerAdminAddr)
	}
}

func TestWorkerRunInvalidOllamaURLNeverLeaksSecretsToLogs(t *testing.T) {
	// 触发条件：Worker Ollama BaseURL 包含非法百分号转义及敏感凭据/查询参数。
	// 可观察结果：run 返回的错误及结构化日志仅指出环境变量名，绝不输出敏感标记。
	const secretMarker = "synthetic-ollama-url-secret-marker"
	t.Setenv(config.EnvWorkerBackend, config.WorkerBackendOllama)
	t.Setenv(config.EnvWorkerOllamaBaseURL, "http://user:"+secretMarker+"@127.0.0.1:11434/%zz?token="+secretMarker)

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))
	err := run(context.Background(), logger)
	if err == nil || !strings.Contains(err.Error(), config.EnvWorkerOllamaBaseURL) {
		t.Fatalf("run() err = %v, want mentioning %s", err, config.EnvWorkerOllamaBaseURL)
	}
	logger.Error("worker exited with error", "err", err)
	combined := err.Error() + "\n" + logBuf.String()
	if strings.Contains(combined, secretMarker) {
		t.Fatalf("worker error/log leaked sensitive URL marker: %s", combined)
	}
}

func TestWorkerRunPortOccupiedCleansSiblingListener(t *testing.T) {
	// 触发条件：分别模拟管理 HTTP 端口被占用与 gRPC 端口被占用。
	// 可观察结果：run 同步返回监听错误，且另一侧端口立即可重新绑定（不泄漏任何 Listener）。
	t.Run("管理 HTTP 端口被占用", func(t *testing.T) {
		occupied, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("bind occupied listener: %v", err)
		}
		t.Cleanup(func() { _ = occupied.Close() })

		grpcProbe, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("reserve distinct grpc addr: %v", err)
		}
		grpcAddr := grpcProbe.Addr().String()
		_ = grpcProbe.Close()

		t.Setenv(config.EnvWorkerAdminAddr, occupied.Addr().String())
		t.Setenv(config.EnvWorkerGRPCAddr, grpcAddr)
		t.Setenv(config.EnvWorkerMaxConcurrency, "4")
		t.Setenv(config.EnvWorkerMockDelay, "0s")
		t.Setenv(config.EnvWorkerShutdownTimeout, "1s")

		err = run(context.Background(), discardLogger())
		if err == nil || !strings.Contains(err.Error(), "listen worker admin http") {
			t.Fatalf("run() error = %v, want admin http listen failure", err)
		}
		ln, rebindErr := net.Listen("tcp", grpcAddr)
		if rebindErr != nil {
			t.Fatalf("sibling grpc port %s was not free: %v", grpcAddr, rebindErr)
		}
		_ = ln.Close()
	})

	t.Run("gRPC 端口被占用时释放已绑定的管理 HTTP Listener", func(t *testing.T) {
		occupiedGRPC, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("bind occupied grpc listener: %v", err)
		}
		t.Cleanup(func() { _ = occupiedGRPC.Close() })

		adminProbe, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("reserve distinct admin addr: %v", err)
		}
		adminAddr := adminProbe.Addr().String()
		_ = adminProbe.Close()

		t.Setenv(config.EnvWorkerAdminAddr, adminAddr)
		t.Setenv(config.EnvWorkerGRPCAddr, occupiedGRPC.Addr().String())
		t.Setenv(config.EnvWorkerMaxConcurrency, "4")
		t.Setenv(config.EnvWorkerMockDelay, "0s")
		t.Setenv(config.EnvWorkerShutdownTimeout, "1s")

		err = run(context.Background(), discardLogger())
		if err == nil || !strings.Contains(err.Error(), "listen worker grpc") {
			t.Fatalf("run() error = %v, want grpc listen failure", err)
		}
		// 关键断言：admin HTTP Listener 已被立即关闭，端口可立即重新绑定。
		ln, rebindErr := net.Listen("tcp", adminAddr)
		if rebindErr != nil {
			t.Fatalf("sibling admin http port %s leaked after grpc bind failure: %v", adminAddr, rebindErr)
		}
		_ = ln.Close()
	})
}

type failingListener struct {
	addr *net.TCPAddr
	err  error
}

func (l failingListener) Accept() (net.Conn, error) { return nil, l.err }
func (l failingListener) Close() error              { return nil }
func (l failingListener) Addr() net.Addr            { return l.addr }

type funcExecutor struct {
	fn func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error)
}

func (f funcExecutor) Generate(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
	return f.fn(ctx, req)
}

// injectFailListener 包装真实 TCP Listener：先正常放行真实连接，
// 调用 triggerError 后在不关闭已有连接的前提下向 Accept 注入非临时错误；
// Close 时关闭底层真实 Listener 并回收转发协程，保证端口可立即重新绑定。
type injectFailListener struct {
	raw        net.Listener
	connCh     chan net.Conn
	rawErrCh   chan error
	failCh     chan struct{}
	closedCh   chan struct{}
	failOnce   sync.Once
	closeOnce  sync.Once
	mu         sync.Mutex
	injected   error
	pumpDoneCh chan struct{}
}

func newInjectFailListener(t *testing.T) *injectFailListener {
	t.Helper()
	raw, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen tcp: %v", err)
	}
	l := &injectFailListener{
		raw:        raw,
		connCh:     make(chan net.Conn),
		rawErrCh:   make(chan error, 1),
		failCh:     make(chan struct{}),
		closedCh:   make(chan struct{}),
		pumpDoneCh: make(chan struct{}),
	}
	// 后台转发协程在 Close 关闭底层 raw Listener 后退出，由 t.Cleanup 回收。
	go func() {
		defer close(l.pumpDoneCh)
		for {
			c, err := raw.Accept()
			if err != nil {
				l.rawErrCh <- err
				return
			}
			select {
			case l.connCh <- c:
			case <-l.closedCh:
				_ = c.Close()
				return
			case <-l.failCh:
				_ = c.Close()
				return
			}
		}
	}()
	t.Cleanup(func() {
		_ = l.Close()
		<-l.pumpDoneCh
	})
	return l
}

func (l *injectFailListener) triggerError(err error) {
	l.failOnce.Do(func() {
		l.mu.Lock()
		l.injected = err
		l.mu.Unlock()
		close(l.failCh)
	})
}

func (l *injectFailListener) Accept() (net.Conn, error) {
	select {
	case <-l.failCh:
		l.mu.Lock()
		err := l.injected
		l.mu.Unlock()
		return nil, err
	case <-l.closedCh:
		return nil, net.ErrClosed
	case c := <-l.connCh:
		return c, nil
	case err := <-l.rawErrCh:
		return nil, err
	}
}

func (l *injectFailListener) Close() error {
	var err error
	l.closeOnce.Do(func() {
		close(l.closedCh)
		err = l.raw.Close()
	})
	return err
}

func (l *injectFailListener) Addr() net.Addr { return l.raw.Addr() }

// notifyCloseListener 包装真实 TCP Listener，在 Close 完成后关闭 closed 通道，
// 用于确定性观测 Shutdown / GracefulStop 已经停止接受新连接。
type notifyCloseListener struct {
	net.Listener
	closeOnce sync.Once
	closed    chan struct{}
}

func newNotifyCloseListener(t *testing.T) *notifyCloseListener {
	t.Helper()
	raw, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen tcp: %v", err)
	}
	return &notifyCloseListener{
		Listener: raw,
		closed:   make(chan struct{}),
	}
}

func (l *notifyCloseListener) Close() error {
	err := l.Listener.Close()
	l.closeOnce.Do(func() { close(l.closed) })
	return err
}

func TestServeDualSharedGracefulBudget(t *testing.T) {
	// A3-04 回归测试：验证管理 HTTP 与内部 gRPC 共享同一份完整优雅排空预算（ShutdownTimeout），
	// 任一端提前完成绝不缩短另一端的优雅排空时间；仅当优雅预算真正耗尽时才进入有界强制回收。
	t.Run("gRPC 空闲先结束时管理 HTTP 仍保有完整优雅排空预算", func(t *testing.T) {
		adminLn := newNotifyCloseListener(t)
		grpcLn := newNotifyCloseListener(t)
		adminAddr := adminLn.Addr().String()
		grpcAddr := grpcLn.Addr().String()

		entered := make(chan struct{})
		release := make(chan struct{})
		handlerCanceled := make(chan struct{})
		var relOnce sync.Once
		doRelease := func() { relOnce.Do(func() { close(release) }) }

		adminHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			close(entered)
			select {
			case <-release:
				w.WriteHeader(http.StatusOK)
			case <-r.Context().Done():
				close(handlerCanceled)
				w.WriteHeader(http.StatusServiceUnavailable)
			}
		})

		adm, _ := worker.NewAdmission(2)
		// 故意设置优雅预算（600ms）远大于强制回收预算（50ms），
		// 若 gRPC 先结束后误用 forceReclaimTimeout 等待 HTTP，则 HTTP 会在 50ms 时被提前强杀。
		cfg := config.WorkerConfig{
			WorkerID:        "w-shared-http",
			MaxConcurrency:  2,
			ShutdownTimeout: 600 * time.Millisecond,
		}
		ctx, cancel := context.WithCancel(context.Background())

		serveDone := make(chan error, 1)
		go func() {
			serveDone <- serveDualWithConfig(ctx, adminLn, grpcLn, adminHandler, nil, cfg, adm, funcExecutor{}, discardLogger(), 50*time.Millisecond)
		}()

		type httpRes struct {
			status int
			err    error
		}
		client := &http.Client{
			Timeout:   3 * time.Second,
			Transport: &http.Transport{DisableKeepAlives: true},
		}
		reqDone := make(chan httpRes, 1)
		go func() {
			resp, err := client.Get("http://" + adminAddr + "/slow")
			if err != nil {
				reqDone <- httpRes{err: err}
				return
			}
			_ = resp.Body.Close()
			reqDone <- httpRes{status: resp.StatusCode}
		}()

		t.Cleanup(func() {
			doRelease()
			cancel()
			client.CloseIdleConnections()
		})

		select {
		case <-entered:
		case res := <-reqDone:
			t.Fatalf("HTTP request returned early before entering handler: %+v", res)
		case err := <-serveDone:
			t.Fatalf("serveDual exited prematurely: %v", err)
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for HTTP handler entry")
		}

		cancel()

		// 确认 HTTP 与 gRPC 监听器均已关闭（停机已进入排空，且空闲 gRPC 已完成退出）。
		select {
		case <-adminLn.closed:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for admin listener close")
		}
		select {
		case <-grpcLn.closed:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for grpc listener close")
		}

		// 等待超过 forceReclaimTimeout（50ms）但仍在 ShutdownTimeout（600ms）内，
		// 验证 HTTP 请求既未被提前取消，协调器也未提前退出报错。
		holdTimer := time.NewTimer(150 * time.Millisecond)
		defer holdTimer.Stop()
		select {
		case <-handlerCanceled:
			t.Fatal("A3-04: HTTP handler was canceled prematurely before ShutdownTimeout expired")
		case err := <-serveDone:
			t.Fatalf("A3-04: serveDual exited prematurely while HTTP was within ShutdownTimeout: %v", err)
		case <-holdTimer.C:
		}

		doRelease()

		select {
		case res := <-reqDone:
			if res.err != nil {
				t.Fatalf("HTTP request failed during graceful drain: %v", res.err)
			}
			if res.status != http.StatusOK {
				t.Fatalf("HTTP status = %d, want 200", res.status)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for HTTP response")
		}

		select {
		case err := <-serveDone:
			if err != nil {
				t.Fatalf("serveDual() = %v, want nil", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for serveDual exit")
		}

		for _, addr := range []string{adminAddr, grpcAddr} {
			ln, rebindErr := net.Listen("tcp", addr)
			if rebindErr != nil {
				t.Fatalf("port %s not reusable after clean drain: %v", addr, rebindErr)
			}
			_ = ln.Close()
		}
	})

	t.Run("管理 HTTP 空闲先结束时 gRPC 仍保有完整优雅排空预算", func(t *testing.T) {
		adminLn := newNotifyCloseListener(t)
		grpcLn := newNotifyCloseListener(t)
		adminAddr := adminLn.Addr().String()
		grpcAddr := grpcLn.Addr().String()

		entered := make(chan struct{})
		release := make(chan struct{})
		execCanceled := make(chan struct{})
		var relOnce sync.Once
		doRelease := func() { relOnce.Do(func() { close(release) }) }

		exec := funcExecutor{
			fn: func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
				close(entered)
				select {
				case <-release:
					return &inferencev1.GenerateResponse{
						Model:        req.Model,
						FinishReason: "stop",
						Message:      &inferencev1.Message{Role: "assistant", Content: proto.String("grpc-drained")},
					}, nil
				case <-ctx.Done():
					close(execCanceled)
					return nil, ctx.Err()
				}
			},
		}

		adm, _ := worker.NewAdmission(2)
		cfg := config.WorkerConfig{
			WorkerID:        "w-shared-grpc",
			MaxConcurrency:  2,
			ShutdownTimeout: 600 * time.Millisecond,
		}
		ctx, cancel := context.WithCancel(context.Background())

		serveDone := make(chan error, 1)
		go func() {
			serveDone <- serveDualWithConfig(ctx, adminLn, grpcLn, httpserver.NewHealthMux(serviceName), nil, cfg, adm, exec, discardLogger(), 50*time.Millisecond)
		}()

		conn, err := grpc.NewClient(grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			cancel()
			doRelease()
			<-serveDone
			t.Fatalf("grpc.NewClient: %v", err)
		}
		t.Cleanup(func() {
			doRelease()
			cancel()
			_ = conn.Close()
		})

		client := inferencev1.NewInferenceServiceClient(conn)
		callDone := make(chan error, 1)
		go func() {
			resp, err := client.Generate(context.Background(), &inferencev1.GenerateRequest{
				Model:     "m",
				MaxTokens: 16,
				Messages:  []*inferencev1.Message{{Role: "user", Content: proto.String("hi")}},
			})
			if err == nil && (resp.Message == nil || resp.Message.Content == nil || *resp.Message.Content != "grpc-drained") {
				err = errors.New("unexpected response content")
			}
			callDone <- err
		}()

		select {
		case <-entered:
		case err := <-callDone:
			t.Fatalf("Generate returned early: %v", err)
		case err := <-serveDone:
			t.Fatalf("serveDual exited early: %v", err)
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for executor entry")
		}

		cancel()

		select {
		case <-adminLn.closed:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for admin listener close")
		}
		select {
		case <-grpcLn.closed:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for grpc listener close")
		}

		holdTimer := time.NewTimer(150 * time.Millisecond)
		defer holdTimer.Stop()
		select {
		case <-execCanceled:
			t.Fatal("gRPC executor was canceled prematurely before ShutdownTimeout expired")
		case err := <-serveDone:
			t.Fatalf("serveDual exited prematurely while gRPC was within ShutdownTimeout: %v", err)
		case <-holdTimer.C:
		}

		doRelease()

		select {
		case err := <-callDone:
			if err != nil {
				t.Fatalf("Generate failed during graceful drain: %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for Generate response")
		}

		select {
		case err := <-serveDone:
			if err != nil {
				t.Fatalf("serveDual() = %v, want nil", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for serveDual exit")
		}
		if got := adm.Snapshot().ActiveRequests; got != 0 {
			t.Fatalf("final active = %d, want 0", got)
		}

		for _, addr := range []string{adminAddr, grpcAddr} {
			ln, rebindErr := net.Listen("tcp", addr)
			if rebindErr != nil {
				t.Fatalf("port %s not reusable after clean drain: %v", addr, rebindErr)
			}
			_ = ln.Close()
		}
	})

	t.Run("管理 HTTP 请求真正超过优雅预算时触发强制关闭并有界退出", func(t *testing.T) {
		adminLn := newNotifyCloseListener(t)
		grpcLn := newNotifyCloseListener(t)
		adminAddr := adminLn.Addr().String()
		grpcAddr := grpcLn.Addr().String()

		entered := make(chan struct{})
		handlerExited := make(chan struct{})
		adminHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			defer close(handlerExited)
			close(entered)
			<-r.Context().Done()
		})

		adm, _ := worker.NewAdmission(2)
		cfg := config.WorkerConfig{
			WorkerID:        "w-http-timeout",
			MaxConcurrency:  2,
			ShutdownTimeout: 80 * time.Millisecond,
		}
		ctx, cancel := context.WithCancel(context.Background())

		serveDone := make(chan error, 1)
		go func() {
			serveDone <- serveDualWithConfig(ctx, adminLn, grpcLn, adminHandler, nil, cfg, adm, funcExecutor{}, discardLogger(), 150*time.Millisecond)
		}()

		client := &http.Client{
			Timeout:   3 * time.Second,
			Transport: &http.Transport{DisableKeepAlives: true},
		}
		reqDone := make(chan error, 1)
		go func() {
			resp, err := client.Get("http://" + adminAddr + "/stuck")
			if err == nil {
				_ = resp.Body.Close()
			}
			reqDone <- err
		}()

		t.Cleanup(func() {
			cancel()
			client.CloseIdleConnections()
		})

		select {
		case <-entered:
		case err := <-reqDone:
			t.Fatalf("HTTP request returned early: %v", err)
		case err := <-serveDone:
			t.Fatalf("serveDual returned early: %v", err)
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for stuck HTTP handler entry")
		}

		cancel()

		select {
		case err := <-serveDone:
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("serveDual() error = %v, want DeadlineExceeded", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("serveDual did not exit after HTTP graceful budget expired")
		}

		select {
		case <-handlerExited:
		case <-time.After(2 * time.Second):
			t.Fatal("stuck HTTP handler did not exit after forced close")
		}
		<-reqDone

		for _, addr := range []string{adminAddr, grpcAddr} {
			ln, rebindErr := net.Listen("tcp", addr)
			if rebindErr != nil {
				t.Fatalf("port %s not reusable after HTTP timeout forced close: %v", addr, rebindErr)
			}
			_ = ln.Close()
		}
	})
}

func TestServeDualForcedStopIgnoresCancelBoundedExit(t *testing.T) {
	// P1-01 回归测试：执行器故意忽略 Context 取消时，强制停机必须在有限的
	// ShutdownTimeout + forceReclaimTimeout 内返回错误，绝不永久阻塞在 GracefulStop，
	// 且不得伪造 active_requests 归零。测试结束前主动放行执行器避免测试自身泄漏 goroutine。
	adminLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen admin: %v", err)
	}
	grpcLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = adminLn.Close()
		t.Fatalf("listen grpc: %v", err)
	}
	grpcAddr := grpcLn.Addr().String()

	entered := make(chan struct{})
	unblockIgnored := make(chan struct{})
	execExited := make(chan struct{})
	var unblockOnce sync.Once
	doUnblock := func() { unblockOnce.Do(func() { close(unblockIgnored) }) }

	exec := funcExecutor{
		fn: func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
			defer close(execExited)
			close(entered)
			// 故意忽略 ctx.Done()，模拟失控/不可取消执行器。
			<-unblockIgnored
			return nil, ctx.Err()
		},
	}

	adm, _ := worker.NewAdmission(2)
	cfg := config.WorkerConfig{WorkerID: "w-uncoop", MaxConcurrency: 2, ShutdownTimeout: 60 * time.Millisecond}
	ctx, cancel := context.WithCancel(context.Background())

	serveDone := make(chan error, 1)
	go func() {
		serveDone <- serveDualWithConfig(ctx, adminLn, grpcLn, httpserver.NewHealthMux(serviceName), nil, cfg, adm, exec, discardLogger(), 100*time.Millisecond)
	}()

	conn, err := grpc.NewClient(grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		cancel()
		doUnblock()
		<-serveDone
		t.Fatalf("grpc.NewClient: %v", err)
	}
	t.Cleanup(func() {
		doUnblock()
		cancel()
		_ = conn.Close()
		<-execExited
	})

	client := inferencev1.NewInferenceServiceClient(conn)
	callDone := make(chan error, 1)
	go func() {
		_, err := client.Generate(context.Background(), &inferencev1.GenerateRequest{
			Model:     "m",
			MaxTokens: 16,
			Messages:  []*inferencev1.Message{{Role: "user", Content: proto.String("uncoop")}},
		})
		callDone <- err
	}()

	select {
	case <-entered:
	case err := <-callDone:
		t.Fatalf("call returned early: %v", err)
	case err := <-serveDone:
		t.Fatalf("serveDual returned early: %v", err)
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for uncooperative executor entry")
	}

	start := time.Now()
	cancel()

	select {
	case err := <-serveDone:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("serveDual() error = %v, want DeadlineExceeded", err)
		}
		if elapsed := time.Since(start); elapsed > 1500*time.Millisecond {
			t.Fatalf("serveDual took %v, expected bounded exit near shutdown+forceReclaim budget", elapsed)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("P1-01: serveDual blocked indefinitely when executor ignored context cancellation")
	}

	// 关键断言：执行器尚未退出时不得伪造 active_requests == 0。
	if got := adm.Snapshot().ActiveRequests; got != 1 {
		t.Fatalf("active_requests = %d while uncooperative executor still running, want 1", got)
	}

	// 测试收尾主动放行阻塞的执行器，确保零测试协程泄漏并观察最终名额归零。
	doUnblock()
	select {
	case <-execExited:
	case <-time.After(2 * time.Second):
		t.Fatal("unblocked executor did not exit")
	}
	select {
	case <-callDone:
	case <-time.After(2 * time.Second):
		t.Fatal("client call did not finish")
	}
	drainCtx, drainCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer drainCancel()
	if err := adm.WaitDrained(drainCtx); err != nil {
		t.Fatalf("admission did not drain after unblocking executor: %v", err)
	}
}

func TestServeDualForcedStopDelayedCancelReclaimsCleanly(t *testing.T) {
	// P1-01 回归测试：执行器在收到取消后延迟退出（但在强制回收预算内），
	// 协调逻辑应等待其完成退出并归还名额，返回 DeadlineExceeded 且 active == 0。
	adminLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen admin: %v", err)
	}
	grpcLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = adminLn.Close()
		t.Fatalf("listen grpc: %v", err)
	}
	grpcAddr := grpcLn.Addr().String()

	entered := make(chan struct{})
	cancelSeen := make(chan struct{})
	allowDelayedExit := make(chan struct{})
	execExited := make(chan struct{})
	var exitOnce sync.Once
	letExit := func() { exitOnce.Do(func() { close(allowDelayedExit) }) }

	exec := funcExecutor{
		fn: func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
			defer close(execExited)
			close(entered)
			<-ctx.Done()
			close(cancelSeen)
			<-allowDelayedExit
			return nil, ctx.Err()
		},
	}

	adm, _ := worker.NewAdmission(2)
	cfg := config.WorkerConfig{WorkerID: "w-delay-cancel", MaxConcurrency: 2, ShutdownTimeout: 60 * time.Millisecond}
	ctx, cancel := context.WithCancel(context.Background())

	serveDone := make(chan error, 1)
	go func() {
		serveDone <- serveDualWithConfig(ctx, adminLn, grpcLn, httpserver.NewHealthMux(serviceName), nil, cfg, adm, exec, discardLogger(), 2*time.Second)
	}()

	conn, err := grpc.NewClient(grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		cancel()
		letExit()
		<-serveDone
		t.Fatalf("grpc.NewClient: %v", err)
	}
	t.Cleanup(func() {
		letExit()
		cancel()
		_ = conn.Close()
	})

	client := inferencev1.NewInferenceServiceClient(conn)
	callDone := make(chan error, 1)
	go func() {
		_, err := client.Generate(context.Background(), &inferencev1.GenerateRequest{
			Model:     "m",
			MaxTokens: 16,
			Messages:  []*inferencev1.Message{{Role: "user", Content: proto.String("delay-cancel")}},
		})
		callDone <- err
	}()

	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for executor entry")
	}

	cancel()

	// 等待强制停机触发执行器收到取消，但执行器尚未退出。
	select {
	case <-cancelSeen:
	case <-time.After(3 * time.Second):
		t.Fatal("executor did not observe forced-stop cancellation")
	}

	// 在强制回收预算内放行延迟退出，验证 serveDual 等待执行器退出后归零并回收全部协程。
	letExit()

	select {
	case err := <-serveDone:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("serveDual() error = %v, want DeadlineExceeded", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("serveDual did not exit after delayed executor finished")
	}
	<-execExited
	<-callDone
	if got := adm.Snapshot().ActiveRequests; got != 0 {
		t.Fatalf("final active = %d, want 0", got)
	}
}

func TestServeDualUnexpectedAcceptErrorDrainsActiveConnections(t *testing.T) {
	// P1-02 回归测试：在已有真实 TCP 连接与在途请求活跃时触发 Listener 非临时 Accept 错误，
	// 验证：即使出错端的 Serve 已返回，仍正确执行停准入、关闭已有连接与在途任务、停掉另一端服务、
	// 释放双端口并保留原始错误。
	boom := errors.New("synthetic mid-run accept failure")

	t.Run("gRPC Listener 运行中发生 Accept 错误仍回收在途 Generate 与 HTTP", func(t *testing.T) {
		adminLn := newInjectFailListener(t)
		grpcLn := newInjectFailListener(t)
		adminAddr := adminLn.Addr().String()
		grpcAddr := grpcLn.Addr().String()

		entered := make(chan struct{})
		execExited := make(chan struct{})
		exec := funcExecutor{
			fn: func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
				defer close(execExited)
				close(entered)
				<-ctx.Done()
				return nil, ctx.Err()
			},
		}

		adm, _ := worker.NewAdmission(2)
		cfg := config.WorkerConfig{WorkerID: "w-mid-grpc", MaxConcurrency: 2, ShutdownTimeout: 80 * time.Millisecond}

		serveDone := make(chan error, 1)
		go func() {
			serveDone <- serveDualWithConfig(context.Background(), adminLn, grpcLn, httpserver.NewHealthMux(serviceName), nil, cfg, adm, exec, discardLogger(), time.Second)
		}()

		conn, err := grpc.NewClient(grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatalf("grpc.NewClient: %v", err)
		}
		t.Cleanup(func() { _ = conn.Close() })

		client := inferencev1.NewInferenceServiceClient(conn)
		callDone := make(chan error, 1)
		go func() {
			_, err := client.Generate(context.Background(), &inferencev1.GenerateRequest{
				Model:     "m",
				MaxTokens: 16,
				Messages:  []*inferencev1.Message{{Role: "user", Content: proto.String("in-flight")}},
			})
			callDone <- err
		}()

		select {
		case <-entered:
		case err := <-callDone:
			t.Fatalf("Generate returned early: %v", err)
		case err := <-serveDone:
			t.Fatalf("serveDual returned early: %v", err)
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for in-flight Generate entry")
		}

		// 在真实连接与在途执行器运行期间注入 gRPC Listener Accept 故障。
		grpcLn.triggerError(boom)

		select {
		case err := <-serveDone:
			if !errors.Is(err, boom) {
				t.Fatalf("serveDual() error = %v, want errors.Is(_, boom)", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("serveDual did not exit after mid-run gRPC accept error")
		}

		// 验证在途执行器已真正退出且 active 归零。
		select {
		case <-execExited:
		case <-time.After(2 * time.Second):
			t.Fatal("P1-02: in-flight executor was not stopped after gRPC Serve accept failure")
		}
		select {
		case <-callDone:
		case <-time.After(2 * time.Second):
			t.Fatal("in-flight client RPC did not terminate")
		}
		if got := adm.Snapshot().ActiveRequests; got != 0 {
			t.Fatalf("active_requests = %d, want 0", got)
		}
		if !adm.Snapshot().Draining {
			t.Fatal("expected admission to be draining after accept failure")
		}

		// 验证管理 HTTP 与 gRPC 双端口均已释放可重新绑定。
		for _, addr := range []string{adminAddr, grpcAddr} {
			ln, rebindErr := net.Listen("tcp", addr)
			if rebindErr != nil {
				t.Fatalf("port %s not reusable after mid-run grpc failure: %v", addr, rebindErr)
			}
			_ = ln.Close()
		}
	})

	t.Run("管理 HTTP Listener 运行中发生 Accept 错误仍回收在途 HTTP 与 gRPC", func(t *testing.T) {
		adminLn := newInjectFailListener(t)
		grpcLn := newInjectFailListener(t)
		adminAddr := adminLn.Addr().String()
		grpcAddr := grpcLn.Addr().String()

		httpEntered := make(chan struct{})
		httpExited := make(chan struct{})
		adminHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			defer close(httpExited)
			close(httpEntered)
			<-r.Context().Done()
		})

		adm, _ := worker.NewAdmission(2)
		cfg := config.WorkerConfig{WorkerID: "w-mid-http", MaxConcurrency: 2, ShutdownTimeout: 80 * time.Millisecond}

		serveDone := make(chan error, 1)
		go func() {
			serveDone <- serveDualWithConfig(context.Background(), adminLn, grpcLn, adminHandler, nil, cfg, adm, funcExecutor{}, discardLogger(), time.Second)
		}()

		httpClient := &http.Client{
			Timeout:   3 * time.Second,
			Transport: &http.Transport{DisableKeepAlives: true},
		}
		t.Cleanup(httpClient.CloseIdleConnections)

		reqDone := make(chan error, 1)
		go func() {
			resp, err := httpClient.Get("http://" + adminAddr + "/slow")
			if err == nil {
				_ = resp.Body.Close()
			}
			reqDone <- err
		}()

		select {
		case <-httpEntered:
		case err := <-reqDone:
			t.Fatalf("http request returned early: %v", err)
		case err := <-serveDone:
			t.Fatalf("serveDual returned early: %v", err)
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for in-flight HTTP handler entry")
		}

		// 在已有 HTTP 连接活跃期间触发管理 HTTP Listener Accept 故障。
		adminLn.triggerError(boom)

		select {
		case err := <-serveDone:
			if !errors.Is(err, boom) {
				t.Fatalf("serveDual() error = %v, want errors.Is(_, boom)", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("serveDual did not exit after mid-run HTTP accept error")
		}

		select {
		case <-httpExited:
		case <-time.After(2 * time.Second):
			t.Fatal("P1-02: in-flight HTTP handler was not canceled/closed after HTTP Serve accept failure")
		}
		select {
		case <-reqDone:
		case <-time.After(2 * time.Second):
			t.Fatal("HTTP client did not terminate")
		}

		for _, addr := range []string{adminAddr, grpcAddr} {
			ln, rebindErr := net.Listen("tcp", addr)
			if rebindErr != nil {
				t.Fatalf("port %s not reusable after mid-run http failure: %v", addr, rebindErr)
			}
			_ = ln.Close()
		}
	})
}

func TestServeDualUnexpectedServerExitStopsSibling(t *testing.T) {
	// 触发条件：HTTP 或 gRPC 任一 Listener 在运行期发生 Accept 故障。
	// 可观察结果：serveDual 自动协调关闭另一端服务并返回包含底层错误的非 nil 结果，不残留后台服务。
	boom := errors.New("synthetic accept error")

	t.Run("管理 HTTP 意外退出时关闭 gRPC", func(t *testing.T) {
		grpcLn, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen grpc: %v", err)
		}
		grpcAddr := grpcLn.Addr().String()
		adm, _ := worker.NewAdmission(2)
		cfg := config.WorkerConfig{WorkerID: "w-err-http", MaxConcurrency: 2, ShutdownTimeout: time.Second}

		err = serveDual(context.Background(),
			failingListener{addr: &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 9091}, err: boom},
			grpcLn, cfg, adm, funcExecutor{}, discardLogger())
		if !errors.Is(err, boom) {
			t.Fatalf("serveDual() error = %v, want %v", err, boom)
		}
		ln, rebindErr := net.Listen("tcp", grpcAddr)
		if rebindErr != nil {
			t.Fatalf("grpc port %s not released after http failure: %v", grpcAddr, rebindErr)
		}
		_ = ln.Close()
	})

	t.Run("gRPC 意外退出时关闭管理 HTTP", func(t *testing.T) {
		adminLn, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen admin: %v", err)
		}
		adminAddr := adminLn.Addr().String()
		adm, _ := worker.NewAdmission(2)
		cfg := config.WorkerConfig{WorkerID: "w-err-grpc", MaxConcurrency: 2, ShutdownTimeout: time.Second}

		err = serveDual(context.Background(),
			adminLn,
			failingListener{addr: &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 50051}, err: boom},
			cfg, adm, funcExecutor{}, discardLogger())
		if !errors.Is(err, boom) {
			t.Fatalf("serveDual() error = %v, want %v", err, boom)
		}
		ln, rebindErr := net.Listen("tcp", adminAddr)
		if rebindErr != nil {
			t.Fatalf("admin port %s not released after grpc failure: %v", adminAddr, rebindErr)
		}
		_ = ln.Close()
	})
}

func TestServeDualGracefulDrainAndForcedStop(t *testing.T) {
	// 并发测试验证两条停机路径：
	//   1. 排空窗口内完成在途 RPC -> 客户端收到成功响应、serveDual 返回 nil；
	//   2. 在途 RPC 超过停机预算 -> 触发 Stop 与强停取消、执行器退出释放名额、serveDual 返回 DeadlineExceeded。
	t.Run("排空窗口内完成在途推理返回 nil", func(t *testing.T) {
		adminLn, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen admin: %v", err)
		}
		grpcLn, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			_ = adminLn.Close()
			t.Fatalf("listen grpc: %v", err)
		}
		grpcAddr := grpcLn.Addr().String()

		entered := make(chan struct{})
		release := make(chan struct{})
		var relOnce sync.Once
		doRelease := func() { relOnce.Do(func() { close(release) }) }

		exec := funcExecutor{
			fn: func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
				close(entered)
				select {
				case <-release:
					return &inferencev1.GenerateResponse{
						Model:        req.Model,
						FinishReason: "stop",
						Message:      &inferencev1.Message{Role: "assistant", Content: proto.String("drained-ok")},
					}, nil
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			},
		}

		adm, _ := worker.NewAdmission(2)
		cfg := config.WorkerConfig{WorkerID: "w-drain", MaxConcurrency: 2, ShutdownTimeout: 2 * time.Second}
		ctx, cancel := context.WithCancel(context.Background())

		serveDone := make(chan error, 1)
		go func() {
			serveDone <- serveDual(ctx, adminLn, grpcLn, cfg, adm, exec, discardLogger())
		}()

		conn, err := grpc.NewClient(grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			cancel()
			doRelease()
			<-serveDone
			t.Fatalf("grpc.NewClient: %v", err)
		}
		t.Cleanup(func() {
			doRelease()
			cancel()
			_ = conn.Close()
		})

		client := inferencev1.NewInferenceServiceClient(conn)
		callDone := make(chan error, 1)
		go func() {
			resp, err := client.Generate(context.Background(), &inferencev1.GenerateRequest{
				Model:     "m",
				MaxTokens: 16,
				Messages:  []*inferencev1.Message{{Role: "user", Content: proto.String("hi")}},
			})
			if err == nil && (resp.Message == nil || resp.Message.Content == nil || *resp.Message.Content != "drained-ok") {
				err = errors.New("unexpected response content")
			}
			callDone <- err
		}()

		select {
		case <-entered:
		case err := <-callDone:
			t.Fatalf("call exited before entering executor: %v", err)
		case err := <-serveDone:
			t.Fatalf("serveDual exited prematurely: %v", err)
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for executor entry")
		}

		// 触发停机信号，验证排空期间进入 Draining 后新请求被拒绝，而在途请求不被提前取消。
		cancel()

		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) && !adm.Snapshot().Draining {
			time.Sleep(5 * time.Millisecond)
		}
		if !adm.Snapshot().Draining {
			t.Fatal("admission did not enter draining state after signal")
		}

		doRelease()

		select {
		case err := <-callDone:
			if err != nil {
				t.Fatalf("in-flight Generate failed during graceful drain: %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for in-flight Generate")
		}

		select {
		case err := <-serveDone:
			if err != nil {
				t.Fatalf("serveDual() = %v, want nil", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for serveDual exit")
		}
		if got := adm.Snapshot().ActiveRequests; got != 0 {
			t.Fatalf("final active = %d, want 0", got)
		}
	})

	t.Run("超过停机预算触发强制终止并确保执行器退出归还名额", func(t *testing.T) {
		adminLn, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen admin: %v", err)
		}
		grpcLn, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			_ = adminLn.Close()
			t.Fatalf("listen grpc: %v", err)
		}
		grpcAddr := grpcLn.Addr().String()

		entered := make(chan struct{})
		execExited := make(chan struct{})
		exec := funcExecutor{
			fn: func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
				defer close(execExited)
				close(entered)
				<-ctx.Done()
				return nil, ctx.Err()
			},
		}

		adm, _ := worker.NewAdmission(2)
		cfg := config.WorkerConfig{WorkerID: "w-force", MaxConcurrency: 2, ShutdownTimeout: 80 * time.Millisecond}
		ctx, cancel := context.WithCancel(context.Background())

		serveDone := make(chan error, 1)
		go func() {
			serveDone <- serveDual(ctx, adminLn, grpcLn, cfg, adm, exec, discardLogger())
		}()

		conn, err := grpc.NewClient(grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			cancel()
			<-serveDone
			t.Fatalf("grpc.NewClient: %v", err)
		}
		t.Cleanup(func() {
			cancel()
			_ = conn.Close()
		})

		client := inferencev1.NewInferenceServiceClient(conn)
		callDone := make(chan error, 1)
		go func() {
			_, err := client.Generate(context.Background(), &inferencev1.GenerateRequest{
				Model:     "m",
				MaxTokens: 16,
				Messages:  []*inferencev1.Message{{Role: "user", Content: proto.String("stuck")}},
			})
			callDone <- err
		}()

		select {
		case <-entered:
		case err := <-callDone:
			t.Fatalf("call exited before entering executor: %v", err)
		case err := <-serveDone:
			t.Fatalf("serveDual exited prematurely: %v", err)
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for stuck executor entry")
		}

		cancel()

		select {
		case err := <-serveDone:
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("serveDual() error = %v, want DeadlineExceeded", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("serveDual did not force-stop after shutdown timeout")
		}

		select {
		case <-execExited:
		case <-time.After(2 * time.Second):
			t.Fatal("executor did not exit after forced stop")
		}

		select {
		case err := <-callDone:
			if status.Code(err) == codes.OK {
				t.Fatal("stuck Generate unexpectedly returned OK after forced stop")
			}
		case <-time.After(2 * time.Second):
			t.Fatal("client call did not return after forced stop")
		}

		if got := adm.Snapshot().ActiveRequests; got != 0 {
			t.Fatalf("final active = %d after forced stop, want 0", got)
		}
	})
}

type workerBlockingGPUReader struct {
	mu           sync.Mutex
	readEntered  chan struct{}
	readRelease  chan struct{}
	closeEntered chan struct{}
	closeRelease chan struct{}
	closedCh     chan struct{}
	closed       atomic.Int32
	readOnce     sync.Once
	closeEntOnce sync.Once
	closedOnce   sync.Once
}

func (r *workerBlockingGPUReader) ReadMemory(_ context.Context) (gpuguard.Sample, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.readEntered != nil {
		r.readOnce.Do(func() { close(r.readEntered) })
	}
	if r.readRelease != nil {
		<-r.readRelease
	}
	return gpuguard.Sample{UsedBytes: 400, TotalBytes: 1000}, nil
}

func (r *workerBlockingGPUReader) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closeEntered != nil {
		r.closeEntOnce.Do(func() { close(r.closeEntered) })
	}
	if r.closeRelease != nil {
		<-r.closeRelease
	}
	r.closed.Add(1)
	if r.closedCh != nil {
		r.closedOnce.Do(func() { close(r.closedCh) })
	}
	return nil
}

func reserveTwoLoopbackAddrs(t *testing.T) (string, string) {
	t.Helper()
	ln1, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve port 1: %v", err)
	}
	ln2, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = ln1.Close()
		t.Fatalf("reserve port 2: %v", err)
	}
	a1, a2 := ln1.Addr().String(), ln2.Addr().String()
	_ = ln1.Close()
	_ = ln2.Close()
	return a1, a2
}

func testWorkerGPUConfig(adminAddr, grpcAddr string) config.WorkerConfig {
	return config.WorkerConfig{
		AdminAddr:       adminAddr,
		GRPCAddr:        grpcAddr,
		MaxConcurrency:  2,
		MockDelay:       0,
		WorkerID:        "worker-gpu-shutdown-test",
		ShutdownTimeout: 100 * time.Millisecond,
		Backend:         config.WorkerBackendOllama,
		OllamaBaseURL:   "http://127.0.0.1:11434",
		GPUGuardEnabled: true,
		GPUUUID:         "GPU-shutdown-test-0001",
		GPUReader:       config.WorkerGPUReaderAuto,
	}
}

func TestWorkerRunWithGPUSamplerShutdownBoundaries(t *testing.T) {
	t.Run("正常停机时采样器退出并恰好关闭 Reader 一次", func(t *testing.T) {
		adminAddr, grpcAddr := reserveTwoLoopbackAddrs(t)
		reader := &workerBlockingGPUReader{
			readEntered: make(chan struct{}),
			closedCh:    make(chan struct{}),
		}

		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() {
			done <- runWithConfig(
				ctx,
				testWorkerGPUConfig(adminAddr, grpcAddr),
				func(string, string, *slog.Logger) (gpuguard.Reader, error) { return reader, nil },
				200*time.Millisecond,
				discardLogger(),
			)
		}()

		select {
		case <-reader.readEntered:
		case err := <-done:
			t.Fatalf("runWithConfig exited prematurely: %v", err)
		case <-time.After(2 * time.Second):
			cancel()
			t.Fatal("sampler did not perform initial read")
		}

		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("runWithConfig normal shutdown error: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("runWithConfig did not exit on cancel")
		}
		if got := reader.closed.Load(); got != 1 {
			t.Fatalf("reader.Close() call count = %d, want 1", got)
		}
	})

	t.Run("端口监听失败时未启动采样器仍正确关闭 Reader 一次", func(t *testing.T) {
		occupied, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("bind occupied listener: %v", err)
		}
		t.Cleanup(func() { _ = occupied.Close() })
		_, grpcAddr := reserveTwoLoopbackAddrs(t)

		reader := &workerBlockingGPUReader{closedCh: make(chan struct{})}
		err = runWithConfig(
			context.Background(),
			testWorkerGPUConfig(occupied.Addr().String(), grpcAddr),
			func(string, string, *slog.Logger) (gpuguard.Reader, error) { return reader, nil },
			200*time.Millisecond,
			discardLogger(),
		)
		if err == nil {
			t.Fatal("expected listen error, got nil")
		}
		if got := reader.closed.Load(); got != 1 {
			t.Fatalf("reader.Close() call count on listen failure = %d, want 1", got)
		}
	})

	t.Run("ReadMemory 持锁阻塞时 Worker 在有界预算内返回错误且放行后完成回收", func(t *testing.T) {
		adminAddr, grpcAddr := reserveTwoLoopbackAddrs(t)
		reader := &workerBlockingGPUReader{
			readEntered: make(chan struct{}),
			readRelease: make(chan struct{}),
			closedCh:    make(chan struct{}),
		}
		var releaseOnce sync.Once
		unblockRead := func() { releaseOnce.Do(func() { close(reader.readRelease) }) }
		t.Cleanup(unblockRead)

		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() {
			done <- runWithConfig(
				ctx,
				testWorkerGPUConfig(adminAddr, grpcAddr),
				func(string, string, *slog.Logger) (gpuguard.Reader, error) { return reader, nil },
				80*time.Millisecond,
				discardLogger(),
			)
		}()

		select {
		case <-reader.readEntered:
		case err := <-done:
			t.Fatalf("runWithConfig exited prematurely: %v", err)
		case <-time.After(2 * time.Second):
			cancel()
			t.Fatal("sampler did not enter ReadMemory")
		}

		cancel()
		select {
		case err := <-done:
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("runWithConfig err = %v, want DeadlineExceeded", err)
			}
		case <-time.After(time.Second):
			t.Fatal("Worker runWithConfig hung on defer Close after Wait timeout")
		}

		// 放行阻塞的 ReadMemory，验证后台采样协程最终正常关闭 Reader 恰好一次。
		unblockRead()
		select {
		case <-reader.closedCh:
		case <-time.After(time.Second):
			t.Fatal("reader did not close after unblocking ReadMemory")
		}
		if got := reader.closed.Load(); got != 1 {
			t.Fatalf("reader.Close() call count = %d, want 1", got)
		}
	})

	t.Run("Reader.Close 自身阻塞时 Worker 仍按有界预算返回错误且放行后完成回收", func(t *testing.T) {
		adminAddr, grpcAddr := reserveTwoLoopbackAddrs(t)
		reader := &workerBlockingGPUReader{
			readEntered:  make(chan struct{}),
			closeEntered: make(chan struct{}),
			closeRelease: make(chan struct{}),
			closedCh:     make(chan struct{}),
		}
		var releaseOnce sync.Once
		unblockClose := func() { releaseOnce.Do(func() { close(reader.closeRelease) }) }
		t.Cleanup(unblockClose)

		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() {
			done <- runWithConfig(
				ctx,
				testWorkerGPUConfig(adminAddr, grpcAddr),
				func(string, string, *slog.Logger) (gpuguard.Reader, error) { return reader, nil },
				80*time.Millisecond,
				discardLogger(),
			)
		}()

		select {
		case <-reader.readEntered:
		case err := <-done:
			t.Fatalf("runWithConfig exited prematurely: %v", err)
		case <-time.After(2 * time.Second):
			cancel()
			t.Fatal("sampler did not perform initial read")
		}

		cancel()
		select {
		case <-reader.closeEntered:
		case <-time.After(2 * time.Second):
			t.Fatal("sampler did not enter reader.Close()")
		}

		select {
		case err := <-done:
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("runWithConfig err = %v, want DeadlineExceeded", err)
			}
		case <-time.After(time.Second):
			t.Fatal("Worker runWithConfig hung while reader.Close() blocked")
		}

		unblockClose()
		select {
		case <-reader.closedCh:
		case <-time.After(time.Second):
			t.Fatal("reader did not finish Close after unblock")
		}
		if got := reader.closed.Load(); got != 1 {
			t.Fatalf("reader.Close() call count = %d, want 1", got)
		}
	})
}
