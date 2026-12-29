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
	"github.com/Li-PengSheng/InferGate/internal/gateway"
)

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func testGatewayConfig(addr string) config.GatewayConfig {
	return config.GatewayConfig{
		HTTPAddr:            addr,
		MaxHandlers:         4,
		APIKey:              "synthetic-shutdown-key",
		WorkerAddr:          "127.0.0.1:50051",
		ModelAlias:          "mock-chat",
		UpstreamModel:       "mock",
		DefaultMaxTokens:    512,
		MaxOutputTokens:     4096,
		RequestTimeout:      5 * time.Second,
		LocalMaxConcurrency: 4,
		WorkerCapacity:      4,
		LocalQueueCapacity:  16,
		LocalMaxQueueWait:   2 * time.Second,
	}
}

func TestGatewayRunInvalidConfig(t *testing.T) {
	// 触发条件：环境变量配置非法。
	// 可观察结果：run 立即返回包含出错字段名的错误，不尝试监听端口。
	t.Setenv(config.EnvGatewayHTTPAddr, "[]:8080")
	t.Setenv(config.EnvGatewayMaxHandlers, "64")
	t.Setenv(config.EnvGatewayAPIKey, "test-gateway-key")

	err := run(context.Background(), discardLogger(), time.Second)
	if err == nil {
		t.Fatal("run() expected error for invalid config, got nil")
	}
	if !strings.Contains(err.Error(), config.EnvGatewayHTTPAddr) {
		t.Fatalf("error %q should mention %s", err.Error(), config.EnvGatewayHTTPAddr)
	}
}

func TestGatewayRunMissingAPIKey(t *testing.T) {
	// 触发条件：未提供必填的 INFERGATE_GATEWAY_API_KEY。
	// 可观察结果：run 在配置阶段即返回错误并指出字段名，不启动监听。
	t.Setenv(config.EnvGatewayHTTPAddr, "127.0.0.1:18080")
	t.Setenv(config.EnvGatewayAPIKey, "")

	err := run(context.Background(), discardLogger(), time.Second)
	if err == nil {
		t.Fatal("run() expected error for missing API key, got nil")
	}
	if !strings.Contains(err.Error(), config.EnvGatewayAPIKey) {
		t.Fatalf("error %q should mention %s", err.Error(), config.EnvGatewayAPIKey)
	}
}

func TestGatewayRunPortOccupied(t *testing.T) {
	// 触发条件：目标 HTTP 监听端口已被占用。
	// 可观察结果：run 在启动阶段同步返回监听错误，不得误判为正常退出。
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("bind occupied listener: %v", err)
	}
	t.Cleanup(func() { _ = occupied.Close() })

	t.Setenv(config.EnvGatewayHTTPAddr, occupied.Addr().String())
	t.Setenv(config.EnvGatewayMaxHandlers, "64")
	t.Setenv(config.EnvGatewayAPIKey, "test-gateway-key")

	err = run(context.Background(), discardLogger(), time.Second)
	if err == nil {
		t.Fatal("run() expected error when port is occupied, got nil")
	}
}

type orderTrackingWorkerClient struct {
	generateFn       func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error)
	generateStreamFn func(ctx context.Context, req *inferencev1.GenerateRequest) (gateway.GenerateChunkStream, error)
	closeCount       atomic.Int32
	closedEarly      atomic.Bool
	closeCh          chan struct{}
}

func (c *orderTrackingWorkerClient) GenerateStream(ctx context.Context, req *inferencev1.GenerateRequest) (gateway.GenerateChunkStream, error) {
	if c.generateStreamFn != nil {
		return c.generateStreamFn(ctx, req)
	}
	return nil, errors.New("stream not configured in test")
}

func (c *orderTrackingWorkerClient) Generate(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
	if c.generateFn != nil {
		return c.generateFn(ctx, req)
	}
	out := "ok"
	return &inferencev1.GenerateResponse{
		Model:        req.GetModel(),
		Message:      &inferencev1.Message{Role: "assistant", Content: &out},
		FinishReason: "stop",
	}, nil
}

func (c *orderTrackingWorkerClient) Close() error {
	if c.closeCount.Add(1) == 1 && c.closeCh != nil {
		close(c.closeCh)
	}
	return nil
}

type closeNotifyListener struct {
	net.Listener
	closedCh chan struct{}
	once     atomic.Bool
}

func (l *closeNotifyListener) Close() error {
	err := l.Listener.Close()
	if l.once.CompareAndSwap(false, true) {
		close(l.closedCh)
	}
	return err
}

func TestRunWithDepsDrainsInFlightThenClosesWorkerClientExactlyOnce(t *testing.T) {
	// 触发条件：在途推理请求阻塞在 Worker RPC 时触发停机取消。
	// 可观察结果：
	//   1. HTTP Listener 先关闭以停止接收新连接；
	//   2. 排空期间共享 workerClient 的关闭次数仍为 0；
	//   3. 放行在途请求后客户端正常收到 HTTP 200；
	//   4. runWithDeps 返回后，workerClient.Close 被调用恰好 1 次（唯一所有权，不重复关闭）。
	rawLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen tcp: %v", err)
	}
	ln := &closeNotifyListener{
		Listener: rawLn,
		closedCh: make(chan struct{}),
	}

	entered := make(chan struct{})
	release := make(chan struct{})
	client := &orderTrackingWorkerClient{
		closeCh: make(chan struct{}),
	}
	client.generateFn = func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
		close(entered)
		select {
		case <-release:
			if client.closeCount.Load() > 0 {
				client.closedEarly.Store(true)
			}
			out := "drained-ok"
			return &inferencev1.GenerateResponse{
				Model:        req.GetModel(),
				Message:      &inferencev1.Message{Role: "assistant", Content: &out},
				FinishReason: "stop",
			}, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	cfg := testGatewayConfig(rawLn.Addr().String())
	srvCtx, cancelSrv := context.WithCancel(context.Background())
	serveErrCh := make(chan error, 1)
	go func() {
		serveErrCh <- runWithDeps(
			srvCtx,
			cfg,
			func(string) (closableWorkerClient, error) { return client, nil },
			func(string, string) (net.Listener, error) { return ln, nil },
			discardLogger(),
			3*time.Second,
		)
	}()

	type respResult struct {
		status int
		err    error
	}
	respCh := make(chan respResult, 1)
	go func() {
		httpClient := &http.Client{Timeout: 5 * time.Second}
		defer httpClient.CloseIdleConnections()
		req, err := http.NewRequest(http.MethodPost, "http://"+rawLn.Addr().String()+"/v1/chat/completions",
			strings.NewReader(`{"model":"mock-chat","messages":[{"role":"user","content":"drain"}]}`))
		if err != nil {
			respCh <- respResult{err: err}
			return
		}
		req.Header.Set("Authorization", "Bearer "+cfg.APIKey)
		resp, err := httpClient.Do(req)
		if err != nil {
			respCh <- respResult{err: err}
			return
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		respCh <- respResult{status: resp.StatusCode}
	}()

	select {
	case <-entered:
	case res := <-respCh:
		t.Fatalf("client returned prematurely before entering RPC: %+v", res)
	case err := <-serveErrCh:
		t.Fatalf("runWithDeps exited prematurely: %v", err)
	case <-time.After(2 * time.Second):
		t.Fatal("in-flight request did not reach workerClient")
	}

	cancelSrv()
	select {
	case <-ln.closedCh:
	case err := <-serveErrCh:
		t.Fatalf("runWithDeps exited before listener close signal: %v", err)
	case <-time.After(2 * time.Second):
		t.Fatal("listener was not closed after shutdown signal")
	}

	if got := client.closeCount.Load(); got != 0 {
		t.Fatalf("workerClient.Close() called %d times while HTTP request still draining, want 0", got)
	}

	close(release)

	select {
	case res := <-respCh:
		if res.err != nil || res.status != http.StatusOK {
			t.Fatalf("in-flight request result = %+v, want HTTP 200", res)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("in-flight request did not complete after release")
	}

	select {
	case err := <-serveErrCh:
		if err != nil {
			t.Fatalf("runWithDeps returned unexpected error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("runWithDeps did not exit after drain")
	}

	if client.closedEarly.Load() {
		t.Fatal("workerClient was closed before in-flight RPC finished")
	}
	if got := client.closeCount.Load(); got != 1 {
		t.Fatalf("workerClient.Close() call count = %d, want exactly 1", got)
	}
}

func TestRunWithDepsClosesWorkerClientOnceOnListenFailure(t *testing.T) {
	// 触发条件：创建 workerClient 成功后，TCP 监听失败。
	// 可观察结果：runWithDeps 返回监听错误，且共享 workerClient 被关闭恰好 1 次。
	client := &orderTrackingWorkerClient{closeCh: make(chan struct{})}
	wantErr := errors.New("simulated bind failure")

	err := runWithDeps(
		context.Background(),
		testGatewayConfig("127.0.0.1:18080"),
		func(string) (closableWorkerClient, error) { return client, nil },
		func(string, string) (net.Listener, error) { return nil, wantErr },
		discardLogger(),
		time.Second,
	)
	if !errors.Is(err, wantErr) {
		t.Fatalf("err = %v, want %v", err, wantErr)
	}
	if got := client.closeCount.Load(); got != 1 {
		t.Fatalf("workerClient.Close() call count on listen failure = %d, want 1", got)
	}
}

func TestRunWithDepsSingleRequestCancelDoesNotCloseSharedClient(t *testing.T) {
	// 触发条件：单个 HTTP 请求取消后，再发起第二个正常 HTTP 请求，最后停机。
	// 可观察结果：单请求取消不关闭共享 workerClient（closeCount 保持 0），第二个请求正常 200，
	// 仅在服务停机后关闭恰好 1 次。
	rawLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen tcp: %v", err)
	}
	enteredFirst := make(chan struct{})
	firstExited := make(chan struct{})
	var callNum atomic.Int32
	client := &orderTrackingWorkerClient{closeCh: make(chan struct{})}
	client.generateFn = func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
		if callNum.Add(1) == 1 {
			close(enteredFirst)
			<-ctx.Done()
			close(firstExited)
			return nil, ctx.Err()
		}
		out := "second-ok"
		return &inferencev1.GenerateResponse{
			Model:        req.GetModel(),
			Message:      &inferencev1.Message{Role: "assistant", Content: &out},
			FinishReason: "stop",
		}, nil
	}

	cfg := testGatewayConfig(rawLn.Addr().String())
	srvCtx, cancelSrv := context.WithCancel(context.Background())
	serveErrCh := make(chan error, 1)
	go func() {
		serveErrCh <- runWithDeps(
			srvCtx,
			cfg,
			func(string) (closableWorkerClient, error) { return client, nil },
			func(string, string) (net.Listener, error) { return rawLn, nil },
			discardLogger(),
			2*time.Second,
		)
	}()

	httpClient := &http.Client{Timeout: 5 * time.Second}
	defer httpClient.CloseIdleConnections()

	reqCtx, cancelReq := context.WithCancel(context.Background())
	reqDone := make(chan error, 1)
	go func() {
		req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, "http://"+rawLn.Addr().String()+"/v1/chat/completions",
			strings.NewReader(`{"model":"mock-chat","messages":[{"role":"user","content":"cancel-me"}]}`))
		if err != nil {
			reqDone <- err
			return
		}
		req.Header.Set("Authorization", "Bearer "+cfg.APIKey)
		resp, err := httpClient.Do(req)
		if resp != nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
		}
		reqDone <- err
	}()

	select {
	case <-enteredFirst:
	case <-time.After(2 * time.Second):
		t.Fatal("first request did not enter RPC")
	}
	cancelReq()
	select {
	case <-firstExited:
	case <-time.After(2 * time.Second):
		t.Fatal("first RPC did not observe cancel")
	}
	<-reqDone

	if got := client.closeCount.Load(); got != 0 {
		t.Fatalf("single request cancel must not close shared client, closeCount = %d", got)
	}

	req2, err := http.NewRequest(http.MethodPost, "http://"+rawLn.Addr().String()+"/v1/chat/completions",
		strings.NewReader(`{"model":"mock-chat","messages":[{"role":"user","content":"second"}]}`))
	if err != nil {
		t.Fatalf("build second request: %v", err)
	}
	req2.Header.Set("Authorization", "Bearer "+cfg.APIKey)
	resp2, err := httpClient.Do(req2)
	if err != nil {
		t.Fatalf("second request failed: %v", err)
	}
	_, _ = io.Copy(io.Discard, resp2.Body)
	_ = resp2.Body.Close()
	if resp2.StatusCode != http.StatusOK {
		t.Fatalf("second request status = %d, want 200", resp2.StatusCode)
	}

	cancelSrv()
	select {
	case err := <-serveErrCh:
		if err != nil {
			t.Fatalf("runWithDeps shutdown error: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("runWithDeps did not exit")
	}
	if got := client.closeCount.Load(); got != 1 {
		t.Fatalf("final workerClient.Close() call count = %d, want 1", got)
	}
}

func TestGatewayRunConfigErrorsNeverLeakSecretsToLogs(t *testing.T) {
	// 触发条件：远程 URL 含非法百分号转义与敏感凭据/查询参数，或远程密钥复用 Gateway API Key。
	// 可观察结果：返回错误与结构化启动日志均指出字段名，且绝不包含任何模拟敏感标记。
	const gwKey = "synthetic-gw-secret-marker-01"
	const urlSecret = "synthetic-url-secret-marker-02"

	t.Run("非法远程 URL 含凭据与查询参数不泄露至错误或日志", func(t *testing.T) {
		t.Setenv(config.EnvGatewayAPIKey, gwKey)
		t.Setenv(config.EnvGatewayRemoteBaseURL, "https://user:"+urlSecret+"@api.example.com/%zz?api_key="+urlSecret)
		t.Setenv(config.EnvGatewayRemoteAPIKey, "distinct-remote-key")
		t.Setenv(config.EnvGatewayRemoteUpstreamModel, "remote-m")

		var logBuf bytes.Buffer
		logger := slog.New(slog.NewJSONHandler(&logBuf, nil))
		err := run(context.Background(), logger, time.Second)
		if err == nil || !strings.Contains(err.Error(), config.EnvGatewayRemoteBaseURL) {
			t.Fatalf("run() err = %v, want mentioning %s", err, config.EnvGatewayRemoteBaseURL)
		}
		logger.Error("gateway exited with error", "err", err)
		combined := err.Error() + "\n" + logBuf.String()
		if strings.Contains(combined, urlSecret) || strings.Contains(combined, gwKey) {
			t.Fatalf("error/log leaked secret: %s", combined)
		}
	})

	t.Run("远程密钥与 Gateway 密钥相同时启动失败且不泄露密钥", func(t *testing.T) {
		t.Setenv(config.EnvGatewayAPIKey, gwKey)
		t.Setenv(config.EnvGatewayRemoteBaseURL, "http://127.0.0.1:18080/v1")
		t.Setenv(config.EnvGatewayRemoteAPIKey, gwKey)
		t.Setenv(config.EnvGatewayRemoteUpstreamModel, "remote-m")

		var logBuf bytes.Buffer
		logger := slog.New(slog.NewJSONHandler(&logBuf, nil))
		err := run(context.Background(), logger, time.Second)
		if err == nil || !strings.Contains(err.Error(), config.EnvGatewayRemoteAPIKey) {
			t.Fatalf("run() err = %v, want mentioning %s", err, config.EnvGatewayRemoteAPIKey)
		}
		logger.Error("gateway exited with error", "err", err)
		combined := err.Error() + "\n" + logBuf.String()
		if strings.Contains(combined, gwKey) {
			t.Fatalf("error/log leaked gateway/remote key: %s", combined)
		}
	})
}

func TestRunWithDepsShutdownRejectsQueuedWaiterWhileDrainingInFlight(t *testing.T) {
	// 覆盖 C1 停机排空与 C1-02 第二轮日志阻塞边界：
	//   1. 正常日志路径：SIGTERM 立即以 503 service_shutting_down 唤醒排队者 B，在途 A 排空返回 200，
	//      runWithDeps 正常返回 nil 且共享 workerClient 仅关闭 1 次；
	//   2. 仅入队日志阻塞（不阻塞共享 Handler 其他日志）：在不提前放行日志的前提下，
	//      由于已移除独立后台日志消费协程与 eventWG.Wait()，runWithDeps 在 shutdownTimeout 上界内退出且不卡死；
	//   3. 真实 slog.NewJSONHandler + 阻塞 Writer：诚实观测共享 Handler 互斥锁会阻塞其他共享日志调用
	//      （含 httpserver.Serve 自身停机日志，属于既有同步 stderr I/O 边界），Writer 恢复后完成 503/200 排空退出。
	type chatRespRes struct {
		status int
		body   string
		err    error
	}
	sendChatReq := func(addr, apiKey, content string) <-chan chatRespRes {
		ch := make(chan chatRespRes, 1)
		go func() {
			hc := &http.Client{Timeout: 5 * time.Second}
			defer hc.CloseIdleConnections()
			req, err := http.NewRequest(http.MethodPost, "http://"+addr+"/v1/chat/completions",
				strings.NewReader(`{"model":"mock-chat","messages":[{"role":"user","content":"`+content+`"}]}`))
			if err != nil {
				ch <- chatRespRes{err: err}
				return
			}
			req.Header.Set("Authorization", "Bearer "+apiKey)
			resp, err := hc.Do(req)
			if err != nil {
				ch <- chatRespRes{err: err}
				return
			}
			raw, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			ch <- chatRespRes{status: resp.StatusCode, body: string(raw)}
		}()
		return ch
	}

	t.Run("正常停机立即503唤醒排队者并排空在途请求", func(t *testing.T) {
		rawLn, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen tcp: %v", err)
		}
		enteredA, releaseA, queuedB := make(chan struct{}), make(chan struct{}), make(chan struct{})
		client := &orderTrackingWorkerClient{closeCh: make(chan struct{})}
		client.generateFn = func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
			close(enteredA)
			select {
			case <-releaseA:
				out := "a-drained-ok"
				return &inferencev1.GenerateResponse{
					Model:        req.GetModel(),
					Message:      &inferencev1.Message{Role: "assistant", Content: &out},
					FinishReason: "stop",
				}, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}

		cfg := testGatewayConfig(rawLn.Addr().String())
		cfg.LocalMaxConcurrency = 1
		cfg.WorkerCapacity = 1
		cfg.LocalQueueCapacity = 2
		cfg.LocalMaxQueueWait = 5 * time.Second

		logHandler := &enqueueNotifyHandler{
			onQueued: func() {
				select {
				case <-queuedB:
				default:
					close(queuedB)
				}
			},
		}

		srvCtx, cancelSrv := context.WithCancel(context.Background())
		serveErrCh := make(chan error, 1)
		go func() {
			serveErrCh <- runWithDeps(
				srvCtx,
				cfg,
				func(string) (closableWorkerClient, error) { return client, nil },
				func(string, string) (net.Listener, error) { return rawLn, nil },
				slog.New(logHandler),
				3*time.Second,
			)
		}()

		resACh := sendChatReq(rawLn.Addr().String(), cfg.APIKey, "in-flight-A")
		select {
		case <-enteredA:
		case r := <-resACh:
			t.Fatalf("request A exited prematurely: %+v", r)
		case <-time.After(2 * time.Second):
			t.Fatal("request A did not enter workerClient")
		}

		resBCh := sendChatReq(rawLn.Addr().String(), cfg.APIKey, "queued-B")
		select {
		case <-queuedB:
		case r := <-resBCh:
			t.Fatalf("request B exited before queueing: %+v", r)
		case <-time.After(2 * time.Second):
			t.Fatal("request B did not enter scheduler queue")
		}

		cancelSrv()
		select {
		case resB := <-resBCh:
			if resB.err != nil || resB.status != http.StatusServiceUnavailable || !strings.Contains(resB.body, `"code":"service_shutting_down"`) {
				t.Fatalf("queued B on shutdown = %+v, want 503 service_shutting_down", resB)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("queued B did not fail fast on shutdown")
		}

		close(releaseA)
		select {
		case resA := <-resACh:
			if resA.err != nil || resA.status != http.StatusOK {
				t.Fatalf("in-flight A after release = %+v, want 200", resA)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("in-flight A did not drain")
		}

		select {
		case err := <-serveErrCh:
			if err != nil {
				t.Fatalf("runWithDeps returned error: %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("runWithDeps did not exit")
		}
		if got := client.closeCount.Load(); got != 1 {
			t.Fatalf("workerClient.Close() call count = %d, want 1", got)
		}
	})

	t.Run("C1-02_仅入队日志阻塞且未放行时runWithDeps仍在shutdownTimeout内退出无eventWG挂起", func(t *testing.T) {
		rawLn, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen tcp: %v", err)
		}
		enteredA, releaseA, queuedB := make(chan struct{}), make(chan struct{}), make(chan struct{})
		logBlock := make(chan struct{})
		var unblockLogOnce sync.Once
		t.Cleanup(func() { unblockLogOnce.Do(func() { close(logBlock) }) })

		client := &orderTrackingWorkerClient{closeCh: make(chan struct{})}
		client.generateFn = func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
			close(enteredA)
			select {
			case <-releaseA:
				out := "a-drained-ok"
				return &inferencev1.GenerateResponse{
					Model:        req.GetModel(),
					Message:      &inferencev1.Message{Role: "assistant", Content: &out},
					FinishReason: "stop",
				}, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}

		cfg := testGatewayConfig(rawLn.Addr().String())
		cfg.LocalMaxConcurrency = 1
		cfg.WorkerCapacity = 1
		cfg.LocalQueueCapacity = 2
		cfg.LocalMaxQueueWait = 5 * time.Second

		logHandler := &enqueueNotifyHandler{
			onQueued: func() {
				select {
				case <-queuedB:
				default:
					close(queuedB)
				}
			},
			blockCh: logBlock,
		}

		srvCtx, cancelSrv := context.WithCancel(context.Background())
		serveErrCh := make(chan error, 1)
		go func() {
			serveErrCh <- runWithDeps(
				srvCtx,
				cfg,
				func(string) (closableWorkerClient, error) { return client, nil },
				func(string, string) (net.Listener, error) { return rawLn, nil },
				slog.New(logHandler),
				250*time.Millisecond,
			)
		}()

		resACh := sendChatReq(rawLn.Addr().String(), cfg.APIKey, "in-flight-A")
		select {
		case <-enteredA:
		case <-time.After(2 * time.Second):
			t.Fatal("request A did not enter workerClient")
		}

		resBCh := sendChatReq(rawLn.Addr().String(), cfg.APIKey, "queued-B")
		select {
		case <-queuedB:
		case <-time.After(2 * time.Second):
			t.Fatal("enqueue log not entered")
		}

		// 关键验证：保持 logBlock 持续阻塞、绝不提前放行！
		// 1. 触发停机并放行在途 A：A 在排空窗口内正常完成返回 200；
		// 2. B 的请求协程卡在 logBlock，httpserver.Serve 到达 250ms 停机预算后强制关闭，
		//    runWithDeps 必须在未放行 logBlock 的情况下完成退出（证明无 eventWG.Wait() 无界等待），
		//    且共享 workerClient 仅关闭 1 次。
		cancelSrv()
		close(releaseA)

		select {
		case resA := <-resACh:
			if resA.err != nil || resA.status != http.StatusOK {
				t.Fatalf("in-flight A = %+v, want 200", resA)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("in-flight A did not drain while enqueue log blocked")
		}

		select {
		case err := <-serveErrCh:
			if err == nil || !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("runWithDeps err = %v, want bounded shutdown timeout (context.DeadlineExceeded)", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("runWithDeps hung waiting for blocked enqueue log (must exit within shutdownTimeout)")
		}
		if got := client.closeCount.Load(); got != 1 {
			t.Fatalf("workerClient.Close() call count = %d, want 1", got)
		}
		// Cleanup 放行 logBlock，确保 B 的请求协程在测试结束前干净回收。
		unblockLogOnce.Do(func() { close(logBlock) })
		select {
		case <-resBCh:
		case <-time.After(2 * time.Second):
			t.Fatal("request B did not exit after cleanup unblocked logger")
		}
	})

	t.Run("C1-02_真实slogJSONHandler阻塞共享Writer时的实际边界观测与恢复", func(t *testing.T) {
		rawLn, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen tcp: %v", err)
		}
		enteredA, releaseA := make(chan struct{}), make(chan struct{})
		bw := &blockingQueueLogWriter{
			entered: make(chan struct{}),
			release: make(chan struct{}),
		}
		t.Cleanup(bw.unblock)

		realLogger := slog.New(slog.NewJSONHandler(bw, nil))
		client := &orderTrackingWorkerClient{closeCh: make(chan struct{})}
		client.generateFn = func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
			close(enteredA)
			select {
			case <-releaseA:
				out := "a-ok"
				return &inferencev1.GenerateResponse{
					Model:        req.GetModel(),
					Message:      &inferencev1.Message{Role: "assistant", Content: &out},
					FinishReason: "stop",
				}, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}

		cfg := testGatewayConfig(rawLn.Addr().String())
		cfg.LocalMaxConcurrency = 1
		cfg.WorkerCapacity = 1
		cfg.LocalQueueCapacity = 2
		cfg.LocalMaxQueueWait = 5 * time.Second

		srvCtx, cancelSrv := context.WithCancel(context.Background())
		serveErrCh := make(chan error, 1)
		go func() {
			serveErrCh <- runWithDeps(
				srvCtx,
				cfg,
				func(string) (closableWorkerClient, error) { return client, nil },
				func(string, string) (net.Listener, error) { return rawLn, nil },
				realLogger,
				2*time.Second,
			)
		}()

		resACh := sendChatReq(rawLn.Addr().String(), cfg.APIKey, "A")
		select {
		case <-enteredA:
		case <-time.After(2 * time.Second):
			t.Fatal("A did not enter workerClient")
		}

		resBCh := sendChatReq(rawLn.Addr().String(), cfg.APIKey, "B")
		select {
		case <-bw.entered:
		case <-time.After(2 * time.Second):
			t.Fatal("real slog.JSONHandler did not reach blocking writer")
		}

		// 1. 明确验证真实 slog.JSONHandler 共享内部互斥锁：当底层 Writer 阻塞在入队日志上时，
		//    同一 Logger 的其他同步日志调用会被阻塞（属于既有同步 stderr I/O 边界，不掩盖、不夸大承诺）。
		otherLogDone := make(chan struct{})
		go func() {
			realLogger.Info("other shared log probe")
			close(otherLogDone)
		}()
		select {
		case <-otherLogDone:
			t.Fatal("expected real slog.JSONHandler mutex to block concurrent shared log while writer stalled")
		case <-time.After(80 * time.Millisecond):
		}

		// 2. 触发 SIGTERM：sched.Close() 在不依赖 logger 的 context.AfterFunc 中立即完成；
		//    待共享 Writer 恢复后，httpserver.Serve 进入排空，B 收到已写入的 503 service_shutting_down，A 排空 200。
		cancelSrv()
		bw.unblock()
		select {
		case <-otherLogDone:
		case <-time.After(2 * time.Second):
			t.Fatal("shared log probe did not resume after writer unblocked")
		}

		select {
		case resB := <-resBCh:
			if resB.err != nil || resB.status != http.StatusServiceUnavailable || !strings.Contains(resB.body, `"code":"service_shutting_down"`) {
				t.Fatalf("queued B after writer recovery = %+v, want 503 service_shutting_down", resB)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("queued B did not return 503 after writer recovery")
		}

		close(releaseA)
		select {
		case resA := <-resACh:
			if resA.err != nil || resA.status != http.StatusOK {
				t.Fatalf("in-flight A after writer recovery = %+v, want 200", resA)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("in-flight A did not return 200 after writer recovery")
		}

		select {
		case err := <-serveErrCh:
			if err != nil {
				t.Fatalf("runWithDeps returned error: %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("runWithDeps did not exit cleanly after writer recovery")
		}
		if got := client.closeCount.Load(); got != 1 {
			t.Fatalf("workerClient.Close() call count = %d, want 1", got)
		}
	})
}

type enqueueNotifyHandler struct {
	onQueued func()
	blockCh  <-chan struct{}
}

func (h *enqueueNotifyHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h *enqueueNotifyHandler) Handle(_ context.Context, r slog.Record) error {
	if r.Message == "gateway request queued" {
		if h.onQueued != nil {
			h.onQueued()
		}
		if h.blockCh != nil {
			<-h.blockCh
		}
	}
	return nil
}
func (h *enqueueNotifyHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *enqueueNotifyHandler) WithGroup(string) slog.Handler      { return h }

type blockingQueueLogWriter struct {
	entered chan struct{}
	release chan struct{}
	once    sync.Once
	relOnce sync.Once
}

func (w *blockingQueueLogWriter) Write(p []byte) (int, error) {
	if strings.Contains(string(p), `"gateway request queued"`) {
		w.once.Do(func() { close(w.entered) })
		<-w.release
	}
	return len(p), nil
}

func (w *blockingQueueLogWriter) unblock() {
	w.relOnce.Do(func() { close(w.release) })
}
