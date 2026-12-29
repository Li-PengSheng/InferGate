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
	// 触发条件：本地容量=1、队列容量=2；请求 A 正在执行 Worker RPC，请求 B 已进入等待队列，
	// 此时向 runWithDeps 发送停机取消信号（等价于 SIGTERM）。
	// 可观察结果：
	//   1. 调度器立即关闭，等待中的请求 B 不再傻等队列超时，立刻收到 HTTP 503 service_shutting_down；
	//   2. 已派发的请求 A 在排空窗口内不受 sched.Close() 干扰，放行后正常返回 HTTP 200；
	//   3. runWithDeps 正常退出且共享 workerClient 仅在排空后关闭恰好 1 次。
	rawLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen tcp: %v", err)
	}
	enteredA := make(chan struct{})
	releaseA := make(chan struct{})
	queuedB := make(chan struct{})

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

	// 通过日志拦截器确定性观测 B 入队事件，避免使用 sleep。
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

	type respRes struct {
		status int
		body   string
		err    error
	}
	sendReq := func(content string) <-chan respRes {
		ch := make(chan respRes, 1)
		go func() {
			hc := &http.Client{Timeout: 5 * time.Second}
			defer hc.CloseIdleConnections()
			req, err := http.NewRequest(http.MethodPost, "http://"+rawLn.Addr().String()+"/v1/chat/completions",
				strings.NewReader(`{"model":"mock-chat","messages":[{"role":"user","content":"`+content+`"}]}`))
			if err != nil {
				ch <- respRes{err: err}
				return
			}
			req.Header.Set("Authorization", "Bearer "+cfg.APIKey)
			resp, err := hc.Do(req)
			if err != nil {
				ch <- respRes{err: err}
				return
			}
			raw, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			ch <- respRes{status: resp.StatusCode, body: string(raw)}
		}()
		return ch
	}

	resACh := sendReq("in-flight-A")
	select {
	case <-enteredA:
	case r := <-resACh:
		t.Fatalf("request A exited prematurely: %+v", r)
	case <-time.After(2 * time.Second):
		t.Fatal("request A did not enter workerClient")
	}

	resBCh := sendReq("queued-B")
	select {
	case <-queuedB:
	case r := <-resBCh:
		t.Fatalf("request B exited before queueing: %+v", r)
	case <-time.After(2 * time.Second):
		t.Fatal("request B did not enter scheduler queue")
	}

	// 触发停机：B 必须立刻收到 503 service_shutting_down，而不是等到 5s 队列超时。
	cancelSrv()
	select {
	case resB := <-resBCh:
		if resB.err != nil || resB.status != http.StatusServiceUnavailable || !strings.Contains(resB.body, `"code":"service_shutting_down"`) {
			t.Fatalf("queued B on shutdown = %+v, want 503 service_shutting_down", resB)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("queued B did not fail fast on shutdown")
	}

	// 放行在途 A：必须成功排空返回 200。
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

func TestRunWithDepsBlockedEnqueueLogNeverBlocksShutdownOrDrain(t *testing.T) {
	// C1-02 网关装配回归：即使入队日志输出被慢/堵塞接收端卡住，
	// 调度器仍不受阻塞，SIGTERM 能立即以 503 唤醒排队等待者并优雅排空在途请求。
	rawLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen tcp: %v", err)
	}
	enteredA := make(chan struct{})
	releaseA := make(chan struct{})
	queuedB := make(chan struct{})
	logBlock := make(chan struct{})
	var unblockLogOnce sync.Once
	unblockLog := func() { unblockLogOnce.Do(func() { close(logBlock) }) }
	defer unblockLog()

	client := &orderTrackingWorkerClient{closeCh: make(chan struct{})}
	client.generateFn = func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
		close(enteredA)
		select {
		case <-releaseA:
			out := "drained-under-blocked-log"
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
			3*time.Second,
		)
	}()

	type respRes struct {
		status int
		body   string
		err    error
	}
	sendReq := func(content string) <-chan respRes {
		ch := make(chan respRes, 1)
		go func() {
			hc := &http.Client{Timeout: 5 * time.Second}
			defer hc.CloseIdleConnections()
			req, err := http.NewRequest(http.MethodPost, "http://"+rawLn.Addr().String()+"/v1/chat/completions",
				strings.NewReader(`{"model":"mock-chat","messages":[{"role":"user","content":"`+content+`"}]}`))
			if err != nil {
				ch <- respRes{err: err}
				return
			}
			req.Header.Set("Authorization", "Bearer "+cfg.APIKey)
			resp, err := hc.Do(req)
			if err != nil {
				ch <- respRes{err: err}
				return
			}
			raw, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			ch <- respRes{status: resp.StatusCode, body: string(raw)}
		}()
		return ch
	}

	resA := sendReq("inflight")
	select {
	case <-enteredA:
	case <-time.After(2 * time.Second):
		t.Fatal("A did not enter workerClient")
	}

	resB := sendReq("queued")
	select {
	case <-queuedB:
	case <-time.After(2 * time.Second):
		t.Fatal("enqueue log handler not entered")
	}

	// 日志协程此刻正阻塞在 logBlock 上；触发停机后 B 仍须立即返回 503 且 A 正常排空返回 200。
	cancelSrv()
	select {
	case rb := <-resB:
		if rb.err != nil || rb.status != http.StatusServiceUnavailable || !strings.Contains(rb.body, `"code":"service_shutting_down"`) {
			t.Fatalf("queued B under blocked log = %+v, want 503 service_shutting_down", rb)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("queued B blocked on stalled enqueue log during shutdown")
	}

	close(releaseA)
	select {
	case ra := <-resA:
		if ra.err != nil || ra.status != http.StatusOK {
			t.Fatalf("in-flight A under blocked log = %+v, want 200", ra)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("in-flight A did not drain under blocked log")
	}

	// 放行受阻日志，验证 runWithDeps 完整退出且共享 workerClient 仅关闭 1 次。
	unblockLog()
	select {
	case err := <-serveErrCh:
		if err != nil {
			t.Fatalf("runWithDeps returned error: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("runWithDeps did not exit after unblocking logger")
	}
	if got := client.closeCount.Load(); got != 1 {
		t.Fatalf("workerClient.Close() call count = %d, want 1", got)
	}
}
