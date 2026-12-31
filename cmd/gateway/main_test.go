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
	"sync/atomic"
	"testing"
	"time"

	inferencev1 "github.com/Li-PengSheng/InferGate/gen/inference/v1"
	"github.com/Li-PengSheng/InferGate/internal/config"
	"github.com/Li-PengSheng/InferGate/internal/gateway"
	"github.com/Li-PengSheng/InferGate/internal/observability"
	"github.com/Li-PengSheng/InferGate/internal/scheduler"
	"github.com/Li-PengSheng/InferGate/internal/workerclient"
	"github.com/Li-PengSheng/InferGate/internal/workerregistry"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func stubTracing(t *testing.T, fn func(context.Context, observability.TracingConfig) (func(context.Context) error, error)) {
	t.Helper()
	orig := initTracing
	initTracing = fn
	t.Cleanup(func() { initTracing = orig })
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
		DiscoveryMode:       config.DiscoveryModeStatic,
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
	statusCount      atomic.Int32
	probedCh         chan struct{}
}

func (c *orderTrackingWorkerClient) CheckHealth(context.Context) (healthpb.HealthCheckResponse_ServingStatus, error) {
	return healthpb.HealthCheckResponse_SERVING, nil
}

func (c *orderTrackingWorkerClient) GetStatus(context.Context) (*inferencev1.StatusResponse, error) {
	// 第 3 次探测开始时，前两次探测已返回并同步完成了调度器的 UpdateInstanceHealth(Available: true)。
	if c.statusCount.Add(1) == 3 && c.probedCh != nil {
		close(c.probedCh)
	}
	return &inferencev1.StatusResponse{
		WorkerId:              "fake-worker-1",
		MaxConcurrency:        4,
		AcceptingRequests:     true,
		StatusSampledAtUnixMs: time.Now().UnixMilli(),
	}, nil
}

func (c *orderTrackingWorkerClient) waitReady(t *testing.T) {
	t.Helper()
	select {
	case <-c.probedCh:
	case <-time.After(2 * time.Second):
		t.Fatal("worker client did not complete initial health probes")
	}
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
		closeCh:  make(chan struct{}),
		probedCh: make(chan struct{}),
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
	var tracingShutdowns atomic.Int32
	var shutdownAfterListenerClose, shutdownAfterClientClose atomic.Bool
	stubTracing(t, func(context.Context, observability.TracingConfig) (func(context.Context) error, error) {
		return func(context.Context) error {
			tracingShutdowns.Add(1)
			select {
			case <-ln.closedCh:
				shutdownAfterListenerClose.Store(true)
			default:
			}
			shutdownAfterClientClose.Store(client.closeCount.Load() > 0)
			return nil
		}, nil
	})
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
			workerclient.WithProbeInterval(5*time.Millisecond),
		)
	}()
	client.waitReady(t)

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
	if got := tracingShutdowns.Load(); got != 1 {
		t.Fatalf("tracing shutdown count = %d, want exactly 1", got)
	}
	if !shutdownAfterListenerClose.Load() || !shutdownAfterClientClose.Load() {
		t.Fatalf("tracing shutdown must follow listener close (%v) and worker client close (%v)",
			shutdownAfterListenerClose.Load(), shutdownAfterClientClose.Load())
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
	client := &orderTrackingWorkerClient{closeCh: make(chan struct{}), probedCh: make(chan struct{})}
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
			workerclient.WithProbeInterval(5*time.Millisecond),
		)
	}()
	client.waitReady(t)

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
	// 触发条件：本地容量=1、队列容量=1；请求 A 进入在途执行后，并发发送 B1/B2，
	// 其中恰有一条立即返回 429 queue_full（确定性证明另一条已占位在等待队列中，无需入队日志或 sleep）；
	// 随后发送停机取消信号（等价 SIGTERM）。
	// 可观察结果：
	//   1. 队列中存活等待者立即收到 HTTP 503 service_shutting_down（不等待 5s 队列超时）；
	//   2. 放行在途请求 A 后在排空窗口内完成并返回 HTTP 200；
	//   3. runWithDeps 正常返回 nil 且共享 workerClient 仅关闭 1 次。
	rawLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen tcp: %v", err)
	}
	enteredA, releaseA := make(chan struct{}), make(chan struct{})
	client := &orderTrackingWorkerClient{closeCh: make(chan struct{}), probedCh: make(chan struct{})}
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
	cfg.LocalQueueCapacity = 1
	cfg.LocalMaxQueueWait = 5 * time.Second

	srvCtx, cancelSrv := context.WithCancel(context.Background())
	serveErrCh := make(chan error, 1)
	go func() {
		serveErrCh <- runWithDeps(
			srvCtx,
			cfg,
			func(string) (closableWorkerClient, error) { return client, nil },
			func(string, string) (net.Listener, error) { return rawLn, nil },
			discardLogger(),
			3*time.Second,
			workerclient.WithProbeInterval(5*time.Millisecond),
		)
	}()
	client.waitReady(t)

	type chatRespRes struct {
		status int
		body   string
		err    error
	}
	sendChatReq := func(content string) <-chan chatRespRes {
		ch := make(chan chatRespRes, 1)
		go func() {
			hc := &http.Client{Timeout: 5 * time.Second}
			defer hc.CloseIdleConnections()
			req, err := http.NewRequest(http.MethodPost, "http://"+rawLn.Addr().String()+"/v1/chat/completions",
				strings.NewReader(`{"model":"mock-chat","messages":[{"role":"user","content":"`+content+`"}]}`))
			if err != nil {
				ch <- chatRespRes{err: err}
				return
			}
			req.Header.Set("Authorization", "Bearer "+cfg.APIKey)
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

	resACh := sendChatReq("in-flight-A")
	select {
	case <-enteredA:
	case r := <-resACh:
		t.Fatalf("request A exited prematurely: %+v", r)
	case <-time.After(2 * time.Second):
		t.Fatal("request A did not enter workerClient")
	}

	// QueueCapacity=1：并发发出 B1/B2，率先返回 429 queue_full 者确定性证明另一条已进入队列槽位。
	chB1 := sendChatReq("queued-B1")
	chB2 := sendChatReq("queued-B2")
	var survivorCh <-chan chatRespRes
	select {
	case r1 := <-chB1:
		if r1.err != nil || r1.status != http.StatusTooManyRequests || !strings.Contains(r1.body, `"code":"queue_full"`) {
			t.Fatalf("expected one 429 queue_full probe, got B1=%+v", r1)
		}
		survivorCh = chB2
	case r2 := <-chB2:
		if r2.err != nil || r2.status != http.StatusTooManyRequests || !strings.Contains(r2.body, `"code":"queue_full"`) {
			t.Fatalf("expected one 429 queue_full probe, got B2=%+v", r2)
		}
		survivorCh = chB1
	case <-time.After(2 * time.Second):
		t.Fatal("neither B1 nor B2 returned 429 queue_full")
	}

	cancelSrv()
	select {
	case resQ := <-survivorCh:
		if resQ.err != nil || resQ.status != http.StatusServiceUnavailable || !strings.Contains(resQ.body, `"code":"service_shutting_down"`) {
			t.Fatalf("queued survivor on shutdown = %+v, want 503 service_shutting_down", resQ)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("queued survivor did not fail fast on shutdown")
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
}

func TestRunWithDepsBoundedRegistryCloseWhenLeaseOutlivesHTTPForce(t *testing.T) {
	// P1-02 Gateway 路径：Handler 忽略请求取消并继续持有 Lease 时，HTTP 强停返回后 Registry.Close
	// 仍须在有限预算内强制回收连接，并通过 runWithDeps 返回可识别的 ErrCloseTimeout。
	rawLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen tcp: %v", err)
	}
	entered := make(chan struct{})
	release := make(chan struct{})
	var enteredOnce atomic.Bool
	var releaseClosed atomic.Bool
	closeRelease := func() {
		if releaseClosed.CompareAndSwap(false, true) {
			close(release)
		}
	}
	client := &orderTrackingWorkerClient{closeCh: make(chan struct{}), probedCh: make(chan struct{})}
	client.generateFn = func(context.Context, *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
		if enteredOnce.CompareAndSwap(false, true) {
			close(entered)
		}
		<-release // 故意忽略请求上下文，模拟强停后仍持有 Lease 的执行中 Handler。
		out := "late-ok"
		return &inferencev1.GenerateResponse{
			Model:        "mock-chat",
			Message:      &inferencev1.Message{Role: "assistant", Content: &out},
			FinishReason: "stop",
		}, nil
	}

	cfg := testGatewayConfig(rawLn.Addr().String())
	srvCtx, cancelSrv := context.WithCancel(context.Background())
	serveErrCh := make(chan error, 1)
	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		serveErrCh <- runWithDeps(
			srvCtx,
			cfg,
			func(string) (closableWorkerClient, error) { return client, nil },
			func(string, string) (net.Listener, error) { return rawLn, nil },
			discardLogger(),
			80*time.Millisecond,
			workerclient.WithProbeInterval(5*time.Millisecond),
		)
	}()
	requestFinished := make(chan struct{})
	t.Cleanup(func() {
		cancelSrv()
		closeRelease()
		_ = rawLn.Close()
		select {
		case <-serveDone:
		case <-time.After(5 * time.Second):
		}
		select {
		case <-requestFinished:
		case <-time.After(2 * time.Second):
		}
	})
	client.waitReady(t)

	go func() {
		defer close(requestFinished)
		httpClient := &http.Client{Timeout: 10 * time.Second}
		defer httpClient.CloseIdleConnections()
		req, err := http.NewRequest(http.MethodPost, "http://"+rawLn.Addr().String()+"/v1/chat/completions",
			strings.NewReader(`{"model":"mock-chat","messages":[{"role":"user","content":"force-close"}]}`))
		if err != nil {
			return
		}
		req.Header.Set("Authorization", "Bearer "+cfg.APIKey)
		resp, err := httpClient.Do(req)
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
		}
	}()

	select {
	case <-entered:
	case <-serveDone:
		t.Fatalf("runWithDeps exited before request entered Generate: %v", <-serveErrCh)
	case <-time.After(2 * time.Second):
		t.Fatal("request did not enter Generate")
	}
	cancelSrv()

	var serveErr error
	select {
	case serveErr = <-serveErrCh:
	case <-time.After(5 * time.Second):
		t.Fatal("runWithDeps did not return within bounded shutdown window")
	}
	if !errors.Is(serveErr, workerregistry.ErrCloseTimeout) {
		t.Fatalf("runWithDeps() err = %v, want ErrCloseTimeout", serveErr)
	}
	if got := client.closeCount.Load(); got != 1 {
		t.Fatalf("workerClient.Close() count = %d, want 1 after forced reclaim", got)
	}

	// 放行仍持有 Lease 的 Handler，验证清理后无阻塞退出。
	closeRelease()
	select {
	case <-requestFinished:
	case <-time.After(2 * time.Second):
		t.Fatal("HTTP handler did not finish after release")
	}
}

func TestRunWithDepsMultiWorkerPartialInitCleanupAndResolverNoFallback(t *testing.T) {
	// P1-03 / D2-T03：直接在生产装配路径 runWithDeps 与 workerregistry.Registry 上验证：
	//   1. 第一条连接创建成功、第二条创建失败时，第一条必须关闭恰好一次；
	//   2. 未知实例 ID 在 workerregistry.Registry.Resolve 中绝不回退默认 Worker；
	//   3. 双实例正常启动、按实例复用客户端并在停机后全部关闭恰好一次。
	t.Run("部分初始化失败立即关闭已建连接恰好一次", func(t *testing.T) {
		clientA := &orderTrackingWorkerClient{closeCh: make(chan struct{})}
		cfg := testGatewayConfig("127.0.0.1:18080")
		cfg.Workers = []config.WorkerInstanceConfig{
			{ID: "worker-a", Addr: "127.0.0.1:50051", Capacity: 2},
			{ID: "worker-b", Addr: "127.0.0.1:50052", Capacity: 2},
		}
		wantErr := errors.New("dial worker-b failed")

		err := runWithDeps(
			context.Background(),
			cfg,
			func(target string) (closableWorkerClient, error) {
				if target == "127.0.0.1:50051" {
					return clientA, nil
				}
				return nil, wantErr
			},
			func(string, string) (net.Listener, error) {
				t.Fatal("listen must not be called when worker client init fails")
				return nil, nil
			},
			discardLogger(),
			time.Second,
		)
		if !errors.Is(err, wantErr) {
			t.Fatalf("runWithDeps() err = %v, want %v", err, wantErr)
		}
		if got := clientA.closeCount.Load(); got != 1 {
			t.Fatalf("clientA.Close() count = %d, want 1", got)
		}
	})

	t.Run("workerregistry resolver 未知 ID 不回退默认 Worker", func(t *testing.T) {
		clientA := &orderTrackingWorkerClient{}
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
			t.Fatalf("scheduler.New() error = %v", err)
		}
		t.Cleanup(func() { _ = sched.Close() })
		resolver, err := workerregistry.New(workerregistry.Config{
			Scheduler: sched,
			NewClient: func(string) (workerregistry.Client, error) { return clientA, nil },
		})
		if err != nil {
			t.Fatalf("workerregistry.New() error = %v", err)
		}
		t.Cleanup(func() {
			closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = resolver.Close(closeCtx)
		})
		if err := resolver.Reconcile([]workerregistry.Instance{{ID: "worker-a", Addr: "127.0.0.1:50051", Capacity: 1}}); err != nil {
			t.Fatalf("Reconcile error = %v", err)
		}
		if u, s, ok := resolver.Resolve("worker-a"); !ok || u != clientA || s != clientA {
			t.Fatalf("Resolve(worker-a) = (%v, %v, %v), want clientA", u, s, ok)
		}
		if u, s, ok := resolver.Resolve("unknown-worker"); ok || u != nil || s != nil {
			t.Fatalf("Resolve(unknown-worker) = (%v, %v, %v), must not fallback", u, s, ok)
		}
	})

	t.Run("多实例正常初始化、复用与停机各关闭恰好一次", func(t *testing.T) {
		rawLn, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen tcp: %v", err)
		}
		clientA := &orderTrackingWorkerClient{closeCh: make(chan struct{}), probedCh: make(chan struct{})}
		clientB := &orderTrackingWorkerClient{closeCh: make(chan struct{}), probedCh: make(chan struct{})}

		var dialCount atomic.Int32
		cfg := testGatewayConfig(rawLn.Addr().String())
		cfg.Workers = []config.WorkerInstanceConfig{
			{ID: "worker-a", Addr: "127.0.0.1:50051", Capacity: 2},
			{ID: "worker-b", Addr: "127.0.0.1:50052", Capacity: 2},
		}

		srvCtx, cancelSrv := context.WithCancel(context.Background())
		serveErrCh := make(chan error, 1)
		go func() {
			serveErrCh <- runWithDeps(
				srvCtx,
				cfg,
				func(target string) (closableWorkerClient, error) {
					dialCount.Add(1)
					if target == "127.0.0.1:50051" {
						return clientA, nil
					}
					return clientB, nil
				},
				func(string, string) (net.Listener, error) { return rawLn, nil },
				discardLogger(),
				2*time.Second,
				workerclient.WithProbeInterval(5*time.Millisecond),
			)
		}()

		clientA.waitReady(t)
		clientB.waitReady(t)

		if dialCount.Load() != 2 {
			t.Fatalf("dialCount = %d, want exactly 2 (one per static instance)", dialCount.Load())
		}

		cancelSrv()
		select {
		case err := <-serveErrCh:
			if err != nil {
				t.Fatalf("runWithDeps() shutdown err = %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("runWithDeps() did not exit on cancel")
		}

		if clientA.closeCount.Load() != 1 || clientB.closeCount.Load() != 1 {
			t.Fatalf("closeCounts = (%d, %d), want (1, 1)", clientA.closeCount.Load(), clientB.closeCount.Load())
		}
	})
}

func kubernetesTestGatewayConfig(addr string) config.GatewayConfig {
	cfg := testGatewayConfig(addr)
	cfg.DiscoveryMode = config.DiscoveryModeKubernetes
	cfg.Kubernetes = &config.KubernetesDiscoveryConfig{
		Namespace: "infergate",
		Service:   "mock-llm-worker",
		PortName:  "grpc",
	}
	cfg.Workers = nil
	// 故意保留静态默认地址，断言 kubernetes 模式绝不回退为静态 Worker。
	cfg.WorkerAddr = "static-should-not-be-used:50051"
	return cfg
}

type fakeWorkerDiscovery struct {
	startFn     func(context.Context) error
	client      *orderTrackingWorkerClient
	startCount  atomic.Int32
	stopCount   atomic.Int32
	closeAtStop atomic.Int32
}

func (d *fakeWorkerDiscovery) Start(ctx context.Context) error {
	d.startCount.Add(1)
	if d.startFn != nil {
		return d.startFn(ctx)
	}
	return nil
}

func (d *fakeWorkerDiscovery) Stop() {
	if d.client != nil {
		d.closeAtStop.Store(d.client.closeCount.Load())
	}
	d.stopCount.Add(1)
}

func TestEffectiveWorkersKubernetesModeIgnoresStaticFallback(t *testing.T) {
	cfg := kubernetesTestGatewayConfig("127.0.0.1:18080")
	cfg.Workers = []config.WorkerInstanceConfig{{ID: "static-x", Addr: "127.0.0.1:50051", Capacity: 2}}
	if got := effectiveWorkers(cfg); len(got) != 0 {
		t.Fatalf("effectiveWorkers(kubernetes) = %+v, want no static instance", got)
	}
}

func TestRunWithDepsKubernetesDiscoveryRegistersInstanceAndStopsBeforeClose(t *testing.T) {
	rawLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen tcp: %v", err)
	}
	client := &orderTrackingWorkerClient{closeCh: make(chan struct{}), probedCh: make(chan struct{})}
	oldDiscovery := newWorkerDiscovery
	var disc *fakeWorkerDiscovery
	newWorkerDiscovery = func(_ config.GatewayConfig, registry *workerregistry.Registry, _ *slog.Logger) (workerDiscovery, error) {
		disc = &fakeWorkerDiscovery{
			client: client,
			startFn: func(context.Context) error {
				return registry.Reconcile([]workerregistry.Instance{{ID: "pod-uid-1", Addr: "127.0.0.1:51001", Capacity: 2}})
			},
		}
		return disc, nil
	}
	defer func() { newWorkerDiscovery = oldDiscovery }()

	cfg := kubernetesTestGatewayConfig(rawLn.Addr().String())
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
			workerclient.WithProbeInterval(5*time.Millisecond),
		)
	}()
	client.waitReady(t)
	if disc == nil || disc.startCount.Load() != 1 {
		t.Fatalf("discovery Start count = %v, want 1", disc)
	}

	httpClient := &http.Client{Timeout: 5 * time.Second}
	defer httpClient.CloseIdleConnections()
	req, err := http.NewRequest(http.MethodPost, "http://"+rawLn.Addr().String()+"/v1/chat/completions",
		strings.NewReader(`{"model":"mock-chat","messages":[{"role":"user","content":"discovered"}]}`))
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+cfg.APIKey)
	resp, err := httpClient.Do(req)
	if err != nil {
		t.Fatalf("request through discovered instance failed: %v", err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}

	cancelSrv()
	select {
	case err := <-serveErrCh:
		if err != nil {
			t.Fatalf("runWithDeps() error = %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("runWithDeps did not exit")
	}
	if got := disc.stopCount.Load(); got != 1 {
		t.Fatalf("discovery Stop count = %d, want 1", got)
	}
	if got := disc.closeAtStop.Load(); got != 0 {
		t.Fatalf("worker client closed %d time(s) before discovery Stop, want 0", got)
	}
	if got := client.closeCount.Load(); got != 1 {
		t.Fatalf("worker client close count = %d, want 1", got)
	}
}

func TestRunWithDepsKubernetesDiscoveryStartFailureClosesListener(t *testing.T) {
	raw, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen tcp: %v", err)
	}
	ln := &closeNotifyListener{Listener: raw, closedCh: make(chan struct{})}
	oldDiscovery := newWorkerDiscovery
	var disc *fakeWorkerDiscovery
	newWorkerDiscovery = func(_ config.GatewayConfig, _ *workerregistry.Registry, _ *slog.Logger) (workerDiscovery, error) {
		disc = &fakeWorkerDiscovery{startFn: func(context.Context) error {
			return errors.New("simulated cache sync timeout")
		}}
		return disc, nil
	}
	defer func() { newWorkerDiscovery = oldDiscovery }()

	cfg := kubernetesTestGatewayConfig(ln.Addr().String())
	err = runWithDeps(
		context.Background(),
		cfg,
		func(string) (closableWorkerClient, error) { return &orderTrackingWorkerClient{}, nil },
		func(string, string) (net.Listener, error) { return ln, nil },
		discardLogger(),
		time.Second,
	)
	if err == nil || !strings.Contains(err.Error(), "start kubernetes worker discovery") || !strings.Contains(err.Error(), "simulated cache sync timeout") {
		t.Fatalf("runWithDeps() error = %v, want start discovery error", err)
	}
	select {
	case <-ln.closedCh:
	default:
		t.Fatal("HTTP listener was not closed after discovery start failure")
	}
	if disc == nil || disc.startCount.Load() != 1 || disc.stopCount.Load() != 1 {
		t.Fatalf("discovery lifecycle = %+v, want Start once and Stop once", disc)
	}
}

func TestRunWithDepsTracingInitFailureSkipsAllResources(t *testing.T) {
	// 触发条件：Tracing 初始化失败。
	// 可观察结果：在创建 ClientConn、探测/发现任务与绑定任何 Listener 之前返回错误。
	wantErr := errors.New("simulated tracing init failure")
	var listenCalls, clientCalls, discoveryCalls atomic.Int32

	origDiscovery := newWorkerDiscovery
	t.Cleanup(func() { newWorkerDiscovery = origDiscovery })
	stubTracing(t, func(context.Context, observability.TracingConfig) (func(context.Context) error, error) {
		return nil, wantErr
	})
	newWorkerDiscovery = func(config.GatewayConfig, *workerregistry.Registry, *slog.Logger) (workerDiscovery, error) {
		discoveryCalls.Add(1)
		return &fakeWorkerDiscovery{}, nil
	}

	cfg := kubernetesTestGatewayConfig("127.0.0.1:18080")
	err := runWithDeps(
		context.Background(),
		cfg,
		func(string) (closableWorkerClient, error) {
			clientCalls.Add(1)
			return &orderTrackingWorkerClient{}, nil
		},
		func(string, string) (net.Listener, error) {
			listenCalls.Add(1)
			return nil, errors.New("listen must not be called after tracing init failure")
		},
		discardLogger(),
		time.Second,
	)
	if !errors.Is(err, wantErr) || !strings.Contains(err.Error(), "init gateway tracing") {
		t.Fatalf("runWithDeps() err = %v, want wrapped tracing init failure", err)
	}
	if listenCalls.Load() != 0 || clientCalls.Load() != 0 || discoveryCalls.Load() != 0 {
		t.Fatalf("resources started after tracing failure: listen=%d client=%d discovery=%d",
			listenCalls.Load(), clientCalls.Load(), discoveryCalls.Load())
	}
}

func TestRunWithDepsTracingPrecedesClientCreationAndShutsDownOnFailure(t *testing.T) {
	// 触发条件：Tracing 初始化成功后，后续 ClientConn 创建失败。
	// 可观察结果：Tracing 早于 ClientConn 创建，且失败退出时 Tracing shutdown 恰好调用一次。
	var tracingReady, clientSawTracing atomic.Bool
	var shutdownCalls atomic.Int32
	wantErr := errors.New("simulated client factory failure")

	stubTracing(t, func(context.Context, observability.TracingConfig) (func(context.Context) error, error) {
		tracingReady.Store(true)
		return func(context.Context) error {
			shutdownCalls.Add(1)
			return nil
		}, nil
	})

	err := runWithDeps(
		context.Background(),
		testGatewayConfig("127.0.0.1:18080"),
		func(string) (closableWorkerClient, error) {
			clientSawTracing.Store(tracingReady.Load())
			return nil, wantErr
		},
		func(string, string) (net.Listener, error) {
			t.Fatal("listen must not be called when client creation fails")
			return nil, nil
		},
		discardLogger(),
		time.Second,
	)
	if !errors.Is(err, wantErr) {
		t.Fatalf("runWithDeps() err = %v, want %v", err, wantErr)
	}
	if !clientSawTracing.Load() {
		t.Fatal("Worker ClientConn created before tracing initialization")
	}
	if got := shutdownCalls.Load(); got != 1 {
		t.Fatalf("tracing shutdown count = %d, want exactly 1", got)
	}
}

func TestRunWithDepsTracingShutdownOnPProfListenFailureClosesSiblings(t *testing.T) {
	// 触发条件：HTTP 与 admin Listener 已绑定，pprof Listener 绑定失败。
	// 可观察结果：已绑定 Listener 与已建 Worker ClientConn 全部关闭，且 Tracing shutdown 恰好调用一次。
	wantErr := errors.New("simulated pprof bind failure")
	var listenCalls atomic.Int32
	var listeners []*closeNotifyListener
	client := &orderTrackingWorkerClient{closeCh: make(chan struct{})}
	var shutdownCalls atomic.Int32

	stubTracing(t, func(context.Context, observability.TracingConfig) (func(context.Context) error, error) {
		return func(context.Context) error {
			shutdownCalls.Add(1)
			return nil
		}, nil
	})

	cfg := testGatewayConfig("127.0.0.1:18080")
	cfg.AdminAddr = "127.0.0.1:18081"
	cfg.PProf = config.PProfConfig{Enabled: true, Addr: "127.0.0.1:6060"}
	err := runWithDeps(
		context.Background(),
		cfg,
		func(string) (closableWorkerClient, error) { return client, nil },
		func(_, _ string) (net.Listener, error) {
			if listenCalls.Add(1) == 3 {
				return nil, wantErr
			}
			raw, listenErr := net.Listen("tcp", "127.0.0.1:0")
			if listenErr != nil {
				t.Fatalf("listen tcp: %v", listenErr)
			}
			l := &closeNotifyListener{Listener: raw, closedCh: make(chan struct{})}
			listeners = append(listeners, l)
			t.Cleanup(func() { _ = l.Close() })
			return l, nil
		},
		discardLogger(),
		time.Second,
	)
	if !errors.Is(err, wantErr) || !strings.Contains(err.Error(), "listen gateway pprof http") {
		t.Fatalf("runWithDeps() err = %v, want wrapped pprof listen failure", err)
	}
	if len(listeners) != 2 {
		t.Fatalf("bound listeners = %d, want 2 before pprof failure", len(listeners))
	}
	for i, l := range listeners {
		select {
		case <-l.closedCh:
		default:
			t.Fatalf("listener %d was not closed after pprof bind failure", i)
		}
	}
	if got := client.closeCount.Load(); got != 1 {
		t.Fatalf("workerClient.Close() count = %d, want 1", got)
	}
	if got := shutdownCalls.Load(); got != 1 {
		t.Fatalf("tracing shutdown count = %d, want exactly 1", got)
	}
}
