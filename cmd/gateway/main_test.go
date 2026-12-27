package main

import (
	"context"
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
)

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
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
	entered     chan struct{}
	release     chan struct{}
	closed      atomic.Bool
	closedEarly atomic.Bool
	closeCh     chan struct{}
}

func (c *orderTrackingWorkerClient) Generate(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
	close(c.entered)
	select {
	case <-c.release:
		if c.closed.Load() {
			c.closedEarly.Store(true)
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

func (c *orderTrackingWorkerClient) Close() error {
	if c.closed.CompareAndSwap(false, true) {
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

func TestServeGatewayDrainsInFlightBeforeClosingWorkerClient(t *testing.T) {
	// 触发条件：在途推理请求阻塞在 Worker RPC 时触发停机取消。
	// 可观察结果：
	//   1. HTTP Listener 先关闭以停止接收新连接；
	//   2. 排空期间共享 workerClient 尚未被关闭；
	//   3. 放行在途请求后客户端正常收到 HTTP 200；
	//   4. serveGateway 返回时 workerClient 才完成关闭。
	rawLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen tcp: %v", err)
	}
	ln := &closeNotifyListener{
		Listener: rawLn,
		closedCh: make(chan struct{}),
	}

	client := &orderTrackingWorkerClient{
		entered: make(chan struct{}),
		release: make(chan struct{}),
		closeCh: make(chan struct{}),
	}

	cfg := config.GatewayConfig{
		HTTPAddr:         rawLn.Addr().String(),
		MaxHandlers:      4,
		APIKey:           "synthetic-shutdown-key",
		WorkerAddr:       "127.0.0.1:50051",
		ModelAlias:       "mock-chat",
		UpstreamModel:    "mock",
		DefaultMaxTokens: 512,
		MaxOutputTokens:  4096,
		RequestTimeout:   5 * time.Second,
	}

	srvCtx, cancelSrv := context.WithCancel(context.Background())
	serveErrCh := make(chan error, 1)
	go func() {
		serveErrCh <- serveGateway(srvCtx, cfg, client, ln, discardLogger(), 3*time.Second)
	}()

	type respResult struct {
		status int
		err    error
	}
	respCh := make(chan respResult, 1)
	go func() {
		httpClient := &http.Client{Timeout: 5 * time.Second}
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
	case <-client.entered:
	case res := <-respCh:
		t.Fatalf("client returned prematurely before entering RPC: %+v", res)
	case err := <-serveErrCh:
		t.Fatalf("serveGateway exited prematurely: %v", err)
	case <-time.After(2 * time.Second):
		t.Fatal("in-flight request did not reach workerClient")
	}

	// 触发停机并等待 HTTP Listener 关闭确认进入 Shutdown 排空阶段。
	cancelSrv()
	select {
	case <-ln.closedCh:
	case err := <-serveErrCh:
		t.Fatalf("serveGateway exited before listener close signal: %v", err)
	case <-time.After(2 * time.Second):
		t.Fatal("listener was not closed after shutdown signal")
	}

	// 关键断言：在途请求尚未结束前，共享 ClientConn 绝对不能被提前关闭。
	if client.closed.Load() {
		t.Fatal("workerClient.Close() was called while in-flight HTTP request was still draining")
	}

	close(client.release)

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
			t.Fatalf("serveGateway returned unexpected error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("serveGateway did not exit after drain")
	}

	if client.closedEarly.Load() {
		t.Fatal("workerClient was closed before in-flight RPC finished")
	}
	select {
	case <-client.closeCh:
	default:
		t.Fatal("workerClient.Close() was not called after serveGateway returned")
	}
}
