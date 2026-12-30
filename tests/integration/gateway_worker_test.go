package integration

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	inferencev1 "github.com/Li-PengSheng/InferGate/gen/inference/v1"
	"github.com/Li-PengSheng/InferGate/internal/config"
	"github.com/Li-PengSheng/InferGate/internal/gateway"
	"github.com/Li-PengSheng/InferGate/internal/grpcserver"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

type dualProcessCluster struct {
	gwProc          *managedProcess
	wkProc          *managedProcess
	gwAddr          string
	workerAdminAddr string
	workerGRPCAddr  string
	workerRPC       inferencev1.InferenceServiceClient
	workerHealth    healthpb.HealthClient
	httpClient      *http.Client
}

// startDualProcessCluster 编译启动真实的 Gateway 与 Worker 双二进制进程并等待两侧健康就绪。
func startDualProcessCluster(
	t *testing.T,
	gwOverrides map[string]string,
	wkOverrides map[string]string,
) *dualProcessCluster {
	t.Helper()

	addrs := reserveLoopbackAddrs(t, 3)
	gwAddr, wkAdminAddr, wkGRPCAddr := addrs[0], addrs[1], addrs[2]

	wkEnv := map[string]string{
		config.EnvWorkerAdminAddr:      wkAdminAddr,
		config.EnvWorkerGRPCAddr:       wkGRPCAddr,
		config.EnvWorkerMaxConcurrency: "4",
		config.EnvWorkerMockDelay:      "20ms",
	}
	for k, v := range wkOverrides {
		wkEnv[k] = v
	}
	wkProc := startProcess(t, "worker", workerBinPath, wkEnv)

	gwEnv := map[string]string{
		config.EnvGatewayHTTPAddr:      gwAddr,
		config.EnvGatewayAPIKey:        testGatewayAPIKey,
		config.EnvGatewayWorkerAddr:    wkGRPCAddr,
		config.EnvGatewayMaxHandlers:   "16",
		config.EnvGatewayModelAlias:    "mock-chat",
		config.EnvGatewayUpstreamModel: "mock",
	}
	for k, v := range gwOverrides {
		gwEnv[k] = v
	}
	gwProc := startProcess(t, "gateway", gatewayBinPath, gwEnv)

	waitForHealthz(t, wkProc, wkAdminAddr, "worker", 5*time.Second)
	waitForHealthz(t, gwProc, gwAddr, "gateway", 5*time.Second)

	conn := dialWorkerGRPC(t, wkGRPCAddr)
	waitForGRPCHealth(t, wkProc, conn, 5*time.Second)

	httpClient := &http.Client{
		Timeout: 10 * time.Second,
	}
	t.Cleanup(func() {
		httpClient.CloseIdleConnections()
	})

	// D2 引入连续两次健康探测（默认每秒一次）后才开放接流：
	// /healthz 200 仅代表进程存活，此处通过有界黑盒请求等待本地池完成初始就绪，不使用固定 sleep 或调试端点。
	modelAlias := gwEnv[config.EnvGatewayModelAlias]
	isOllama := wkEnv[config.EnvWorkerBackend] == "ollama"
	waitForGatewayLocalPoolReady(t, httpClient, gwAddr, modelAlias, isOllama, 6*time.Second)

	return &dualProcessCluster{
		gwProc:          gwProc,
		wkProc:          wkProc,
		gwAddr:          gwAddr,
		workerAdminAddr: wkAdminAddr,
		workerGRPCAddr:  wkGRPCAddr,
		workerRPC:       inferencev1.NewInferenceServiceClient(conn),
		workerHealth:    healthpb.NewHealthClient(conn),
		httpClient:      httpClient,
	}
}

// waitForGatewayLocalPoolReady 通过真实业务请求有界轮询直到 Gateway 本地池完成连续两次健康探测并开始接流：
//   - 未就绪时 Gateway 调度器返回 503 worker_unavailable；
//   - 就绪后请求经调度器路由至 Worker，并被 Worker 准入前语义校验立即返回 400（Mock 缺 user 消息；Ollama 含不支持的 tools），
//     既不触发 mock_delay 也不触达上游 Ollama HTTP，零副作用且无需任何生产调试端点或固定 sleep。
func waitForGatewayLocalPoolReady(t *testing.T, client *http.Client, gwAddr, modelAlias string, isOllama bool, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	probeBody := `{"model":"` + modelAlias + `","messages":[{"role":"system","content":"ready-check"}],"max_tokens":1}`
	if isOllama {
		probeBody = `{"model":"` + modelAlias + `","messages":[{"role":"user","content":"ready-check"}],"tools":[{"type":"function","function":{"name":"ready_probe"}}],"max_tokens":1}`
	}
	var lastStatus int
	var lastBody string
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		code, _, body, err := doChatRequest(t, ctx, client, gwAddr, "Bearer "+testGatewayAPIKey, strings.NewReader(probeBody), false)
		cancel()
		if err == nil && code != http.StatusServiceUnavailable {
			return
		}
		lastStatus = code
		lastBody = string(body)
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("gateway local pool %q did not become ready within %v (last status=%d body=%s)", modelAlias, timeout, lastStatus, lastBody)
}

func doChatRequest(
	t *testing.T,
	ctx context.Context,
	client *http.Client,
	gwAddr string,
	authHeader string,
	body io.Reader,
	chunked bool,
) (int, http.Header, []byte, error) {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+gwAddr+"/v1/chat/completions", body)
	if err != nil {
		return 0, nil, nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if authHeader != "" {
		req.Header.Set("Authorization", authHeader)
	}
	if chunked {
		req.ContentLength = -1
	}

	resp, err := client.Do(req)
	if err != nil {
		return 0, nil, nil, err
	}
	defer resp.Body.Close()

	raw, readErr := io.ReadAll(resp.Body)
	if readErr != nil {
		return resp.StatusCode, resp.Header, nil, readErr
	}
	return resp.StatusCode, resp.Header, raw, nil
}

func assertErrorEnvelope(t *testing.T, body []byte, wantCode string) gateway.ErrorResponse {
	t.Helper()
	var env gateway.ErrorResponse
	if err := json.Unmarshal(body, &env); err != nil {
		t.Fatalf("unmarshal error envelope %q: %v", string(body), err)
	}
	if env.Error.Message == "" || env.Error.Type == "" || env.Error.Code == "" {
		t.Fatalf("error envelope missing fields: %+v", env)
	}
	if wantCode != "" && env.Error.Code != wantCode {
		t.Fatalf("error code = %q, want %q (body=%s)", env.Error.Code, wantCode, string(body))
	}
	return env
}

func TestGatewayWorkerEndToEndSuccessAndHTTPValidation(t *testing.T) {
	// 覆盖场景 1-9：
	//   1. 真实 HTTP -> Gin -> gRPC -> Worker Mock 成功链路；
	//   2. 中文、换行、Tab、引号、反斜杠、Emoji 原样往返；
	//   3. 显式空字符串 "" 保留；
	//   4. 响应返回对外模型别名 mock-chat（非上游 mock）；
	//   5. Mock 不伪造 usage（JSON 省略 usage）；
	//   6. 非法参数（含 stream=null、非流式带 stream_options、max_tokens=null、未知字段）返回 400；
	//   7. 鉴权失败返回 401；
	//   8. 未知模型别名返回 404；
	//   9. 声明 Content-Length 及 chunked 超限请求体返回 413。
	c := startDualProcessCluster(t, nil, map[string]string{
		config.EnvWorkerMockDelay: "0s",
	})
	auth := "Bearer " + testGatewayAPIKey

	t.Run("中文与特殊字符原样返回且使用别名并省略usage", func(t *testing.T) {
		rawText := "  中文第一行\nCRLF第二行\r\n\t\"引号\"与\\反斜杠与🚀  "
		reqBytes, err := json.Marshal(map[string]any{
			"model": "mock-chat",
			"messages": []any{
				map[string]any{"role": "system", "content": "sys"},
				map[string]any{"role": "user", "content": rawText},
			},
			"max_tokens": 128,
		})
		if err != nil {
			t.Fatalf("marshal request: %v", err)
		}

		statusCode, hdr, body, err := doChatRequest(t, context.Background(), c.httpClient, c.gwAddr, auth, bytes.NewReader(reqBytes), false)
		if err != nil {
			t.Fatalf("POST /v1/chat/completions failed: %v", err)
		}
		if statusCode != http.StatusOK {
			t.Fatalf("status = %d, want 200 (body=%s)", statusCode, string(body))
		}
		if hdr.Get(gateway.HeaderRequestID) == "" {
			t.Fatal("missing X-Request-ID header")
		}

		var m map[string]any
		if err := json.Unmarshal(body, &m); err != nil {
			t.Fatalf("unmarshal response: %v", err)
		}
		if m["model"] != "mock-chat" {
			t.Fatalf("response model = %v, want alias mock-chat", m["model"])
		}
		if _, hasUsage := m["usage"]; hasUsage {
			t.Fatalf("mock response must omit usage, got: %s", string(body))
		}
		choices := m["choices"].([]any)
		choice := choices[0].(map[string]any)
		if choice["finish_reason"] != "stop" {
			t.Fatalf("finish_reason = %v, want stop", choice["finish_reason"])
		}
		msg := choice["message"].(map[string]any)
		if msg["content"] != rawText {
			t.Fatalf("content = %q, want %q", msg["content"], rawText)
		}
	})

	t.Run("显式空字符串原样保留", func(t *testing.T) {
		payload := `{"model":"mock-chat","messages":[{"role":"user","content":""}]}`
		statusCode, _, body, err := doChatRequest(t, context.Background(), c.httpClient, c.gwAddr, auth, strings.NewReader(payload), false)
		if err != nil {
			t.Fatalf("request failed: %v", err)
		}
		if statusCode != http.StatusOK {
			t.Fatalf("status = %d, want 200 (body=%s)", statusCode, string(body))
		}
		var m map[string]any
		if err := json.Unmarshal(body, &m); err != nil {
			t.Fatalf("unmarshal response: %v", err)
		}
		msg := m["choices"].([]any)[0].(map[string]any)["message"].(map[string]any)
		if val, ok := msg["content"]; !ok || val != "" {
			t.Fatalf("content = %#v (ok=%v), want empty string", val, ok)
		}
	})

	t.Run("400 无效参数与非法流式选项", func(t *testing.T) {
		cases := []string{
			`{"model":"mock-chat","messages":[{"role":"user","content":"hi"}],"stream":null}`,
			`{"model":"mock-chat","messages":[{"role":"user","content":"hi"}],"stream":false,"stream_options":{"include_usage":true}}`,
			`{"model":"mock-chat","messages":[{"role":"user","content":"hi"}],"max_tokens":null}`,
			`{"model":"mock-chat","messages":[{"role":"user","content":"hi"}],"unknown_field":1}`,
			`{"model":"mock-chat","messages":[]}`,
		}
		for _, payload := range cases {
			statusCode, hdr, body, err := doChatRequest(t, context.Background(), c.httpClient, c.gwAddr, auth, strings.NewReader(payload), false)
			if err != nil {
				t.Fatalf("request failed: %v", err)
			}
			if statusCode != http.StatusBadRequest {
				t.Fatalf("payload %s -> status %d, want 400 (body=%s)", payload, statusCode, string(body))
			}
			if hdr.Get(gateway.HeaderRequestID) == "" {
				t.Fatal("400 response missing X-Request-ID")
			}
			assertErrorEnvelope(t, body, "")
		}
	})

	t.Run("401 鉴权失败", func(t *testing.T) {
		payload := `{"model":"mock-chat","messages":[{"role":"user","content":"hi"}]}`
		statusCode, hdr, body, err := doChatRequest(t, context.Background(), c.httpClient, c.gwAddr, "Bearer wrong-key", strings.NewReader(payload), false)
		if err != nil {
			t.Fatalf("request failed: %v", err)
		}
		if statusCode != http.StatusUnauthorized {
			t.Fatalf("status = %d, want 401 (body=%s)", statusCode, string(body))
		}
		if hdr.Get(gateway.HeaderRequestID) == "" {
			t.Fatal("401 response missing X-Request-ID")
		}
		assertErrorEnvelope(t, body, "invalid_api_key")
	})

	t.Run("404 未知模型别名", func(t *testing.T) {
		payload := `{"model":"mock","messages":[{"role":"user","content":"hi"}]}`
		statusCode, hdr, body, err := doChatRequest(t, context.Background(), c.httpClient, c.gwAddr, auth, strings.NewReader(payload), false)
		if err != nil {
			t.Fatalf("request failed: %v", err)
		}
		if statusCode != http.StatusNotFound {
			t.Fatalf("status = %d, want 404 (body=%s)", statusCode, string(body))
		}
		if hdr.Get(gateway.HeaderRequestID) == "" {
			t.Fatal("404 response missing X-Request-ID")
		}
		assertErrorEnvelope(t, body, "model_not_found")
	})

	t.Run("413 请求体超限（Content-Length 与 chunked）", func(t *testing.T) {
		prefix := `{"model":"mock-chat","messages":[{"role":"user","content":"`
		suffix := `"}]}`
		oversized := prefix + strings.Repeat("x", int(gateway.MaxRequestBodyBytes)) + suffix

		statusCode, hdr, body, err := doChatRequest(t, context.Background(), c.httpClient, c.gwAddr, auth, strings.NewReader(oversized), false)
		if err != nil {
			t.Fatalf("known-length oversized request failed: %v", err)
		}
		if statusCode != http.StatusRequestEntityTooLarge {
			t.Fatalf("known-length status = %d, want 413", statusCode)
		}
		if hdr.Get(gateway.HeaderRequestID) == "" {
			t.Fatal("413 response missing X-Request-ID")
		}
		assertErrorEnvelope(t, body, "request_too_large")

		// chunked 传输编码（无 Content-Length）同样必须触发 413。
		statusCode, hdr, body, err = doChatRequest(t, context.Background(), c.httpClient, c.gwAddr, auth, io.NopCloser(strings.NewReader(oversized)), true)
		if err != nil {
			t.Fatalf("chunked oversized request failed: %v", err)
		}
		if statusCode != http.StatusRequestEntityTooLarge {
			t.Fatalf("chunked status = %d, want 413 (body=%s)", statusCode, string(body))
		}
		if hdr.Get(gateway.HeaderRequestID) == "" {
			t.Fatal("chunked 413 response missing X-Request-ID")
		}
		assertErrorEnvelope(t, body, "request_too_large")
	})

	waitForActiveRequests(t, c.workerRPC, 0, 3*time.Second)
}

func TestGatewayWorkerOverloadTwoDistinct429AndHealth(t *testing.T) {
	// 覆盖场景 10、13、16：
	//   - 子测试 1（Worker 满载 429）：Gateway MaxHandlers=8 > Worker MaxConcurrency=2，
	//     通过 GetStatus 确认 Worker active_requests==2 且 accepting_requests==true、gRPC Health 为 SERVING、
	//     两侧 /healthz 均 200，同时第 3 个 HTTP 请求立即返回 429 (capacity_full)。
	//   - 子测试 2（Gateway 入口满载 429）：Worker MaxConcurrency=4 > Gateway MaxHandlers=1，
	//     通过 GetStatus 确认 1 个请求进入 Worker 后，第 2 个请求立即返回 429 (max_handlers_reached)
	//     且 Worker active_requests 保持 1（未到达 Worker）。
	auth := "Bearer " + testGatewayAPIKey
	payload := `{"model":"mock-chat","messages":[{"role":"user","content":"load"}]}`

	t.Run("Worker 满载返回 429 capacity_full 且健康检查保持正常", func(t *testing.T) {
		c := startDualProcessCluster(
			t,
			map[string]string{
				config.EnvGatewayMaxHandlers:    "8",
				config.EnvGatewayRequestTimeout: "5s",
			},
			map[string]string{
				config.EnvWorkerMaxConcurrency: "2",
				config.EnvWorkerMockDelay:      "600ms",
			},
		)

		var wg sync.WaitGroup
		inFlightStatuses := make(chan int, 2)
		for i := 0; i < 2; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				code, _, _, err := doChatRequest(t, context.Background(), c.httpClient, c.gwAddr, auth, strings.NewReader(payload), false)
				if err != nil {
					t.Errorf("in-flight request failed: %v", err)
					return
				}
				inFlightStatuses <- code
			}()
		}

		// 用有界 GetStatus 轮询确认 Worker 真实满载，不靠固定 sleep 猜测。
		st := waitForActiveRequests(t, c.workerRPC, 2, 3*time.Second)
		if !st.AcceptingRequests {
			t.Fatal("saturated worker must keep accepting_requests=true")
		}

		// 场景 16：Worker 满载时，标准 gRPC Health 与两侧 HTTP /healthz 均保持健康。
		hCtx, cancelH := context.WithTimeout(context.Background(), time.Second)
		hResp, err := c.workerHealth.Check(hCtx, &healthpb.HealthCheckRequest{Service: grpcserver.InferenceServiceName})
		cancelH()
		if err != nil || hResp.Status != healthpb.HealthCheckResponse_SERVING {
			t.Fatalf("gRPC health when saturated = (%v, %v), want SERVING", hResp, err)
		}
		assertHealthzOK(t, c.workerAdminAddr, "worker")
		assertHealthzOK(t, c.gwAddr, "gateway")

		// 第 3 个请求必须立即由 Worker 拒绝并映射为 HTTP 429 capacity_full。
		code, hdr, body, err := doChatRequest(t, context.Background(), c.httpClient, c.gwAddr, auth, strings.NewReader(payload), false)
		if err != nil {
			t.Fatalf("overflow request failed: %v", err)
		}
		if code != http.StatusTooManyRequests {
			t.Fatalf("overflow status = %d, want 429 (body=%s)", code, string(body))
		}
		if hdr.Get(gateway.HeaderRequestID) == "" {
			t.Fatal("429 response missing X-Request-ID")
		}
		assertErrorEnvelope(t, body, "capacity_full")

		wg.Wait()
		close(inFlightStatuses)
		for s := range inFlightStatuses {
			if s != http.StatusOK {
				t.Fatalf("in-flight request status = %d, want 200", s)
			}
		}
		waitForActiveRequests(t, c.workerRPC, 0, 3*time.Second)
	})

	t.Run("Gateway 入口 Handler 满载返回 429 max_handlers_reached", func(t *testing.T) {
		c := startDualProcessCluster(
			t,
			map[string]string{
				config.EnvGatewayMaxHandlers:    "1",
				config.EnvGatewayRequestTimeout: "5s",
			},
			map[string]string{
				config.EnvWorkerMaxConcurrency: "4",
				config.EnvWorkerMockDelay:      "600ms",
			},
		)

		firstDone := make(chan int, 1)
		go func() {
			code, _, _, err := doChatRequest(t, context.Background(), c.httpClient, c.gwAddr, auth, strings.NewReader(payload), false)
			if err != nil {
				t.Errorf("first request failed: %v", err)
				firstDone <- 0
				return
			}
			firstDone <- code
		}()

		// 确认第 1 个请求已进入 Worker（即必然占用 Gateway 唯一入口 Handler 名额）。
		waitForActiveRequests(t, c.workerRPC, 1, 3*time.Second)

		// 第 2 个请求在 Gateway 入口即被拒绝为 429 max_handlers_reached，不进入 Worker。
		code, hdr, body, err := doChatRequest(t, context.Background(), c.httpClient, c.gwAddr, auth, strings.NewReader(payload), false)
		if err != nil {
			t.Fatalf("second request failed: %v", err)
		}
		if code != http.StatusTooManyRequests {
			t.Fatalf("second request status = %d, want 429 (body=%s)", code, string(body))
		}
		if hdr.Get(gateway.HeaderRequestID) == "" {
			t.Fatal("429 response missing X-Request-ID")
		}
		assertErrorEnvelope(t, body, "max_handlers_reached")

		// 核对 Worker active_requests 未受第 2 个请求影响。
		stCtx, cancelSt := context.WithTimeout(context.Background(), time.Second)
		st, err := c.workerRPC.GetStatus(stCtx, &inferencev1.StatusRequest{})
		cancelSt()
		if err != nil {
			t.Fatalf("GetStatus failed: %v", err)
		}
		if st.ActiveRequests != 1 {
			t.Fatalf("worker active_requests = %d, want 1 (gateway-rejected request must not hit worker)", st.ActiveRequests)
		}

		// /healthz 不受 Gateway 入口满载影响。
		assertHealthzOK(t, c.gwAddr, "gateway")

		if s := <-firstDone; s != http.StatusOK {
			t.Fatalf("first request status = %d, want 200", s)
		}
		waitForActiveRequests(t, c.workerRPC, 0, 3*time.Second)
	})
}

func TestGatewayWorkerTimeoutCancelOfflineAndLifecycle(t *testing.T) {
	// 覆盖场景 11、12、14、15、17、18：
	//   11. Worker 初始离线时 Gateway 仍正常启动，/healthz 200，业务请求返回 503；
	//   12 & 15. Worker 时延超过 Gateway 总超时返回 504，且 Worker active_requests 最终归零；
	//   14. HTTP 客户端中途取消后，Worker active_requests 最终归零；
	//   17. Worker 退出后 Gateway 仍保持存活（/healthz 200，业务请求返回 503）；
	//   18. Gateway 收到 SIGTERM 后退出码为 0，关闭连接并释放端口。
	auth := "Bearer " + testGatewayAPIKey
	payload := `{"model":"mock-chat","messages":[{"role":"user","content":"lifecycle"}]}`

	t.Run("Worker 初始离线 Gateway 正常启动且业务返回 503", func(t *testing.T) {
		addrs := reserveLoopbackAddrs(t, 2)
		gwAddr, offlineWorkerAddr := addrs[0], addrs[1]

		gwProc := startProcess(t, "gateway-offline-worker", gatewayBinPath, map[string]string{
			config.EnvGatewayHTTPAddr:   gwAddr,
			config.EnvGatewayAPIKey:     testGatewayAPIKey,
			config.EnvGatewayWorkerAddr: offlineWorkerAddr,
		})
		waitForHealthz(t, gwProc, gwAddr, "gateway", 5*time.Second)

		client := &http.Client{Timeout: 5 * time.Second}
		t.Cleanup(func() { client.CloseIdleConnections() })

		code, hdr, body, err := doChatRequest(t, context.Background(), client, gwAddr, auth, strings.NewReader(payload), false)
		if err != nil {
			t.Fatalf("request to gateway with offline worker failed: %v", err)
		}
		if code != http.StatusServiceUnavailable {
			t.Fatalf("status = %d, want 503 (body=%s)", code, string(body))
		}
		if hdr.Get(gateway.HeaderRequestID) == "" {
			t.Fatal("503 response missing X-Request-ID")
		}
		assertErrorEnvelope(t, body, "worker_unavailable")

		gwProc.signalTerminate(t)
		if err := gwProc.waitExit(t, 5*time.Second); err != nil {
			t.Fatalf("gateway SIGTERM exit error: %v", err)
		}
		assertPortReusable(t, gwAddr)
	})

	t.Run("Worker 延迟超过 Gateway 总超时返回 504 且 Worker 容量归零", func(t *testing.T) {
		c := startDualProcessCluster(
			t,
			map[string]string{
				config.EnvGatewayRequestTimeout: "200ms",
			},
			map[string]string{
				config.EnvWorkerMockDelay: "3s",
			},
		)

		code, hdr, body, err := doChatRequest(t, context.Background(), c.httpClient, c.gwAddr, auth, strings.NewReader(payload), false)
		if err != nil {
			t.Fatalf("timeout request failed at transport layer: %v", err)
		}
		if code != http.StatusGatewayTimeout {
			t.Fatalf("status = %d, want 504 (body=%s)", code, string(body))
		}
		if hdr.Get(gateway.HeaderRequestID) == "" {
			t.Fatal("504 response missing X-Request-ID")
		}
		assertErrorEnvelope(t, body, "request_timeout")

		// 超时触发的 RPC 取消必须传递到 Worker 并使 active_requests 归零。
		waitForActiveRequests(t, c.workerRPC, 0, 3*time.Second)
	})

	t.Run("Unary 与 Stream 客户端中途取消后 Worker 容量迅速归零且 Worker 退出不影响 Gateway 存活与 SIGTERM 释放端口", func(t *testing.T) {
		c := startDualProcessCluster(
			t,
			map[string]string{
				config.EnvGatewayRequestTimeout: "10s",
			},
			map[string]string{
				config.EnvWorkerMockDelay: "5s",
			},
		)

		// 1) Stream 首帧后客户端中途断开，验证 Worker 远早于 5s MockDelay 即释放名额（从原独立流式取消集群合并，零断言损失）。
		streamCtx, cancelStream := context.WithCancel(context.Background())
		defer cancelStream()
		streamPayload := `{"model":"mock-chat","messages":[{"role":"user","content":"第一段第二段第三段第四段第五段第六段第七段第八段"}],"stream":true}`
		streamResp, err := doOpenStreamRequest(t, streamCtx, c.httpClient, c.gwAddr, streamPayload)
		if err != nil {
			t.Fatalf("open stream failed: %v", err)
		}
		defer func() {
			_ = streamResp.Body.Close()
		}()
		if streamResp.StatusCode != http.StatusOK {
			t.Fatalf("stream status = %d, want 200", streamResp.StatusCode)
		}
		streamReader := bufio.NewReader(streamResp.Body)
		if _, err := readNextSSEEvent(streamReader); err != nil {
			t.Fatalf("read first event before cancel: %v", err)
		}
		waitForActiveRequests(t, c.workerRPC, 1, 2*time.Second)

		startStreamCancel := time.Now()
		cancelStream()
		_ = streamResp.Body.Close()
		waitForActiveRequests(t, c.workerRPC, 0, 2*time.Second)
		if elapsed := time.Since(startStreamCancel); elapsed >= 2*time.Second {
			t.Fatalf("worker took %v to reclaim slot after mid-stream client disconnect", elapsed)
		}

		// 2) Unary 客户端中途取消，验证取消穿透 Gateway -> gRPC -> Worker 执行器并回收名额。
		reqCtx, cancelReq := context.WithCancel(context.Background())
		errCh := make(chan error, 1)
		go func() {
			_, _, _, err := doChatRequest(t, reqCtx, c.httpClient, c.gwAddr, auth, strings.NewReader(payload), false)
			errCh <- err
		}()

		// 确认请求确实进入 Worker 执行器后再由客户端断开。
		waitForActiveRequests(t, c.workerRPC, 1, 3*time.Second)
		cancelReq()

		select {
		case err := <-errCh:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("canceled HTTP request err = %v, want context.Canceled", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("canceled HTTP client did not return promptly")
		}

		// 验证客户端取消已穿透 Gateway -> gRPC -> Worker 执行器并回收全部名额。
		waitForActiveRequests(t, c.workerRPC, 0, 3*time.Second)

		// 场景 17：停止 Worker 后，Gateway 仍存活且后续推理返回 503。
		c.wkProc.signalTerminate(t)
		if err := c.wkProc.waitExit(t, 5*time.Second); err != nil {
			t.Fatalf("worker SIGTERM exit error: %v", err)
		}
		assertPortReusable(t, c.workerAdminAddr)
		assertPortReusable(t, c.workerGRPCAddr)

		assertHealthzOK(t, c.gwAddr, "gateway")
		code, _, body, err := doChatRequest(t, context.Background(), c.httpClient, c.gwAddr, auth, strings.NewReader(payload), false)
		if err != nil {
			t.Fatalf("request after worker exit failed: %v", err)
		}
		if code != http.StatusServiceUnavailable {
			t.Fatalf("status after worker exit = %d, want 503 (body=%s)", code, string(body))
		}
		assertErrorEnvelope(t, body, "worker_unavailable")

		// 场景 18：向 Gateway 发送 SIGTERM，正常退出码 0 且端口立即释放。
		c.gwProc.signalTerminate(t)
		if err := c.gwProc.waitExit(t, 5*time.Second); err != nil {
			t.Fatalf("gateway SIGTERM exit error: %v", err)
		}
		assertPortReusable(t, c.gwAddr)
	})
}
