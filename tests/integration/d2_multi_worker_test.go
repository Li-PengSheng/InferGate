package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	inferencev1 "github.com/Li-PengSheng/InferGate/gen/inference/v1"
	"github.com/Li-PengSheng/InferGate/internal/config"
)

func waitForGatewayErrorCode(
	t *testing.T,
	client *http.Client,
	gwAddr, auth, reqBody string,
	wantStatus int,
	wantCode string,
	timeout time.Duration,
) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var lastStatus int
	var lastBody string
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		code, _, body, err := doChatRequest(t, ctx, client, gwAddr, auth, strings.NewReader(reqBody), false)
		cancel()
		lastStatus = code
		lastBody = string(body)
		if err == nil && code == wantStatus {
			var env struct {
				Error struct {
					Code string `json:"code"`
				} `json:"error"`
			}
			if json.Unmarshal(body, &env) == nil && env.Error.Code == wantCode {
				return
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("gateway did not return (%d, %q) within %v (last=%d %s)", wantStatus, wantCode, timeout, lastStatus, lastBody)
}

func TestD2MultiWorkerThreeProcessRoutingFailoverRecoveryAndRemoteIsolation(t *testing.T) {
	// D2 真实三进程 TCP 集成验收（1 Gateway + 2 真实 Mock Worker 进程 + 独立远程兼容池）：
	//   1. 双 Worker 启动后经连续两次健康探测自动开放接流；
	//   2. 并发 Unary 与并发 Stream 请求同时在 worker-a 与 worker-b 两进程真实执行（通过两侧 GetStatus.active_requests 实测核对）；
	//   3. 终止 worker-a -> Gateway 隔离 worker-a，worker-b 正常承接 Unary/Stream 与 FIFO 排队；
	//   4. 终止 worker-b（全部本地节点离线）-> 本地池快速返回 503 worker_unavailable，远程池仍独立返回 200；
	//   5. 在 worker-a 原地址以新 worker_id 重启进程 -> 连续两次探测后自动恢复接流（200）；
	//   6. SIGTERM 优雅退出且全部端口可重绑。
	addrs := reserveLoopbackAddrs(t, 5)
	gwAddr := addrs[0]
	wkAAdmin, wkAGRPC := addrs[1], addrs[2]
	wkBAdmin, wkBGRPC := addrs[3], addrs[4]

	var remoteHits atomic.Int32
	remoteSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		remoteHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"rem-1","object":"chat.completion","created":1700000000,"model":"remote-model","choices":[{"index":0,"message":{"role":"assistant","content":"remote-ok"},"finish_reason":"stop"}]}`))
	}))
	t.Cleanup(remoteSrv.Close)

	wkA := startProcess(t, "worker-a", workerBinPath, map[string]string{
		config.EnvWorkerID:             "proc-worker-a-v1",
		config.EnvWorkerAdminAddr:      wkAAdmin,
		config.EnvWorkerGRPCAddr:       wkAGRPC,
		config.EnvWorkerMaxConcurrency: "2",
		config.EnvWorkerMockDelay:      "300ms",
	})
	wkB := startProcess(t, "worker-b", workerBinPath, map[string]string{
		config.EnvWorkerID:             "proc-worker-b-v1",
		config.EnvWorkerAdminAddr:      wkBAdmin,
		config.EnvWorkerGRPCAddr:       wkBGRPC,
		config.EnvWorkerMaxConcurrency: "2",
		config.EnvWorkerMockDelay:      "300ms",
	})

	// 先确认双 Worker 的管理 HTTP 与 gRPC Health 均已 SERVING，再启动 Gateway，
	// 避免某个 Worker 晚于 Gateway 首轮探测几毫秒绑定端口而导致首轮探测滞后 1 秒。
	waitForHealthz(t, wkA, wkAAdmin, "worker", 5*time.Second)
	waitForHealthz(t, wkB, wkBAdmin, "worker", 5*time.Second)
	connA := dialWorkerGRPC(t, wkAGRPC)
	connB := dialWorkerGRPC(t, wkBGRPC)
	waitForGRPCHealth(t, wkA, connA, 5*time.Second)
	waitForGRPCHealth(t, wkB, connB, 5*time.Second)
	rpcA := inferencev1.NewInferenceServiceClient(connA)
	rpcB := inferencev1.NewInferenceServiceClient(connB)

	workersJSON := fmt.Sprintf(
		`[{"id":"worker-a","addr":%q,"capacity":2},{"id":"worker-b","addr":%q,"capacity":2}]`,
		wkAGRPC, wkBGRPC,
	)
	gwProc := startProcess(t, "gateway-d2", gatewayBinPath, map[string]string{
		config.EnvGatewayHTTPAddr:            gwAddr,
		config.EnvGatewayAPIKey:              testGatewayAPIKey,
		config.EnvGatewayWorkers:             workersJSON,
		config.EnvGatewayModelAlias:          "mock-chat",
		config.EnvGatewayUpstreamModel:       "mock",
		config.EnvGatewayLocalMaxConcurrency: "4",
		config.EnvGatewayLocalQueueCapacity:  "2",
		config.EnvGatewayLocalMaxQueueWait:   "3s",
		config.EnvGatewayRequestTimeout:      "8s",
		config.EnvGatewayRemoteBaseURL:       remoteSrv.URL,
		config.EnvGatewayRemoteAPIKey:        "synthetic-d2-remote-key",
		config.EnvGatewayRemoteModelAlias:    "remote-chat",
		config.EnvGatewayRemoteUpstreamModel: "remote-model",
	})
	waitForHealthz(t, gwProc, gwAddr, "gateway", 5*time.Second)

	httpClient := &http.Client{Timeout: 10 * time.Second}
	t.Cleanup(httpClient.CloseIdleConnections)
	auth := "Bearer " + testGatewayAPIKey

	// 等待 Gateway 完成连续两次健康探测并开放本地池。
	waitForGatewayLocalPoolReady(t, httpClient, gwAddr, "mock-chat", false, 6*time.Second)

	// 1. 并发 2 路 Unary，验证同时分布到 worker-a 与 worker-b 两进程（真实观察双方 active_requests >= 1）。
	observeBothWorkersActive := func(stream bool) {
		t.Helper()
		deadline := time.Now().Add(4 * time.Second)
		for time.Now().Before(deadline) {
			var (
				seenA atomic.Bool
				seenB atomic.Bool
				wg    sync.WaitGroup
			)
			stopPoll := make(chan struct{})
			pollDone := make(chan struct{})
			go func() {
				defer close(pollDone)
				for {
					select {
					case <-stopPoll:
						return
					default:
					}
					ctxA, cancelA := context.WithTimeout(context.Background(), 200*time.Millisecond)
					if st, err := rpcA.GetStatus(ctxA, &inferencev1.StatusRequest{}); err == nil && st.ActiveRequests > 0 {
						seenA.Store(true)
					}
					cancelA()
					ctxB, cancelB := context.WithTimeout(context.Background(), 200*time.Millisecond)
					if st, err := rpcB.GetStatus(ctxB, &inferencev1.StatusRequest{}); err == nil && st.ActiveRequests > 0 {
						seenB.Store(true)
					}
					cancelB()
					if seenA.Load() && seenB.Load() {
						return
					}
					time.Sleep(15 * time.Millisecond)
				}
			}()

			body := `{"model":"mock-chat","messages":[{"role":"user","content":"multi-node"}]}`
			if stream {
				body = `{"model":"mock-chat","messages":[{"role":"user","content":"multi-node"}],"stream":true}`
			}
			for i := 0; i < 2; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					code, _, respBody, err := doChatRequest(t, context.Background(), httpClient, gwAddr, auth, strings.NewReader(body), false)
					if err != nil || code != http.StatusOK {
						t.Errorf("concurrent req (stream=%v) = (%d, %v, %s), want 200", stream, code, err, string(respBody))
						return
					}
					if stream && !strings.Contains(string(respBody), "data: [DONE]") {
						t.Errorf("stream response missing [DONE]: %s", string(respBody))
					}
				}()
			}
			wg.Wait()
			close(stopPoll)
			<-pollDone
			if seenA.Load() && seenB.Load() {
				return
			}
			// 若两独立探测协程存在毫秒级错峰（仅一侧先完成第 2 次探测），在有界窗口内重试一轮观测。
			time.Sleep(50 * time.Millisecond)
		}
		t.Fatalf("expected both real workers active (stream=%v) within bounded window", stream)
	}

	observeBothWorkersActive(false)
	observeBothWorkersActive(true)

	// 2. 终止 worker-a，等待 Gateway 通过推理故障隔离或下一轮健康探测摘除 worker-a 后，
	// 验证 worker-b 继续承接全部 3 路并发请求（容量 2 + FIFO 队列 2 全部返回 200）。
	wkA.signalTerminate(t)
	if err := wkA.waitExit(t, 5*time.Second); err != nil {
		t.Fatalf("worker-a SIGTERM exit error: %v", err)
	}

	// 连续两次请求均成功返回 200 即证明 worker-a 已被隔离（当前仅 worker-b 接流）。
	isolateDeadline := time.Now().Add(4 * time.Second)
	consecOK := 0
	for time.Now().Before(isolateDeadline) && consecOK < 2 {
		code, _, _, err := doChatRequest(
			t,
			context.Background(),
			httpClient,
			gwAddr,
			auth,
			strings.NewReader(`{"model":"mock-chat","messages":[{"role":"user","content":"probe-b"}]}`),
			false,
		)
		if err == nil && code == http.StatusOK {
			consecOK++
		} else {
			consecOK = 0
			time.Sleep(50 * time.Millisecond)
		}
	}
	if consecOK < 2 {
		t.Fatal("gateway did not isolate terminated worker-a within timeout")
	}
	var (
		wgB          sync.WaitGroup
		successCount atomic.Int32
	)
	for i := 0; i < 3; i++ {
		wgB.Add(1)
		go func() {
			defer wgB.Done()
			code, _, respBody, err := doChatRequest(
				t,
				context.Background(),
				httpClient,
				gwAddr,
				auth,
				strings.NewReader(`{"model":"mock-chat","messages":[{"role":"user","content":"failover-b"}]}`),
				false,
			)
			if err == nil && code == http.StatusOK && strings.Contains(string(respBody), "failover-b") {
				successCount.Add(1)
			} else {
				t.Errorf("failover req on worker-b = (%d, %v, %s), want 200", code, err, string(respBody))
			}
		}()
	}
	wgB.Wait()
	if successCount.Load() != 3 {
		t.Fatalf("worker-b failover + queue successCount = %d, want 3", successCount.Load())
	}

	// 3. 终止 worker-b（全部本地节点离线）：本地池快速返回 503 worker_unavailable，远程池独立返回 200。
	wkB.signalTerminate(t)
	if err := wkB.waitExit(t, 5*time.Second); err != nil {
		t.Fatalf("worker-b SIGTERM exit error: %v", err)
	}
	waitForGatewayErrorCode(
		t,
		httpClient,
		gwAddr,
		auth,
		`{"model":"mock-chat","messages":[{"role":"user","content":"all-down"}]}`,
		http.StatusServiceUnavailable,
		"worker_unavailable",
		4*time.Second,
	)

	remCode, _, remBody, remErr := doChatRequest(
		t,
		context.Background(),
		httpClient,
		gwAddr,
		auth,
		strings.NewReader(`{"model":"remote-chat","messages":[{"role":"user","content":"remote-still-up"}]}`),
		false,
	)
	if remErr != nil || remCode != http.StatusOK || !strings.Contains(string(remBody), "remote-ok") {
		t.Fatalf("remote pool while all workers offline = (%d, %v, %s), want 200 remote-ok", remCode, remErr, string(remBody))
	}
	if remoteHits.Load() < 1 {
		t.Fatal("expected remote pool request to reach remote server")
	}

	// 4. 在 worker-a 原地址以新 worker_id 重启进程 -> 经连续两次健康探测自动恢复接流。
	wkARestarted := startProcess(t, "worker-a-restarted", workerBinPath, map[string]string{
		config.EnvWorkerID:             "proc-worker-a-v2",
		config.EnvWorkerAdminAddr:      wkAAdmin,
		config.EnvWorkerGRPCAddr:       wkAGRPC,
		config.EnvWorkerMaxConcurrency: "2",
		config.EnvWorkerMockDelay:      "50ms",
	})
	waitForHealthz(t, wkARestarted, wkAAdmin, "worker", 5*time.Second)
	waitForGatewayLocalPoolReady(t, httpClient, gwAddr, "mock-chat", false, 6*time.Second)

	recCode, _, recBody, recErr := doChatRequest(
		t,
		context.Background(),
		httpClient,
		gwAddr,
		auth,
		strings.NewReader(`{"model":"mock-chat","messages":[{"role":"user","content":"recovered-a"}]}`),
		false,
	)
	if recErr != nil || recCode != http.StatusOK || !strings.Contains(string(recBody), "recovered-a") {
		t.Fatalf("recovered unary = (%d, %v, %s), want 200 recovered-a", recCode, recErr, string(recBody))
	}

	// 5. 优雅停机并核对端口释放。
	gwProc.signalTerminate(t)
	if err := gwProc.waitExit(t, 5*time.Second); err != nil {
		t.Fatalf("gateway SIGTERM exit error: %v", err)
	}
	wkARestarted.signalTerminate(t)
	if err := wkARestarted.waitExit(t, 5*time.Second); err != nil {
		t.Fatalf("worker-a-restarted SIGTERM exit error: %v", err)
	}
	assertPortReusable(t, gwAddr)
	assertPortReusable(t, wkAGRPC)
}
