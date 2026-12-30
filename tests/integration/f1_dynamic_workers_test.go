package integration

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	inferencev1 "github.com/Li-PengSheng/InferGate/gen/inference/v1"
	"github.com/Li-PengSheng/InferGate/internal/config"
	"github.com/Li-PengSheng/InferGate/internal/gateway"
	"github.com/Li-PengSheng/InferGate/internal/scheduler"
	"github.com/Li-PengSheng/InferGate/internal/workerclient"
	"github.com/Li-PengSheng/InferGate/internal/workerregistry"
)

func waitForSchedulerInstance(t *testing.T, sched *scheduler.Scheduler, id string, available bool, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		snap, ok := sched.InstanceSnapshot(id)
		if ok == available {
			// 预算 1 秒内可用的实例必须真的 Available；仅检查存在性时也可被调用方单独断言字段。
			if !available || snap.Available {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("instance %s availability=%v not reached (exists=%v available=%v) within %v", id, available, ok, snap.Available, timeout)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestF1DynamicWorkerLifecycleRealGRPCTCP(t *testing.T) {
	// 真实 gRPC TCP 动态生命周期验收：
	//   1. 初始只协调 Worker A，经真实 gRPC 推理确认 A 接流；
	//   2. 运行期 Reconcile 新增 Worker B，两个 Worker 同时真实执行请求；
	//   3. 请求在 A 上尚未完成时 Reconcile 删除 A，在途请求仍成功，新请求只由 B 承接；
	//   4. 删除 A 后终止 A 进程，后续请求仍全部成功。
	addrs := reserveLoopbackAddrs(t, 4)
	wkAAdmin, wkAGRPC := addrs[0], addrs[1]
	wkBAdmin, wkBGRPC := addrs[2], addrs[3]

	wkA := startProcess(t, "worker-f1-a", workerBinPath, map[string]string{
		config.EnvWorkerID:             "proc-worker-f1-a",
		config.EnvWorkerBackend:        "mock",
		config.EnvWorkerAdminAddr:      wkAAdmin,
		config.EnvWorkerGRPCAddr:       wkAGRPC,
		config.EnvWorkerMaxConcurrency: "1",
		config.EnvWorkerMockDelay:      "800ms",
	})
	wkB := startProcess(t, "worker-f1-b", workerBinPath, map[string]string{
		config.EnvWorkerID:             "proc-worker-f1-b",
		config.EnvWorkerBackend:        "mock",
		config.EnvWorkerAdminAddr:      wkBAdmin,
		config.EnvWorkerGRPCAddr:       wkBGRPC,
		config.EnvWorkerMaxConcurrency: "1",
		config.EnvWorkerMockDelay:      "800ms",
	})
	waitForHealthz(t, wkA, wkAAdmin, "worker", 5*time.Second)
	waitForHealthz(t, wkB, wkBAdmin, "worker", 5*time.Second)
	connA := dialWorkerGRPC(t, wkAGRPC)
	connB := dialWorkerGRPC(t, wkBGRPC)
	waitForGRPCHealth(t, wkA, connA, 5*time.Second)
	waitForGRPCHealth(t, wkB, connB, 5*time.Second)
	rpcA := inferencev1.NewInferenceServiceClient(connA)
	rpcB := inferencev1.NewInferenceServiceClient(connB)

	sched, err := scheduler.New(scheduler.Config{
		Pools: []scheduler.PoolConfig{{
			Name:             "mock-chat",
			Capacity:         2,
			QueueCapacity:    4,
			MaxQueueWait:     3 * time.Second,
			DynamicInstances: true,
		}},
	})
	if err != nil {
		t.Fatalf("scheduler.New() error = %v", err)
	}
	t.Cleanup(func() { _ = sched.Close() })

	registry, err := workerregistry.New(workerregistry.Config{
		Scheduler: sched,
		NewClient: workerregistry.NewWorkerClient,
		ProberOptions: []workerclient.ProberOption{
			workerclient.WithProbeInterval(50 * time.Millisecond),
			workerclient.WithProbeTimeout(500 * time.Millisecond),
		},
	})
	if err != nil {
		t.Fatalf("workerregistry.New() error = %v", err)
	}
	t.Cleanup(func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = registry.Close(closeCtx)
	})
	ctx := context.Background()
	if err := registry.Start(ctx); err != nil {
		t.Fatalf("registry.Start() error = %v", err)
	}

	if err := registry.Reconcile([]workerregistry.Instance{{
		ID: "uid-a", Addr: wkAGRPC, Capacity: 1,
	}}); err != nil {
		t.Fatalf("Reconcile initial worker A error = %v", err)
	}
	waitForSchedulerInstance(t, sched, "uid-a", true, 5*time.Second)

	limiter, err := gateway.NewHandlerLimiter(16)
	if err != nil {
		t.Fatalf("gateway.NewHandlerLimiter() error = %v", err)
	}
	router, err := gateway.NewRouter(gateway.RouterConfig{
		ServiceName: "gateway",
		APIKey:      testGatewayAPIKey,
		Pool: gateway.StaticPoolConfig{
			ModelAlias:       "mock-chat",
			UpstreamModel:    "mock",
			DefaultMaxTokens: 64,
			MaxOutputTokens:  256,
		},
		RequestTimeout:     5 * time.Second,
		StreamWriteTimeout: time.Second,
		Limiter:            limiter,
		WorkerResolver:     registry,
		HealthReporter:     registry,
		Scheduler:          sched,
	})
	if err != nil {
		t.Fatalf("gateway.NewRouter() error = %v", err)
	}
	srv := httptest.NewServer(router)
	t.Cleanup(srv.Close)
	gwAddr := strings.TrimPrefix(srv.URL, "http://")

	type chatResult struct {
		status int
		body   string
		err    error
	}
	startRequest := func() <-chan chatResult {
		ch := make(chan chatResult, 1)
		go func() {
			reqCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			reqBody := `{"model":"mock-chat","messages":[{"role":"user","content":"f1-dynamic"}]}`
			status, _, body, err := doChatRequest(t, reqCtx, &http.Client{}, gwAddr,
				"Bearer "+testGatewayAPIKey, strings.NewReader(reqBody), false)
			ch <- chatResult{status: status, body: string(body), err: err}
		}()
		return ch
	}
	waitResult := func(label string, ch <-chan chatResult) chatResult {
		t.Helper()
		select {
		case res := <-ch:
			if res.err != nil {
				t.Fatalf("%s: request error = %v", label, res.err)
			}
			if res.status != http.StatusOK {
				t.Fatalf("%s: status = %d body = %s, want 200", label, res.status, res.body)
			}
			return res
		case <-time.After(10 * time.Second):
			t.Fatalf("%s: request timed out", label)
			return chatResult{}
		}
	}

	// 阶段 1：只有 A 时，真实推理请求必须由 A 执行并成功返回。
	req1 := startRequest()
	waitForActiveRequests(t, rpcA, 1, 3*time.Second)
	_ = waitResult("initial request on worker A", req1)

	// 阶段 2：运行期新增 B，两个真实 Worker 同时执行请求。
	if err := registry.Reconcile([]workerregistry.Instance{
		{ID: "uid-a", Addr: wkAGRPC, Capacity: 1},
		{ID: "uid-b", Addr: wkBGRPC, Capacity: 1},
	}); err != nil {
		t.Fatalf("Reconcile adding worker B error = %v", err)
	}
	waitForSchedulerInstance(t, sched, "uid-b", true, 5*time.Second)

	req2a := startRequest()
	req2b := startRequest()
	waitForActiveRequests(t, rpcA, 1, 3*time.Second)
	waitForActiveRequests(t, rpcB, 1, 3*time.Second)
	_ = waitResult("phase2 request A", req2a)
	_ = waitResult("phase2 request B", req2b)

	// 阶段 3：A 上请求尚未完成时删除 A；旧请求继续完成，新请求由 B 承接。
	req3a := startRequest()
	req3b := startRequest()
	waitForActiveRequests(t, rpcA, 1, 3*time.Second)
	waitForActiveRequests(t, rpcB, 1, 3*time.Second)
	if err := registry.Reconcile([]workerregistry.Instance{{
		ID: "uid-b", Addr: wkBGRPC, Capacity: 1,
	}}); err != nil {
		t.Fatalf("Reconcile removing worker A error = %v", err)
	}
	// A 的账目可以因在途 Lease 暂时保留，但必须已经不可派发。
	if snap, ok := sched.InstanceSnapshot("uid-a"); ok && snap.Available {
		t.Fatalf("removed worker A still available: %+v", snap)
	}
	_ = waitResult("in-flight request on removed A", req3a)
	_ = waitResult("in-flight request on B", req3b)
	waitForSchedulerInstance(t, sched, "uid-a", false, 5*time.Second)

	// 终止 A 进程后，后续请求必须仍通过 B 成功。
	wkA.signalTerminate(t)
	if err := wkA.waitExit(t, 5*time.Second); err != nil {
		t.Fatalf("worker A exit error = %v", err)
	}
	req4 := startRequest()
	waitForActiveRequests(t, rpcB, 1, 3*time.Second)
	_ = waitResult("request after worker A terminated", req4)

	// 清理时显式关闭 HTTP 服务与 Registry，确保探测、连接与 goroutine 有界退出。
	srv.Close()
	closeCtx, cancelClose := context.WithTimeout(context.Background(), 5*time.Second)
	closeErr := registry.Close(closeCtx)
	cancelClose()
	if closeErr != nil {
		t.Fatalf("registry.Close() error = %v", closeErr)
	}
}
