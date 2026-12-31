package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	inferencev1 "github.com/Li-PengSheng/InferGate/gen/inference/v1"
	"github.com/Li-PengSheng/InferGate/internal/scheduler"
)

type readyzPayload struct {
	Status string `json:"status"`
}

func assertReadyz(t *testing.T, router http.Handler, wantCode int, wantStatus string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/readyz", nil)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)

	if rec.Code != wantCode {
		t.Fatalf("/readyz status = %d, want %d (body=%s)", rec.Code, wantCode, rec.Body.String())
	}
	if rec.Header().Get(HeaderRequestID) == "" {
		t.Fatal("/readyz response missing X-Request-ID")
	}
	var payload readyzPayload
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatalf("unmarshal /readyz body %q: %v", rec.Body.String(), err)
	}
	if payload.Status != wantStatus {
		t.Fatalf("/readyz payload = %+v, want status=%s", payload, wantStatus)
	}
	return rec
}

func TestRouterReadyzReadyWithoutAvailableWorker(t *testing.T) {
	// 触发条件：Gateway 已装配，但本地池没有任何已注册可派发 Worker（非 Worker 离线或探活失败）。
	// 可观察结果：业务提交确定返回无可用后端，/readyz 仍返回 200 ready，且不触碰入口限流或 Worker。
	sched, err := scheduler.New(scheduler.Config{
		Pools: []scheduler.PoolConfig{{
			Name:             "mock-chat",
			Capacity:         4,
			QueueCapacity:    0,
			DynamicInstances: true,
		}},
	})
	if err != nil {
		t.Fatalf("scheduler.New: %v", err)
	}
	t.Cleanup(func() { _ = sched.Close() })
	if _, err := sched.Submit(context.Background(), "mock-chat", time.Now().Add(time.Second)); !errors.Is(err, scheduler.ErrNoAvailableBackend) {
		t.Fatalf("Submit without worker err = %v, want ErrNoAvailableBackend", err)
	}

	stub := &stubStreamWorkerClient{}
	router, limiter := newC1TestRouter(t, 4, 2*time.Second, sched, stub, nil)
	assertReadyz(t, router, http.StatusOK, "ready")

	if got := limiter.Active(); got != 0 {
		t.Fatalf("HandlerLimiter Active() = %d, want 0", got)
	}
	if got := stub.calls.Load(); got != 0 {
		t.Fatalf("worker Generate calls = %d, want 0", got)
	}
	if got := stub.streamCalls.Load(); got != 0 {
		t.Fatalf("worker GenerateStream calls = %d, want 0", got)
	}
	snap, ok := sched.PoolSnapshot("mock-chat")
	if !ok || snap.Running != 0 || snap.Queued != 0 {
		t.Fatalf("scheduler pool snapshot = (%+v, %v), want Running=0 Queued=0", snap, ok)
	}
}

func TestRouterReadyzReadyWhilePoolCapacityExhausted(t *testing.T) {
	// 触发条件：本地池容量已全部被在途 Lease 占用且禁用排队，后续业务提交立即返回 capacity_full。
	// 可观察结果：池容量耗尽不影响 Gateway /readyz 返回 200 ready，释放 Lease 后可继续提交。
	sched, err := scheduler.New(scheduler.Config{
		Instances: []scheduler.InstanceConfig{{ID: "busy-worker", Capacity: 1}},
		Pools: []scheduler.PoolConfig{{
			Name:          "mock-chat",
			Capacity:      1,
			QueueCapacity: 0,
			InstanceIDs:   []string{"busy-worker"},
		}},
	})
	if err != nil {
		t.Fatalf("scheduler.New: %v", err)
	}
	t.Cleanup(func() { _ = sched.Close() })
	lease, err := sched.Submit(context.Background(), "mock-chat", time.Now().Add(time.Second))
	if err != nil {
		t.Fatalf("first Submit error = %v", err)
	}
	defer lease.Release()
	if _, err := sched.Submit(context.Background(), "mock-chat", time.Now().Add(time.Second)); !errors.Is(err, scheduler.ErrCapacityFull) {
		t.Fatalf("second Submit err = %v, want ErrCapacityFull", err)
	}

	stub := &stubStreamWorkerClient{}
	router, _ := newC1TestRouter(t, 4, 2*time.Second, sched, stub, nil)
	assertReadyz(t, router, http.StatusOK, "ready")
	if got := stub.calls.Load(); got != 0 {
		t.Fatalf("worker Generate calls = %d, want 0", got)
	}
}

func TestRouterReadyzNotReadyAfterSchedulerCloseKeepsHealthz(t *testing.T) {
	// 触发条件：Gateway 调度器进入关闭状态后，Handler 仍可被调用。
	// 可观察结果：/readyz 返回 503 not_ready 且关闭完成后保持失败；/healthz 保持 200 进程存活语义。
	sched := newTestLocalScheduler(t, 4)
	stub := &stubStreamWorkerClient{}
	router, _ := newC1TestRouter(t, 4, 2*time.Second, sched, stub, nil)

	assertReadyz(t, router, http.StatusOK, "ready")
	if err := sched.Close(); err != nil {
		t.Fatalf("sched.Close() error = %v", err)
	}
	assertReadyz(t, router, http.StatusServiceUnavailable, "not_ready")
	assertReadyz(t, router, http.StatusServiceUnavailable, "not_ready")

	healthReq := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	healthRec := httptest.NewRecorder()
	router.ServeHTTP(healthRec, healthReq)
	if healthRec.Code != http.StatusOK {
		t.Fatalf("/healthz after scheduler close status = %d, want 200", healthRec.Code)
	}
}

func TestRouterReadyzExemptFromAuthLimiterAndBackend(t *testing.T) {
	// 触发条件：入口 HandlerLimiter 已满且请求不带 Authorization。
	// 可观察结果：/readyz 仍返回 200 ready，不消耗或释放入口名额，不触发调度或 Worker RPC，并生成 X-Request-ID。
	sched := newTestLocalScheduler(t, 4)
	stub := &stubStreamWorkerClient{}
	router, limiter := newC1TestRouter(t, 1, 2*time.Second, sched, stub, nil)

	release, ok := limiter.TryAcquire()
	if !ok {
		t.Fatal("failed to occupy sole HandlerLimiter slot")
	}
	defer release()
	if got := limiter.Active(); got != 1 {
		t.Fatalf("HandlerLimiter Active() before readyz = %d, want 1", got)
	}

	req := httptest.NewRequest(http.MethodGet, "/readyz", nil)
	req.Header.Set(HeaderRequestID, "client-spoofed-id")
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("/readyz with full limiter status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get(HeaderRequestID); got == "" || got == "client-spoofed-id" {
		t.Fatalf("X-Request-ID = %q, want newly generated gateway id", got)
	}
	var payload readyzPayload
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil || payload.Status != "ready" {
		t.Fatalf("/readyz payload = (%+v, %v), want status=ready", payload, err)
	}
	if got := limiter.Active(); got != 1 {
		t.Fatalf("HandlerLimiter Active() after readyz = %d, want 1", got)
	}
	if got := stub.calls.Load(); got != 0 {
		t.Fatalf("worker Generate calls = %d, want 0", got)
	}
	if got := stub.streamCalls.Load(); got != 0 {
		t.Fatalf("worker GenerateStream calls = %d, want 0", got)
	}
	snap, ok := sched.PoolSnapshot("mock-chat")
	if !ok || snap.Running != 0 || snap.Queued != 0 {
		t.Fatalf("scheduler pool snapshot = (%+v, %v), want Running=0 Queued=0", snap, ok)
	}
}

func TestRouterReadyzDoesNotRecordInferenceMetrics(t *testing.T) {
	// 触发条件：启用 Gateway 推理指标，先后在就绪与调度器关闭后请求 /readyz。
	// 可观察结果：公开 Router 返回 200/503，且不产生 requests_total 或 rejected_total 样本。
	sched, gm := newMetricsTestScheduler(t, 2, 2, time.Second)
	router := newMetricsTestRouter(t, sched, gm, &fnUnaryWorker{fn: func(context.Context, *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
		t.Fatal("worker must not be called for /readyz")
		return nil, nil
	}}, nil, 4, 2*time.Second)

	assertReadyz(t, router, http.StatusOK, "ready")
	if err := sched.Close(); err != nil {
		t.Fatalf("sched.Close() error = %v", err)
	}
	assertReadyz(t, router, http.StatusServiceUnavailable, "not_ready")

	mfs := gatherMetricFamilies(t, gm)
	if got := rejectedTotal(mfs["requests_total"]); got != 0 {
		t.Fatalf("requests_total recorded /readyz samples = %v, want 0", got)
	}
	if got := rejectedTotal(mfs["rejected_total"]); got != 0 {
		t.Fatalf("rejected_total recorded /readyz samples = %v, want 0", got)
	}
}

func TestRouterReadyzConcurrentWithSchedulerClose(t *testing.T) {
	// 触发条件：多个读取协程持续请求 /readyz，同时一个协程调用 Scheduler.Close。
	// 同步屏障确保读取与关闭并发启动；关闭返回后所有请求必须返回 503 且不再恢复 Ready。
	sched := newTestLocalScheduler(t, 4)
	stub := &stubStreamWorkerClient{}
	router, _ := newC1TestRouter(t, 4, 2*time.Second, sched, stub, nil)
	assertReadyz(t, router, http.StatusOK, "ready")

	const (
		readers = 8
		rounds  = 200
	)
	start := make(chan struct{})
	errCh := make(chan string, readers)
	closeErrCh := make(chan error, 1)
	var wg sync.WaitGroup

	for i := 0; i < readers; i++ {
		wg.Add(1)
		go func(reader int) {
			defer wg.Done()
			<-start
			for j := 0; j < rounds; j++ {
				rec := httptest.NewRecorder()
				router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
				if rec.Code != http.StatusOK && rec.Code != http.StatusServiceUnavailable {
					errCh <- fmt.Sprintf("reader %d round %d status = %d, want 200 or 503", reader, j, rec.Code)
					return
				}
			}
		}(i)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		closeErrCh <- sched.Close()
	}()
	close(start)
	wg.Wait()
	close(errCh)

	for msg := range errCh {
		t.Fatal(msg)
	}
	if err := <-closeErrCh; err != nil {
		t.Fatalf("sched.Close() error = %v", err)
	}
	for i := 0; i < 20; i++ {
		assertReadyz(t, router, http.StatusServiceUnavailable, "not_ready")
	}
}
