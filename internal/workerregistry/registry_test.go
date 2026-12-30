package workerregistry

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	inferencev1 "github.com/Li-PengSheng/InferGate/gen/inference/v1"
	"github.com/Li-PengSheng/InferGate/internal/gateway"
	"github.com/Li-PengSheng/InferGate/internal/scheduler"
	"github.com/Li-PengSheng/InferGate/internal/workerclient"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

// fakeRegistryClient 同时实现 workerregistry.Client 与 workerclient.ProbeTarget，
// 用可控健康状态与 Close 计数验证连接生命周期。
type fakeRegistryClient struct {
	addr string

	mu         sync.Mutex
	healthFn   func(context.Context) (healthpb.HealthCheckResponse_ServingStatus, error)
	statusFn   func(context.Context) (*inferencev1.StatusResponse, error)
	generateFn func(context.Context, *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error)

	closeOnce  sync.Once
	closeCount atomic.Int32
	closedCh   chan struct{}
}

func newFakeRegistryClient(addr string) *fakeRegistryClient {
	return &fakeRegistryClient{addr: addr, closedCh: make(chan struct{})}
}

func (c *fakeRegistryClient) CheckHealth(ctx context.Context) (healthpb.HealthCheckResponse_ServingStatus, error) {
	c.mu.Lock()
	fn := c.healthFn
	c.mu.Unlock()
	if fn != nil {
		return fn(ctx)
	}
	return healthpb.HealthCheckResponse_SERVING, nil
}

func (c *fakeRegistryClient) GetStatus(context.Context) (*inferencev1.StatusResponse, error) {
	c.mu.Lock()
	fn := c.statusFn
	c.mu.Unlock()
	if fn != nil {
		return fn(context.Background())
	}
	return &inferencev1.StatusResponse{
		WorkerId:              "worker:" + c.addr,
		MaxConcurrency:        4,
		AcceptingRequests:     true,
		StatusSampledAtUnixMs: time.Now().UnixMilli(),
	}, nil
}

func (c *fakeRegistryClient) Generate(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
	c.mu.Lock()
	fn := c.generateFn
	c.mu.Unlock()
	if fn != nil {
		return fn(ctx, req)
	}
	out := "ok"
	return &inferencev1.GenerateResponse{
		Model:        req.GetModel(),
		Message:      &inferencev1.Message{Role: "assistant", Content: &out},
		FinishReason: "stop",
	}, nil
}

func (c *fakeRegistryClient) GenerateStream(context.Context, *inferencev1.GenerateRequest) (gateway.GenerateChunkStream, error) {
	return nil, errors.New("stream not used by workerregistry tests")
}

func (c *fakeRegistryClient) Close() error {
	c.closeCount.Add(1)
	c.closeOnce.Do(func() { close(c.closedCh) })
	return nil
}

func (c *fakeRegistryClient) setHealthServing(serving bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if serving {
		c.healthFn = nil
		return
	}
	c.healthFn = func(context.Context) (healthpb.HealthCheckResponse_ServingStatus, error) {
		return healthpb.HealthCheckResponse_NOT_SERVING, nil
	}
}

func (c *fakeRegistryClient) setHealthFn(fn func(context.Context) (healthpb.HealthCheckResponse_ServingStatus, error)) {
	c.mu.Lock()
	c.healthFn = fn
	c.mu.Unlock()
}

func (c *fakeRegistryClient) setStatusFn(fn func(context.Context) (*inferencev1.StatusResponse, error)) {
	c.mu.Lock()
	c.statusFn = fn
	c.mu.Unlock()
}

func (c *fakeRegistryClient) closeCountValue() int32 {
	return c.closeCount.Load()
}

type clientRecorder struct {
	mu       sync.Mutex
	dials    int
	clients  []*fakeRegistryClient
	failAddr string
	failErr  error
}

func (r *clientRecorder) newClient(addr string) (Client, error) {
	r.mu.Lock()
	r.dials++
	fail := r.failErr != nil && r.failAddr == addr
	failErr := r.failErr
	r.mu.Unlock()
	if fail {
		return nil, failErr
	}
	c := newFakeRegistryClient(addr)
	r.mu.Lock()
	r.clients = append(r.clients, c)
	r.mu.Unlock()
	return c, nil
}

func (r *clientRecorder) dialCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.dials
}

func (r *clientRecorder) byAddr(addr string) []*fakeRegistryClient {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []*fakeRegistryClient
	for _, c := range r.clients {
		if c.addr == addr {
			out = append(out, c)
		}
	}
	return out
}

func (r *clientRecorder) all() []*fakeRegistryClient {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]*fakeRegistryClient(nil), r.clients...)
}

func newRegistryTestScheduler(t *testing.T, capacity, queueCapacity int, maxWait time.Duration) *scheduler.Scheduler {
	t.Helper()
	sched, err := scheduler.New(scheduler.Config{
		Pools: []scheduler.PoolConfig{{
			Name:             "mock-chat",
			Capacity:         capacity,
			QueueCapacity:    queueCapacity,
			MaxQueueWait:     maxWait,
			DynamicInstances: true,
		}},
	})
	if err != nil {
		t.Fatalf("scheduler.New() error = %v", err)
	}
	t.Cleanup(func() { _ = sched.Close() })
	return sched
}

func newRegistryTest(t *testing.T, sched *scheduler.Scheduler, factory ClientFactory, opts ...workerclient.ProberOption) *Registry {
	t.Helper()
	proberOpts := []workerclient.ProberOption{
		workerclient.WithProbeInterval(5 * time.Millisecond),
		workerclient.WithProbeTimeout(200 * time.Millisecond),
	}
	proberOpts = append(proberOpts, opts...)
	reg, err := New(Config{Scheduler: sched, NewClient: factory, ProberOptions: proberOpts})
	if err != nil {
		t.Fatalf("workerregistry.New() error = %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = reg.Close(ctx)
	})
	return reg
}

func waitForCondition(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if cond() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("condition not met within %v: %s", timeout, desc)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func waitRegistryInstanceAvailable(t *testing.T, sched *scheduler.Scheduler, id string) {
	t.Helper()
	waitForCondition(t, 2*time.Second, "instance "+id+" available", func() bool {
		snap, ok := sched.InstanceSnapshot(id)
		return ok && snap.Available
	})
}

func waitRegistryInstanceAbsent(t *testing.T, sched *scheduler.Scheduler, id string) {
	t.Helper()
	waitForCondition(t, 2*time.Second, "instance "+id+" absent", func() bool {
		_, ok := sched.InstanceSnapshot(id)
		return !ok
	})
}

func waitRegistryPoolQueued(t *testing.T, sched *scheduler.Scheduler, pool string, want int) {
	t.Helper()
	waitForCondition(t, 2*time.Second, "pool queued", func() bool {
		snap, ok := sched.PoolSnapshot(pool)
		return ok && snap.Queued == want
	})
}

func waitRegistryPoolIdle(t *testing.T, sched *scheduler.Scheduler, pool string) {
	t.Helper()
	waitForCondition(t, 2*time.Second, "pool idle", func() bool {
		snap, ok := sched.PoolSnapshot(pool)
		return ok && snap.Running == 0 && snap.Queued == 0
	})
}

func waitRegistryClientClosed(t *testing.T, client *fakeRegistryClient) {
	t.Helper()
	select {
	case <-client.closedCh:
	case <-time.After(2 * time.Second):
		t.Fatalf("client %s was not closed", client.addr)
	}
}

func waitRegistryResolve(t *testing.T, reg *Registry, id string, want Client) {
	t.Helper()
	waitForCondition(t, 2*time.Second, "resolver state for "+id, func() bool {
		u, s, ok := reg.Resolve(id)
		if want == nil {
			return !ok && u == nil && s == nil
		}
		return ok && u == want && s == want
	})
}

type registrySubmitResult struct {
	lease *scheduler.Lease
	err   error
}

func submitRegistryAsync(sched *scheduler.Scheduler, ctx context.Context, pool string, deadline time.Time) <-chan registrySubmitResult {
	ch := make(chan registrySubmitResult, 1)
	go func() {
		lease, err := sched.Submit(ctx, pool, deadline)
		ch <- registrySubmitResult{lease: lease, err: err}
	}()
	return ch
}

func waitRegistrySubmit(t *testing.T, ch <-chan registrySubmitResult, label string) registrySubmitResult {
	t.Helper()
	select {
	case res := <-ch:
		return res
	case <-time.After(2 * time.Second):
		t.Fatalf("%s: submit timed out", label)
		return registrySubmitResult{}
	}
}

func TestRegistryScalesZeroToOneTwoFourAndCapsCapacity(t *testing.T) {
	// F1-A01 / A11：动态模式可从零实例启动；0→1→2→4 后每个实例贡献 4 个名额，池容量上限 16。
	sched := newRegistryTestScheduler(t, 16, 0, time.Second)
	rec := &clientRecorder{}
	reg := newRegistryTest(t, sched, rec.newClient)
	if err := reg.Start(context.Background()); err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	ctx := context.Background()
	deadline := time.Now().Add(time.Hour)

	if err := reg.Reconcile(nil); err != nil {
		t.Fatalf("Reconcile empty error = %v", err)
	}
	if _, err := sched.Submit(ctx, "mock-chat", deadline); !errors.Is(err, scheduler.ErrNoAvailableBackend) {
		t.Fatalf("zero-instance Submit err = %v, want ErrNoAvailableBackend", err)
	}

	steps := []struct {
		names   []string
		wantCap int
	}{
		{[]string{"w1"}, 4},
		{[]string{"w1", "w2"}, 8},
		{[]string{"w1", "w2", "w3", "w4"}, 16},
	}
	for _, step := range steps {
		desired := make([]Instance, 0, len(step.names))
		allowed := make(map[string]bool, len(step.names))
		for _, name := range step.names {
			desired = append(desired, Instance{ID: name, Addr: "addr-" + name, Capacity: 4})
			allowed[name] = true
		}
		if err := reg.Reconcile(desired); err != nil {
			t.Fatalf("Reconcile(%v) error = %v", step.names, err)
		}
		for _, name := range step.names {
			waitRegistryInstanceAvailable(t, sched, name)
		}
		leases := make([]*scheduler.Lease, 0, step.wantCap)
		for i := 0; i < step.wantCap; i++ {
			lease, err := sched.Submit(ctx, "mock-chat", deadline)
			if err != nil {
				t.Fatalf("%d/%d Submit for %v error = %v", i+1, step.wantCap, step.names, err)
			}
			if !allowed[lease.InstanceID()] {
				t.Fatalf("lease instance = %q, not in desired set %v", lease.InstanceID(), step.names)
			}
			t.Cleanup(lease.Release)
			leases = append(leases, lease)
		}
		if _, err := sched.Submit(ctx, "mock-chat", deadline); !errors.Is(err, scheduler.ErrCapacityFull) {
			t.Fatalf("Submit beyond capacity for %v err = %v, want ErrCapacityFull", step.names, err)
		}
		for _, lease := range leases {
			lease.Release()
		}
		waitRegistryPoolIdle(t, sched, "mock-chat")
	}
	if got := rec.dialCount(); got != 4 {
		t.Fatalf("dialCount = %d, want 4", got)
	}
}

func TestRegistryIdempotentReconcilePreservesHealthReservationAndQueue(t *testing.T) {
	// F1-A02：重复协调同一集合不重复拨号、不重置健康、在途预留和 FIFO 队列。
	sched := newRegistryTestScheduler(t, 1, 2, 2*time.Second)
	rec := &clientRecorder{}
	reg := newRegistryTest(t, sched, rec.newClient)
	desired := []Instance{{ID: "w1", Addr: "addr-w1", Capacity: 1}}

	if err := reg.Reconcile(desired); err != nil {
		t.Fatalf("Reconcile before Start error = %v", err)
	}
	if err := reg.Start(context.Background()); err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	waitRegistryInstanceAvailable(t, sched, "w1")

	ctx := context.Background()
	deadline := time.Now().Add(time.Hour)
	lease, err := sched.Submit(ctx, "mock-chat", deadline)
	if err != nil {
		t.Fatalf("Submit error = %v", err)
	}
	t.Cleanup(lease.Release)
	waiter := submitRegistryAsync(sched, ctx, "mock-chat", deadline)
	waitRegistryPoolQueued(t, sched, "mock-chat", 1)

	client := rec.byAddr("addr-w1")[0]
	if err := reg.Reconcile(desired); err != nil {
		t.Fatalf("idempotent Reconcile error = %v", err)
	}
	if rec.dialCount() != 1 {
		t.Fatalf("idempotent Reconcile dialCount = %d, want 1", rec.dialCount())
	}
	if client.closeCountValue() != 0 {
		t.Fatal("idempotent Reconcile closed active client")
	}
	snap, ok := sched.InstanceSnapshot("w1")
	if !ok || !snap.Available || snap.LocalReserved != 1 {
		t.Fatalf("snapshot after idempotent Reconcile = (%+v, %v), want available with local_reserved=1", snap, ok)
	}
	poolSnap, _ := sched.PoolSnapshot("mock-chat")
	if poolSnap.Queued != 1 {
		t.Fatalf("queued after idempotent Reconcile = %d, want 1", poolSnap.Queued)
	}
	waitRegistryResolve(t, reg, "w1", client)

	lease.Release()
	woken := waitRegistrySubmit(t, waiter, "queued waiter")
	if woken.err != nil || woken.lease == nil || woken.lease.InstanceID() != "w1" {
		t.Fatalf("queued waiter = (%v, %v), want lease on w1", woken.lease, woken.err)
	}
	woken.lease.Release()
}

func TestRegistryHealthConfirmationAndFullVersusUnhealthy(t *testing.T) {
	// F1-A03 / A04：健康确认前不接流；健康满载时进入 FIFO 排队，全部节点不健康时等待者立即 503。
	sched := newRegistryTestScheduler(t, 1, 2, 2*time.Second)
	rec := &clientRecorder{}
	reg := newRegistryTest(t, sched, rec.newClient)
	if err := reg.Start(context.Background()); err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	if err := reg.Reconcile([]Instance{{ID: "w1", Addr: "addr-w1", Capacity: 1}}); err != nil {
		t.Fatalf("Reconcile error = %v", err)
	}
	client := rec.byAddr("addr-w1")[0]
	client.setHealthServing(false)

	ctx := context.Background()
	deadline := time.Now().Add(time.Hour)
	if _, err := sched.Submit(ctx, "mock-chat", deadline); !errors.Is(err, scheduler.ErrNoAvailableBackend) {
		t.Fatalf("Submit before health confirmation err = %v, want ErrNoAvailableBackend", err)
	}

	client.setHealthServing(true)
	waitRegistryInstanceAvailable(t, sched, "w1")
	lease, err := sched.Submit(ctx, "mock-chat", deadline)
	if err != nil {
		t.Fatalf("Submit after health confirmation error = %v", err)
	}
	t.Cleanup(lease.Release)
	waiter := submitRegistryAsync(sched, ctx, "mock-chat", deadline)
	waitRegistryPoolQueued(t, sched, "mock-chat", 1)

	client.setHealthServing(false)
	res := waitRegistrySubmit(t, waiter, "waiter after all unhealthy")
	if !errors.Is(res.err, scheduler.ErrNoAvailableBackend) {
		t.Fatalf("queued waiter err = %v, want ErrNoAvailableBackend after instance unhealthy", res.err)
	}
	lease.Release()
}

func TestRegistryRemoveKeepsLeaseResolverAndClosesAfterDrain(t *testing.T) {
	// F1-A05 / A06 / A07 / A11：删除立即停派，但已取得 Lease 的解析与连接保留到最后一个 Lease 释放。
	sched := newRegistryTestScheduler(t, 4, 0, time.Second)
	rec := &clientRecorder{}
	reg := newRegistryTest(t, sched, rec.newClient)
	if err := reg.Start(context.Background()); err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	if err := reg.Reconcile([]Instance{{ID: "w1", Addr: "addr-w1", Capacity: 1}}); err != nil {
		t.Fatalf("Reconcile error = %v", err)
	}
	waitRegistryInstanceAvailable(t, sched, "w1")
	client := rec.byAddr("addr-w1")[0]

	ctx := context.Background()
	deadline := time.Now().Add(time.Hour)
	lease, err := sched.Submit(ctx, "mock-chat", deadline)
	if err != nil {
		t.Fatalf("Submit error = %v", err)
	}
	t.Cleanup(lease.Release)

	if err := reg.Reconcile(nil); err != nil {
		t.Fatalf("Reconcile removing w1 error = %v", err)
	}
	if _, err := sched.Submit(ctx, "mock-chat", deadline); !errors.Is(err, scheduler.ErrNoAvailableBackend) {
		t.Fatalf("Submit after remove err = %v, want ErrNoAvailableBackend", err)
	}
	if u, s, ok := reg.Resolve("w1"); !ok || u != client || s != client {
		t.Fatalf("Resolve(w1) after remove = (%v, %v, %v), want retained old client", u, s, ok)
	}
	if client.closeCountValue() != 0 {
		t.Fatal("client closed before last lease released")
	}

	out := "from-old-lease"
	client.mu.Lock()
	client.generateFn = func(context.Context, *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
		return &inferencev1.GenerateResponse{
			Model:        "mock",
			Message:      &inferencev1.Message{Role: "assistant", Content: &out},
			FinishReason: "stop",
		}, nil
	}
	client.mu.Unlock()
	unary, _, _ := reg.Resolve("w1")
	resp, err := unary.Generate(ctx, &inferencev1.GenerateRequest{Model: "mock"})
	if err != nil || resp.GetMessage().GetContent() != "from-old-lease" {
		t.Fatalf("in-flight lease use after removal = (%v, %v), want success", resp, err)
	}

	lease.Release()
	waitRegistryClientClosed(t, client)
	if got := client.closeCountValue(); got != 1 {
		t.Fatalf("client close count = %d, want 1", got)
	}
	waitRegistryResolve(t, reg, "w1", nil)
}

func TestRegistrySameUIDReplacementWaitsForOldProbeAndLease(t *testing.T) {
	// F1-A08：同 UID 删除并重新加入；旧探测延迟与应用故障结果不得激活新实例，新实例须重新完成健康确认。
	sched := newRegistryTestScheduler(t, 4, 0, time.Second)
	rec := &clientRecorder{}
	reg := newRegistryTest(t, sched, rec.newClient)
	if err := reg.Start(context.Background()); err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	if err := reg.Reconcile([]Instance{{ID: "w1", Addr: "addr-old", Capacity: 1}}); err != nil {
		t.Fatalf("Reconcile old error = %v", err)
	}
	waitRegistryInstanceAvailable(t, sched, "w1")
	oldClient := rec.byAddr("addr-old")[0]

	ctx := context.Background()
	deadline := time.Now().Add(time.Hour)
	lease, err := sched.Submit(ctx, "mock-chat", deadline)
	if err != nil {
		t.Fatalf("Submit old error = %v", err)
	}
	t.Cleanup(lease.Release)

	probeEntered := make(chan struct{})
	probeRelease := make(chan struct{})
	var enteredOnce sync.Once
	var releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(probeRelease) }) })
	oldClient.setHealthFn(func(ctx context.Context) (healthpb.HealthCheckResponse_ServingStatus, error) {
		enteredOnce.Do(func() { close(probeEntered) })
		<-probeRelease
		return healthpb.HealthCheckResponse_SERVING, nil
	})
	select {
	case <-probeEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("old probe did not enter blocked health check")
	}

	if err := reg.Reconcile(nil); err != nil {
		t.Fatalf("Reconcile removing old error = %v", err)
	}
	if _, err := sched.Submit(ctx, "mock-chat", deadline); !errors.Is(err, scheduler.ErrNoAvailableBackend) {
		t.Fatalf("Submit after old removal err = %v, want ErrNoAvailableBackend", err)
	}
	if err := reg.Reconcile([]Instance{{ID: "w1", Addr: "addr-new", Capacity: 1}}); err != nil {
		t.Fatalf("Reconcile new same UID error = %v", err)
	}
	if rec.dialCount() != 2 {
		t.Fatalf("dialCount after same-UID replacement = %d, want 2", rec.dialCount())
	}
	newClient := rec.byAddr("addr-new")[0]
	newClient.setHealthServing(false)
	if _, ok := sched.InstanceSnapshot("w1"); ok {
		// 旧账目可能因 lease 尚未释放而保留但必须不可派发；新账目在旧探测退出前绝不能注册。
		snap, _ := sched.InstanceSnapshot("w1")
		if snap.Available {
			t.Fatal("new same-UID instance became available before old probe stopped")
		}
	}

	// 释放旧 Lease，但旧探测仍阻塞；新实例仍只能保持 pending，不得完成注册。
	lease.Release()
	if u, _, ok := reg.Resolve("w1"); !ok || u != oldClient {
		t.Fatalf("Resolve(w1) while old probe blocked = (%v, %v), want old client", u, ok)
	}
	if _, err := sched.Submit(ctx, "mock-chat", deadline); !errors.Is(err, scheduler.ErrNoAvailableBackend) {
		t.Fatalf("Submit while new instance pending err = %v, want ErrNoAvailableBackend", err)
	}

	releaseOnce.Do(func() { close(probeRelease) })
	waitRegistryClientClosed(t, oldClient)
	waitRegistryResolve(t, reg, "w1", newClient)
	if _, err := sched.Submit(ctx, "mock-chat", deadline); !errors.Is(err, scheduler.ErrNoAvailableBackend) {
		t.Fatalf("Submit with new unhealthy instance err = %v, want ErrNoAvailableBackend", err)
	}

	newClient.setHealthServing(true)
	waitRegistryInstanceAvailable(t, sched, "w1")
	newLease, err := sched.Submit(ctx, "mock-chat", deadline)
	if err != nil {
		t.Fatalf("Submit new instance error = %v", err)
	}
	t.Cleanup(newLease.Release)
	if u, _, ok := reg.Resolve("w1"); !ok || u != newClient {
		t.Fatalf("Resolve(w1) after activation = (%v, %v), want new client", u, ok)
	}
	newLease.Release()
}

func TestRegistrySameIPDifferentUIDReplacementKeepsAccountsSeparate(t *testing.T) {
	// F1-A09：同 IP 不同 UID 是不同实例；旧 Lease 仍解析旧连接，新实例独立接流且旧账目释放后回收。
	sched := newRegistryTestScheduler(t, 8, 0, time.Second)
	rec := &clientRecorder{}
	reg := newRegistryTest(t, sched, rec.newClient)
	if err := reg.Start(context.Background()); err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	if err := reg.Reconcile([]Instance{{ID: "uid-a", Addr: "addr-shared", Capacity: 2}}); err != nil {
		t.Fatalf("Reconcile uid-a error = %v", err)
	}
	waitRegistryInstanceAvailable(t, sched, "uid-a")
	oldClient := rec.byAddr("addr-shared")[0]

	ctx := context.Background()
	deadline := time.Now().Add(time.Hour)
	oldLease, err := sched.Submit(ctx, "mock-chat", deadline)
	if err != nil {
		t.Fatalf("Submit uid-a error = %v", err)
	}
	t.Cleanup(oldLease.Release)

	if err := reg.Reconcile([]Instance{{ID: "uid-b", Addr: "addr-shared", Capacity: 2}}); err != nil {
		t.Fatalf("Reconcile uid-b at same addr error = %v", err)
	}
	waitRegistryInstanceAvailable(t, sched, "uid-b")
	clients := rec.byAddr("addr-shared")
	if len(clients) != 2 {
		t.Fatalf("clients dialed for shared addr = %d, want 2 distinct UID connections", len(clients))
	}
	newClient := clients[1]
	newLease, err := sched.Submit(ctx, "mock-chat", deadline)
	if err != nil {
		t.Fatalf("Submit new UID error = %v", err)
	}
	if newLease.InstanceID() != "uid-b" {
		t.Fatalf("new lease instance = %q, want uid-b", newLease.InstanceID())
	}
	t.Cleanup(newLease.Release)
	if u, _, ok := reg.Resolve("uid-a"); !ok || u != oldClient {
		t.Fatalf("Resolve(uid-a) while old lease held = (%v, %v), want old client", u, ok)
	}
	if u, _, ok := reg.Resolve("uid-b"); !ok || u != newClient {
		t.Fatalf("Resolve(uid-b) = (%v, %v), want new client", u, ok)
	}

	oldLease.Release()
	waitRegistryClientClosed(t, oldClient)
	waitRegistryInstanceAbsent(t, sched, "uid-a")
	newLease.Release()
}

func TestRegistryCapacityChangeKeepsConnectionAndReservations(t *testing.T) {
	sched := newRegistryTestScheduler(t, 4, 0, time.Second)
	rec := &clientRecorder{}
	reg := newRegistryTest(t, sched, rec.newClient)
	if err := reg.Start(context.Background()); err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	if err := reg.Reconcile([]Instance{{ID: "w1", Addr: "addr-w1", Capacity: 4}}); err != nil {
		t.Fatalf("Reconcile error = %v", err)
	}
	waitRegistryInstanceAvailable(t, sched, "w1")
	client := rec.byAddr("addr-w1")[0]

	ctx := context.Background()
	deadline := time.Now().Add(time.Hour)
	l1, err := sched.Submit(ctx, "mock-chat", deadline)
	if err != nil {
		t.Fatalf("Submit 1 error = %v", err)
	}
	t.Cleanup(l1.Release)
	l2, err := sched.Submit(ctx, "mock-chat", deadline)
	if err != nil {
		t.Fatalf("Submit 2 error = %v", err)
	}
	t.Cleanup(l2.Release)

	if err := reg.Reconcile([]Instance{{ID: "w1", Addr: "addr-w1", Capacity: 1}}); err != nil {
		t.Fatalf("Reconcile reduced capacity error = %v", err)
	}
	if rec.dialCount() != 1 || client.closeCountValue() != 0 {
		t.Fatalf("capacity change reconnects: dials=%d closeCount=%d, want 1/0", rec.dialCount(), client.closeCountValue())
	}
	snap, ok := sched.InstanceSnapshot("w1")
	if !ok || snap.Capacity != 1 || snap.LocalReserved != 2 {
		t.Fatalf("snapshot after capacity 1 = (%+v, %v)", snap, ok)
	}
	if _, err := sched.Submit(ctx, "mock-chat", deadline); !errors.Is(err, scheduler.ErrCapacityFull) {
		t.Fatalf("Submit at reduced capacity err = %v, want ErrCapacityFull", err)
	}
	l1.Release()
	l2.Release()

	if err := reg.Reconcile([]Instance{{ID: "w1", Addr: "addr-w1", Capacity: 4}}); err != nil {
		t.Fatalf("Reconcile restored capacity error = %v", err)
	}
	l3, err := sched.Submit(ctx, "mock-chat", deadline)
	if err != nil {
		t.Fatalf("Submit after capacity restore error = %v", err)
	}
	l3.Release()
}

func TestRegistryQueuedWaiterWakesWhenNewInstanceBecomesAvailable(t *testing.T) {
	// F1-A10：新增实例经健康确认后立即唤醒原有 FIFO 等待者，不依赖下一次轮询。
	sched := newRegistryTestScheduler(t, 2, 2, 2*time.Second)
	rec := &clientRecorder{}
	reg := newRegistryTest(t, sched, rec.newClient)
	if err := reg.Start(context.Background()); err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	if err := reg.Reconcile([]Instance{{ID: "w1", Addr: "addr-w1", Capacity: 1}}); err != nil {
		t.Fatalf("Reconcile w1 error = %v", err)
	}
	waitRegistryInstanceAvailable(t, sched, "w1")
	ctx := context.Background()
	deadline := time.Now().Add(time.Hour)
	first, err := sched.Submit(ctx, "mock-chat", deadline)
	if err != nil {
		t.Fatalf("Submit w1 error = %v", err)
	}
	t.Cleanup(first.Release)
	waiter := submitRegistryAsync(sched, ctx, "mock-chat", deadline)
	waitRegistryPoolQueued(t, sched, "mock-chat", 1)
	if err := reg.Reconcile([]Instance{
		{ID: "w1", Addr: "addr-w1", Capacity: 1},
		{ID: "w2", Addr: "addr-w2", Capacity: 1},
	}); err != nil {
		t.Fatalf("Reconcile adding w2 error = %v", err)
	}
	waitRegistryInstanceAvailable(t, sched, "w2")
	woken := waitRegistrySubmit(t, waiter, "queued waiter on new instance")
	if woken.err != nil || woken.lease == nil || woken.lease.InstanceID() != "w2" {
		t.Fatalf("queued waiter = (%v, %v), want lease on w2", woken.lease, woken.err)
	}
	woken.lease.Release()
	first.Release()
}

func TestRegistryPartialClientCreationFailureRollsBack(t *testing.T) {
	sched := newRegistryTestScheduler(t, 4, 0, time.Second)
	rec := &clientRecorder{failAddr: "addr-b", failErr: errors.New("synthetic dial failure")}
	reg := newRegistryTest(t, sched, rec.newClient)
	if err := reg.Start(context.Background()); err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	err := reg.Reconcile([]Instance{
		{ID: "w-a", Addr: "addr-a", Capacity: 2},
		{ID: "w-b", Addr: "addr-b", Capacity: 2},
	})
	if !errors.Is(err, rec.failErr) {
		t.Fatalf("Reconcile partial failure err = %v, want wrapped factory error", err)
	}
	if rec.dialCount() != 2 {
		t.Fatalf("dialCount = %d, want 2 (first created then second failed)", rec.dialCount())
	}
	clientA := rec.byAddr("addr-a")[0]
	if clientA.closeCountValue() != 1 {
		t.Fatalf("client A close count = %d, want 1 rollback close", clientA.closeCountValue())
	}
	if _, ok := sched.InstanceSnapshot("w-a"); ok {
		t.Fatal("partial reconcile left w-a registered in scheduler")
	}
	if _, ok := sched.InstanceSnapshot("w-b"); ok {
		t.Fatal("partial reconcile registered w-b")
	}

	rec.mu.Lock()
	rec.failErr = nil
	rec.mu.Unlock()
	if err := reg.Reconcile([]Instance{
		{ID: "w-a", Addr: "addr-a", Capacity: 2},
		{ID: "w-b", Addr: "addr-b", Capacity: 2},
	}); err != nil {
		t.Fatalf("retry Reconcile error = %v", err)
	}
	waitRegistryInstanceAvailable(t, sched, "w-a")
	waitRegistryInstanceAvailable(t, sched, "w-b")
}

func TestRegistryStopRejectsReconcileAndRestart(t *testing.T) {
	sched := newRegistryTestScheduler(t, 4, 0, time.Second)
	rec := &clientRecorder{}
	reg := newRegistryTest(t, sched, rec.newClient)
	if err := reg.Start(context.Background()); err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	reg.Stop()
	if err := reg.Reconcile([]Instance{{ID: "w1", Addr: "addr-w1", Capacity: 1}}); !errors.Is(err, ErrStopped) {
		t.Fatalf("Reconcile after Stop err = %v, want ErrStopped", err)
	}
	if err := reg.Start(context.Background()); !errors.Is(err, ErrStopped) {
		t.Fatalf("Start after Stop err = %v, want ErrStopped", err)
	}
}

func TestRegistryCanceledContextBlocksPendingActivation(t *testing.T) {
	// 父上下文取消但 Stop 尚未执行时，退休清理也不得把同 UID 的 pending 新实例激活。
	sched := newRegistryTestScheduler(t, 4, 0, time.Second)
	rec := &clientRecorder{}
	reg := newRegistryTest(t, sched, rec.newClient)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := reg.Start(ctx); err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	if err := reg.Reconcile([]Instance{{ID: "w1", Addr: "addr-old", Capacity: 1}}); err != nil {
		t.Fatalf("Reconcile old error = %v", err)
	}
	waitRegistryInstanceAvailable(t, sched, "w1")
	oldClient := rec.byAddr("addr-old")[0]

	probeEntered := make(chan struct{})
	probeRelease := make(chan struct{})
	var enteredOnce sync.Once
	var releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(probeRelease) }) })
	oldClient.setHealthFn(func(context.Context) (healthpb.HealthCheckResponse_ServingStatus, error) {
		enteredOnce.Do(func() { close(probeEntered) })
		<-probeRelease
		return healthpb.HealthCheckResponse_SERVING, nil
	})
	select {
	case <-probeEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("old probe did not enter blocked health check")
	}

	if err := reg.Reconcile(nil); err != nil {
		t.Fatalf("Reconcile removing old error = %v", err)
	}
	if err := reg.Reconcile([]Instance{{ID: "w1", Addr: "addr-new", Capacity: 1}}); err != nil {
		t.Fatalf("Reconcile pending replacement error = %v", err)
	}
	pendingClient := rec.byAddr("addr-new")[0]
	if rec.dialCount() != 2 {
		t.Fatalf("dialCount = %d, want 2", rec.dialCount())
	}

	cancel()
	releaseOnce.Do(func() { close(probeRelease) })
	waitRegistryClientClosed(t, oldClient)
	waitRegistryResolve(t, reg, "w1", nil)
	if _, ok := sched.InstanceSnapshot("w1"); ok {
		t.Fatal("pending instance was activated after parent context cancellation")
	}
	if pendingClient.closeCountValue() != 0 {
		t.Fatal("pending client closed before explicit Close")
	}
	closeCtx, closeCancel := context.WithTimeout(context.Background(), 5*time.Second)
	closeErr := reg.Close(closeCtx)
	closeCancel()
	if closeErr != nil {
		t.Fatalf("Close() error = %v", closeErr)
	}
	if got := pendingClient.closeCountValue(); got != 1 {
		t.Fatalf("pending client close count = %d, want 1", got)
	}
}

func TestRegistryClientCreationFailureStillRetiresRemovedInstance(t *testing.T) {
	// P1-01：已确认删除的 A 必须先停止新派发，不能让 C 的连接创建失败阻止 A 退休；
	// 未变化的 B 必须保持健康、连接与预留；A 的旧 Lease 仍可解析并完成，最后释放后连接只关闭一次。
	sched := newRegistryTestScheduler(t, 4, 0, time.Second)
	rec := &clientRecorder{}
	reg := newRegistryTest(t, sched, rec.newClient)
	if err := reg.Start(context.Background()); err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	if err := reg.Reconcile([]Instance{
		{ID: "uid-a", Addr: "addr-a", Capacity: 1},
		{ID: "uid-b", Addr: "addr-b", Capacity: 1},
	}); err != nil {
		t.Fatalf("Reconcile A,B error = %v", err)
	}
	waitRegistryInstanceAvailable(t, sched, "uid-a")
	waitRegistryInstanceAvailable(t, sched, "uid-b")
	clientA := rec.byAddr("addr-a")[0]
	clientB := rec.byAddr("addr-b")[0]

	ctx := context.Background()
	deadline := time.Now().Add(time.Hour)
	leaseA, err := sched.Submit(ctx, "mock-chat", deadline)
	if err != nil || leaseA.InstanceID() != "uid-a" {
		t.Fatalf("Submit A = (%v, %v), want uid-a", leaseA, err)
	}
	t.Cleanup(leaseA.Release)
	leaseB, err := sched.Submit(ctx, "mock-chat", deadline)
	if err != nil || leaseB.InstanceID() != "uid-b" {
		t.Fatalf("Submit B = (%v, %v), want uid-b", leaseB, err)
	}
	t.Cleanup(leaseB.Release)

	failErr := errors.New("synthetic dial failure for C")
	rec.mu.Lock()
	rec.failAddr = "addr-c"
	rec.failErr = failErr
	rec.mu.Unlock()
	err = reg.Reconcile([]Instance{
		{ID: "uid-b", Addr: "addr-b", Capacity: 1},
		{ID: "uid-c", Addr: "addr-c", Capacity: 1},
	})
	if !errors.Is(err, failErr) {
		t.Fatalf("Reconcile failed batch err = %v, want wrapped %v", err, failErr)
	}

	// A 已不在期望集合中：其账目因在途 Lease 可暂时保留，但必须不可派发。
	if snap, ok := sched.InstanceSnapshot("uid-a"); ok && snap.Available {
		t.Fatalf("removed A remained available after failed batch reconcile: %+v", snap)
	}
	snapB, ok := sched.InstanceSnapshot("uid-b")
	if !ok || !snapB.Available || snapB.LocalReserved != 1 {
		t.Fatalf("unchanged B snapshot = (%+v, %v), want available with local_reserved=1", snapB, ok)
	}
	if clientB.closeCountValue() != 0 {
		t.Fatal("unchanged B client was closed")
	}
	if u, _, ok := reg.Resolve("uid-b"); !ok || u != clientB {
		t.Fatalf("Resolve(B) = (%v, %v), want retained B client", u, ok)
	}
	if u, _, ok := reg.Resolve("uid-a"); !ok || u != clientA {
		t.Fatalf("Resolve(A) while lease held = (%v, %v), want old A client", u, ok)
	}
	if _, err := clientA.Generate(ctx, &inferencev1.GenerateRequest{Model: "mock-chat"}); err != nil {
		t.Fatalf("old A lease Generate error = %v", err)
	}

	// 释放 A 的 Lease 后，A 不得重新承接新派发；B 仍然满载，因此立即拒绝。
	leaseA.Release()
	if _, err := sched.Submit(ctx, "mock-chat", deadline); !errors.Is(err, scheduler.ErrCapacityFull) {
		t.Fatalf("Submit after releasing A lease err = %v, want ErrCapacityFull (A must not dispatch)", err)
	}
	waitRegistryClientClosed(t, clientA)
	if got := clientA.closeCountValue(); got != 1 {
		t.Fatalf("A client close count = %d, want 1", got)
	}
	waitRegistryResolve(t, reg, "uid-a", nil)
	leaseB.Release()

	// C 的工厂恢复后，后续协调可以正常创建并注册 C。
	rec.mu.Lock()
	rec.failErr = nil
	rec.mu.Unlock()
	if err := reg.Reconcile([]Instance{
		{ID: "uid-b", Addr: "addr-b", Capacity: 1},
		{ID: "uid-c", Addr: "addr-c", Capacity: 1},
	}); err != nil {
		t.Fatalf("retry Reconcile B,C error = %v", err)
	}
	waitRegistryInstanceAvailable(t, sched, "uid-c")
	if clientB.closeCountValue() != 0 {
		t.Fatal("unchanged B client was closed during retry")
	}
}

func TestRegistrySameUIDAddressChangeFailureStillStopsOldInstance(t *testing.T) {
	// P1-01：同 UID 更换地址时，新连接创建失败也不能让旧地址实例继续接流。
	sched := newRegistryTestScheduler(t, 4, 0, time.Second)
	rec := &clientRecorder{}
	reg := newRegistryTest(t, sched, rec.newClient)
	if err := reg.Start(context.Background()); err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	if err := reg.Reconcile([]Instance{{ID: "uid-a", Addr: "addr-old", Capacity: 1}}); err != nil {
		t.Fatalf("Reconcile old A error = %v", err)
	}
	waitRegistryInstanceAvailable(t, sched, "uid-a")
	oldClient := rec.byAddr("addr-old")[0]
	ctx := context.Background()
	deadline := time.Now().Add(time.Hour)
	lease, err := sched.Submit(ctx, "mock-chat", deadline)
	if err != nil {
		t.Fatalf("Submit old A error = %v", err)
	}
	t.Cleanup(lease.Release)

	failErr := errors.New("synthetic replacement dial failure")
	rec.mu.Lock()
	rec.failAddr = "addr-new"
	rec.failErr = failErr
	rec.mu.Unlock()
	err = reg.Reconcile([]Instance{{ID: "uid-a", Addr: "addr-new", Capacity: 1}})
	if !errors.Is(err, failErr) {
		t.Fatalf("replacement Reconcile err = %v, want wrapped %v", err, failErr)
	}
	if snap, ok := sched.InstanceSnapshot("uid-a"); ok && snap.Available {
		t.Fatalf("old UID instance remained available after replacement client failure: %+v", snap)
	}
	if u, _, ok := reg.Resolve("uid-a"); !ok || u != oldClient {
		t.Fatalf("Resolve(old A) = (%v, %v), want old client retained for lease", u, ok)
	}
	if _, err := oldClient.Generate(ctx, &inferencev1.GenerateRequest{Model: "mock-chat"}); err != nil {
		t.Fatalf("old A lease Generate error = %v", err)
	}
	lease.Release()
	waitRegistryClientClosed(t, oldClient)
	if got := oldClient.closeCountValue(); got != 1 {
		t.Fatalf("old A client close count = %d, want 1", got)
	}
	waitRegistryInstanceAbsent(t, sched, "uid-a")

	// 新地址连接恢复后，同 UID 可以重新经过健康确认并接流。
	rec.mu.Lock()
	rec.failErr = nil
	rec.mu.Unlock()
	if err := reg.Reconcile([]Instance{{ID: "uid-a", Addr: "addr-new", Capacity: 1}}); err != nil {
		t.Fatalf("replacement Reconcile retry error = %v", err)
	}
	waitRegistryInstanceAvailable(t, sched, "uid-a")
	newClient := rec.byAddr("addr-new")[0]
	if u, _, ok := reg.Resolve("uid-a"); !ok || u != newClient {
		t.Fatalf("Resolve(new A) = (%v, %v), want new client", u, ok)
	}
	newLease, err := sched.Submit(ctx, "mock-chat", deadline)
	if err != nil {
		t.Fatalf("Submit new A error = %v", err)
	}
	newLease.Release()
}

func isExpectedRegistrySubmitErr(err error) bool {
	return errors.Is(err, scheduler.ErrNoAvailableBackend) ||
		errors.Is(err, scheduler.ErrCapacityFull) ||
		errors.Is(err, scheduler.ErrQueueFull) ||
		errors.Is(err, scheduler.ErrQueueTimeout) ||
		errors.Is(err, scheduler.ErrRequestTimeout) ||
		errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, scheduler.ErrClosed)
}

func TestRegistryConcurrentReconcileAcquireReleaseAndStop(t *testing.T) {
	// F1-A12：并发全量协调、申请、解析、释放与停机不得泄漏连接、协程或注册账目。
	sched := newRegistryTestScheduler(t, 8, 4, 100*time.Millisecond)
	rec := &clientRecorder{}
	reg := newRegistryTest(t, sched, rec.newClient)
	if err := reg.Start(context.Background()); err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	variants := [][]Instance{
		{{ID: "w1", Addr: "addr-a", Capacity: 2}, {ID: "w2", Addr: "addr-b", Capacity: 2}},
		{{ID: "w1", Addr: "addr-a", Capacity: 2}, {ID: "w3", Addr: "addr-c", Capacity: 2}},
		{{ID: "w1", Addr: "addr-a2", Capacity: 2}, {ID: "w2", Addr: "addr-b", Capacity: 2}},
	}
	if err := reg.Reconcile(variants[0]); err != nil {
		t.Fatalf("initial Reconcile error = %v", err)
	}
	waitRegistryInstanceAvailable(t, sched, "w1")
	waitRegistryInstanceAvailable(t, sched, "w2")

	var stopRequested atomic.Bool
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(offset int) {
			defer wg.Done()
			for j := 0; ; j++ {
				if stopRequested.Load() {
					return
				}
				if err := reg.Reconcile(variants[(offset+j)%len(variants)]); err != nil {
					if errors.Is(err, ErrStopped) && stopRequested.Load() {
						return
					}
					t.Errorf("concurrent Reconcile error = %v", err)
					return
				}
				time.Sleep(time.Millisecond)
			}
		}(i)
	}
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 60; j++ {
				ctx, cancel := context.WithTimeout(context.Background(), 15*time.Millisecond)
				deadline := time.Now().Add(15 * time.Millisecond)
				lease, err := sched.Submit(ctx, "mock-chat", deadline)
				cancel()
				if err != nil {
					if !isExpectedRegistrySubmitErr(err) {
						t.Errorf("unexpected Submit error = %v", err)
						return
					}
					time.Sleep(time.Millisecond)
					continue
				}
				instanceID := lease.InstanceID()
				unary, _, ok := reg.Resolve(instanceID)
				if !ok || unary == nil {
					t.Errorf("Resolve(%q) failed for granted lease", instanceID)
					lease.Release()
					return
				}
				resp, genErr := unary.Generate(context.Background(), &inferencev1.GenerateRequest{Model: "mock-chat"})
				if genErr != nil || resp == nil {
					t.Errorf("Generate(%q) error = %v", instanceID, genErr)
				}
				lease.Release()
				time.Sleep(time.Millisecond)
			}
		}()
	}

	time.Sleep(40 * time.Millisecond)
	stopRequested.Store(true)
	reg.Stop()
	wg.Wait()
	closeCtx, closeCancel := context.WithTimeout(context.Background(), 5*time.Second)
	closeErr := reg.Close(closeCtx)
	closeCancel()
	if closeErr != nil {
		t.Fatalf("Close() error = %v", closeErr)
	}
	for _, client := range rec.all() {
		if got := client.closeCountValue(); got != 1 {
			t.Errorf("client %s close count = %d, want 1", client.addr, got)
		}
	}
	reg.mu.RLock()
	leftover := len(reg.active) + len(reg.pending) + len(reg.retiring) + len(reg.resolver)
	reg.mu.RUnlock()
	if leftover != 0 {
		t.Errorf("registry maps leftover after Close = %d, want 0", leftover)
	}
}
