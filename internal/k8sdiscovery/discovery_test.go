package k8sdiscovery

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Li-PengSheng/InferGate/internal/workerregistry"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes/fake"
	discoveryv1client "k8s.io/client-go/kubernetes/typed/discovery/v1"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
)

// watchListUnsupported 包装 fake typed client，显式声明不支持 WatchList 语义，
// 使反射器使用传统 List/Watch 路径；真实 typed client 仍保留客户端库的默认探测行为。
type watchListUnsupported struct {
	discoveryv1client.DiscoveryV1Interface
}

func (watchListUnsupported) IsWatchListSemanticsUnSupported() bool { return true }

func fakeDiscoveryV1(client *fake.Clientset) discoveryv1client.DiscoveryV1Interface {
	return watchListUnsupported{client.DiscoveryV1()}
}

type recordingReconciler struct {
	mu   sync.Mutex
	sets [][]workerregistry.Instance
	ch   chan []workerregistry.Instance
}

func newRecordingReconciler() *recordingReconciler {
	return &recordingReconciler{ch: make(chan []workerregistry.Instance, 32)}
}

func (r *recordingReconciler) Reconcile(desired []workerregistry.Instance) error {
	cp := append([]workerregistry.Instance(nil), desired...)
	r.mu.Lock()
	r.sets = append(r.sets, cp)
	r.mu.Unlock()
	select {
	case r.ch <- cp:
	default:
	}
	return nil
}

func (r *recordingReconciler) recorded() [][]workerregistry.Instance {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([][]workerregistry.Instance, len(r.sets))
	for i := range r.sets {
		out[i] = append([]workerregistry.Instance(nil), r.sets[i]...)
	}
	return out
}

func waitForInstances(t *testing.T, ch <-chan []workerregistry.Instance, want []workerregistry.Instance, timeout time.Duration) {
	t.Helper()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		select {
		case got := <-ch:
			if sameInstances(got, want) {
				return
			}
		case <-timer.C:
			t.Fatalf("timed out waiting for instances %+v", want)
		}
	}
}

func newTestDiscoverer(t *testing.T, client discoveryv1client.DiscoveryV1Interface, rec Reconciler) *Discoverer {
	t.Helper()
	d, err := New(Config{
		Namespace:   testNamespace,
		Service:     testService,
		PortName:    testPortName,
		Capacity:    testCapacity,
		Reconciler:  rec,
		Client:      client,
		SyncTimeout: 2 * time.Second,
		Logger:      slog.New(slog.DiscardHandler),
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	t.Cleanup(d.Stop)
	return d
}

func startTestDiscoverer(t *testing.T, d *Discoverer) context.CancelFunc {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	if err := d.Start(ctx); err != nil {
		cancel()
		t.Fatalf("Start() error = %v", err)
	}
	t.Cleanup(cancel)
	return cancel
}

func TestDiscovererReconcilesInitialSlicesAndFiltersByLabel(t *testing.T) {
	client := fake.NewSimpleClientset(
		testSlice("slice-a", testNamespace, testService, testEndpoint("uid-a", "10.0.0.1")),
		testSlice("slice-other", testNamespace, "other-service", testEndpoint("uid-other", "10.0.0.2")),
		testSlice("slice-other-ns", "other-ns", testService, testEndpoint("uid-other-ns", "10.0.0.3")),
	)
	rec := newRecordingReconciler()
	d := newTestDiscoverer(t, fakeDiscoveryV1(client), rec)
	startTestDiscoverer(t, d)

	want := []workerregistry.Instance{{ID: "uid-a", Addr: "10.0.0.1:50051", Capacity: testCapacity}}
	waitForInstances(t, rec.ch, want, 3*time.Second)

	// 断言 List/Watch 都携带 Service 名称标签过滤与目标 namespace，而不是等待客户端侧过滤。
	wantSelector := discoveryv1.LabelServiceName + "=" + testService
	deadline := time.Now().Add(3 * time.Second)
	listSeen, watchSeen := false, false
	for time.Now().Before(deadline) && !(listSeen && watchSeen) {
		for _, action := range client.Actions() {
			if action.GetResource().Resource != "endpointslices" {
				continue
			}
			if action.GetNamespace() != testNamespace {
				t.Fatalf("action namespace = %q, want %q", action.GetNamespace(), testNamespace)
			}
			switch a := action.(type) {
			case k8stesting.ListAction:
				if got := a.GetListRestrictions().Labels.String(); got != wantSelector {
					t.Fatalf("List label selector = %q, want %q", got, wantSelector)
				}
				listSeen = true
			case k8stesting.WatchAction:
				if got := a.GetWatchRestrictions().Labels.String(); got != wantSelector {
					t.Fatalf("Watch label selector = %q, want %q", got, wantSelector)
				}
				watchSeen = true
			}
		}
		if !listSeen || !watchSeen {
			time.Sleep(5 * time.Millisecond)
		}
	}
	if !listSeen || !watchSeen {
		t.Fatalf("List/Watch label selector action missing: list=%v watch=%v", listSeen, watchSeen)
	}
}

func TestDiscovererTracksAddUpdateDeleteAndEmptySet(t *testing.T) {
	client := fake.NewSimpleClientset()
	rec := newRecordingReconciler()
	d := newTestDiscoverer(t, fakeDiscoveryV1(client), rec)
	startTestDiscoverer(t, d)
	ctx := context.Background()

	// 初始空集合也必须协调一次，证明空集合来自缓存而不是跳过协调。
	waitForInstances(t, rec.ch, []workerregistry.Instance{}, 3*time.Second)

	slice := testSlice("slice-a", testNamespace, testService, testEndpoint("uid-a", "10.0.0.1"))
	if _, err := client.DiscoveryV1().EndpointSlices(testNamespace).Create(ctx, slice, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create slice: %v", err)
	}
	wantA := []workerregistry.Instance{{ID: "uid-a", Addr: "10.0.0.1:50051", Capacity: testCapacity}}
	waitForInstances(t, rec.ch, wantA, 3*time.Second)

	updated := slice.DeepCopy()
	updated.Endpoints = append(updated.Endpoints, testEndpoint("uid-b", "10.0.0.2"))
	if _, err := client.DiscoveryV1().EndpointSlices(testNamespace).Update(ctx, updated, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("update slice: %v", err)
	}
	wantAB := []workerregistry.Instance{
		{ID: "uid-a", Addr: "10.0.0.1:50051", Capacity: testCapacity},
		{ID: "uid-b", Addr: "10.0.0.2:50051", Capacity: testCapacity},
	}
	waitForInstances(t, rec.ch, wantAB, 3*time.Second)

	// 重复切片（迁移期间同一 UID 同时出现）必须去重；删除原切片后仍由副本维持同一期望集合。
	duplicate := testSlice("slice-b", testNamespace, testService, updated.Endpoints...)
	if _, err := client.DiscoveryV1().EndpointSlices(testNamespace).Create(ctx, duplicate, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create duplicate slice: %v", err)
	}
	waitForInstances(t, rec.ch, wantAB, 3*time.Second)
	if err := client.DiscoveryV1().EndpointSlices(testNamespace).Delete(ctx, "slice-a", metav1.DeleteOptions{}); err != nil {
		t.Fatalf("delete original slice: %v", err)
	}
	waitForInstances(t, rec.ch, wantAB, 3*time.Second)
	if err := client.DiscoveryV1().EndpointSlices(testNamespace).Delete(ctx, "slice-b", metav1.DeleteOptions{}); err != nil {
		t.Fatalf("delete duplicate slice: %v", err)
	}
	waitForInstances(t, rec.ch, []workerregistry.Instance{}, 3*time.Second)
}

type transientFailReconciler struct {
	failures atomic.Int32
	calls    atomic.Int32
	success  chan []workerregistry.Instance
}

func (r *transientFailReconciler) Reconcile(desired []workerregistry.Instance) error {
	r.calls.Add(1)
	if r.failures.Add(-1) >= 0 {
		return errors.New("simulated transient reconcile failure")
	}
	select {
	case r.success <- append([]workerregistry.Instance(nil), desired...):
	default:
	}
	return nil
}

func TestDiscovererRetriesReconcileFailureWithoutNewEvent(t *testing.T) {
	client := fake.NewSimpleClientset(testSlice("slice-a", testNamespace, testService, testEndpoint("uid-a", "10.0.0.1")))
	rec := &transientFailReconciler{success: make(chan []workerregistry.Instance, 1)}
	rec.failures.Store(2)
	d := newTestDiscoverer(t, fakeDiscoveryV1(client), rec)
	d.retryInitial = 10 * time.Millisecond
	d.retryMax = 20 * time.Millisecond
	startTestDiscoverer(t, d)

	select {
	case got := <-rec.success:
		want := []workerregistry.Instance{{ID: "uid-a", Addr: "10.0.0.1:50051", Capacity: testCapacity}}
		if !sameInstances(got, want) {
			t.Fatalf("recovered reconcile = %+v, want %+v", got, want)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("reconcile did not recover without a new EndpointSlice event")
	}
	if got := rec.failures.Load(); got > 0 {
		t.Fatalf("remaining simulated failures = %d, want <= 0", got)
	}
	if got := rec.calls.Load(); got < 3 {
		t.Fatalf("reconcile calls = %d, want at least 3 (2 failures + 1 success)", got)
	}
}

func TestDiscovererStartSyncFailuresAreBoundedAndCleaned(t *testing.T) {
	t.Run("cache sync timeout", func(t *testing.T) {
		client := fake.NewSimpleClientset()
		var lists atomic.Int32
		client.PrependReactor("list", "endpointslices", func(k8stesting.Action) (bool, runtime.Object, error) {
			lists.Add(1)
			return true, nil, errors.New("simulated list failure")
		})
		rec := newRecordingReconciler()
		d := newTestDiscoverer(t, fakeDiscoveryV1(client), rec)
		d.syncTimeout = 100 * time.Millisecond
		started := time.Now()
		err := d.Start(context.Background())
		if err == nil || !strings.Contains(err.Error(), "cache sync") {
			t.Fatalf("Start() error = %v, want cache sync error", err)
		}
		if !strings.Contains(err.Error(), "timed out") || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Start() error = %v, want explicit sync timeout attribution (deadline exceeded)", err)
		}
		if errors.Is(err, context.Canceled) {
			t.Fatalf("Start() error = %v, sync timeout must not be attributed to a canceled parent context", err)
		}
		if elapsed := time.Since(started); elapsed > 2*time.Second {
			t.Fatalf("Start() took %s, want bounded sync timeout", elapsed)
		}
		if sets := rec.recorded(); len(sets) != 0 {
			t.Fatalf("reconcile called %d time(s) after sync failure, want 0", len(sets))
		}
		if lists.Load() == 0 {
			t.Fatal("informer never attempted list")
		}
		d.Stop()
	})

	t.Run("canceled context", func(t *testing.T) {
		client := fake.NewSimpleClientset()
		rec := newRecordingReconciler()
		d := newTestDiscoverer(t, fakeDiscoveryV1(client), rec)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		err := d.Start(ctx)
		if err == nil || !errors.Is(err, context.Canceled) {
			t.Fatalf("Start() error = %v, want context.Canceled", err)
		}
		if errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "canceled") {
			t.Fatalf("Start() error = %v, want canceled parent context attribution", err)
		}
		d.Stop()
		if sets := rec.recorded(); len(sets) != 0 {
			t.Fatalf("reconcile called %d time(s) after canceled start, want 0", len(sets))
		}
	})
}

func TestDiscovererRecoversAfterWatchErrorWithoutEmptyReconcile(t *testing.T) {
	initial := testSlice("slice-a", testNamespace, testService, testEndpoint("uid-a", "10.0.0.1"))
	client := fake.NewSimpleClientset(initial)
	watchers := make(chan *watch.FakeWatcher, 4)
	client.PrependWatchReactor("endpointslices", func(k8stesting.Action) (bool, watch.Interface, error) {
		w := watch.NewFake()
		watchers <- w
		return true, w, nil
	})
	rec := newRecordingReconciler()
	d := newTestDiscoverer(t, fakeDiscoveryV1(client), rec)
	startTestDiscoverer(t, d)
	wantA := []workerregistry.Instance{{ID: "uid-a", Addr: "10.0.0.1:50051", Capacity: testCapacity}}
	waitForInstances(t, rec.ch, wantA, 3*time.Second)

	var watcher *watch.FakeWatcher
	select {
	case watcher = <-watchers:
	case <-time.After(3 * time.Second):
		t.Fatal("informer did not start watch")
	}

	// 只写 tracker、不经过自定义 watch，模拟监听中断期间 API 状态已变化；
	// 随后注入 410 Gone，强制 reflector 重新 List 并从缓存恢复。
	client.DiscoveryV1().EndpointSlices(testNamespace).Create(context.Background(), testSlice("slice-b", testNamespace, testService, testEndpoint("uid-b", "10.0.0.2")), metav1.CreateOptions{})
	go func() {
		watcher.Error(&metav1.Status{
			Status:  metav1.StatusFailure,
			Reason:  metav1.StatusReasonExpired,
			Message: "simulated watch expiration",
			Code:    410,
		})
	}()

	wantAB := []workerregistry.Instance{
		{ID: "uid-a", Addr: "10.0.0.1:50051", Capacity: testCapacity},
		{ID: "uid-b", Addr: "10.0.0.2:50051", Capacity: testCapacity},
	}
	waitForInstances(t, rec.ch, wantAB, 3*time.Second)

	for _, set := range rec.recorded() {
		if len(set) == 0 {
			t.Fatalf("reconcile received empty set during watch interruption: %+v", rec.recorded())
		}
	}
}

func TestDiscovererStopPreventsFurtherReconcile(t *testing.T) {
	client := fake.NewSimpleClientset(testSlice("slice-a", testNamespace, testService, testEndpoint("uid-a", "10.0.0.1")))
	rec := newRecordingReconciler()
	d := newTestDiscoverer(t, fakeDiscoveryV1(client), rec)
	startTestDiscoverer(t, d)
	wantA := []workerregistry.Instance{{ID: "uid-a", Addr: "10.0.0.1:50051", Capacity: testCapacity}}
	waitForInstances(t, rec.ch, wantA, 3*time.Second)

	d.Stop()
	before := len(rec.recorded())
	if _, err := client.DiscoveryV1().EndpointSlices(testNamespace).Create(context.Background(), testSlice("slice-b", testNamespace, testService, testEndpoint("uid-b", "10.0.0.2")), metav1.CreateOptions{}); err != nil {
		t.Fatalf("create slice after stop: %v", err)
	}
	time.Sleep(150 * time.Millisecond)
	if after := len(rec.recorded()); after != before {
		t.Fatalf("reconcile calls after Stop = %d, want unchanged %d", after, before)
	}
	d.Stop() // 幂等
}

func TestDiscovererEventHandlerIsNonBlockingAndCoalesced(t *testing.T) {
	d := newTestDiscoverer(t, fakeDiscoveryV1(fake.NewSimpleClientset()), newRecordingReconciler())
	for i := 0; i < 10000; i++ {
		d.enqueue(&discoveryv1.EndpointSlice{})
	}
	d.enqueue(cache.DeletedFinalStateUnknown{Key: "ns/name"}) // tombstone 不解析、不阻塞
	select {
	case <-d.notify:
	default:
		t.Fatal("notify channel not signaled")
	}
	select {
	case <-d.notify:
		t.Fatal("events were not coalesced into a single notification")
	default:
	}
}
