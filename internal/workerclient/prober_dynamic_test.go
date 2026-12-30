package workerclient

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	inferencev1 "github.com/Li-PengSheng/InferGate/gen/inference/v1"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

type proberEvent struct {
	id     string
	update HealthUpdate
}

func waitProberAvailable(t *testing.T, events <-chan proberEvent, id string, timeout time.Duration) {
	t.Helper()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		select {
		case ev := <-events:
			if ev.id == id && ev.update.Available {
				return
			}
		case <-timer.C:
			t.Fatalf("prober did not report %s available within %v", id, timeout)
		}
	}
}

func TestProberDynamicAddRemoveAfterStart(t *testing.T) {
	events := make(chan proberEvent, 64)
	prober := NewProber(nil, func(id string, update HealthUpdate) {
		events <- proberEvent{id: id, update: update}
	}, WithProbeInterval(5*time.Millisecond), WithProbeTimeout(100*time.Millisecond))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	prober.Start(ctx)

	healthyTarget := func(workerID string) *fakeProbeTarget {
		return &fakeProbeTarget{statusFn: func(context.Context) (*inferencev1.StatusResponse, error) {
			return healthyStatus(workerID, time.Now()), nil
		}}
	}
	if err := prober.AddInstance("worker-a", healthyTarget("proc-a")); err != nil {
		t.Fatalf("AddInstance after Start error = %v", err)
	}
	waitProberAvailable(t, events, "worker-a", time.Second)

	done, ok := prober.RemoveInstance("worker-a")
	if !ok {
		t.Fatal("RemoveInstance(worker-a) returned ok=false")
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("worker-a probe loop did not stop after RemoveInstance")
	}

	// 旧探测循环退出后，同一实例 ID 可以重新加入并独立完成新的两次健康确认。
	if err := prober.AddInstance("worker-a", healthyTarget("proc-a-new")); err != nil {
		t.Fatalf("AddInstance(worker-a) after removal error = %v", err)
	}
	waitProberAvailable(t, events, "worker-a", time.Second)
}

func TestProberRemovedInstanceCannotBeReaddedUntilProbeStops(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	var enteredOnce sync.Once
	blockingTarget := &fakeProbeTarget{
		healthFn: func(ctx context.Context) (healthpb.HealthCheckResponse_ServingStatus, error) {
			enteredOnce.Do(func() { close(entered) })
			<-release
			return healthpb.HealthCheckResponse_UNKNOWN, errors.New("released after removal")
		},
	}

	events := make(chan proberEvent, 16)
	prober := NewProber(nil, func(id string, update HealthUpdate) {
		events <- proberEvent{id: id, update: update}
	}, WithProbeInterval(10*time.Millisecond), WithProbeTimeout(5*time.Second))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	prober.Start(ctx)

	if err := prober.AddInstance("worker-a", blockingTarget); err != nil {
		t.Fatalf("AddInstance(worker-a) error = %v", err)
	}
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("worker-a probe did not enter health check")
	}

	done, ok := prober.RemoveInstance("worker-a")
	if !ok {
		t.Fatal("RemoveInstance(worker-a) returned ok=false")
	}
	// 旧探测循环仍在运行期间，不得用同一 ID 注册新目标，否则旧回调可能与新实例混淆。
	if err := prober.AddInstance("worker-a", &fakeProbeTarget{}); !errors.Is(err, ErrProbeInstanceExists) {
		t.Fatalf("AddInstance(worker-a) while old probe running err = %v, want ErrProbeInstanceExists", err)
	}

	close(release)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("worker-a probe loop did not stop after release")
	}
	// 旧目标在取消后返回，不得发布任何可用性更新。
	for {
		select {
		case ev := <-events:
			if ev.id == "worker-a" && ev.update.Available {
				t.Fatal("removed probe delivered available update")
			}
		default:
			goto readd
		}
	}

readd:
	newTarget := &fakeProbeTarget{statusFn: func(context.Context) (*inferencev1.StatusResponse, error) {
		return healthyStatus("proc-a-new", time.Now()), nil
	}}
	if err := prober.AddInstance("worker-a", newTarget); err != nil {
		t.Fatalf("AddInstance(worker-a) after old probe stopped error = %v", err)
	}
	waitProberAvailable(t, events, "worker-a", time.Second)
}

func TestProberAddRejectedAfterStopWhileWaitInProgress(t *testing.T) {
	entered := make(chan struct{})
	cancelSeen := make(chan struct{})
	release := make(chan struct{})
	var enteredOnce sync.Once
	var cancelOnce sync.Once
	target := &fakeProbeTarget{
		healthFn: func(ctx context.Context) (healthpb.HealthCheckResponse_ServingStatus, error) {
			enteredOnce.Do(func() { close(entered) })
			<-ctx.Done()
			cancelOnce.Do(func() { close(cancelSeen) })
			<-release
			return healthpb.HealthCheckResponse_UNKNOWN, ctx.Err()
		},
	}

	prober := NewProber(map[string]ProbeTarget{"slow": target}, nil,
		WithProbeInterval(time.Second), WithProbeTimeout(5*time.Second))
	prober.Start(context.Background())
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("slow probe did not enter health check")
	}

	stopDone := make(chan struct{})
	go func() {
		defer close(stopDone)
		prober.Stop()
	}()

	select {
	case <-cancelSeen:
	case <-time.After(time.Second):
		t.Fatal("Stop did not cancel the in-flight probe")
	}

	// Stop 已置 stopped 且正阻塞在 wg.Wait；此窗口内新增不得调用 wg.Add 或启动探测协程。
	for i := 0; i < 10; i++ {
		if err := prober.AddInstance("after-stop", &fakeProbeTarget{}); !errors.Is(err, ErrProberStopped) {
			t.Fatalf("AddInstance during Stop err = %v, want ErrProberStopped", err)
		}
	}

	close(release)
	select {
	case <-stopDone:
	case <-time.After(time.Second):
		t.Fatal("Stop did not return after in-flight probe released")
	}
	if err := prober.AddInstance("after-stop", &fakeProbeTarget{}); !errors.Is(err, ErrProberStopped) {
		t.Fatalf("AddInstance after Stop err = %v, want ErrProberStopped", err)
	}
}
