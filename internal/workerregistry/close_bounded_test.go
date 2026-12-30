package workerregistry

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestRegistryCloseTimesOutWithHeldLeaseAndReclaimsSafely(t *testing.T) {
	// P1-02：持有 Lease 时 Close 必须在明确预算内强制回收并返回 ErrCloseTimeout，
	// 同 UID pending 新实例绝不能激活；强停后的延迟 Lease.Release 必须安全、无下溢且不重复关闭连接。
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

	lease, err := sched.Submit(context.Background(), "mock-chat", time.Now().Add(time.Hour))
	if err != nil {
		t.Fatalf("Submit error = %v", err)
	}
	t.Cleanup(lease.Release)

	// 同 UID 换地址产生 pending 新连接；旧实例仍有 Lease，因此旧化身尚未完成回收。
	if err := reg.Reconcile([]Instance{{ID: "w1", Addr: "addr-new", Capacity: 1}}); err != nil {
		t.Fatalf("Reconcile pending replacement error = %v", err)
	}
	if rec.dialCount() != 2 {
		t.Fatalf("dialCount = %d, want 2 (old + pending)", rec.dialCount())
	}
	pendingClient := rec.byAddr("addr-new")[0]
	if u, _, ok := reg.Resolve("w1"); !ok || u != oldClient {
		t.Fatalf("Resolve(w1) while old lease held = (%v, %v), want old client", u, ok)
	}

	closeCtx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	closeErrCh := make(chan error, 1)
	go func() { closeErrCh <- reg.Close(closeCtx) }()

	var closeErr error
	select {
	case closeErr = <-closeErrCh:
	case <-time.After(2 * time.Second):
		// 保证异常路径也有界收尾：释放 Lease 后等待 Close 返回，再把失败报告给测试。
		lease.Release()
		select {
		case <-closeErrCh:
		case <-time.After(2 * time.Second):
		}
		t.Fatal("Close did not return within bounded window while lease held")
	}
	if !errors.Is(closeErr, ErrCloseTimeout) {
		t.Fatalf("Close() err = %v, want ErrCloseTimeout", closeErr)
	}
	if got := oldClient.closeCountValue(); got != 1 {
		t.Fatalf("old client close count = %d, want 1", got)
	}
	if got := pendingClient.closeCountValue(); got != 1 {
		t.Fatalf("pending client close count = %d, want 1", got)
	}
	if _, _, ok := reg.Resolve("w1"); ok {
		t.Fatal("resolver still has an instance after Close")
	}

	// 强停返回后旧 Lease 释放仍安全：不得下溢、不得再次关闭连接、不得让 pending 变成新实例。
	lease.Release()
	waitRegistryInstanceAbsent(t, sched, "w1")
	if got := oldClient.closeCountValue(); got != 1 {
		t.Fatalf("old client close count after late release = %d, want 1", got)
	}
	if got := pendingClient.closeCountValue(); got != 1 {
		t.Fatalf("pending client close count after late release = %d, want 1", got)
	}
	if _, ok := sched.InstanceSnapshot("w1"); ok {
		t.Fatal("pending instance appeared after forced close and late lease release")
	}
}
