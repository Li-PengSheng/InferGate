package scheduler

import "testing"

func TestSchedulerReadyReflectsClose(t *testing.T) {
	var nilScheduler *Scheduler
	if nilScheduler.Ready() {
		t.Fatal("nil scheduler Ready() = true, want false")
	}

	s := newTestScheduler(t, Config{
		Pools: []PoolConfig{{
			Name:             "local",
			Capacity:         1,
			QueueCapacity:    0,
			DynamicInstances: true,
		}},
	})
	if !s.Ready() {
		t.Fatal("Ready() after New = false, want true")
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	if s.Ready() {
		t.Fatal("Ready() after Close = true, want false")
	}
	if err := s.Close(); err != nil {
		t.Fatalf("second Close() error = %v", err)
	}
	if s.Ready() {
		t.Fatal("Ready() after repeated Close = true, want false")
	}
}
