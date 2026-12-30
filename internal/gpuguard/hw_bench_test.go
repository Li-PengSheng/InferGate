package gpuguard

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"
)

const envRealGPUUUID = "INFERGATE_REAL_GPU_UUID"

// TestRealGPUCompareNVMLAndNvidiaSMI 仅在显式设置 INFERGATE_REAL_GPU_UUID 的真机 NVIDIA 环境下运行，
// 用于对照同一物理 GPU UUID 的 NVML 与 nvidia-smi 显存读数及单次采样耗时；默认离线/CI 自动跳过。
func TestRealGPUCompareNVMLAndNvidiaSMI(t *testing.T) {
	uuid := strings.TrimSpace(os.Getenv(envRealGPUUUID))
	if uuid == "" {
		t.Skipf("real NVIDIA GPU comparison skipped: set %s to run on physical GPU", envRealGPUUUID)
	}

	nvmlR, err := NewNVMLReader(uuid)
	if err != nil {
		t.Fatalf("NewNVMLReader(%s): %v", uuid, err)
	}
	defer nvmlR.Close()

	smiR, err := NewSMIReader(uuid)
	if err != nil {
		t.Fatalf("NewSMIReader(%s): %v", uuid, err)
	}
	defer smiR.Close()

	t0 := time.Now()
	nvmlSample, err := nvmlR.ReadMemory(context.Background())
	nvmlDur := time.Since(t0)
	if err != nil {
		t.Fatalf("NVML ReadMemory: %v", err)
	}

	t1 := time.Now()
	smiSample, err := smiR.ReadMemory(context.Background())
	smiDur := time.Since(t1)
	if err != nil {
		t.Fatalf("nvidia-smi ReadMemory: %v", err)
	}

	t.Logf("uuid=%s nvml=(used=%d total=%d dur=%v) nvidia-smi=(used=%d total=%d dur=%v)",
		uuid, nvmlSample.UsedBytes, nvmlSample.TotalBytes, nvmlDur,
		smiSample.UsedBytes, smiSample.TotalBytes, smiDur)

	if nvmlSample.TotalBytes == 0 || smiSample.TotalBytes == 0 {
		t.Fatalf("expected non-zero total bytes: nvml=%+v smi=%+v", nvmlSample, smiSample)
	}
}

func BenchmarkRealGPUNVMLSample(b *testing.B) {
	uuid := strings.TrimSpace(os.Getenv(envRealGPUUUID))
	if uuid == "" {
		b.Skipf("real NVIDIA GPU benchmark skipped: set %s to run on physical GPU", envRealGPUUUID)
	}
	r, err := NewNVMLReader(uuid)
	if err != nil {
		b.Fatalf("NewNVMLReader(%s): %v", uuid, err)
	}
	defer r.Close()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := r.ReadMemory(context.Background()); err != nil {
			b.Fatalf("NVML ReadMemory: %v", err)
		}
	}
}

func BenchmarkRealGPUNvidiaSMISample(b *testing.B) {
	uuid := strings.TrimSpace(os.Getenv(envRealGPUUUID))
	if uuid == "" {
		b.Skipf("real NVIDIA GPU benchmark skipped: set %s to run on physical GPU", envRealGPUUUID)
	}
	r, err := NewSMIReader(uuid)
	if err != nil {
		b.Fatalf("NewSMIReader(%s): %v", uuid, err)
	}
	defer r.Close()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := r.ReadMemory(context.Background()); err != nil {
			b.Fatalf("nvidia-smi ReadMemory: %v", err)
		}
	}
}
