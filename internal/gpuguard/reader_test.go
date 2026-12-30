package gpuguard

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestParseNvidiaSMIOutputValidation(t *testing.T) {
	const wantUUID = "GPU-11111111-2222-3333-4444-555555555555"

	t.Run("合法输出按 MiB 转为字节并校验 UUID 一致", func(t *testing.T) {
		sample, err := parseNvidiaSMIOutput(wantUUID, []byte(wantUUID+", 2048, 8192\n"))
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		const mib = 1024 * 1024
		if sample.UsedBytes != 2048*mib || sample.TotalBytes != 8192*mib {
			t.Fatalf("sample = %+v, want %d/%d", sample, 2048*mib, 8192*mib)
		}
	})

	t.Run("显式零值显存占用合法", func(t *testing.T) {
		sample, err := parseNvidiaSMIOutput(wantUUID, []byte(wantUUID+", 0, 16384\n"))
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if sample.UsedBytes != 0 || sample.TotalBytes != 16384*1024*1024 {
			t.Fatalf("sample = %+v", sample)
		}
	})

	invalidCases := []struct {
		name string
		out  string
	}{
		{"空输出", ""},
		{"UUID 不匹配拒绝静默回退到其他卡", "GPU-other-card, 100, 1000\n"},
		{"返回多行设备拒绝", wantUUID + ", 100, 1000\nGPU-other, 100, 1000\n"},
		{"列数不足", wantUUID + ", 100\n"},
		{"total 为 0", wantUUID + ", 0, 0\n"},
		{"used 大于 total", wantUUID + ", 2000, 1000\n"},
		{"非数字输出 N/A", wantUUID + ", [N/A], 8192\n"},
		{"MiB 换算字节溢出 uint64", wantUUID + ", 100, 18446744073709551615\n"},
	}

	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := parseNvidiaSMIOutput(wantUUID, []byte(tc.out)); err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
		})
	}
}

func TestSMIReaderExecAndTimeout(t *testing.T) {
	// D1-T08 & D1-T16：使用受控本地可执行脚本替代真实 nvidia-smi，
	// 验证安全 argv 传参（无 shell 拼接）、UUID 校验以及阻塞子进程受超时边界强杀。
	const wantUUID = "GPU-test-uuid-0001"
	tmpDir := t.TempDir()

	okScript := filepath.Join(tmpDir, "fake-nvidia-smi-ok")
	okContent := "#!/bin/sh\necho \"" + wantUUID + ", 1024, 4096\"\n"
	if err := os.WriteFile(okScript, []byte(okContent), 0o755); err != nil {
		t.Fatalf("write ok script: %v", err)
	}

	r, err := NewSMIReader(wantUUID, WithSMIBinary(okScript), WithSMITimeout(time.Second))
	if err != nil {
		t.Fatalf("NewSMIReader: %v", err)
	}
	defer r.Close()

	sample, err := r.ReadMemory(context.Background())
	if err != nil {
		t.Fatalf("ReadMemory(ok): %v", err)
	}
	if sample.UsedBytes != 1024*1024*1024 || sample.TotalBytes != 4096*1024*1024 {
		t.Fatalf("sample = %+v", sample)
	}

	// 阻塞脚本在短超时下必须被 CommandContext 终止，不得无限挂起。
	slowScript := filepath.Join(tmpDir, "fake-nvidia-smi-slow")
	if err := os.WriteFile(slowScript, []byte("#!/bin/sh\nsleep 10\n"), 0o755); err != nil {
		t.Fatalf("write slow script: %v", err)
	}
	slowReader, err := NewSMIReader(wantUUID, WithSMIBinary(slowScript), WithSMITimeout(80*time.Millisecond))
	if err != nil {
		t.Fatalf("NewSMIReader(slow): %v", err)
	}
	defer slowReader.Close()

	start := time.Now()
	if _, err := slowReader.ReadMemory(context.Background()); err == nil {
		t.Fatal("expected timeout error from slow nvidia-smi, got nil")
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("slow nvidia-smi took %v, expected bounded timeout", elapsed)
	}
}

func TestAutoReaderHappyPathAndNVMLFallback(t *testing.T) {
	// D1-T16：覆盖 NVML happy path、NVML 初始化失败回退至同 UUID nvidia-smi、
	// 以及 NVML 运行期采样失败回退至同 UUID nvidia-smi。
	const wantUUID = "GPU-auto-uuid-0002"

	t.Run("NVML 正常时不触发 nvidia-smi", func(t *testing.T) {
		var smiCreated atomic.Int32
		r, err := NewAutoReader(
			wantUUID,
			func(uuid string) (Reader, error) {
				if uuid != wantUUID {
					t.Errorf("nvml got uuid %q, want %q", uuid, wantUUID)
				}
				return &fakeReader{
					readFn: func(context.Context) (Sample, error) {
						return Sample{UsedBytes: 100, TotalBytes: 1000}, nil
					},
				}, nil
			},
			func(uuid string) (Reader, error) {
				smiCreated.Add(1)
				return &fakeReader{
					readFn: func(context.Context) (Sample, error) {
						return Sample{UsedBytes: 200, TotalBytes: 1000}, nil
					},
				}, nil
			},
			nil,
		)
		if err != nil {
			t.Fatalf("NewAutoReader: %v", err)
		}
		defer r.Close()

		sample, err := r.ReadMemory(context.Background())
		if err != nil {
			t.Fatalf("ReadMemory: %v", err)
		}
		if sample.UsedBytes != 100 {
			t.Fatalf("UsedBytes = %d, want 100 from NVML", sample.UsedBytes)
		}
		if smiCreated.Load() != 0 {
			t.Fatalf("smiFactory called %d times, want 0", smiCreated.Load())
		}
	})

	t.Run("NVML 初始化失败时自动回退至同 UUID 的 nvidia-smi", func(t *testing.T) {
		var gotSMIUuid string
		r, err := NewAutoReader(
			wantUUID,
			func(uuid string) (Reader, error) {
				return nil, ErrNVMLUnavailable
			},
			func(uuid string) (Reader, error) {
				gotSMIUuid = uuid
				return &fakeReader{
					readFn: func(context.Context) (Sample, error) {
						return Sample{UsedBytes: 300, TotalBytes: 1000}, nil
					},
				}, nil
			},
			nil,
		)
		if err != nil {
			t.Fatalf("NewAutoReader: %v", err)
		}
		defer r.Close()

		sample, err := r.ReadMemory(context.Background())
		if err != nil {
			t.Fatalf("ReadMemory: %v", err)
		}
		if gotSMIUuid != wantUUID {
			t.Fatalf("fallback smi uuid = %q, want %q", gotSMIUuid, wantUUID)
		}
		if sample.UsedBytes != 300 {
			t.Fatalf("UsedBytes = %d, want 300 from fallback smi", sample.UsedBytes)
		}
	})

	t.Run("NVML 运行期失败时自动回退至同 UUID 的 nvidia-smi", func(t *testing.T) {
		var nvmlClosed, smiClosed atomic.Int32
		r, err := NewAutoReader(
			wantUUID,
			func(uuid string) (Reader, error) {
				return &fakeReader{
					readFn: func(context.Context) (Sample, error) {
						return Sample{}, errors.New("nvml device lost")
					},
					closeFn: func() error {
						nvmlClosed.Add(1)
						return nil
					},
				}, nil
			},
			func(uuid string) (Reader, error) {
				if uuid != wantUUID {
					t.Errorf("fallback smi got uuid %q, want %q", uuid, wantUUID)
				}
				return &fakeReader{
					readFn: func(context.Context) (Sample, error) {
						return Sample{UsedBytes: 400, TotalBytes: 1000}, nil
					},
					closeFn: func() error {
						smiClosed.Add(1)
						return nil
					},
				}, nil
			},
			nil,
		)
		if err != nil {
			t.Fatalf("NewAutoReader: %v", err)
		}

		sample, err := r.ReadMemory(context.Background())
		if err != nil {
			t.Fatalf("ReadMemory: %v", err)
		}
		if sample.UsedBytes != 400 {
			t.Fatalf("UsedBytes = %d, want 400 from runtime fallback smi", sample.UsedBytes)
		}
		if err := r.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if nvmlClosed.Load() != 1 || smiClosed.Load() != 1 {
			t.Fatalf("close counts nvml=%d smi=%d, want 1 and 1", nvmlClosed.Load(), smiClosed.Load())
		}
	})
}

func TestNVMLReaderGracefulWithoutDriverOrInvalidUUID(t *testing.T) {
	// 无 NVIDIA 驱动环境（如 Intel 核显 WSL / CI）下构建与调用必须安全返回明确错误，绝不 panic。
	if _, err := NewNVMLReader(""); err == nil {
		t.Fatal("NewNVMLReader(\"\") expected error, got nil")
	}
	r, err := NewNVMLReader("GPU-nonexistent-0000")
	if err == nil {
		_ = r.Close()
		t.Fatal("expected error for nonexistent GPU UUID or missing NVML library")
	}
	if !strings.Contains(err.Error(), "nvml") {
		t.Fatalf("error %q should mention nvml", err.Error())
	}
}
