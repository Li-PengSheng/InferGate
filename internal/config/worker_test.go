package config

import (
	"math"
	"strconv"
	"strings"
	"testing"
)

func TestLoadWorkerDefaultsAndOverrides(t *testing.T) {
	tests := []struct {
		name string
		env  map[string]string
		want WorkerConfig
	}{
		{
			name: "未设置环境变量时使用内置默认值",
			env:  nil,
			want: WorkerConfig{
				AdminAddr:      DefaultWorkerAdminAddr,
				GRPCAddr:       DefaultWorkerGRPCAddr,
				MaxConcurrency: DefaultWorkerMaxConcurrency,
			},
		},
		{
			name: "合法覆盖全部配置",
			env: map[string]string{
				EnvWorkerAdminAddr:      "127.0.0.1:19091",
				EnvWorkerGRPCAddr:       "127.0.0.1:50052",
				EnvWorkerMaxConcurrency: "8",
			},
			want: WorkerConfig{
				AdminAddr:      "127.0.0.1:19091",
				GRPCAddr:       "127.0.0.1:50052",
				MaxConcurrency: 8,
			},
		},
		{
			name: "IPv4 与 IPv6 使用相同端口但不同主机允许启动",
			env: map[string]string{
				EnvWorkerAdminAddr:      "127.0.0.1:19091",
				EnvWorkerGRPCAddr:       "[::1]:19091",
				EnvWorkerMaxConcurrency: "1",
			},
			want: WorkerConfig{
				AdminAddr:      "127.0.0.1:19091",
				GRPCAddr:       "[::1]:19091",
				MaxConcurrency: 1,
			},
		},
		{
			name: "合法空主机与 IPv6 回环地址",
			env: map[string]string{
				EnvWorkerAdminAddr: ":8080",
				EnvWorkerGRPCAddr:  "[::1]:8080",
			},
			want: WorkerConfig{
				AdminAddr:      ":8080",
				GRPCAddr:       "[::1]:8080",
				MaxConcurrency: DefaultWorkerMaxConcurrency,
			},
		},
		{
			name: "合法 IPv6 全零与回环地址组合",
			env: map[string]string{
				EnvWorkerAdminAddr: "[::]:8080",
				EnvWorkerGRPCAddr:  "[::1]:50051",
			},
			want: WorkerConfig{
				AdminAddr:      "[::]:8080",
				GRPCAddr:       "[::1]:50051",
				MaxConcurrency: DefaultWorkerMaxConcurrency,
			},
		},
		{
			name: "最大并发数等于 math.MaxInt32 边界合法",
			env: map[string]string{
				EnvWorkerMaxConcurrency: strconv.Itoa(math.MaxInt32),
			},
			want: WorkerConfig{
				AdminAddr:      DefaultWorkerAdminAddr,
				GRPCAddr:       DefaultWorkerGRPCAddr,
				MaxConcurrency: math.MaxInt32,
			},
		},
		{
			name: "合法空主机与 IPv6 全零地址",
			env: map[string]string{
				EnvWorkerAdminAddr: ":19092",
				EnvWorkerGRPCAddr:  "[::]:8080",
			},
			want: WorkerConfig{
				AdminAddr:      ":19092",
				GRPCAddr:       "[::]:8080",
				MaxConcurrency: DefaultWorkerMaxConcurrency,
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			clearEnvVars(t, allConfigEnvKeys...)
			for k, v := range tc.env {
				t.Setenv(k, v)
			}

			got, err := LoadWorker()
			if err != nil {
				t.Fatalf("LoadWorker() unexpected error: %v", err)
			}
			if got != tc.want {
				t.Fatalf("LoadWorker() = %+v, want %+v", got, tc.want)
			}
		})
	}
}

func TestLoadWorkerValidationErrors(t *testing.T) {
	overflow := strconv.FormatUint(uint64(math.MaxInt)+1, 10)

	tests := []struct {
		name      string
		env       map[string]string
		wantField string
	}{
		{
			name:      "Admin 地址显式空字符串",
			env:       map[string]string{EnvWorkerAdminAddr: ""},
			wantField: EnvWorkerAdminAddr,
		},
		{
			name:      "Admin 端口为零",
			env:       map[string]string{EnvWorkerAdminAddr: ":0"},
			wantField: EnvWorkerAdminAddr,
		},
		{
			name:      "Admin 地址空方括号",
			env:       map[string]string{EnvWorkerAdminAddr: "[]:8080"},
			wantField: EnvWorkerAdminAddr,
		},
		{
			name:      "Admin 地址方括号内为 IPv4",
			env:       map[string]string{EnvWorkerAdminAddr: "[127.0.0.1]:8080"},
			wantField: EnvWorkerAdminAddr,
		},
		{
			name:      "Admin 地址方括号内为主机名",
			env:       map[string]string{EnvWorkerAdminAddr: "[localhost]:8080"},
			wantField: EnvWorkerAdminAddr,
		},
		{
			name:      "Admin 端口超过 65535",
			env:       map[string]string{EnvWorkerAdminAddr: "127.0.0.1:65536"},
			wantField: EnvWorkerAdminAddr,
		},
		{
			name:      "gRPC 地址显式空字符串",
			env:       map[string]string{EnvWorkerGRPCAddr: ""},
			wantField: EnvWorkerGRPCAddr,
		},
		{
			name:      "gRPC 地址空方括号",
			env:       map[string]string{EnvWorkerGRPCAddr: "[]:8080"},
			wantField: EnvWorkerGRPCAddr,
		},
		{
			name:      "gRPC 地址方括号内为 IPv4",
			env:       map[string]string{EnvWorkerGRPCAddr: "[127.0.0.1]:8080"},
			wantField: EnvWorkerGRPCAddr,
		},
		{
			name:      "gRPC 地址方括号内为主机名",
			env:       map[string]string{EnvWorkerGRPCAddr: "[localhost]:8080"},
			wantField: EnvWorkerGRPCAddr,
		},
		{
			name:      "gRPC 地址格式非法",
			env:       map[string]string{EnvWorkerGRPCAddr: "50051"},
			wantField: EnvWorkerGRPCAddr,
		},
		{
			name:      "gRPC 端口非数字",
			env:       map[string]string{EnvWorkerGRPCAddr: ":grpc"},
			wantField: EnvWorkerGRPCAddr,
		},
		{
			name:      "最大并发数显式空字符串",
			env:       map[string]string{EnvWorkerMaxConcurrency: ""},
			wantField: EnvWorkerMaxConcurrency,
		},
		{
			name:      "最大并发数为零",
			env:       map[string]string{EnvWorkerMaxConcurrency: "0"},
			wantField: EnvWorkerMaxConcurrency,
		},
		{
			name:      "最大并发数为负数",
			env:       map[string]string{EnvWorkerMaxConcurrency: "-4"},
			wantField: EnvWorkerMaxConcurrency,
		},
		{
			name:      "最大并发数非数字",
			env:       map[string]string{EnvWorkerMaxConcurrency: "four"},
			wantField: EnvWorkerMaxConcurrency,
		},
		{
			name:      "最大并发数超过 math.MaxInt32",
			env:       map[string]string{EnvWorkerMaxConcurrency: strconv.FormatInt(int64(math.MaxInt32)+1, 10)},
			wantField: EnvWorkerMaxConcurrency,
		},
		{
			name:      "最大并发数整数溢出",
			env:       map[string]string{EnvWorkerMaxConcurrency: overflow},
			wantField: EnvWorkerMaxConcurrency,
		},
		{
			name: "Admin 地址与 gRPC 地址完全相同（空主机）",
			env: map[string]string{
				EnvWorkerAdminAddr: ":9091",
				EnvWorkerGRPCAddr:  ":9091",
			},
			wantField: EnvWorkerGRPCAddr,
		},
		{
			name: "Admin 地址与 gRPC 地址完全相同（IPv4）",
			env: map[string]string{
				EnvWorkerAdminAddr: "127.0.0.1:50051",
				EnvWorkerGRPCAddr:  "127.0.0.1:50051",
			},
			wantField: EnvWorkerGRPCAddr,
		},
		{
			name: "Admin 地址与 gRPC 地址完全相同（IPv6 等价写法）",
			env: map[string]string{
				EnvWorkerAdminAddr: "[::1]:50051",
				EnvWorkerGRPCAddr:  "[0:0:0:0:0:0:0:1]:50051",
			},
			wantField: EnvWorkerGRPCAddr,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			clearEnvVars(t, allConfigEnvKeys...)
			for k, v := range tc.env {
				t.Setenv(k, v)
			}

			_, err := LoadWorker()
			if err == nil {
				t.Fatalf("LoadWorker() expected error for %s, got nil", tc.name)
			}
			if !strings.Contains(err.Error(), tc.wantField) {
				t.Fatalf("error %q does not mention field %q", err.Error(), tc.wantField)
			}
		})
	}
}

func TestLoadWorkerIgnoresGatewayEnvAndAvoidsConfigDump(t *testing.T) {
	// 触发条件：Gateway 环境变量全部设为非法值，Worker 使用默认或合法配置。
	// 可观察结果：Worker 不受 Gateway 环境变量影响；自身配置出错时不泄露无关字段值。
	clearEnvVars(t, allConfigEnvKeys...)
	t.Setenv(EnvGatewayHTTPAddr, "")
	t.Setenv(EnvGatewayMaxHandlers, "-1")

	got, err := LoadWorker()
	if err != nil {
		t.Fatalf("LoadWorker() should ignore gateway env vars, got error: %v", err)
	}
	if got.AdminAddr != DefaultWorkerAdminAddr || got.GRPCAddr != DefaultWorkerGRPCAddr || got.MaxConcurrency != DefaultWorkerMaxConcurrency {
		t.Fatalf("LoadWorker() = %+v, want defaults", got)
	}

	t.Setenv(EnvWorkerAdminAddr, "127.0.0.1:41991")
	t.Setenv(EnvWorkerMaxConcurrency, "0")
	_, err = LoadWorker()
	if err == nil {
		t.Fatal("LoadWorker() expected error for zero max concurrency")
	}
	if !strings.Contains(err.Error(), EnvWorkerMaxConcurrency) {
		t.Fatalf("error %q should mention %s", err.Error(), EnvWorkerMaxConcurrency)
	}
	if strings.Contains(err.Error(), "41991") {
		t.Fatalf("error %q should not dump unrelated config values", err.Error())
	}
}
