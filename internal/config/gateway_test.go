package config

import (
	"math"
	"os"
	"strconv"
	"strings"
	"testing"
)

// clearEnvVars 在测试期间清空指定环境变量，并借助 t.Setenv 在测试结束后恢复外部现场。
// 由于环境变量属于进程级共享状态，调用该辅助函数的测试不得启用 t.Parallel。
func clearEnvVars(t *testing.T, keys ...string) {
	t.Helper()
	for _, key := range keys {
		t.Setenv(key, "")
		if err := os.Unsetenv(key); err != nil {
			t.Fatalf("unset %s: %v", key, err)
		}
	}
}

var allConfigEnvKeys = []string{
	EnvGatewayHTTPAddr,
	EnvGatewayMaxHandlers,
	EnvWorkerAdminAddr,
	EnvWorkerGRPCAddr,
	EnvWorkerMaxConcurrency,
	EnvWorkerMockDelay,
	EnvWorkerID,
	EnvWorkerShutdownTimeout,
}

func TestLoadGatewayDefaultsAndOverrides(t *testing.T) {
	tests := []struct {
		name string
		env  map[string]string
		want GatewayConfig
	}{
		{
			name: "未设置环境变量时使用内置默认值",
			env:  nil,
			want: GatewayConfig{
				HTTPAddr:    DefaultGatewayHTTPAddr,
				MaxHandlers: DefaultGatewayMaxHandlers,
			},
		},
		{
			name: "合法空主机地址与正整数容量覆盖默认值",
			env: map[string]string{
				EnvGatewayHTTPAddr:    ":18080",
				EnvGatewayMaxHandlers: "128",
			},
			want: GatewayConfig{
				HTTPAddr:    ":18080",
				MaxHandlers: 128,
			},
		},
		{
			name: "合法 IPv4 地址",
			env: map[string]string{
				EnvGatewayHTTPAddr:    "127.0.0.1:8081",
				EnvGatewayMaxHandlers: "1",
			},
			want: GatewayConfig{
				HTTPAddr:    "127.0.0.1:8081",
				MaxHandlers: 1,
			},
		},
		{
			name: "合法显式空主机地址 :8080",
			env: map[string]string{
				EnvGatewayHTTPAddr: ":8080",
			},
			want: GatewayConfig{
				HTTPAddr:    ":8080",
				MaxHandlers: DefaultGatewayMaxHandlers,
			},
		},
		{
			name: "合法 IPv6 全零地址 [::]:8080",
			env: map[string]string{
				EnvGatewayHTTPAddr: "[::]:8080",
			},
			want: GatewayConfig{
				HTTPAddr:    "[::]:8080",
				MaxHandlers: DefaultGatewayMaxHandlers,
			},
		},
		{
			name: "合法 IPv6 回环地址 [::1]:8080",
			env: map[string]string{
				EnvGatewayHTTPAddr: "[::1]:8080",
			},
			want: GatewayConfig{
				HTTPAddr:    "[::1]:8080",
				MaxHandlers: DefaultGatewayMaxHandlers,
			},
		},
		{
			name: "合法 IPv6 地址与最大端口号",
			env: map[string]string{
				EnvGatewayHTTPAddr:    "[::1]:65535",
				EnvGatewayMaxHandlers: "32",
			},
			want: GatewayConfig{
				HTTPAddr:    "[::1]:65535",
				MaxHandlers: 32,
			},
		},
		{
			name: "合法 IPv6 全零地址与最小端口号",
			env: map[string]string{
				EnvGatewayHTTPAddr: "[::]:1",
			},
			want: GatewayConfig{
				HTTPAddr:    "[::]:1",
				MaxHandlers: DefaultGatewayMaxHandlers,
			},
		},
		{
			name: "合法主机名地址",
			env: map[string]string{
				EnvGatewayHTTPAddr: "localhost:8080",
			},
			want: GatewayConfig{
				HTTPAddr:    "localhost:8080",
				MaxHandlers: DefaultGatewayMaxHandlers,
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			clearEnvVars(t, allConfigEnvKeys...)
			for k, v := range tc.env {
				t.Setenv(k, v)
			}

			got, err := LoadGateway()
			if err != nil {
				t.Fatalf("LoadGateway() unexpected error: %v", err)
			}
			if got != tc.want {
				t.Fatalf("LoadGateway() = %+v, want %+v", got, tc.want)
			}
		})
	}
}

func TestLoadGatewayValidationErrors(t *testing.T) {
	overflow := strconv.FormatUint(uint64(math.MaxInt)+1, 10)

	tests := []struct {
		name      string
		env       map[string]string
		wantField string
	}{
		{
			name:      "HTTP 地址显式空字符串",
			env:       map[string]string{EnvGatewayHTTPAddr: ""},
			wantField: EnvGatewayHTTPAddr,
		},
		{
			name:      "HTTP 地址纯空白",
			env:       map[string]string{EnvGatewayHTTPAddr: "   "},
			wantField: EnvGatewayHTTPAddr,
		},
		{
			name:      "HTTP 地址缺少冒号",
			env:       map[string]string{EnvGatewayHTTPAddr: "8080"},
			wantField: EnvGatewayHTTPAddr,
		},
		{
			name:      "HTTP 地址缺少端口",
			env:       map[string]string{EnvGatewayHTTPAddr: "127.0.0.1:"},
			wantField: EnvGatewayHTTPAddr,
		},
		{
			name:      "HTTP 地址只有冒号",
			env:       map[string]string{EnvGatewayHTTPAddr: ":"},
			wantField: EnvGatewayHTTPAddr,
		},
		{
			name:      "HTTP 地址空方括号",
			env:       map[string]string{EnvGatewayHTTPAddr: "[]:8080"},
			wantField: EnvGatewayHTTPAddr,
		},
		{
			name:      "HTTP 地址未加方括号的 IPv6",
			env:       map[string]string{EnvGatewayHTTPAddr: "::1:8080"},
			wantField: EnvGatewayHTTPAddr,
		},
		{
			name:      "HTTP 地址方括号内为 IPv4",
			env:       map[string]string{EnvGatewayHTTPAddr: "[127.0.0.1]:8080"},
			wantField: EnvGatewayHTTPAddr,
		},
		{
			name:      "HTTP 地址方括号内为主机名",
			env:       map[string]string{EnvGatewayHTTPAddr: "[localhost]:8080"},
			wantField: EnvGatewayHTTPAddr,
		},
		{
			name:      "HTTP 地址非法 IPv4 段",
			env:       map[string]string{EnvGatewayHTTPAddr: "999.999.999.999:8080"},
			wantField: EnvGatewayHTTPAddr,
		},
		{
			name:      "HTTP 地址主机含空白字符",
			env:       map[string]string{EnvGatewayHTTPAddr: "bad host:8080"},
			wantField: EnvGatewayHTTPAddr,
		},
		{
			name:      "HTTP 端口为零",
			env:       map[string]string{EnvGatewayHTTPAddr: ":0"},
			wantField: EnvGatewayHTTPAddr,
		},
		{
			name:      "HTTP 端口超过 65535",
			env:       map[string]string{EnvGatewayHTTPAddr: ":65536"},
			wantField: EnvGatewayHTTPAddr,
		},
		{
			name:      "HTTP 端口整数溢出",
			env:       map[string]string{EnvGatewayHTTPAddr: ":" + overflow},
			wantField: EnvGatewayHTTPAddr,
		},
		{
			name:      "HTTP 端口非数字",
			env:       map[string]string{EnvGatewayHTTPAddr: ":http"},
			wantField: EnvGatewayHTTPAddr,
		},
		{
			name:      "HTTP 端口带正号",
			env:       map[string]string{EnvGatewayHTTPAddr: ":+8080"},
			wantField: EnvGatewayHTTPAddr,
		},
		{
			name:      "HTTP 端口为负数",
			env:       map[string]string{EnvGatewayHTTPAddr: ":-1"},
			wantField: EnvGatewayHTTPAddr,
		},
		{
			name:      "容量显式空字符串",
			env:       map[string]string{EnvGatewayMaxHandlers: ""},
			wantField: EnvGatewayMaxHandlers,
		},
		{
			name:      "容量为零",
			env:       map[string]string{EnvGatewayMaxHandlers: "0"},
			wantField: EnvGatewayMaxHandlers,
		},
		{
			name:      "容量为负数",
			env:       map[string]string{EnvGatewayMaxHandlers: "-5"},
			wantField: EnvGatewayMaxHandlers,
		},
		{
			name:      "容量非数字",
			env:       map[string]string{EnvGatewayMaxHandlers: "abc"},
			wantField: EnvGatewayMaxHandlers,
		},
		{
			name:      "容量带正号",
			env:       map[string]string{EnvGatewayMaxHandlers: "+64"},
			wantField: EnvGatewayMaxHandlers,
		},
		{
			name:      "容量带空白",
			env:       map[string]string{EnvGatewayMaxHandlers: " 64 "},
			wantField: EnvGatewayMaxHandlers,
		},
		{
			name:      "容量整数溢出",
			env:       map[string]string{EnvGatewayMaxHandlers: overflow},
			wantField: EnvGatewayMaxHandlers,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			clearEnvVars(t, allConfigEnvKeys...)
			for k, v := range tc.env {
				t.Setenv(k, v)
			}

			_, err := LoadGateway()
			if err == nil {
				t.Fatalf("LoadGateway() expected error for %s, got nil", tc.name)
			}
			if !strings.Contains(err.Error(), tc.wantField) {
				t.Fatalf("error %q does not mention field %q", err.Error(), tc.wantField)
			}
		})
	}
}

func TestLoadGatewayIgnoresWorkerEnvAndAvoidsConfigDump(t *testing.T) {
	// 触发条件：Worker 环境变量全部设为非法值，同时 Gateway 地址设为特定值且容量非法。
	// 可观察结果：Gateway 配置校验不受 Worker 环境变量干扰，且错误信息仅报告失败字段，不打印其他配置值。
	clearEnvVars(t, allConfigEnvKeys...)
	t.Setenv(EnvWorkerAdminAddr, "invalid-worker-addr")
	t.Setenv(EnvWorkerGRPCAddr, "")
	t.Setenv(EnvWorkerMaxConcurrency, "-99")

	got, err := LoadGateway()
	if err != nil {
		t.Fatalf("LoadGateway() should ignore worker env vars, got error: %v", err)
	}
	if got.HTTPAddr != DefaultGatewayHTTPAddr || got.MaxHandlers != DefaultGatewayMaxHandlers {
		t.Fatalf("LoadGateway() = %+v, want defaults", got)
	}

	t.Setenv(EnvGatewayHTTPAddr, "127.0.0.1:41234")
	t.Setenv(EnvGatewayMaxHandlers, "0")
	_, err = LoadGateway()
	if err == nil {
		t.Fatal("LoadGateway() expected error for zero max handlers")
	}
	if !strings.Contains(err.Error(), EnvGatewayMaxHandlers) {
		t.Fatalf("error %q should mention %s", err.Error(), EnvGatewayMaxHandlers)
	}
	if strings.Contains(err.Error(), "41234") {
		t.Fatalf("error %q should not dump unrelated config values", err.Error())
	}
}
