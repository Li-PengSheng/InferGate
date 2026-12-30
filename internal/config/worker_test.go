package config

import (
	"math"
	"strconv"
	"strings"
	"testing"
	"time"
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
				AdminAddr:       DefaultWorkerAdminAddr,
				GRPCAddr:        DefaultWorkerGRPCAddr,
				MaxConcurrency:  DefaultWorkerMaxConcurrency,
				MockDelay:       DefaultWorkerMockDelay,
				ShutdownTimeout: DefaultWorkerShutdownTimeout,
			},
		},
		{
			name: "合法覆盖全部配置（含 100ms Mock 时延与显式 Worker ID）",
			env: map[string]string{
				EnvWorkerAdminAddr:       "127.0.0.1:19091",
				EnvWorkerGRPCAddr:        "127.0.0.1:50052",
				EnvWorkerMaxConcurrency:  "8",
				EnvWorkerMockDelay:       "100ms",
				EnvWorkerID:              "worker-local-a",
				EnvWorkerShutdownTimeout: "2s",
			},
			want: WorkerConfig{
				AdminAddr:       "127.0.0.1:19091",
				GRPCAddr:        "127.0.0.1:50052",
				MaxConcurrency:  8,
				MockDelay:       100 * time.Millisecond,
				WorkerID:        "worker-local-a",
				ShutdownTimeout: 2 * time.Second,
			},
		},
		{
			name: "合法零值 Mock 时延 0s",
			env: map[string]string{
				EnvWorkerMockDelay: "0s",
			},
			want: WorkerConfig{
				AdminAddr:       DefaultWorkerAdminAddr,
				GRPCAddr:        DefaultWorkerGRPCAddr,
				MaxConcurrency:  DefaultWorkerMaxConcurrency,
				MockDelay:       0,
				ShutdownTimeout: DefaultWorkerShutdownTimeout,
			},
		},
		{
			name: "合法短时延 10ms",
			env: map[string]string{
				EnvWorkerMockDelay: "10ms",
			},
			want: WorkerConfig{
				AdminAddr:       DefaultWorkerAdminAddr,
				GRPCAddr:        DefaultWorkerGRPCAddr,
				MaxConcurrency:  DefaultWorkerMaxConcurrency,
				MockDelay:       10 * time.Millisecond,
				ShutdownTimeout: DefaultWorkerShutdownTimeout,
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
				AdminAddr:       "127.0.0.1:19091",
				GRPCAddr:        "[::1]:19091",
				MaxConcurrency:  1,
				MockDelay:       DefaultWorkerMockDelay,
				ShutdownTimeout: DefaultWorkerShutdownTimeout,
			},
		},
		{
			name: "合法空主机与 IPv6 回环地址",
			env: map[string]string{
				EnvWorkerAdminAddr: ":8080",
				EnvWorkerGRPCAddr:  "[::1]:8080",
			},
			want: WorkerConfig{
				AdminAddr:       ":8080",
				GRPCAddr:        "[::1]:8080",
				MaxConcurrency:  DefaultWorkerMaxConcurrency,
				MockDelay:       DefaultWorkerMockDelay,
				ShutdownTimeout: DefaultWorkerShutdownTimeout,
			},
		},
		{
			name: "合法 IPv6 全零与回环地址组合",
			env: map[string]string{
				EnvWorkerAdminAddr: "[::]:8080",
				EnvWorkerGRPCAddr:  "[::1]:50051",
			},
			want: WorkerConfig{
				AdminAddr:       "[::]:8080",
				GRPCAddr:        "[::1]:50051",
				MaxConcurrency:  DefaultWorkerMaxConcurrency,
				MockDelay:       DefaultWorkerMockDelay,
				ShutdownTimeout: DefaultWorkerShutdownTimeout,
			},
		},
		{
			name: "最大并发数等于 math.MaxInt32 边界合法",
			env: map[string]string{
				EnvWorkerMaxConcurrency: strconv.Itoa(math.MaxInt32),
			},
			want: WorkerConfig{
				AdminAddr:       DefaultWorkerAdminAddr,
				GRPCAddr:        DefaultWorkerGRPCAddr,
				MaxConcurrency:  math.MaxInt32,
				MockDelay:       DefaultWorkerMockDelay,
				ShutdownTimeout: DefaultWorkerShutdownTimeout,
			},
		},
		{
			name: "合法空主机与 IPv6 全零地址",
			env: map[string]string{
				EnvWorkerAdminAddr: ":19092",
				EnvWorkerGRPCAddr:  "[::]:8080",
			},
			want: WorkerConfig{
				AdminAddr:       ":19092",
				GRPCAddr:        "[::]:8080",
				MaxConcurrency:  DefaultWorkerMaxConcurrency,
				MockDelay:       DefaultWorkerMockDelay,
				ShutdownTimeout: DefaultWorkerShutdownTimeout,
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
			// 未显式配置 INFERGATE_WORKER_ID 时会自动生成非空默认实例标识。
			if tc.want.WorkerID == "" {
				if got.WorkerID == "" {
					t.Fatal("LoadWorker() generated empty default WorkerID")
				}
				tc.want.WorkerID = got.WorkerID
			}
			if tc.want.Backend == "" {
				tc.want.Backend = DefaultWorkerBackend
			}
			if tc.want.OllamaBaseURL == "" {
				tc.want.OllamaBaseURL = DefaultWorkerOllamaBaseURL
			}
			if tc.want.GPUReader == "" {
				tc.want.GPUReader = DefaultWorkerGPUReader
			}
			if tc.want.OTel == (OTelConfig{}) {
				tc.want.OTel = OTelConfig{
					Enabled:      DefaultOTelEnabled,
					OTLPEndpoint: DefaultOTelOTLPEndpoint,
					ServiceName:  "infergate-worker",
					SampleRatio:  DefaultOTelSampleRatio,
				}
			}
			if tc.want.PProf == (PProfConfig{}) {
				tc.want.PProf = PProfConfig{
					Enabled: DefaultWorkerPProfEnabled,
					Addr:    DefaultWorkerPProfAddr,
				}
			}
			if got != tc.want {
				t.Fatalf("LoadWorker() = %+v, want %+v", got, tc.want)
			}
		})
	}
	t.Run("合法 Ollama 后端与规范化去除末尾斜杠", func(t *testing.T) {
		clearEnvVars(t, allConfigEnvKeys...)
		t.Setenv(EnvWorkerBackend, WorkerBackendOllama)
		t.Setenv(EnvWorkerOllamaBaseURL, "http://127.0.0.1:11434/")

		got, err := LoadWorker()
		if err != nil {
			t.Fatalf("LoadWorker() unexpected error: %v", err)
		}
		if got.Backend != WorkerBackendOllama || got.OllamaBaseURL != "http://127.0.0.1:11434" {
			t.Fatalf("got backend=%q url=%q, want ollama + http://127.0.0.1:11434", got.Backend, got.OllamaBaseURL)
		}
	})

	t.Run("非法 Worker 后端与 Ollama URL 校验拒绝启动", func(t *testing.T) {
		badCases := []struct {
			name      string
			env       map[string]string
			wantField string
		}{
			{
				name:      "后端类型显式空值",
				env:       map[string]string{EnvWorkerBackend: ""},
				wantField: EnvWorkerBackend,
			},
			{
				name:      "未知后端类型",
				env:       map[string]string{EnvWorkerBackend: "vllm"},
				wantField: EnvWorkerBackend,
			},
			{
				name:      "Ollama URL 显式空值",
				env:       map[string]string{EnvWorkerOllamaBaseURL: ""},
				wantField: EnvWorkerOllamaBaseURL,
			},
			{
				name:      "Ollama URL 非 http/https 协议",
				env:       map[string]string{EnvWorkerOllamaBaseURL: "ftp://127.0.0.1:11434"},
				wantField: EnvWorkerOllamaBaseURL,
			},
			{
				name:      "Ollama URL 内嵌凭据",
				env:       map[string]string{EnvWorkerOllamaBaseURL: "http://user:pass@127.0.0.1:11434"},
				wantField: EnvWorkerOllamaBaseURL,
			},
			{
				name:      "Ollama URL 携带查询串",
				env:       map[string]string{EnvWorkerOllamaBaseURL: "http://127.0.0.1:11434?x=1"},
				wantField: EnvWorkerOllamaBaseURL,
			},
			{
				name:      "Ollama URL 使用通配 IP",
				env:       map[string]string{EnvWorkerOllamaBaseURL: "http://0.0.0.0:11434"},
				wantField: EnvWorkerOllamaBaseURL,
			},
			{
				name:      "Ollama URL 含非法百分号转义与敏感凭据/查询参数时错误必须脱敏",
				env:       map[string]string{EnvWorkerOllamaBaseURL: "http://user:ollama-secret-tok@127.0.0.1:11434/%zz?key=ollama-secret-tok"},
				wantField: EnvWorkerOllamaBaseURL,
			},
		}
		for _, tc := range badCases {
			t.Run(tc.name, func(t *testing.T) {
				clearEnvVars(t, allConfigEnvKeys...)
				for k, v := range tc.env {
					t.Setenv(k, v)
				}
				_, err := LoadWorker()
				if err == nil || !strings.Contains(err.Error(), tc.wantField) {
					t.Fatalf("LoadWorker() err = %v, want error mentioning %s", err, tc.wantField)
				}
				if strings.Contains(err.Error(), "ollama-secret-tok") {
					t.Fatalf("LoadWorker() error leaked sensitive URL token: %v", err)
				}
			})
		}
	})

	t.Run("可选 Ollama CPU 线程数配置与边界校验", func(t *testing.T) {
		t.Run("未设置时默认为 0（不写入 num_thread）", func(t *testing.T) {
			clearEnvVars(t, allConfigEnvKeys...)
			got, err := LoadWorker()
			if err != nil {
				t.Fatalf("LoadWorker() unexpected error: %v", err)
			}
			if got.OllamaNumThread != 0 {
				t.Fatalf("OllamaNumThread = %d, want 0 when unset", got.OllamaNumThread)
			}
		})

		for _, tc := range []struct {
			raw  string
			want int
		}{
			{raw: "1", want: 1},
			{raw: "8", want: 8},
			{raw: "14", want: 14},
		} {
			t.Run("合法值 "+tc.raw, func(t *testing.T) {
				clearEnvVars(t, allConfigEnvKeys...)
				t.Setenv(EnvWorkerBackend, WorkerBackendOllama)
				t.Setenv(EnvWorkerOllamaNumThread, tc.raw)
				got, err := LoadWorker()
				if err != nil {
					t.Fatalf("LoadWorker() unexpected error: %v", err)
				}
				if got.OllamaNumThread != tc.want {
					t.Fatalf("OllamaNumThread = %d, want %d", got.OllamaNumThread, tc.want)
				}
			})
		}

		overflowInt := strconv.FormatUint(uint64(math.MaxInt)+1, 10)
		overflowInt32 := strconv.FormatInt(int64(math.MaxInt32)+1, 10)
		badValues := []struct {
			name string
			raw  string
		}{
			{name: "显式空串", raw: ""},
			{name: "零值", raw: "0"},
			{name: "负数", raw: "-4"},
			{name: "小数", raw: "8.0"},
			{name: "非数字", raw: "eight"},
			{name: "带加号", raw: "+8"},
			{name: "含空白", raw: " 8 "},
			{name: "超过 MaxInt32", raw: overflowInt32},
			{name: "超过 MaxInt 溢出", raw: overflowInt},
		}
		for _, tc := range badValues {
			t.Run("非法值/"+tc.name, func(t *testing.T) {
				clearEnvVars(t, allConfigEnvKeys...)
				t.Setenv(EnvWorkerBackend, WorkerBackendOllama)
				t.Setenv(EnvWorkerOllamaNumThread, tc.raw)
				_, err := LoadWorker()
				if err == nil || !strings.Contains(err.Error(), EnvWorkerOllamaNumThread) {
					t.Fatalf("LoadWorker() err = %v, want error mentioning %s", err, EnvWorkerOllamaNumThread)
				}
			})
		}
	})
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
			name:      "Mock 时延显式空字符串",
			env:       map[string]string{EnvWorkerMockDelay: ""},
			wantField: EnvWorkerMockDelay,
		},
		{
			name:      "Mock 时延为负数",
			env:       map[string]string{EnvWorkerMockDelay: "-10ms"},
			wantField: EnvWorkerMockDelay,
		},
		{
			name:      "Mock 时延缺少单位",
			env:       map[string]string{EnvWorkerMockDelay: "100"},
			wantField: EnvWorkerMockDelay,
		},
		{
			name:      "Mock 时延含首尾空白",
			env:       map[string]string{EnvWorkerMockDelay: " 1s "},
			wantField: EnvWorkerMockDelay,
		},
		{
			name:      "Mock 时延非法格式",
			env:       map[string]string{EnvWorkerMockDelay: "fast"},
			wantField: EnvWorkerMockDelay,
		},
		{
			name:      "Worker ID 显式空字符串",
			env:       map[string]string{EnvWorkerID: ""},
			wantField: EnvWorkerID,
		},
		{
			name:      "Worker ID 仅含空白字符",
			env:       map[string]string{EnvWorkerID: "   "},
			wantField: EnvWorkerID,
		},
		{
			name:      "Worker ID 含首尾空白",
			env:       map[string]string{EnvWorkerID: " worker-1 "},
			wantField: EnvWorkerID,
		},
		{
			name:      "停机预算显式空字符串",
			env:       map[string]string{EnvWorkerShutdownTimeout: ""},
			wantField: EnvWorkerShutdownTimeout,
		},
		{
			name:      "停机预算为零",
			env:       map[string]string{EnvWorkerShutdownTimeout: "0s"},
			wantField: EnvWorkerShutdownTimeout,
		},
		{
			name:      "停机预算为负数",
			env:       map[string]string{EnvWorkerShutdownTimeout: "-1s"},
			wantField: EnvWorkerShutdownTimeout,
		},
		{
			name:      "停机预算格式非法",
			env:       map[string]string{EnvWorkerShutdownTimeout: "five"},
			wantField: EnvWorkerShutdownTimeout,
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

func TestLoadWorkerGPUGuardConfig(t *testing.T) {
	t.Run("默认关闭显存保护且 Mock 与 CPU Ollama 无需 GPU UUID", func(t *testing.T) {
		clearEnvVars(t, allConfigEnvKeys...)
		got, err := LoadWorker()
		if err != nil {
			t.Fatalf("LoadWorker() unexpected error: %v", err)
		}
		if got.GPUGuardEnabled || got.GPUUUID != "" || got.GPUReader != WorkerGPUReaderAuto {
			t.Fatalf("got gpu config = (%v, %q, %q), want (false, \"\", %q)",
				got.GPUGuardEnabled, got.GPUUUID, got.GPUReader, WorkerGPUReaderAuto)
		}

		t.Setenv(EnvWorkerBackend, WorkerBackendOllama)
		gotOllama, err := LoadWorker()
		if err != nil {
			t.Fatalf("LoadWorker(ollama cpu) unexpected error: %v", err)
		}
		if gotOllama.GPUGuardEnabled {
			t.Fatal("ollama without GPU guard env should keep GPUGuardEnabled=false")
		}
	})

	t.Run("Ollama 启用显存保护并绑定 UUID 与 Reader", func(t *testing.T) {
		for _, reader := range []string{WorkerGPUReaderAuto, WorkerGPUReaderNVML, WorkerGPUReaderNvidiaSMI} {
			t.Run("reader="+reader, func(t *testing.T) {
				clearEnvVars(t, allConfigEnvKeys...)
				t.Setenv(EnvWorkerBackend, WorkerBackendOllama)
				t.Setenv(EnvWorkerGPUGuardEnabled, "true")
				t.Setenv(EnvWorkerGPUUUID, "GPU-11111111-2222-3333-4444-555555555555")
				t.Setenv(EnvWorkerGPUReader, reader)

				got, err := LoadWorker()
				if err != nil {
					t.Fatalf("LoadWorker() unexpected error: %v", err)
				}
				if !got.GPUGuardEnabled || got.GPUUUID != "GPU-11111111-2222-3333-4444-555555555555" || got.GPUReader != reader {
					t.Fatalf("got gpu config = (%v, %q, %q)", got.GPUGuardEnabled, got.GPUUUID, got.GPUReader)
				}
			})
		}
	})

	t.Run("非法 GPU 保护配置与 Mock 冲突拒绝启动", func(t *testing.T) {
		badCases := []struct {
			name      string
			env       map[string]string
			wantField string
		}{
			{
				name:      "开关显式空值",
				env:       map[string]string{EnvWorkerGPUGuardEnabled: ""},
				wantField: EnvWorkerGPUGuardEnabled,
			},
			{
				name:      "开关非法布尔值",
				env:       map[string]string{EnvWorkerGPUGuardEnabled: "yes"},
				wantField: EnvWorkerGPUGuardEnabled,
			},
			{
				name: "Mock 后端禁止启用 GPU 保护",
				env: map[string]string{
					EnvWorkerBackend:         WorkerBackendMock,
					EnvWorkerGPUGuardEnabled: "true",
					EnvWorkerGPUUUID:         "GPU-1234",
				},
				wantField: EnvWorkerGPUGuardEnabled,
			},
			{
				name: "启用 GPU 保护但缺失 UUID",
				env: map[string]string{
					EnvWorkerBackend:         WorkerBackendOllama,
					EnvWorkerGPUGuardEnabled: "true",
				},
				wantField: EnvWorkerGPUUUID,
			},
			{
				name: "UUID 显式空值",
				env: map[string]string{
					EnvWorkerBackend:         WorkerBackendOllama,
					EnvWorkerGPUGuardEnabled: "true",
					EnvWorkerGPUUUID:         "",
				},
				wantField: EnvWorkerGPUUUID,
			},
			{
				name: "UUID 含空白字符",
				env: map[string]string{
					EnvWorkerBackend:         WorkerBackendOllama,
					EnvWorkerGPUGuardEnabled: "true",
					EnvWorkerGPUUUID:         "GPU 1234",
				},
				wantField: EnvWorkerGPUUUID,
			},
			{
				name: "未知 GPU Reader 模式",
				env: map[string]string{
					EnvWorkerBackend:         WorkerBackendOllama,
					EnvWorkerGPUGuardEnabled: "true",
					EnvWorkerGPUUUID:         "GPU-1234",
					EnvWorkerGPUReader:       "rocm-smi",
				},
				wantField: EnvWorkerGPUReader,
			},
		}

		for _, tc := range badCases {
			t.Run(tc.name, func(t *testing.T) {
				clearEnvVars(t, allConfigEnvKeys...)
				for k, v := range tc.env {
					t.Setenv(k, v)
				}
				_, err := LoadWorker()
				if err == nil || !strings.Contains(err.Error(), tc.wantField) {
					t.Fatalf("LoadWorker() err = %v, want error mentioning %s", err, tc.wantField)
				}
			})
		}
	})
}
