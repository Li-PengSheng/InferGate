package config

import (
	"math"
	"os"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"
)

const testSyntheticAPIKey = "test-gateway-key-a4"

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
	EnvGatewayAdminAddr,
	EnvGatewayMaxHandlers,
	EnvGatewayAPIKey,
	EnvGatewayWorkerAddr,
	EnvGatewayWorkers,
	EnvGatewayModelAlias,
	EnvGatewayUpstreamModel,
	EnvGatewayDefaultMaxTokens,
	EnvGatewayMaxOutputTokens,
	EnvGatewayRequestTimeout,
	EnvGatewayStreamWriteTimeout,
	EnvGatewayMaxSSEEventBytes,
	EnvGatewayLocalMaxConcurrency,
	EnvGatewayWorkerCapacity,
	EnvGatewayDiscoveryMode,
	EnvGatewayK8sNamespace,
	EnvGatewayK8sService,
	EnvGatewayK8sPortName,
	EnvGatewayLocalQueueCapacity,
	EnvGatewayLocalMaxQueueWait,
	EnvGatewayRemoteBaseURL,
	EnvGatewayRemoteAPIKey,
	EnvGatewayRemoteModelAlias,
	EnvGatewayRemoteUpstreamModel,
	EnvGatewayRemoteMaxConcurrency,
	EnvGatewayRemoteQueueCapacity,
	EnvGatewayRemoteMaxQueueWait,
	EnvGatewayRemoteDefaultMaxTokens,
	EnvGatewayRemoteMaxOutputTokens,
	EnvGatewayRemoteRequestTimeout,
	EnvWorkerAdminAddr,
	EnvWorkerGRPCAddr,
	EnvWorkerMaxConcurrency,
	EnvWorkerMockDelay,
	EnvWorkerID,
	EnvWorkerShutdownTimeout,
	EnvWorkerBackend,
	EnvWorkerOllamaBaseURL,
	EnvWorkerOllamaNumThread,
	EnvWorkerGPUGuardEnabled,
	EnvWorkerGPUUUID,
	EnvWorkerGPUReader,
	EnvGatewayPProfEnabled,
	EnvGatewayPProfAddr,
	EnvWorkerPProfEnabled,
	EnvWorkerPProfAddr,
	EnvOTelEnabled,
	EnvOTelExporterOTLPEndpoint,
	EnvOTelServiceName,
	EnvOTelSampleRatio,
}

func TestLoadGatewayRemotePoolConfigAndConflicts(t *testing.T) {
	t.Run("未配置任何远程环境变量时 Remote 为 nil", func(t *testing.T) {
		clearEnvVars(t, allConfigEnvKeys...)
		t.Setenv(EnvGatewayAPIKey, testSyntheticAPIKey)

		got, err := LoadGateway()
		if err != nil {
			t.Fatalf("LoadGateway() unexpected error: %v", err)
		}
		if got.Remote != nil {
			t.Fatalf("got.Remote = %+v, want nil", got.Remote)
		}
	})

	t.Run("合法远程池配置应用默认初值并规范化 URL", func(t *testing.T) {
		clearEnvVars(t, allConfigEnvKeys...)
		t.Setenv(EnvGatewayAPIKey, testSyntheticAPIKey)
		t.Setenv(EnvGatewayRemoteBaseURL, "https://api.example.com/v1/")
		t.Setenv(EnvGatewayRemoteAPIKey, "synthetic-upstream-key")
		t.Setenv(EnvGatewayRemoteUpstreamModel, "remote-model-v1")

		got, err := LoadGateway()
		if err != nil {
			t.Fatalf("LoadGateway() unexpected error: %v", err)
		}
		if got.Remote == nil {
			t.Fatal("got.Remote = nil, want non-nil")
		}
		if got.Remote.BaseURL != "https://api.example.com/v1" ||
			got.Remote.APIKey != "synthetic-upstream-key" ||
			got.Remote.ModelAlias != DefaultGatewayRemoteModelAlias ||
			got.Remote.UpstreamModel != "remote-model-v1" ||
			got.Remote.MaxConcurrency != DefaultGatewayRemoteMaxConcurrency ||
			got.Remote.QueueCapacity != DefaultGatewayRemoteQueueCapacity ||
			got.Remote.MaxQueueWait != DefaultGatewayRemoteMaxQueueWait ||
			got.Remote.DefaultMaxTokens != DefaultGatewayRemoteDefaultMaxTokens ||
			got.Remote.MaxOutputTokens != DefaultGatewayRemoteMaxOutputTokens ||
			got.Remote.RequestTimeout != DefaultGatewayRemoteRequestTimeout {
			t.Fatalf("got.Remote = %+v", got.Remote)
		}
	})

	t.Run("远程队列容量 0 显式禁用排队且自定义最长等待时间合法", func(t *testing.T) {
		clearEnvVars(t, allConfigEnvKeys...)
		t.Setenv(EnvGatewayAPIKey, testSyntheticAPIKey)
		t.Setenv(EnvGatewayRemoteBaseURL, "https://api.example.com/v1")
		t.Setenv(EnvGatewayRemoteAPIKey, "synthetic-upstream-key")
		t.Setenv(EnvGatewayRemoteUpstreamModel, "remote-model-v1")
		t.Setenv(EnvGatewayRemoteQueueCapacity, "0")
		t.Setenv(EnvGatewayRemoteMaxQueueWait, "750ms")

		got, err := LoadGateway()
		if err != nil {
			t.Fatalf("LoadGateway() unexpected error: %v", err)
		}
		if got.Remote.QueueCapacity != 0 || got.Remote.MaxQueueWait != 750*time.Millisecond {
			t.Fatalf("got.Remote = %+v, want queue=0 wait=750ms", got.Remote)
		}
	})

	t.Run("配置冲突、缺失凭据、重复别名与非法边界均拒绝启动且不泄露密钥", func(t *testing.T) {
		const leakedSecret = "super-secret-remote-key-should-not-appear"
		badCases := []struct {
			name      string
			env       map[string]string
			wantField string
		}{
			{
				name: "仅配置部分远程变量缺少 BASE_URL",
				env: map[string]string{
					EnvGatewayRemoteAPIKey:        leakedSecret,
					EnvGatewayRemoteUpstreamModel: "m1",
				},
				wantField: EnvGatewayRemoteBaseURL,
			},
			{
				name: "缺少独立远程 API Key",
				env: map[string]string{
					EnvGatewayRemoteBaseURL:       "http://127.0.0.1:18080/v1",
					EnvGatewayRemoteUpstreamModel: "m1",
				},
				wantField: EnvGatewayRemoteAPIKey,
			},
			{
				name: "缺少远程上游模型名",
				env: map[string]string{
					EnvGatewayRemoteBaseURL: "http://127.0.0.1:18080/v1",
					EnvGatewayRemoteAPIKey:  leakedSecret,
				},
				wantField: EnvGatewayRemoteUpstreamModel,
			},
			{
				name: "远程模型别名与本地池别名重复",
				env: map[string]string{
					EnvGatewayRemoteBaseURL:       "http://127.0.0.1:18080/v1",
					EnvGatewayRemoteAPIKey:        leakedSecret,
					EnvGatewayRemoteModelAlias:    DefaultGatewayModelAlias,
					EnvGatewayRemoteUpstreamModel: "m1",
				},
				wantField: EnvGatewayRemoteModelAlias,
			},
			{
				name: "远程 URL 内嵌凭据被拒绝",
				env: map[string]string{
					EnvGatewayRemoteBaseURL:       "https://user:pass@api.example.com/v1",
					EnvGatewayRemoteAPIKey:        leakedSecret,
					EnvGatewayRemoteUpstreamModel: "m1",
				},
				wantField: EnvGatewayRemoteBaseURL,
			},
			{
				name: "远程 API Key 包含空格且错误不回显密钥",
				env: map[string]string{
					EnvGatewayRemoteBaseURL:       "http://127.0.0.1:18080/v1",
					EnvGatewayRemoteAPIKey:        "bad key " + leakedSecret,
					EnvGatewayRemoteUpstreamModel: "m1",
				},
				wantField: EnvGatewayRemoteAPIKey,
			},
			{
				name: "远程 API Key 复用 Gateway 对外 API Key 被拒绝且不泄露密钥",
				env: map[string]string{
					EnvGatewayRemoteBaseURL:       "http://127.0.0.1:18080/v1",
					EnvGatewayRemoteAPIKey:        testSyntheticAPIKey,
					EnvGatewayRemoteUpstreamModel: "m1",
				},
				wantField: EnvGatewayRemoteAPIKey,
			},
			{
				name: "远程 URL 含非法百分号转义与敏感凭据/查询参数时错误必须脱敏",
				env: map[string]string{
					EnvGatewayRemoteBaseURL:       "https://user:" + leakedSecret + "@api.example.com/%zz?token=" + leakedSecret,
					EnvGatewayRemoteAPIKey:        "distinct-remote-key",
					EnvGatewayRemoteUpstreamModel: "m1",
				},
				wantField: EnvGatewayRemoteBaseURL,
			},
			{
				name: "远程并发上限为零",
				env: map[string]string{
					EnvGatewayRemoteBaseURL:        "http://127.0.0.1:18080/v1",
					EnvGatewayRemoteAPIKey:         leakedSecret,
					EnvGatewayRemoteUpstreamModel:  "m1",
					EnvGatewayRemoteMaxConcurrency: "0",
				},
				wantField: EnvGatewayRemoteMaxConcurrency,
			},
			{
				name: "仅设置远程队列容量但缺失 BASE_URL 触发校验",
				env: map[string]string{
					EnvGatewayRemoteQueueCapacity: "4",
				},
				wantField: EnvGatewayRemoteBaseURL,
			},
			{
				name: "远程队列容量显式空值",
				env: map[string]string{
					EnvGatewayRemoteBaseURL:       "http://127.0.0.1:18080/v1",
					EnvGatewayRemoteAPIKey:        leakedSecret,
					EnvGatewayRemoteUpstreamModel: "m1",
					EnvGatewayRemoteQueueCapacity: "",
				},
				wantField: EnvGatewayRemoteQueueCapacity,
			},
			{
				name: "远程队列容量为负数",
				env: map[string]string{
					EnvGatewayRemoteBaseURL:       "http://127.0.0.1:18080/v1",
					EnvGatewayRemoteAPIKey:        leakedSecret,
					EnvGatewayRemoteUpstreamModel: "m1",
					EnvGatewayRemoteQueueCapacity: "-1",
				},
				wantField: EnvGatewayRemoteQueueCapacity,
			},
			{
				name: "远程队列容量超过安全上限 65536",
				env: map[string]string{
					EnvGatewayRemoteBaseURL:       "http://127.0.0.1:18080/v1",
					EnvGatewayRemoteAPIKey:        leakedSecret,
					EnvGatewayRemoteUpstreamModel: "m1",
					EnvGatewayRemoteQueueCapacity: strconv.Itoa(MaxGatewayQueueCapacity + 1),
				},
				wantField: EnvGatewayRemoteQueueCapacity,
			},
			{
				name: "远程最长排队时间为零",
				env: map[string]string{
					EnvGatewayRemoteBaseURL:       "http://127.0.0.1:18080/v1",
					EnvGatewayRemoteAPIKey:        leakedSecret,
					EnvGatewayRemoteUpstreamModel: "m1",
					EnvGatewayRemoteMaxQueueWait:  "0s",
				},
				wantField: EnvGatewayRemoteMaxQueueWait,
			},
			{
				name: "远程 default_max_tokens 大于 max_output_tokens",
				env: map[string]string{
					EnvGatewayRemoteBaseURL:          "http://127.0.0.1:18080/v1",
					EnvGatewayRemoteAPIKey:           leakedSecret,
					EnvGatewayRemoteUpstreamModel:    "m1",
					EnvGatewayRemoteDefaultMaxTokens: "5000",
					EnvGatewayRemoteMaxOutputTokens:  "4096",
				},
				wantField: EnvGatewayRemoteDefaultMaxTokens,
			},
		}

		for _, tc := range badCases {
			t.Run(tc.name, func(t *testing.T) {
				clearEnvVars(t, allConfigEnvKeys...)
				t.Setenv(EnvGatewayAPIKey, testSyntheticAPIKey)
				for k, v := range tc.env {
					t.Setenv(k, v)
				}
				_, err := LoadGateway()
				if err == nil || !strings.Contains(err.Error(), tc.wantField) {
					t.Fatalf("LoadGateway() err = %v, want mentioning %s", err, tc.wantField)
				}
				if strings.Contains(err.Error(), leakedSecret) {
					t.Fatalf("LoadGateway() error leaked secret: %v", err)
				}
			})
		}
	})
}

func defaultGatewayConfigForTest() GatewayConfig {
	return GatewayConfig{
		HTTPAddr:            DefaultGatewayHTTPAddr,
		AdminAddr:           DefaultGatewayAdminAddr,
		MaxHandlers:         DefaultGatewayMaxHandlers,
		APIKey:              testSyntheticAPIKey,
		WorkerAddr:          DefaultGatewayWorkerAddr,
		ModelAlias:          DefaultGatewayModelAlias,
		UpstreamModel:       DefaultGatewayUpstreamModel,
		DefaultMaxTokens:    DefaultGatewayDefaultMaxTokens,
		MaxOutputTokens:     DefaultGatewayMaxOutputTokens,
		RequestTimeout:      DefaultGatewayRequestTimeout,
		StreamWriteTimeout:  DefaultGatewayStreamWriteTimeout,
		MaxSSEEventBytes:    DefaultGatewayMaxSSEEventBytes,
		LocalMaxConcurrency: DefaultGatewayLocalMaxConcurrency,
		WorkerCapacity:      DefaultGatewayWorkerCapacity,
		Workers: []WorkerInstanceConfig{
			{
				ID:       "static-worker:" + DefaultGatewayWorkerAddr,
				Addr:     DefaultGatewayWorkerAddr,
				Capacity: DefaultGatewayWorkerCapacity,
			},
		},
		DiscoveryMode:      DiscoveryModeStatic,
		LocalQueueCapacity: DefaultGatewayLocalQueueCapacity,
		LocalMaxQueueWait:  DefaultGatewayLocalMaxQueueWait,
		OTel: OTelConfig{
			Enabled:      DefaultOTelEnabled,
			OTLPEndpoint: DefaultOTelOTLPEndpoint,
			ServiceName:  "infergate-gateway",
			SampleRatio:  DefaultOTelSampleRatio,
		},
		PProf: PProfConfig{
			Enabled: DefaultGatewayPProfEnabled,
			Addr:    DefaultGatewayPProfAddr,
		},
	}
}

func TestLoadGatewayDefaultsAndOverrides(t *testing.T) {
	tests := []struct {
		name string
		env  map[string]string
		want GatewayConfig
	}{
		{
			name: "仅提供必填 API Key 时其余字段使用内置默认值",
			env: map[string]string{
				EnvGatewayAPIKey: testSyntheticAPIKey,
			},
			want: defaultGatewayConfigForTest(),
		},
		{
			name: "合法覆盖全部 Gateway 配置",
			env: map[string]string{
				EnvGatewayHTTPAddr:            ":18080",
				EnvGatewayMaxHandlers:         "128",
				EnvGatewayAPIKey:              "synthetic-override-key",
				EnvGatewayWorkerAddr:          "worker.internal:50052",
				EnvGatewayModelAlias:          "local-chat",
				EnvGatewayUpstreamModel:       "mock-v2",
				EnvGatewayDefaultMaxTokens:    "1024",
				EnvGatewayMaxOutputTokens:     "2048",
				EnvGatewayRequestTimeout:      "14s",
				EnvGatewayStreamWriteTimeout:  "3s",
				EnvGatewayMaxSSEEventBytes:    "32768",
				EnvGatewayLocalMaxConcurrency: "6",
				EnvGatewayWorkerCapacity:      "8",
				EnvGatewayLocalQueueCapacity:  "0",
				EnvGatewayLocalMaxQueueWait:   "1500ms",
			},
			want: GatewayConfig{
				HTTPAddr:            ":18080",
				AdminAddr:           DefaultGatewayAdminAddr,
				MaxHandlers:         128,
				APIKey:              "synthetic-override-key",
				WorkerAddr:          "worker.internal:50052",
				ModelAlias:          "local-chat",
				UpstreamModel:       "mock-v2",
				DefaultMaxTokens:    1024,
				MaxOutputTokens:     2048,
				RequestTimeout:      14 * time.Second,
				StreamWriteTimeout:  3 * time.Second,
				MaxSSEEventBytes:    32768,
				LocalMaxConcurrency: 6,
				WorkerCapacity:      8,
				Workers: []WorkerInstanceConfig{
					{
						ID:       "static-worker:worker.internal:50052",
						Addr:     "worker.internal:50052",
						Capacity: 8,
					},
				},
				DiscoveryMode:      DiscoveryModeStatic,
				LocalQueueCapacity: 0,
				LocalMaxQueueWait:  1500 * time.Millisecond,
				OTel: OTelConfig{
					Enabled:      DefaultOTelEnabled,
					OTLPEndpoint: DefaultOTelOTLPEndpoint,
					ServiceName:  "infergate-gateway",
					SampleRatio:  DefaultOTelSampleRatio,
				},
				PProf: PProfConfig{
					Enabled: DefaultGatewayPProfEnabled,
					Addr:    DefaultGatewayPProfAddr,
				},
			},
		},
		{
			name: "合法 IPv4 监听与 IPv6 Worker 目标地址",
			env: map[string]string{
				EnvGatewayAPIKey:     testSyntheticAPIKey,
				EnvGatewayHTTPAddr:   "127.0.0.1:8081",
				EnvGatewayWorkerAddr: "[::1]:50051",
			},
			want: func() GatewayConfig {
				cfg := defaultGatewayConfigForTest()
				cfg.HTTPAddr = "127.0.0.1:8081"
				cfg.WorkerAddr = "[::1]:50051"
				cfg.Workers = []WorkerInstanceConfig{
					{
						ID:       "static-worker:[::1]:50051",
						Addr:     "[::1]:50051",
						Capacity: DefaultGatewayWorkerCapacity,
					},
				}
				return cfg
			}(),
		},
		{
			name: "合法显式空主机监听地址 :8080 与最大 int32 输出上限边界",
			env: map[string]string{
				EnvGatewayAPIKey:           testSyntheticAPIKey,
				EnvGatewayHTTPAddr:         ":8080",
				EnvGatewayDefaultMaxTokens: "512",
				EnvGatewayMaxOutputTokens:  strconv.Itoa(math.MaxInt32),
			},
			want: func() GatewayConfig {
				cfg := defaultGatewayConfigForTest()
				cfg.MaxOutputTokens = math.MaxInt32
				return cfg
			}(),
		},
		{
			name: "default_max_tokens 等于 max_output_tokens 边界合法",
			env: map[string]string{
				EnvGatewayAPIKey:           testSyntheticAPIKey,
				EnvGatewayDefaultMaxTokens: "256",
				EnvGatewayMaxOutputTokens:  "256",
			},
			want: func() GatewayConfig {
				cfg := defaultGatewayConfigForTest()
				cfg.DefaultMaxTokens = 256
				cfg.MaxOutputTokens = 256
				return cfg
			}(),
		},
		{
			name: "合法 IPv6 全零与回环监听地址",
			env: map[string]string{
				EnvGatewayAPIKey:   testSyntheticAPIKey,
				EnvGatewayHTTPAddr: "[::]:8080",
			},
			want: func() GatewayConfig {
				cfg := defaultGatewayConfigForTest()
				cfg.HTTPAddr = "[::]:8080"
				return cfg
			}(),
		},
		{
			name: "合法 IPv6 回环监听与最大端口号",
			env: map[string]string{
				EnvGatewayAPIKey:   testSyntheticAPIKey,
				EnvGatewayHTTPAddr: "[::1]:65535",
			},
			want: func() GatewayConfig {
				cfg := defaultGatewayConfigForTest()
				cfg.HTTPAddr = "[::1]:65535"
				return cfg
			}(),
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
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("LoadGateway() = %+v, want %+v", got, tc.want)
			}
		})
	}
}

func TestLoadGatewayValidationErrors(t *testing.T) {
	overflow := strconv.FormatUint(uint64(math.MaxInt)+1, 10)
	overInt32 := strconv.FormatInt(int64(math.MaxInt32)+1, 10)

	tests := []struct {
		name      string
		env       map[string]string
		omitKey   bool
		wantField string
	}{
		{
			name:      "必填 API Key 缺失",
			omitKey:   true,
			wantField: EnvGatewayAPIKey,
		},
		{
			name:      "API Key 显式空字符串",
			env:       map[string]string{EnvGatewayAPIKey: ""},
			wantField: EnvGatewayAPIKey,
		},
		{
			name:      "API Key 仅空白字符",
			env:       map[string]string{EnvGatewayAPIKey: "   \t  "},
			wantField: EnvGatewayAPIKey,
		},
		{
			name:      "API Key 包含空格",
			env:       map[string]string{EnvGatewayAPIKey: "bad key"},
			wantField: EnvGatewayAPIKey,
		},
		{
			name:      "API Key 包含逗号",
			env:       map[string]string{EnvGatewayAPIKey: "bad,key"},
			wantField: EnvGatewayAPIKey,
		},
		{
			name:      "API Key 包含换行符 LF",
			env:       map[string]string{EnvGatewayAPIKey: "bad\nkey"},
			wantField: EnvGatewayAPIKey,
		},
		{
			name:      "API Key 包含回车符 CR",
			env:       map[string]string{EnvGatewayAPIKey: "bad\rkey"},
			wantField: EnvGatewayAPIKey,
		},
		{
			name:      "HTTP 地址显式空字符串",
			env:       map[string]string{EnvGatewayHTTPAddr: ""},
			wantField: EnvGatewayHTTPAddr,
		},
		{
			name:      "HTTP 地址空方括号",
			env:       map[string]string{EnvGatewayHTTPAddr: "[]:8080"},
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
			name:      "入口 Handler 容量为零",
			env:       map[string]string{EnvGatewayMaxHandlers: "0"},
			wantField: EnvGatewayMaxHandlers,
		},
		{
			name:      "入口 Handler 容量溢出",
			env:       map[string]string{EnvGatewayMaxHandlers: overflow},
			wantField: EnvGatewayMaxHandlers,
		},
		{
			name:      "Worker 目标地址显式空值",
			env:       map[string]string{EnvGatewayWorkerAddr: ""},
			wantField: EnvGatewayWorkerAddr,
		},
		{
			name:      "Worker 目标地址不允许空主机 :50051",
			env:       map[string]string{EnvGatewayWorkerAddr: ":50051"},
			wantField: EnvGatewayWorkerAddr,
		},
		{
			name:      "Worker 目标地址不允许通配 0.0.0.0:50051",
			env:       map[string]string{EnvGatewayWorkerAddr: "0.0.0.0:50051"},
			wantField: EnvGatewayWorkerAddr,
		},
		{
			name:      "Worker 目标地址不允许通配 [::]:50051",
			env:       map[string]string{EnvGatewayWorkerAddr: "[::]:50051"},
			wantField: EnvGatewayWorkerAddr,
		},
		{
			name:      "Worker 目标地址不允许带协议前缀",
			env:       map[string]string{EnvGatewayWorkerAddr: "http://127.0.0.1:50051"},
			wantField: EnvGatewayWorkerAddr,
		},
		{
			name:      "Worker 目标地址端口非法",
			env:       map[string]string{EnvGatewayWorkerAddr: "127.0.0.1:0"},
			wantField: EnvGatewayWorkerAddr,
		},
		{
			name:      "模型别名显式空值",
			env:       map[string]string{EnvGatewayModelAlias: ""},
			wantField: EnvGatewayModelAlias,
		},
		{
			name:      "模型别名仅空白",
			env:       map[string]string{EnvGatewayModelAlias: "   "},
			wantField: EnvGatewayModelAlias,
		},
		{
			name:      "上游实际模型名显式空值",
			env:       map[string]string{EnvGatewayUpstreamModel: ""},
			wantField: EnvGatewayUpstreamModel,
		},
		{
			name:      "default_max_tokens 为零",
			env:       map[string]string{EnvGatewayDefaultMaxTokens: "0"},
			wantField: EnvGatewayDefaultMaxTokens,
		},
		{
			name:      "max_output_tokens 为零",
			env:       map[string]string{EnvGatewayMaxOutputTokens: "0"},
			wantField: EnvGatewayMaxOutputTokens,
		},
		{
			name:      "max_output_tokens 超过 int32 上限",
			env:       map[string]string{EnvGatewayMaxOutputTokens: overInt32},
			wantField: EnvGatewayMaxOutputTokens,
		},
		{
			name: "default_max_tokens 大于 max_output_tokens",
			env: map[string]string{
				EnvGatewayDefaultMaxTokens: "1024",
				EnvGatewayMaxOutputTokens:  "512",
			},
			wantField: EnvGatewayDefaultMaxTokens,
		},
		{
			name:      "请求超时显式空值",
			env:       map[string]string{EnvGatewayRequestTimeout: ""},
			wantField: EnvGatewayRequestTimeout,
		},
		{
			name:      "请求超时为零",
			env:       map[string]string{EnvGatewayRequestTimeout: "0s"},
			wantField: EnvGatewayRequestTimeout,
		},
		{
			name:      "请求超时为负数",
			env:       map[string]string{EnvGatewayRequestTimeout: "-5s"},
			wantField: EnvGatewayRequestTimeout,
		},
		{
			name:      "请求超时非法格式",
			env:       map[string]string{EnvGatewayRequestTimeout: "ten-seconds"},
			wantField: EnvGatewayRequestTimeout,
		},
		{
			name:      "流式写超时显式为空",
			env:       map[string]string{EnvGatewayStreamWriteTimeout: ""},
			wantField: EnvGatewayStreamWriteTimeout,
		},
		{
			name:      "流式写超时为零",
			env:       map[string]string{EnvGatewayStreamWriteTimeout: "0s"},
			wantField: EnvGatewayStreamWriteTimeout,
		},
		{
			name:      "流式写超时为负",
			env:       map[string]string{EnvGatewayStreamWriteTimeout: "-1s"},
			wantField: EnvGatewayStreamWriteTimeout,
		},
		{
			name:      "单 SSE 事件上限显式为空",
			env:       map[string]string{EnvGatewayMaxSSEEventBytes: ""},
			wantField: EnvGatewayMaxSSEEventBytes,
		},
		{
			name:      "单 SSE 事件上限为零",
			env:       map[string]string{EnvGatewayMaxSSEEventBytes: "0"},
			wantField: EnvGatewayMaxSSEEventBytes,
		},
		{
			name:      "单 SSE 事件上限超过 int32",
			env:       map[string]string{EnvGatewayMaxSSEEventBytes: strconv.FormatInt(math.MaxInt32+1, 10)},
			wantField: EnvGatewayMaxSSEEventBytes,
		},
		{
			name:      "本地池并发上限显式为空",
			env:       map[string]string{EnvGatewayLocalMaxConcurrency: ""},
			wantField: EnvGatewayLocalMaxConcurrency,
		},
		{
			name:      "本地池并发上限为零",
			env:       map[string]string{EnvGatewayLocalMaxConcurrency: "0"},
			wantField: EnvGatewayLocalMaxConcurrency,
		},
		{
			name:      "本地池并发上限超过 int32",
			env:       map[string]string{EnvGatewayLocalMaxConcurrency: overInt32},
			wantField: EnvGatewayLocalMaxConcurrency,
		},
		{
			name:      "本地 Worker 静态容量显式为空",
			env:       map[string]string{EnvGatewayWorkerCapacity: ""},
			wantField: EnvGatewayWorkerCapacity,
		},
		{
			name:      "本地 Worker 静态容量为零",
			env:       map[string]string{EnvGatewayWorkerCapacity: "0"},
			wantField: EnvGatewayWorkerCapacity,
		},
		{
			name:      "本地 Worker 静态容量溢出",
			env:       map[string]string{EnvGatewayWorkerCapacity: overflow},
			wantField: EnvGatewayWorkerCapacity,
		},
		{
			name:      "本地队列容量显式为空",
			env:       map[string]string{EnvGatewayLocalQueueCapacity: ""},
			wantField: EnvGatewayLocalQueueCapacity,
		},
		{
			name:      "本地队列容量为负数",
			env:       map[string]string{EnvGatewayLocalQueueCapacity: "-1"},
			wantField: EnvGatewayLocalQueueCapacity,
		},
		{
			name:      "本地队列容量含加号前缀 +0",
			env:       map[string]string{EnvGatewayLocalQueueCapacity: "+0"},
			wantField: EnvGatewayLocalQueueCapacity,
		},
		{
			name:      "本地队列容量超过安全上限 65536",
			env:       map[string]string{EnvGatewayLocalQueueCapacity: strconv.Itoa(MaxGatewayQueueCapacity + 1)},
			wantField: EnvGatewayLocalQueueCapacity,
		},
		{
			name:      "本地最长排队时间显式为空",
			env:       map[string]string{EnvGatewayLocalMaxQueueWait: ""},
			wantField: EnvGatewayLocalMaxQueueWait,
		},
		{
			name:      "本地最长排队时间为零",
			env:       map[string]string{EnvGatewayLocalMaxQueueWait: "0s"},
			wantField: EnvGatewayLocalMaxQueueWait,
		},
		{
			name:      "本地最长排队时间为负数",
			env:       map[string]string{EnvGatewayLocalMaxQueueWait: "-100ms"},
			wantField: EnvGatewayLocalMaxQueueWait,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			clearEnvVars(t, allConfigEnvKeys...)
			if !tc.omitKey {
				t.Setenv(EnvGatewayAPIKey, testSyntheticAPIKey)
			}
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
			// 严禁任何校验错误泄露密钥原文。
			if strings.Contains(err.Error(), testSyntheticAPIKey) {
				t.Fatalf("error %q must not leak API key", err.Error())
			}
		})
	}
}

func TestLoadGatewayIgnoresWorkerEnvAndAvoidsConfigDump(t *testing.T) {
	// 触发条件：Worker 环境变量全部设为非法值；另测 Gateway 配置出错时绝不泄露 API Key 或无关字段。
	clearEnvVars(t, allConfigEnvKeys...)
	t.Setenv(EnvGatewayAPIKey, testSyntheticAPIKey)
	t.Setenv(EnvWorkerAdminAddr, "invalid-worker-addr")
	t.Setenv(EnvWorkerGRPCAddr, "")
	t.Setenv(EnvWorkerMaxConcurrency, "-99")

	got, err := LoadGateway()
	if err != nil {
		t.Fatalf("LoadGateway() should ignore worker env vars, got error: %v", err)
	}
	if !reflect.DeepEqual(got, defaultGatewayConfigForTest()) {
		t.Fatalf("LoadGateway() = %+v, want defaults", got)
	}

	t.Setenv(EnvGatewayHTTPAddr, "127.0.0.1:41234")
	t.Setenv(EnvGatewayAPIKey, "super-secret-synthetic-key")
	t.Setenv(EnvGatewayMaxHandlers, "0")
	_, err = LoadGateway()
	if err == nil {
		t.Fatal("LoadGateway() expected error for zero max handlers")
	}
	if !strings.Contains(err.Error(), EnvGatewayMaxHandlers) {
		t.Fatalf("error %q should mention %s", err.Error(), EnvGatewayMaxHandlers)
	}
	if strings.Contains(err.Error(), "41234") || strings.Contains(err.Error(), "super-secret-synthetic-key") {
		t.Fatalf("error %q must not dump unrelated config values or API key", err.Error())
	}
}

func TestLoadGatewayKubernetesDiscoveryMode(t *testing.T) {
	t.Run("kubernetes 模式默认端口与容量且不生成静态实例", func(t *testing.T) {
		clearEnvVars(t, allConfigEnvKeys...)
		t.Setenv(EnvGatewayAPIKey, testSyntheticAPIKey)
		t.Setenv(EnvGatewayDiscoveryMode, DiscoveryModeKubernetes)
		t.Setenv(EnvGatewayK8sNamespace, "infergate")
		t.Setenv(EnvGatewayK8sService, "mock-llm-worker")

		got, err := LoadGateway()
		if err != nil {
			t.Fatalf("LoadGateway() error = %v", err)
		}
		if got.DiscoveryMode != DiscoveryModeKubernetes {
			t.Fatalf("DiscoveryMode = %q, want %q", got.DiscoveryMode, DiscoveryModeKubernetes)
		}
		if len(got.Workers) != 0 || got.WorkerAddr != "" {
			t.Fatalf("Workers = %+v, WorkerAddr = %q, want no static instance", got.Workers, got.WorkerAddr)
		}
		if got.WorkerCapacity != DefaultGatewayWorkerCapacity {
			t.Fatalf("WorkerCapacity = %d, want %d", got.WorkerCapacity, DefaultGatewayWorkerCapacity)
		}
		want := &KubernetesDiscoveryConfig{
			Namespace: "infergate",
			Service:   "mock-llm-worker",
			PortName:  DefaultGatewayK8sPortName,
		}
		if got.Kubernetes == nil || *got.Kubernetes != *want {
			t.Fatalf("Kubernetes = %+v, want %+v", got.Kubernetes, want)
		}
	})

	t.Run("kubernetes 模式允许覆盖命名端口与每实例容量", func(t *testing.T) {
		clearEnvVars(t, allConfigEnvKeys...)
		t.Setenv(EnvGatewayAPIKey, testSyntheticAPIKey)
		t.Setenv(EnvGatewayDiscoveryMode, DiscoveryModeKubernetes)
		t.Setenv(EnvGatewayK8sNamespace, "ns-1")
		t.Setenv(EnvGatewayK8sService, "worker-svc")
		t.Setenv(EnvGatewayK8sPortName, "worker-grpc")
		t.Setenv(EnvGatewayWorkerCapacity, "8")

		got, err := LoadGateway()
		if err != nil {
			t.Fatalf("LoadGateway() error = %v", err)
		}
		if got.WorkerCapacity != 8 {
			t.Fatalf("WorkerCapacity = %d, want 8", got.WorkerCapacity)
		}
		if got.Kubernetes == nil || got.Kubernetes.PortName != "worker-grpc" {
			t.Fatalf("Kubernetes = %+v, want port name worker-grpc", got.Kubernetes)
		}
	})

	t.Run("模式或字段非法时拒绝启动", func(t *testing.T) {
		tests := []struct {
			name      string
			env       map[string]string
			wantField string
		}{
			{
				name:      "未知发现模式",
				env:       map[string]string{EnvGatewayAPIKey: testSyntheticAPIKey, EnvGatewayDiscoveryMode: "consul"},
				wantField: EnvGatewayDiscoveryMode,
			},
			{
				name:      "kubernetes 模式缺少 namespace",
				env:       map[string]string{EnvGatewayAPIKey: testSyntheticAPIKey, EnvGatewayDiscoveryMode: DiscoveryModeKubernetes, EnvGatewayK8sService: "mock-llm-worker"},
				wantField: EnvGatewayK8sNamespace,
			},
			{
				name:      "kubernetes 模式缺少 service",
				env:       map[string]string{EnvGatewayAPIKey: testSyntheticAPIKey, EnvGatewayDiscoveryMode: DiscoveryModeKubernetes, EnvGatewayK8sNamespace: "infergate"},
				wantField: EnvGatewayK8sService,
			},
			{
				name:      "kubernetes 模式显式静态实例列表",
				env:       map[string]string{EnvGatewayAPIKey: testSyntheticAPIKey, EnvGatewayDiscoveryMode: DiscoveryModeKubernetes, EnvGatewayK8sNamespace: "infergate", EnvGatewayK8sService: "mock-llm-worker", EnvGatewayWorkers: `[{"id":"w","addr":"127.0.0.1:50051","capacity":1}]`},
				wantField: EnvGatewayWorkers,
			},
			{
				name:      "kubernetes 模式显式静态地址",
				env:       map[string]string{EnvGatewayAPIKey: testSyntheticAPIKey, EnvGatewayDiscoveryMode: DiscoveryModeKubernetes, EnvGatewayK8sNamespace: "infergate", EnvGatewayK8sService: "mock-llm-worker", EnvGatewayWorkerAddr: "127.0.0.1:50051"},
				wantField: EnvGatewayWorkerAddr,
			},
			{
				name:      "静态模式误设 kubernetes namespace",
				env:       map[string]string{EnvGatewayAPIKey: testSyntheticAPIKey, EnvGatewayK8sNamespace: "infergate"},
				wantField: EnvGatewayK8sNamespace,
			},
			{
				name:      "静态模式误设 kubernetes 端口名",
				env:       map[string]string{EnvGatewayAPIKey: testSyntheticAPIKey, EnvGatewayK8sPortName: "grpc"},
				wantField: EnvGatewayK8sPortName,
			},
			{
				name:      "非法 namespace",
				env:       map[string]string{EnvGatewayAPIKey: testSyntheticAPIKey, EnvGatewayDiscoveryMode: DiscoveryModeKubernetes, EnvGatewayK8sNamespace: "Bad_NS", EnvGatewayK8sService: "mock-llm-worker"},
				wantField: EnvGatewayK8sNamespace,
			},
			{
				name:      "非法 service",
				env:       map[string]string{EnvGatewayAPIKey: testSyntheticAPIKey, EnvGatewayDiscoveryMode: DiscoveryModeKubernetes, EnvGatewayK8sNamespace: "infergate", EnvGatewayK8sService: "Bad.Service"},
				wantField: EnvGatewayK8sService,
			},
			{
				name:      "非法端口名",
				env:       map[string]string{EnvGatewayAPIKey: testSyntheticAPIKey, EnvGatewayDiscoveryMode: DiscoveryModeKubernetes, EnvGatewayK8sNamespace: "infergate", EnvGatewayK8sService: "mock-llm-worker", EnvGatewayK8sPortName: "8000"},
				wantField: EnvGatewayK8sPortName,
			},
			{
				name:      "kubernetes 模式容量为 0",
				env:       map[string]string{EnvGatewayAPIKey: testSyntheticAPIKey, EnvGatewayDiscoveryMode: DiscoveryModeKubernetes, EnvGatewayK8sNamespace: "infergate", EnvGatewayK8sService: "mock-llm-worker", EnvGatewayWorkerCapacity: "0"},
				wantField: EnvGatewayWorkerCapacity,
			},
		}
		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				clearEnvVars(t, allConfigEnvKeys...)
				for key, value := range tc.env {
					t.Setenv(key, value)
				}
				_, err := LoadGateway()
				if err == nil || !strings.Contains(err.Error(), tc.wantField) {
					t.Fatalf("LoadGateway() error = %v, want mentioning %s", err, tc.wantField)
				}
			})
		}
	})
}
