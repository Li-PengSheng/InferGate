package config

import (
	"math"
	"reflect"
	"strconv"
	"strings"
	"testing"
)

func TestLoadGatewayStaticWorkersConfig(t *testing.T) {
	t.Run("D2-T01 未设置 WORKERS 时兼容单 Worker 旧变量并生成统一单实例列表", func(t *testing.T) {
		clearEnvVars(t, allConfigEnvKeys...)
		t.Setenv(EnvGatewayAPIKey, testSyntheticAPIKey)
		t.Setenv(EnvGatewayWorkerAddr, "127.0.0.1:50061")
		t.Setenv(EnvGatewayWorkerCapacity, "6")

		got, err := LoadGateway()
		if err != nil {
			t.Fatalf("LoadGateway() unexpected error: %v", err)
		}
		wantWorkers := []WorkerInstanceConfig{
			{
				ID:       "static-worker:127.0.0.1:50061",
				Addr:     "127.0.0.1:50061",
				Capacity: 6,
			},
		}
		if !reflect.DeepEqual(got.Workers, wantWorkers) {
			t.Fatalf("got.Workers = %+v, want %+v", got.Workers, wantWorkers)
		}
		if got.WorkerAddr != "127.0.0.1:50061" || got.WorkerCapacity != 6 {
			t.Fatalf("legacy fields = (%q, %d), want (127.0.0.1:50061, 6)", got.WorkerAddr, got.WorkerCapacity)
		}
	})

	t.Run("D2-T02 合法多 Worker JSON 且不擅自扩大 LOCAL_MAX_CONCURRENCY", func(t *testing.T) {
		clearEnvVars(t, allConfigEnvKeys...)
		t.Setenv(EnvGatewayAPIKey, testSyntheticAPIKey)
		t.Setenv(EnvGatewayLocalMaxConcurrency, "3")
		t.Setenv(EnvGatewayWorkers, `[
			{"id":"worker-a","addr":"127.0.0.1:50051","capacity":2},
			{"id":"worker_b.1","addr":"[::1]:50052","capacity":5}
		]`)

		got, err := LoadGateway()
		if err != nil {
			t.Fatalf("LoadGateway() unexpected error: %v", err)
		}
		wantWorkers := []WorkerInstanceConfig{
			{ID: "worker-a", Addr: "127.0.0.1:50051", Capacity: 2},
			{ID: "worker_b.1", Addr: "[::1]:50052", Capacity: 5},
		}
		if !reflect.DeepEqual(got.Workers, wantWorkers) {
			t.Fatalf("got.Workers = %+v, want %+v", got.Workers, wantWorkers)
		}
		// 池容量保持独立配置值 3，不根据实例容量之和（2+5=7）擅自扩大。
		if got.LocalMaxConcurrency != 3 {
			t.Fatalf("got.LocalMaxConcurrency = %d, want 3", got.LocalMaxConcurrency)
		}
	})

	t.Run("D2-T02 拒绝非法 WORKERS 配置与旧单节点变量冲突且不泄露原文", func(t *testing.T) {
		overInt32 := strconv.FormatInt(int64(math.MaxInt32)+1, 10)
		sentinelSecret := "secret-raw-worker-payload-token"

		cases := []struct {
			name      string
			env       map[string]string
			wantField string
		}{
			{
				name:      "显式空字符串",
				env:       map[string]string{EnvGatewayWorkers: ""},
				wantField: EnvGatewayWorkers,
			},
			{
				name:      "仅空白字符串",
				env:       map[string]string{EnvGatewayWorkers: "   \t  "},
				wantField: EnvGatewayWorkers,
			},
			{
				name:      "JSON null",
				env:       map[string]string{EnvGatewayWorkers: "null"},
				wantField: EnvGatewayWorkers,
			},
			{
				name:      "空数组",
				env:       map[string]string{EnvGatewayWorkers: "[]"},
				wantField: EnvGatewayWorkers,
			},
			{
				name:      "非数组 JSON 对象",
				env:       map[string]string{EnvGatewayWorkers: `{"id":"w1","addr":"127.0.0.1:50051","capacity":2}`},
				wantField: EnvGatewayWorkers,
			},
			{
				name:      "非法 JSON 语法",
				env:       map[string]string{EnvGatewayWorkers: `[{"id":"` + sentinelSecret + `"`},
				wantField: EnvGatewayWorkers,
			},
			{
				name:      "未知字段",
				env:       map[string]string{EnvGatewayWorkers: `[{"id":"w1","addr":"127.0.0.1:50051","capacity":2,"extra":"` + sentinelSecret + `"}]`},
				wantField: EnvGatewayWorkers,
			},
			{
				name:      "尾随 JSON 数据",
				env:       map[string]string{EnvGatewayWorkers: `[{"id":"w1","addr":"127.0.0.1:50051","capacity":2}] {"trailing":true}`},
				wantField: EnvGatewayWorkers,
			},
			{
				name:      "数组元素为 null",
				env:       map[string]string{EnvGatewayWorkers: `[null]`},
				wantField: EnvGatewayWorkers,
			},
			{
				name:      "ID 缺失或为空",
				env:       map[string]string{EnvGatewayWorkers: `[{"id":"","addr":"127.0.0.1:50051","capacity":2}]`},
				wantField: EnvGatewayWorkers,
			},
			{
				name:      "ID 含空白或非法字符",
				env:       map[string]string{EnvGatewayWorkers: `[{"id":"worker a","addr":"127.0.0.1:50051","capacity":2}]`},
				wantField: EnvGatewayWorkers,
			},
			{
				name:      "ID 重复",
				env:       map[string]string{EnvGatewayWorkers: `[{"id":"w1","addr":"127.0.0.1:50051","capacity":2},{"id":"w1","addr":"127.0.0.1:50052","capacity":2}]`},
				wantField: EnvGatewayWorkers,
			},
			{
				name:      "地址相同重复",
				env:       map[string]string{EnvGatewayWorkers: `[{"id":"w1","addr":"127.0.0.1:50051","capacity":2},{"id":"w2","addr":"127.0.0.1:50051","capacity":2}]`},
				wantField: EnvGatewayWorkers,
			},
			{
				name:      "规范化后 IPv6 地址重复",
				env:       map[string]string{EnvGatewayWorkers: `[{"id":"w1","addr":"[::1]:50051","capacity":2},{"id":"w2","addr":"[0:0:0:0:0:0:0:1]:50051","capacity":2}]`},
				wantField: EnvGatewayWorkers,
			},
			{
				name:      "规范化后主机名大小写重复",
				env:       map[string]string{EnvGatewayWorkers: `[{"id":"w1","addr":"LocalHost:50051","capacity":2},{"id":"w2","addr":"localhost:50051","capacity":2}]`},
				wantField: EnvGatewayWorkers,
			},
			{
				name:      "非法拨号地址（通配 IP）",
				env:       map[string]string{EnvGatewayWorkers: `[{"id":"w1","addr":"0.0.0.0:50051","capacity":2}]`},
				wantField: EnvGatewayWorkers,
			},
			{
				name:      "非法拨号地址（带协议前缀）",
				env:       map[string]string{EnvGatewayWorkers: `[{"id":"w1","addr":"http://127.0.0.1:50051","capacity":2}]`},
				wantField: EnvGatewayWorkers,
			},
			{
				name:      "capacity 缺失",
				env:       map[string]string{EnvGatewayWorkers: `[{"id":"w1","addr":"127.0.0.1:50051"}]`},
				wantField: EnvGatewayWorkers,
			},
			{
				name:      "capacity 为零",
				env:       map[string]string{EnvGatewayWorkers: `[{"id":"w1","addr":"127.0.0.1:50051","capacity":0}]`},
				wantField: EnvGatewayWorkers,
			},
			{
				name:      "capacity 为负数",
				env:       map[string]string{EnvGatewayWorkers: `[{"id":"w1","addr":"127.0.0.1:50051","capacity":-2}]`},
				wantField: EnvGatewayWorkers,
			},
			{
				name:      "capacity 为浮点数",
				env:       map[string]string{EnvGatewayWorkers: `[{"id":"w1","addr":"127.0.0.1:50051","capacity":2.5}]`},
				wantField: EnvGatewayWorkers,
			},
			{
				name:      "capacity 为字符串",
				env:       map[string]string{EnvGatewayWorkers: `[{"id":"w1","addr":"127.0.0.1:50051","capacity":"2"}]`},
				wantField: EnvGatewayWorkers,
			},
			{
				name:      "capacity 超过 int32 上限",
				env:       map[string]string{EnvGatewayWorkers: `[{"id":"w1","addr":"127.0.0.1:50051","capacity":` + overInt32 + `}]`},
				wantField: EnvGatewayWorkers,
			},
			{
				name: "WORKERS 与旧 WORKER_ADDR 显式冲突（即使值为默认地址）",
				env: map[string]string{
					EnvGatewayWorkers:    `[{"id":"w1","addr":"127.0.0.1:50051","capacity":2}]`,
					EnvGatewayWorkerAddr: DefaultGatewayWorkerAddr,
				},
				wantField: EnvGatewayWorkers,
			},
			{
				name: "WORKERS 与旧 WORKER_CAPACITY 显式冲突（即使值为默认容量）",
				env: map[string]string{
					EnvGatewayWorkers:        `[{"id":"w1","addr":"127.0.0.1:50051","capacity":2}]`,
					EnvGatewayWorkerCapacity: strconv.Itoa(DefaultGatewayWorkerCapacity),
				},
				wantField: EnvGatewayWorkers,
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				clearEnvVars(t, allConfigEnvKeys...)
				t.Setenv(EnvGatewayAPIKey, testSyntheticAPIKey)
				for k, v := range tc.env {
					t.Setenv(k, v)
				}
				_, err := LoadGateway()
				if err == nil {
					t.Fatalf("LoadGateway() expected error for %s, got nil", tc.name)
				}
				if !strings.Contains(err.Error(), tc.wantField) {
					t.Fatalf("error %q should mention %s", err.Error(), tc.wantField)
				}
				if strings.Contains(err.Error(), sentinelSecret) || strings.Contains(err.Error(), testSyntheticAPIKey) {
					t.Fatalf("error %q must not leak raw config or secret", err.Error())
				}
			})
		}
	})
}
