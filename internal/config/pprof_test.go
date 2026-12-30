package config

import (
	"strings"
	"testing"
)

func TestLoadPProfConfigDefaultsAndIndependence(t *testing.T) {
	t.Run("默认关闭且两个进程使用各自默认回环地址", func(t *testing.T) {
		clearEnvVars(t, allConfigEnvKeys...)
		t.Setenv(EnvGatewayAPIKey, testSyntheticAPIKey)
		gw, err := LoadGateway()
		if err != nil {
			t.Fatalf("LoadGateway() error = %v", err)
		}
		if gw.PProf.Enabled != DefaultGatewayPProfEnabled || gw.PProf.Addr != DefaultGatewayPProfAddr {
			t.Fatalf("Gateway PProf = %+v, want {%v %s}", gw.PProf, DefaultGatewayPProfEnabled, DefaultGatewayPProfAddr)
		}
		wk, err := LoadWorker()
		if err != nil {
			t.Fatalf("LoadWorker() error = %v", err)
		}
		if wk.PProf.Enabled != DefaultWorkerPProfEnabled || wk.PProf.Addr != DefaultWorkerPProfAddr {
			t.Fatalf("Worker PProf = %+v, want {%v %s}", wk.PProf, DefaultWorkerPProfEnabled, DefaultWorkerPProfAddr)
		}
	})

	t.Run("Gateway独立开启且不读取Worker诊断环境变量", func(t *testing.T) {
		clearEnvVars(t, allConfigEnvKeys...)
		t.Setenv(EnvGatewayAPIKey, testSyntheticAPIKey)
		t.Setenv(EnvGatewayPProfEnabled, "true")
		t.Setenv(EnvGatewayPProfAddr, "127.0.0.2:16060")
		// Worker 诊断环境即使是非法通配地址，也不得影响 Gateway 加载。
		t.Setenv(EnvWorkerPProfEnabled, "true")
		t.Setenv(EnvWorkerPProfAddr, "0.0.0.0:16061")
		gw, err := LoadGateway()
		if err != nil {
			t.Fatalf("LoadGateway() error = %v", err)
		}
		want := PProfConfig{Enabled: true, Addr: "127.0.0.2:16060"}
		if gw.PProf != want {
			t.Fatalf("Gateway PProf = %+v, want %+v", gw.PProf, want)
		}
	})

	t.Run("Worker独立开启且不读取Gateway诊断环境变量", func(t *testing.T) {
		clearEnvVars(t, allConfigEnvKeys...)
		t.Setenv(EnvWorkerPProfEnabled, "true")
		t.Setenv(EnvWorkerPProfAddr, "[::1]:16061")
		t.Setenv(EnvGatewayPProfEnabled, "true")
		t.Setenv(EnvGatewayPProfAddr, "0.0.0.0:16060")
		wk, err := LoadWorker()
		if err != nil {
			t.Fatalf("LoadWorker() error = %v", err)
		}
		want := PProfConfig{Enabled: true, Addr: "[::1]:16061"}
		if wk.PProf != want {
			t.Fatalf("Worker PProf = %+v, want %+v", wk.PProf, want)
		}
	})
}

func TestLoadGatewayPProfValidation(t *testing.T) {
	load := func(t *testing.T, env map[string]string) error {
		t.Helper()
		clearEnvVars(t, allConfigEnvKeys...)
		t.Setenv(EnvGatewayAPIKey, testSyntheticAPIKey)
		for k, v := range env {
			t.Setenv(k, v)
		}
		_, err := LoadGateway()
		return err
	}
	tests := []struct {
		name      string
		env       map[string]string
		wantField string
	}{
		{name: "布尔值非法", env: map[string]string{EnvGatewayPProfEnabled: "yes"}, wantField: EnvGatewayPProfEnabled},
		{name: "地址显式空值", env: map[string]string{EnvGatewayPProfEnabled: "true", EnvGatewayPProfAddr: ""}, wantField: EnvGatewayPProfAddr},
		{name: "通配IPv4地址", env: map[string]string{EnvGatewayPProfEnabled: "true", EnvGatewayPProfAddr: "0.0.0.0:6060"}, wantField: EnvGatewayPProfAddr},
		{name: "通配IPv6地址", env: map[string]string{EnvGatewayPProfEnabled: "true", EnvGatewayPProfAddr: "[::]:6060"}, wantField: EnvGatewayPProfAddr},
		{name: "非回环IP地址", env: map[string]string{EnvGatewayPProfEnabled: "true", EnvGatewayPProfAddr: "192.168.1.10:6060"}, wantField: EnvGatewayPProfAddr},
		{name: "主机名localhost被拒绝", env: map[string]string{EnvGatewayPProfEnabled: "true", EnvGatewayPProfAddr: "localhost:6060"}, wantField: EnvGatewayPProfAddr},
		{name: "缺少显式主机", env: map[string]string{EnvGatewayPProfEnabled: "true", EnvGatewayPProfAddr: ":6060"}, wantField: EnvGatewayPProfAddr},
		{name: "端口为零", env: map[string]string{EnvGatewayPProfEnabled: "true", EnvGatewayPProfAddr: "127.0.0.1:0"}, wantField: EnvGatewayPProfAddr},
		{name: "端口溢出", env: map[string]string{EnvGatewayPProfEnabled: "true", EnvGatewayPProfAddr: "127.0.0.1:65536"}, wantField: EnvGatewayPProfAddr},
		{name: "端口非十进制", env: map[string]string{EnvGatewayPProfEnabled: "true", EnvGatewayPProfAddr: "127.0.0.1:abc"}, wantField: EnvGatewayPProfAddr},
		{name: "带URI协议前缀", env: map[string]string{EnvGatewayPProfEnabled: "true", EnvGatewayPProfAddr: "http://127.0.0.1:6060"}, wantField: EnvGatewayPProfAddr},
		{name: "地址含首尾空白", env: map[string]string{EnvGatewayPProfEnabled: "true", EnvGatewayPProfAddr: " 127.0.0.1:6060"}, wantField: EnvGatewayPProfAddr},
		{
			name: "与公开HTTP端口冲突",
			env: map[string]string{
				EnvGatewayHTTPAddr:     "127.0.0.1:18080",
				EnvGatewayPProfEnabled: "true",
				EnvGatewayPProfAddr:    "127.0.0.1:18080",
			},
			wantField: EnvGatewayPProfAddr,
		},
		{
			name: "与通配公开HTTP同端口冲突",
			env: map[string]string{
				EnvGatewayHTTPAddr:     ":18081",
				EnvGatewayPProfEnabled: "true",
				EnvGatewayPProfAddr:    "127.0.0.1:18081",
			},
			wantField: EnvGatewayPProfAddr,
		},
		{
			name: "与管理端口冲突",
			env: map[string]string{
				EnvGatewayAdminAddr:    "127.0.0.1:19092",
				EnvGatewayPProfEnabled: "true",
				EnvGatewayPProfAddr:    "127.0.0.1:19092",
			},
			wantField: EnvGatewayPProfAddr,
		},
		{
			name: "关闭状态仍拒绝非法地址",
			env: map[string]string{
				EnvGatewayPProfEnabled: "false",
				EnvGatewayPProfAddr:    "0.0.0.0:6060",
			},
			wantField: EnvGatewayPProfAddr,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := load(t, tc.env)
			if err == nil {
				t.Fatalf("LoadGateway() expected error for %s, got nil", tc.name)
			}
			if !strings.Contains(err.Error(), tc.wantField) {
				t.Fatalf("error %q does not mention field %q", err.Error(), tc.wantField)
			}
		})
	}
}

func TestLoadWorkerPProfValidation(t *testing.T) {
	load := func(t *testing.T, env map[string]string) error {
		t.Helper()
		clearEnvVars(t, allConfigEnvKeys...)
		for k, v := range env {
			t.Setenv(k, v)
		}
		_, err := LoadWorker()
		return err
	}
	tests := []struct {
		name      string
		env       map[string]string
		wantField string
	}{
		{name: "布尔值非法", env: map[string]string{EnvWorkerPProfEnabled: "yes"}, wantField: EnvWorkerPProfEnabled},
		{name: "地址显式空值", env: map[string]string{EnvWorkerPProfEnabled: "true", EnvWorkerPProfAddr: ""}, wantField: EnvWorkerPProfAddr},
		{name: "通配IPv4地址", env: map[string]string{EnvWorkerPProfEnabled: "true", EnvWorkerPProfAddr: "0.0.0.0:6061"}, wantField: EnvWorkerPProfAddr},
		{name: "通配IPv6地址", env: map[string]string{EnvWorkerPProfEnabled: "true", EnvWorkerPProfAddr: "[::]:6061"}, wantField: EnvWorkerPProfAddr},
		{name: "非回环IP地址", env: map[string]string{EnvWorkerPProfEnabled: "true", EnvWorkerPProfAddr: "10.0.0.1:6061"}, wantField: EnvWorkerPProfAddr},
		{name: "主机名localhost被拒绝", env: map[string]string{EnvWorkerPProfEnabled: "true", EnvWorkerPProfAddr: "localhost:6061"}, wantField: EnvWorkerPProfAddr},
		{name: "缺少显式主机", env: map[string]string{EnvWorkerPProfEnabled: "true", EnvWorkerPProfAddr: ":6061"}, wantField: EnvWorkerPProfAddr},
		{name: "端口为零", env: map[string]string{EnvWorkerPProfEnabled: "true", EnvWorkerPProfAddr: "127.0.0.1:0"}, wantField: EnvWorkerPProfAddr},
		{name: "端口溢出", env: map[string]string{EnvWorkerPProfEnabled: "true", EnvWorkerPProfAddr: "127.0.0.1:65536"}, wantField: EnvWorkerPProfAddr},
		{name: "端口非十进制", env: map[string]string{EnvWorkerPProfEnabled: "true", EnvWorkerPProfAddr: "127.0.0.1:abc"}, wantField: EnvWorkerPProfAddr},
		{name: "合法IPv6回环与最大端口", env: map[string]string{EnvWorkerPProfEnabled: "true", EnvWorkerPProfAddr: "[::1]:65535"}, wantField: ""},
		{
			name: "与管理HTTP端口冲突",
			env: map[string]string{
				EnvWorkerAdminAddr:    "127.0.0.1:19091",
				EnvWorkerPProfEnabled: "true",
				EnvWorkerPProfAddr:    "127.0.0.1:19091",
			},
			wantField: EnvWorkerPProfAddr,
		},
		{
			name: "与gRPC端口冲突",
			env: map[string]string{
				EnvWorkerGRPCAddr:     "127.0.0.1:15051",
				EnvWorkerPProfEnabled: "true",
				EnvWorkerPProfAddr:    "127.0.0.1:15051",
			},
			wantField: EnvWorkerPProfAddr,
		},
		{
			name: "与通配gRPC同端口冲突",
			env: map[string]string{
				EnvWorkerGRPCAddr:     ":15051",
				EnvWorkerPProfEnabled: "true",
				EnvWorkerPProfAddr:    "127.0.0.1:15051",
			},
			wantField: EnvWorkerPProfAddr,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := load(t, tc.env)
			if tc.wantField == "" {
				if err != nil {
					t.Fatalf("LoadWorker() unexpected error: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("LoadWorker() expected error for %s, got nil", tc.name)
			}
			if !strings.Contains(err.Error(), tc.wantField) {
				t.Fatalf("error %q does not mention field %q", err.Error(), tc.wantField)
			}
		})
	}
}
