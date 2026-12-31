package config

import (
	"strconv"
	"strings"
	"testing"
)

func TestLoadGatewayAdminAndOTelValidation(t *testing.T) {
	tests := []struct {
		name      string
		env       map[string]string
		wantField string
	}{
		{
			name:      "管理端口与公开端口相同",
			env:       map[string]string{EnvGatewayHTTPAddr: ":18080", EnvGatewayAdminAddr: ":18080"},
			wantField: EnvGatewayAdminAddr,
		},
		{
			name:      "管理端口显式空值",
			env:       map[string]string{EnvGatewayAdminAddr: ""},
			wantField: EnvGatewayAdminAddr,
		},
		{
			name:      "OTel 开关非布尔值",
			env:       map[string]string{EnvOTelEnabled: "yes"},
			wantField: EnvOTelEnabled,
		},
		{
			name:      "OTel 导出地址非法",
			env:       map[string]string{EnvOTelExporterOTLPEndpoint: "http://jaeger:4317"},
			wantField: EnvOTelExporterOTLPEndpoint,
		},
		{
			name:      "OTel 采样比例越界",
			env:       map[string]string{EnvOTelSampleRatio: "1.5"},
			wantField: EnvOTelSampleRatio,
		},
		{
			name:      "OTel 采样比例 NaN",
			env:       map[string]string{EnvOTelSampleRatio: "NaN"},
			wantField: EnvOTelSampleRatio,
		},
		{
			name:      "OTel 采样比例正无穷",
			env:       map[string]string{EnvOTelSampleRatio: "+Inf"},
			wantField: EnvOTelSampleRatio,
		},
		{
			name:      "OTel 采样比例负无穷",
			env:       map[string]string{EnvOTelSampleRatio: "-Inf"},
			wantField: EnvOTelSampleRatio,
		},
		{
			name:      "OTel 采样比例小于 0",
			env:       map[string]string{EnvOTelSampleRatio: "-0.1"},
			wantField: EnvOTelSampleRatio,
		},
		{
			name:      "OTel 服务名显式空值",
			env:       map[string]string{EnvOTelServiceName: ""},
			wantField: EnvOTelServiceName,
		},
	}
	for _, tc := range tests {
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
				t.Fatalf("error %q does not mention field %q", err.Error(), tc.wantField)
			}
			if strings.Contains(err.Error(), testSyntheticAPIKey) {
				t.Fatalf("error %q must not leak API key", err.Error())
			}
		})
	}
}

func TestOTelSampleRatioBoundariesForGatewayAndWorker(t *testing.T) {
	// Gateway 与 Worker 共用同一 OTel 配置加载契约：[0, 1] 内有限浮点接受，NaN/Inf 与越界拒绝。
	valid := []string{"0", "0.5", "1"}
	for _, raw := range valid {
		t.Run("accept_"+raw, func(t *testing.T) {
			clearEnvVars(t, allConfigEnvKeys...)
			t.Setenv(EnvGatewayAPIKey, testSyntheticAPIKey)
			t.Setenv(EnvOTelSampleRatio, raw)
			gw, err := LoadGateway()
			if err != nil {
				t.Fatalf("LoadGateway() error = %v for ratio %q", err, raw)
			}
			wk, err := LoadWorker()
			if err != nil {
				t.Fatalf("LoadWorker() error = %v for ratio %q", err, raw)
			}
			want, _ := strconv.ParseFloat(raw, 64)
			if gw.OTel.SampleRatio != want || wk.OTel.SampleRatio != want {
				t.Fatalf("ratios = (%v, %v), want %v", gw.OTel.SampleRatio, wk.OTel.SampleRatio, want)
			}
		})
	}

	invalid := []string{"-0.1", "1.5", "NaN", "+Inf", "-Inf"}
	for _, raw := range invalid {
		t.Run("reject_"+raw, func(t *testing.T) {
			clearEnvVars(t, allConfigEnvKeys...)
			t.Setenv(EnvGatewayAPIKey, testSyntheticAPIKey)
			t.Setenv(EnvOTelSampleRatio, raw)
			if _, err := LoadGateway(); err == nil || !strings.Contains(err.Error(), EnvOTelSampleRatio) {
				t.Fatalf("LoadGateway() err = %v, want field %s error for ratio %q", err, EnvOTelSampleRatio, raw)
			}
			if _, err := LoadWorker(); err == nil || !strings.Contains(err.Error(), EnvOTelSampleRatio) {
				t.Fatalf("LoadWorker() err = %v, want field %s error for ratio %q", err, EnvOTelSampleRatio, raw)
			}
		})
	}
}
