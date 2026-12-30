package config

import (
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
