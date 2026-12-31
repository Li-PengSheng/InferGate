package config

import (
	"fmt"
	"math"
	"strconv"
	"strings"
)

// OpenTelemetry 跨进程追踪环境变量名与默认值（Gateway 与 Worker 共用同一组契约）。
const (
	// EnvOTelEnabled 指定是否启用 OTLP gRPC Trace 导出（"true" 或 "false"，默认 "false"）。
	// 关闭时仍保持轻量无副作用，不依赖 Jaeger 或任何外部后端。
	EnvOTelEnabled = "INFERGATE_OTEL_ENABLED"
	// EnvOTelExporterOTLPEndpoint 指定 OTLP gRPC 接收端点（host:port，默认 "127.0.0.1:4317"）。
	EnvOTelExporterOTLPEndpoint = "INFERGATE_OTEL_EXPORTER_OTLP_ENDPOINT"
	// EnvOTelServiceName 指定当前进程在 Trace 中的 service.name（Gateway 默认 "infergate-gateway"，Worker 默认 "infergate-worker"）。
	EnvOTelServiceName = "INFERGATE_OTEL_SERVICE_NAME"
	// EnvOTelSampleRatio 指定头部采样率（范围 [0.0, 1.0]，默认 1.0，本地演示全采样）。
	EnvOTelSampleRatio = "INFERGATE_OTEL_SAMPLE_RATIO"

	DefaultOTelEnabled      = false
	DefaultOTelOTLPEndpoint = "127.0.0.1:4317"
	DefaultOTelSampleRatio  = 1.0
)

// OTelConfig 保存进程级 OpenTelemetry Trace 导出配置。
type OTelConfig struct {
	Enabled      bool
	OTLPEndpoint string
	ServiceName  string
	SampleRatio  float64
}

func loadOTelConfig(defaultServiceName string) (OTelConfig, error) {
	enabledRaw, err := lookupOrDefault(EnvOTelEnabled, strconv.FormatBool(DefaultOTelEnabled))
	if err != nil {
		return OTelConfig{}, err
	}
	var enabled bool
	switch enabledRaw {
	case "true":
		enabled = true
	case "false":
		enabled = false
	default:
		return OTelConfig{}, fmt.Errorf("%s: must be \"true\" or \"false\"", EnvOTelEnabled)
	}

	endpoint, err := lookupOrDefault(EnvOTelExporterOTLPEndpoint, DefaultOTelOTLPEndpoint)
	if err != nil {
		return OTelConfig{}, err
	}
	if err := validateDialAddr(EnvOTelExporterOTLPEndpoint, endpoint); err != nil {
		return OTelConfig{}, err
	}

	svcName, err := lookupOrDefault(EnvOTelServiceName, defaultServiceName)
	if err != nil {
		return OTelConfig{}, err
	}
	if err := validateModelName(EnvOTelServiceName, svcName); err != nil {
		return OTelConfig{}, err
	}

	ratioRaw, err := lookupOrDefault(EnvOTelSampleRatio, "1.0")
	if err != nil {
		return OTelConfig{}, err
	}
	if strings.TrimSpace(ratioRaw) != ratioRaw {
		return OTelConfig{}, fmt.Errorf("%s: must be a float in [0.0, 1.0]", EnvOTelSampleRatio)
	}
	ratio, err := strconv.ParseFloat(ratioRaw, 64)
	if err != nil || math.IsNaN(ratio) || ratio < 0.0 || ratio > 1.0 {
		return OTelConfig{}, fmt.Errorf("%s: must be a float in [0.0, 1.0]", EnvOTelSampleRatio)
	}

	return OTelConfig{
		Enabled:      enabled,
		OTLPEndpoint: endpoint,
		ServiceName:  svcName,
		SampleRatio:  ratio,
	}, nil
}
