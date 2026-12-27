package main

import (
	"context"
	"io"
	"log/slog"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/Li-PengSheng/InferGate/internal/config"
)

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func TestGatewayRunInvalidConfig(t *testing.T) {
	// 触发条件：环境变量配置非法。
	// 可观察结果：run 立即返回包含出错字段名的错误，不尝试监听端口。
	t.Setenv(config.EnvGatewayHTTPAddr, "[]:8080")
	t.Setenv(config.EnvGatewayMaxHandlers, "64")
	t.Setenv(config.EnvGatewayAPIKey, "test-gateway-key")

	err := run(context.Background(), discardLogger(), time.Second)
	if err == nil {
		t.Fatal("run() expected error for invalid config, got nil")
	}
	if !strings.Contains(err.Error(), config.EnvGatewayHTTPAddr) {
		t.Fatalf("error %q should mention %s", err.Error(), config.EnvGatewayHTTPAddr)
	}
}

func TestGatewayRunMissingAPIKey(t *testing.T) {
	// 触发条件：未提供必填的 INFERGATE_GATEWAY_API_KEY。
	// 可观察结果：run 在配置阶段即返回错误并指出字段名，不启动监听。
	t.Setenv(config.EnvGatewayHTTPAddr, "127.0.0.1:18080")
	t.Setenv(config.EnvGatewayAPIKey, "")

	err := run(context.Background(), discardLogger(), time.Second)
	if err == nil {
		t.Fatal("run() expected error for missing API key, got nil")
	}
	if !strings.Contains(err.Error(), config.EnvGatewayAPIKey) {
		t.Fatalf("error %q should mention %s", err.Error(), config.EnvGatewayAPIKey)
	}
}

func TestGatewayRunPortOccupied(t *testing.T) {
	// 触发条件：目标 HTTP 监听端口已被占用。
	// 可观察结果：run 在启动阶段同步返回监听错误，不得误判为正常退出。
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("bind occupied listener: %v", err)
	}
	t.Cleanup(func() { _ = occupied.Close() })

	t.Setenv(config.EnvGatewayHTTPAddr, occupied.Addr().String())
	t.Setenv(config.EnvGatewayMaxHandlers, "64")
	t.Setenv(config.EnvGatewayAPIKey, "test-gateway-key")

	err = run(context.Background(), discardLogger(), time.Second)
	if err == nil {
		t.Fatal("run() expected error when port is occupied, got nil")
	}
}
