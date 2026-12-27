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

func TestWorkerRunInvalidConfig(t *testing.T) {
	// 触发条件：环境变量配置非法。
	// 可观察结果：run 立即返回包含出错字段名的错误，不尝试监听端口。
	t.Setenv(config.EnvWorkerAdminAddr, "[]:9091")
	t.Setenv(config.EnvWorkerGRPCAddr, ":50051")
	t.Setenv(config.EnvWorkerMaxConcurrency, "4")

	err := run(context.Background(), discardLogger(), time.Second)
	if err == nil {
		t.Fatal("run() expected error for invalid config, got nil")
	}
	if !strings.Contains(err.Error(), config.EnvWorkerAdminAddr) {
		t.Fatalf("error %q should mention %s", err.Error(), config.EnvWorkerAdminAddr)
	}
}

func TestWorkerRunPortOccupied(t *testing.T) {
	// 触发条件：目标管理 HTTP 监听端口已被占用。
	// 同时申请第二个临时端口作为 gRPC 地址，确保两地址绝不意外冲突，验证失败来自端口占用而非地址冲突。
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("bind occupied listener: %v", err)
	}
	t.Cleanup(func() { _ = occupied.Close() })

	grpcProbe, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve distinct grpc addr: %v", err)
	}
	grpcAddr := grpcProbe.Addr().String()
	_ = grpcProbe.Close()

	t.Setenv(config.EnvWorkerAdminAddr, occupied.Addr().String())
	t.Setenv(config.EnvWorkerGRPCAddr, grpcAddr)
	t.Setenv(config.EnvWorkerMaxConcurrency, "4")

	err = run(context.Background(), discardLogger(), time.Second)
	if err == nil {
		t.Fatal("run() expected error when port is occupied, got nil")
	}
	if !strings.Contains(err.Error(), "listen worker admin http") {
		t.Fatalf("error %q should indicate listen failure", err.Error())
	}
}
