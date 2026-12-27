// Package workerclient 管理 Gateway 到单个 Worker 实例的可复用 gRPC Unary 客户端。
//
// 生命周期与连接边界：
//   - 每个 Worker 实例在整个 Gateway 进程生命周期内仅创建并复用一个 grpc.ClientConn，
//     依靠 HTTP/2 多路复用承载并发请求，严禁在 HTTP Handler 内按请求拨号或关闭连接。
//   - 使用 grpc.NewClient 延迟建连：Worker 初始离线不会阻塞 Gateway 启动，
//     但建连句柄创建成功绝不代表后端健康或可用。
//   - 不开启 WaitForReady，不执行每请求 Health/GetStatus 探测，也不做自动重试。
//   - 当前本地开发阶段使用明文 gRPC（insecure credentials），仅限受控本地/内网环境。
package workerclient

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"

	inferencev1 "github.com/Li-PengSheng/InferGate/gen/inference/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// Client 封装面向单个 Worker 的共享 grpc.ClientConn 与 InferenceServiceClient。
// 并发安全：多个请求 goroutine 可同时调用 Generate，单请求取消仅取消自身 HTTP/2 流，
// 不影响共享连接上的其他在途 RPC。
type Client struct {
	target string
	conn   *grpc.ClientConn
	rpc    inferencev1.InferenceServiceClient

	closeOnce sync.Once
	closeErr  error
}

// New 为配置的 Worker gRPC 目标地址创建一个可复用的 Client。
//
// target 必须来自经配置校验的静态地址（host:port），禁止接受外部请求参数注入目标地址。
// grpc.NewClient 不会在启动阶段发起阻塞握手，因此 Worker 离线时 Gateway 仍可正常启动并提供 /healthz。
func New(target string) (*Client, error) {
	if strings.TrimSpace(target) == "" {
		return nil, errors.New("workerclient: target address must not be empty")
	}

	// 采用 grpc-go 新版 grpc.NewClient API，并显式保持默认 fail-fast 行为（不启用 WaitForReady），
	// 当 Worker 离线时 RPC 立即返回 codes.Unavailable，避免请求在连接层无限期挂起。
	conn, err := grpc.NewClient(
		target,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		return nil, fmt.Errorf("workerclient: create client conn for %s: %w", target, err)
	}

	return &Client{
		target: target,
		conn:   conn,
		rpc:    inferencev1.NewInferenceServiceClient(conn),
	}, nil
}

// Generate 使用调用方传入的请求上下文执行单次非流式 Generate RPC。
//
// ctx 必须由 HTTP 请求上下文派生并携带请求入口开始计算的截止时间；
// 本方法绝不用 context.Background 替换 ctx，从而保证客户端断开与网关超时均能实时传递到 Worker。
func (c *Client) Generate(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
	if c == nil || c.rpc == nil {
		return nil, errors.New("workerclient: client is not initialized")
	}
	if req == nil {
		return nil, errors.New("workerclient: generate request must not be nil")
	}
	return c.rpc.Generate(ctx, req)
}

// Target 返回当前客户端绑定的 Worker 目标地址（用于结构化日志记录）。
func (c *Client) Target() string {
	if c == nil {
		return ""
	}
	return c.target
}

// Close 幂等地关闭底层共享 grpc.ClientConn。
//
// 调用顺序约定：Gateway 停机时必须先停止接收新 HTTP 连接并排空在途请求，
// 待 httpserver.Serve 返回后再调用 Close，防止提前撕毁仍在传输中的在途 RPC 连接。
func (c *Client) Close() error {
	if c == nil || c.conn == nil {
		return nil
	}
	c.closeOnce.Do(func() {
		c.closeErr = c.conn.Close()
	})
	return c.closeErr
}
