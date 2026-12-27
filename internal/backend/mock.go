// Package backend 实现 Worker 侧的推理执行器。
//
// A3 阶段仅提供确定性回显的 MockExecutor，用于验证并发控制、取消传播与端到端 RPC 链路；
// 不包含 Ollama、远程 HTTP 或真实 GPU 推理逻辑。
package backend

import (
	"context"
	"fmt"
	"time"

	inferencev1 "github.com/Li-PengSheng/InferGate/gen/inference/v1"
	"github.com/Li-PengSheng/InferGate/internal/worker"
	"google.golang.org/protobuf/proto"
)

var (
	_ worker.UnaryExecutor    = (*MockExecutor)(nil)
	_ worker.RequestValidator = (*MockExecutor)(nil)
)

// MockExecutor 是支持可控时延与上下文取消的确定性回显执行器。
//
// 设计边界：
//   - 仅原样回显请求中最后一条 user 消息的 UTF-8 文本，不模拟真实 Token 截断、工具执行或 GPU 计算；
//   - 不伪造 Usage token 统计（始终保持 nil），不向日志写入用户文本或模型输出；
//   - 时延等待使用可取消的 time.NewTimer + select，绝不使用无法响应取消的 time.Sleep。
type MockExecutor struct {
	delay time.Duration
}

// NewMockExecutor 创建 MockExecutor；delay 必须 >= 0，0 表示无等待直接回显。
func NewMockExecutor(delay time.Duration) (*MockExecutor, error) {
	if delay < 0 {
		return nil, fmt.Errorf("mock delay must be non-negative, got %v", delay)
	}
	return &MockExecutor{delay: delay}, nil
}

// Validate 在容量准入前执行无副作用的 Mock 请求语义校验，与 Generate 复用同一消息解析函数。
// 校验失败时返回包装 worker.ErrInvalidRequest 的领域错误，不执行任何延时或日志打印。
func (m *MockExecutor) Validate(req *inferencev1.GenerateRequest) error {
	_, err := extractLastUserContent(req)
	return err
}

// Generate 模拟单次非流式推理，按配置时延等待并原样回显最后一条 user 消息内容。
//
// 取消与失败路径：
//   - 调用前与计时器触发后均检查 ctx.Err()，避免在已取消或超时情况下继续返回成功；
//   - 若请求为 nil、缺少 user 消息或末尾 user 消息缺失 optional content，返回包装
//     worker.ErrInvalidRequest 的错误，绝不对 nil optional 指针解引用产生 panic。
func (m *MockExecutor) Generate(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	content, err := extractLastUserContent(req)
	if err != nil {
		return nil, err
	}

	// 使用可取消 timer 响应 RPC Context 取消与 deadline；defer Stop 防止提前退出时 timer 泄漏。
	if m.delay > 0 {
		timer := time.NewTimer(m.delay)
		defer timer.Stop()

		select {
		case <-timer.C:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	// 若 timer.C 与 ctx.Done() 在同一时刻同时就绪，select 可能随机选中 timer.C；
	// 再次检查 ctx.Err() 可避免向已取消/已超时的调用方误返回成功响应。
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	return &inferencev1.GenerateResponse{
		Model: req.Model,
		Message: &inferencev1.Message{
			Role:    "assistant",
			Content: proto.String(content),
		},
		FinishReason: "stop",
		Usage:        nil,
	}, nil
}

// extractLastUserContent 提取请求中最后一条 role == "user" 消息的原始 UTF-8 内容。
// 不做 TrimSpace 或转义，显式空串 "" 视为合法，缺失 optional content 视为非法请求。
func extractLastUserContent(req *inferencev1.GenerateRequest) (string, error) {
	if req == nil || len(req.Messages) == 0 {
		return "", fmt.Errorf("%w: messages must not be empty", worker.ErrInvalidRequest)
	}
	for i := len(req.Messages) - 1; i >= 0; i-- {
		msg := req.Messages[i]
		if msg == nil || msg.Role != "user" {
			continue
		}
		if msg.Content == nil {
			return "", fmt.Errorf("%w: last user message must provide content", worker.ErrInvalidRequest)
		}
		return *msg.Content, nil
	}
	return "", fmt.Errorf("%w: at least one user message is required", worker.ErrInvalidRequest)
}
