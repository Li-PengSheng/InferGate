// Package backend 实现 Worker 侧推理执行器与 Gateway 复用的上游 HTTP 客户端，
// 包括确定性 Mock 执行器、Ollama 本地 HTTP 执行器，以及远程 OpenAI 兼容 HTTP 客户端、
// 共享响应大小限制与结构化上游错误处理。
//
// GPU 显存保护属于 Worker 准入侧的 gpuguard 路径，不在本包内部实现。
package backend

import (
	"context"
	"errors"
	"fmt"
	"time"

	inferencev1 "github.com/Li-PengSheng/InferGate/gen/inference/v1"
	"github.com/Li-PengSheng/InferGate/internal/worker"
	"google.golang.org/protobuf/proto"
)

// defaultMockStreamChunkRunes 是 Mock 流式回显按 Unicode 码点切分的默认每片大小（工程初值，非模型分词）。
// 按 rune 切分可确保中文与多字节 Emoji 绝不会在 UTF-8 字节中间被截断。
const defaultMockStreamChunkRunes = 4

var (
	_ worker.UnaryExecutor    = (*MockExecutor)(nil)
	_ worker.StreamExecutor   = (*MockExecutor)(nil)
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
	if err := waitWithContext(ctx, m.delay); err != nil {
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

// GenerateStream 以确定性、UTF-8 码点安全的方式分片回显最后一条 user 消息。
//
// 推送顺序与边界约定：
//   - 先检查 ctx 与输入合法性，非法请求绝不推送任何帧；
//   - 将 m.delay 按分片数均摊，在首片推送前即等待首段时延（保留首帧前超时可测性），
//     在后续分片之间继续分段等待（允许客户端在流完成前读取增量并验证中途取消/排空）；
//   - 首帧推送纯角色增量（role="assistant", content=nil），随后按 rune 分片推送 content 增量
//     （显式空串 "" 保留为非 nil 空串帧），最后推送唯一 FinalChunk（finish_reason="stop", usage=nil）；
//   - 任一等待被 ctx 取消或 emit 返回错误时立即停止生成并返回，不继续推送后续分片。
func (m *MockExecutor) GenerateStream(ctx context.Context, req *inferencev1.GenerateRequest, emit worker.StreamEmitter) error {
	if emit == nil {
		return errors.New("stream emitter must not be nil")
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	content, err := extractLastUserContent(req)
	if err != nil {
		return err
	}

	chunks := splitUTF8Runes(content, defaultMockStreamChunkRunes)
	stepCount := len(chunks)
	baseStep := m.delay / time.Duration(stepCount)
	remainder := m.delay % time.Duration(stepCount)

	for i, part := range chunks {
		stepDelay := baseStep
		if i == stepCount-1 {
			stepDelay += remainder
		}
		if err := waitWithContext(ctx, stepDelay); err != nil {
			return err
		}

		// 首片就绪时先发送独立角色增量帧（content 保持 nil），再发送首个文本增量帧，
		// 严格保留 optional role 与 optional content 的存在性语义。
		if i == 0 {
			if err := emit(&inferencev1.GenerateChunk{
				Payload: &inferencev1.GenerateChunk_Delta{
					Delta: &inferencev1.DeltaChunk{
						Role: proto.String("assistant"),
					},
				},
			}); err != nil {
				return err
			}
		}

		if err := emit(&inferencev1.GenerateChunk{
			Payload: &inferencev1.GenerateChunk_Delta{
				Delta: &inferencev1.DeltaChunk{
					Content: proto.String(part),
				},
			},
		}); err != nil {
			return err
		}
	}

	if err := ctx.Err(); err != nil {
		return err
	}

	return emit(&inferencev1.GenerateChunk{
		Payload: &inferencev1.GenerateChunk_Final{
			Final: &inferencev1.FinalChunk{
				FinishReason: "stop",
				Usage:        nil,
			},
		},
	})
}

// waitWithContext 使用可取消 timer 等待 d；d <= 0 时不分配定时器但仍检查 ctx.Err()。
func waitWithContext(ctx context.Context, d time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if d > 0 {
		timer := time.NewTimer(d)
		defer timer.Stop()

		select {
		case <-timer.C:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	// 若 timer.C 与 ctx.Done() 在同一时刻同时就绪，select 可能随机选中 timer.C；
	// 再次检查 ctx.Err() 可避免向已取消/已超时的调用方误返回成功响应。
	return ctx.Err()
}

// splitUTF8Runes 按 Unicode 码点（rune）切分文本，避免任意字节切分破坏中文或多字节 Emoji。
// 显式空串返回 []string{""}，使流式路径仍能保留一条显式空串 content 增量帧。
func splitUTF8Runes(s string, maxRunes int) []string {
	if s == "" {
		return []string{""}
	}
	if maxRunes <= 0 {
		return []string{s}
	}
	runes := []rune(s)
	out := make([]string, 0, (len(runes)+maxRunes-1)/maxRunes)
	for start := 0; start < len(runes); start += maxRunes {
		end := start + maxRunes
		if end > len(runes) {
			end = len(runes)
		}
		out = append(out, string(runes[start:end]))
	}
	return out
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
