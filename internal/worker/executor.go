package worker

import (
	"context"
	"errors"

	inferencev1 "github.com/Li-PengSheng/InferGate/gen/inference/v1"
)

// ErrInvalidRequest 表示传入执行器的请求内容无法处理（如缺少有效 user 文本消息）。
// gRPC 层通过 errors.Is 识别该结构化错误并映射为 codes.InvalidArgument，禁止依赖错误文案匹配。
var ErrInvalidRequest = errors.New("invalid inference request")

// UnaryExecutor 定义 A3 阶段最小的非流式推理执行器接口。
//
// 边界说明：仅承担 Unary Generate 执行，不提前设计流式（B1）或 Ollama（B2）扩展方法；
// 实现必须遵守传入的 ctx 取消与 deadline，并在 ctx 终止时及时退出返回 ctx.Err()。
type UnaryExecutor interface {
	Generate(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error)
}
