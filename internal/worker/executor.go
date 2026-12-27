package worker

import (
	"context"
	"errors"

	inferencev1 "github.com/Li-PengSheng/InferGate/gen/inference/v1"
)

// ErrInvalidRequest 表示传入执行器的请求内容无法处理（如缺少有效 user 文本消息）。
// gRPC 层通过 errors.Is 识别该结构化错误并映射为 codes.InvalidArgument，禁止依赖错误文案匹配。
var ErrInvalidRequest = errors.New("invalid inference request")

// RequestValidator 定义可选的执行器专有前置校验接口。
//
// 设计原因：不同执行器对消息结构有各自前置约束（例如 A3 Mock 要求存在含文本的最后一条 user 消息），
// 将无副作用、低开销的专有校验抽成独立接口，可让 gRPC 层在获取本地并发名额之前拒绝非法请求，
// 既避免非法参数占用执行容量或在满载时误报 ResourceExhausted，又不把 Mock 限制硬编码为通用规则。
type RequestValidator interface {
	Validate(req *inferencev1.GenerateRequest) error
}

// UnaryExecutor 定义 A3 阶段最小的非流式推理执行器接口。
//
// 边界说明：仅承担 Unary Generate 执行，不提前设计流式（B1）或 Ollama（B2）扩展方法；
// 实现必须遵守传入的 ctx 取消与 deadline，并在 ctx 终止时及时退出返回 ctx.Err()。
type UnaryExecutor interface {
	Generate(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error)
}
