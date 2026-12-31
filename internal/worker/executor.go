package worker

import (
	"context"
	"errors"

	inferencev1 "github.com/Li-PengSheng/InferGate/gen/inference/v1"
)

// ErrInvalidRequest 表示传入执行器的请求内容无法处理（如缺少有效 user 文本消息或使用了当前执行器不支持的能力）。
// gRPC 层通过 errors.Is 识别以下结构化错误并映射为对应 gRPC Status，禁止依赖错误文案匹配。
var (
	ErrInvalidRequest      = errors.New("invalid inference request")
	ErrModelNotFound       = errors.New("model not found in backend")
	ErrUpstreamUnavailable = errors.New("upstream backend unavailable")
	ErrUpstreamProtocol    = errors.New("upstream backend protocol error")
)

// RequestValidator 定义可选的执行器专有前置校验接口。
//
// 设计原因：不同执行器对消息结构有各自前置约束（例如 A3 Mock 要求存在含文本的最后一条 user 消息），
// 将无副作用、低开销的专有校验抽成独立接口，可让 gRPC 层在获取本地并发名额之前拒绝非法请求，
// 既避免非法参数占用执行容量或在满载时误报 ResourceExhausted，又不把 Mock 限制硬编码为通用规则。
type RequestValidator interface {
	Validate(req *inferencev1.GenerateRequest) error
}

// UnaryExecutor 定义非流式推理执行器接口。
//
// 实现必须遵守传入的 ctx 取消与 deadline，并在 ctx 终止时及时退出返回 ctx.Err()。
type UnaryExecutor interface {
	Generate(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error)
}

// StreamEmitter 是流式执行器向传输层同步推送单个 GenerateChunk 的回调。
//
// 串行与失败约定：
//   - gRPC 服务端在回调内同步校验基本帧契约（非 nil 载荷、非空白 finish_reason、final 后不再发帧）并执行 stream.Send，
//     不在执行器与网络发送之间引入无界缓冲或额外 goroutine；
//   - 若回调返回非 nil 错误（如协议违规、客户端断开导致 Send 失败或上下文取消），执行器必须立即停止后续生成并返回错误；
//   - 作为防御底线，即便执行器错误地忽略 emit 返回的错误仍返回 nil，gRPC 服务端也会保留首个 emit 错误并拒绝以正常 EOF 结束流。
type StreamEmitter func(chunk *inferencev1.GenerateChunk) error

// StreamExecutor 定义 Worker 侧最小流式推理执行器接口，与 UnaryExecutor 解耦。
//
// 边界说明：不耦合 grpc.ServerStreamingServer，便于离线单测与 Mock、Ollama 等流式执行器复用；
// 执行器必须串行调用 emit 推送若干 DeltaChunk 与唯一 FinalChunk，仅当全部帧送出成功后返回 nil。
type StreamExecutor interface {
	GenerateStream(ctx context.Context, req *inferencev1.GenerateRequest, emit StreamEmitter) error
}
