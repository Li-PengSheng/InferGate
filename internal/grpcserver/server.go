// Package grpcserver 实现 Worker 侧的 inference.v1.InferenceService gRPC 服务端适配。
//
// 边界说明：
//   - A3 阶段仅实现 Generate（Unary）与 GetStatus，GenerateStream 保持 Unimplemented。
//   - 仅做 Worker 侧的必要防错校验、非阻塞准入、Context 传播与结构化 gRPC 错误映射；
//     不承担 Gateway 的排队、鉴权、模型别名映射或默认 max_tokens 补全职责。
package grpcserver

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	inferencev1 "github.com/Li-PengSheng/InferGate/gen/inference/v1"
	"github.com/Li-PengSheng/InferGate/internal/worker"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// gRPC 服务名与结构化 ErrorInfo 常量，与 docs/SPEC.md 第 2 节保持一致。
const (
	// InferenceServiceName 是标准 gRPC Health 检查注册的服务全名。
	InferenceServiceName = "inference.v1.InferenceService"
	// ErrorDomainWorker 是 Worker 侧 google.rpc.ErrorInfo.domain 标识。
	ErrorDomainWorker = "infergate.worker"
	// ErrorReasonCapacityFull 表示 Worker 瞬时在途数达到硬并发上限。
	ErrorReasonCapacityFull = "CAPACITY_FULL"
)

// Option 配置 InferenceServer 的可选运行参数（仅用于可控时钟与强停取消注入）。
type Option func(*InferenceServer)

// WithClock 注入采样时钟（用于测试确定性验证 StatusResponse.status_sampled_at_unix_ms）。
func WithClock(now func() time.Time) Option {
	return func(s *InferenceServer) {
		if now != nil {
			s.now = now
		}
	}
}

// WithForceStopContext 注入仅在优雅停机超时强停阶段才取消的上下文。
//
// 设计原因：
//   - 正常 SIGTERM 进入 GracefulStop 时不取消该上下文，允许在途推理在排空窗口内完成；
//   - 若超过共享停机预算触发 grpc.Server.Stop，主流程取消该上下文，确保执行器即便在
//     传输层关闭存在延迟时也能立即收到取消并退出，进而可靠执行 defer release()。
func WithForceStopContext(ctx context.Context) Option {
	return func(s *InferenceServer) {
		if ctx != nil {
			s.forceStopCtx = ctx
		}
	}
}

// InferenceServer 实现 inference.v1.InferenceServiceServer 的 A3 Unary 与状态查询能力。
// 嵌入 UnimplementedInferenceServiceServer 确保未实现的 GenerateStream 返回标准 Unimplemented。
type InferenceServer struct {
	inferencev1.UnimplementedInferenceServiceServer

	workerID     string
	admission    *worker.Admission
	executor     worker.UnaryExecutor
	now          func() time.Time
	forceStopCtx context.Context
}

// NewInferenceServer 装配 InferenceServer；workerID、admission、executor 均不可为空。
func NewInferenceServer(workerID string, admission *worker.Admission, executor worker.UnaryExecutor, opts ...Option) (*InferenceServer, error) {
	if strings.TrimSpace(workerID) == "" {
		return nil, fmt.Errorf("workerID must not be empty")
	}
	if admission == nil {
		return nil, fmt.Errorf("admission must not be nil")
	}
	if executor == nil {
		return nil, fmt.Errorf("executor must not be nil")
	}

	s := &InferenceServer{
		workerID:  workerID,
		admission: admission,
		executor:  executor,
		now:       time.Now,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	return s, nil
}

// Generate 执行单次非流式推理 RPC。
//
// 严格执行顺序：
//  1. 检查 RPC 上下文，已取消/超时则立即返回而不占用名额；
//  2. 校验请求必要字段（参数错误不得占用执行容量）；
//  3. 非阻塞调用 admission.Acquire() 获取本地名额；
//  4. 立即 defer release() 建立唯一释放路径，保证执行器实际退出后才归还名额；
//  5. 再次检查 RPC 上下文，避免在获取名额瞬间已取消的请求进入执行器；
//  6. 传播原始 RPC 上下文调用 executor.Generate（不以 context.Background 切断取消）；
//  7. 按契约将错误映射为标准 gRPC Status 与 ErrorInfo，不泄露内部错误或用户文本。
func (s *InferenceServer) Generate(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, mapContextError(err)
	}

	if err := validateGenerateRequest(req); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}

	// 若执行器实现了无副作用前置校验接口（如 MockExecutor.Validate），必须在 Acquire 之前执行：
	// 保证执行器专有的非法输入不占用执行名额，且在满载时仍准确返回 InvalidArgument 而非 CAPACITY_FULL。
	if validator, ok := s.executor.(worker.RequestValidator); ok {
		if err := validator.Validate(req); err != nil {
			if errors.Is(err, worker.ErrInvalidRequest) {
				return nil, status.Error(codes.InvalidArgument, "invalid generate request")
			}
			return nil, status.Error(codes.Internal, "request validation failed")
		}
	}

	release, err := s.admission.Acquire()
	if err != nil {
		return nil, mapAdmissionError(err)
	}
	// 唯一释放路径：仅在 Generate 函数返回（即执行器已经真实返回）时释放名额。
	// 即使客户端提前断开取消 RPC，也必须等待 executor.Generate 退出后才会执行此 defer，
	// 防止执行器仍在占用 CPU/GPU 时 Worker 提前空出名额导致真实并发超限。
	defer release()

	if err := ctx.Err(); err != nil {
		return nil, mapContextError(err)
	}

	// 将强停信号（仅在超过停机排空预算后触发）挂载到原始 RPC 上下文上，
	// 完整保留调用方的 deadline、取消传播与上下文元数据。
	execCtx := ctx
	if s.forceStopCtx != nil && s.forceStopCtx.Done() != nil {
		var cancelExec context.CancelFunc
		execCtx, cancelExec = context.WithCancel(ctx)
		defer cancelExec()
		stopAfter := context.AfterFunc(s.forceStopCtx, cancelExec)
		defer stopAfter()
	}

	resp, err := s.executor.Generate(execCtx, req)
	if err != nil {
		return nil, s.mapExecutorError(ctx, err)
	}
	if resp == nil {
		return nil, status.Error(codes.Internal, "inference executor returned empty response")
	}
	return resp, nil
}

// GetStatus 返回 Worker 当前的一致性容量快照与 GPU 保护状态。
// GetStatus 不占用推理名额，瞬时满载时 accepting_requests 仍为 true。
func (s *InferenceServer) GetStatus(ctx context.Context, _ *inferencev1.StatusRequest) (*inferencev1.StatusResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, mapContextError(err)
	}

	snap := s.admission.Snapshot()
	return &inferencev1.StatusResponse{
		WorkerId:              s.workerID,
		MaxConcurrency:        snap.MaxConcurrency,
		ActiveRequests:        snap.ActiveRequests,
		AcceptingRequests:     snap.AcceptingRequests,
		StatusSampledAtUnixMs: s.now().UTC().UnixMilli(),
		GpuGuardEnabled:       false,
		GpuGuardState:         inferencev1.GpuGuardState_GPU_GUARD_STATE_DISABLED,
		// Mock 模式不读取宿主 GPU，显存用量、总量与 GPU 采样时间均保持 nil（缺失语义）。
	}, nil
}

// validateGenerateRequest 执行 Worker 侧最小必需参数防御性校验。
// Gateway 已负责按池解析最终 max_tokens，Worker 不补默认值、不静默截断，直接拒绝非法请求。
func validateGenerateRequest(req *inferencev1.GenerateRequest) error {
	if req == nil {
		return errors.New("request must not be nil")
	}
	if strings.TrimSpace(req.Model) == "" {
		return errors.New("model must not be empty")
	}
	if len(req.Messages) == 0 {
		return errors.New("messages must not be empty")
	}
	for _, msg := range req.Messages {
		if msg == nil {
			return errors.New("messages must not contain nil element")
		}
	}
	if req.MaxTokens <= 0 {
		return errors.New("max_tokens must be a positive integer")
	}
	return nil
}

// mapAdmissionError 将本地准入结构化错误映射为契约规定的 gRPC Status。
func mapAdmissionError(err error) error {
	switch {
	case errors.Is(err, worker.ErrCapacityFull):
		return capacityFullStatusError()
	case errors.Is(err, worker.ErrDraining):
		return status.Error(codes.Unavailable, "worker is not accepting requests")
	default:
		return status.Error(codes.Internal, "worker admission failed")
	}
}

// capacityFullStatusError 构造携带 google.rpc.ErrorInfo(reason=CAPACITY_FULL) 的 ResourceExhausted 错误。
// 若附加错误详情失败，仍返回标准 ResourceExhausted 状态而非忽略错误。
func capacityFullStatusError() error {
	st := status.New(codes.ResourceExhausted, "worker capacity full")
	detailed, err := st.WithDetails(&errdetails.ErrorInfo{
		Reason: ErrorReasonCapacityFull,
		Domain: ErrorDomainWorker,
	})
	if err != nil {
		return st.Err()
	}
	return detailed.Err()
}

// mapExecutorError 将执行器错误映射为结构化 gRPC Status，绝不把内部错误原文或用户文本透出给调用方。
func (s *InferenceServer) mapExecutorError(rpcCtx context.Context, err error) error {
	if errors.Is(err, worker.ErrInvalidRequest) {
		return status.Error(codes.InvalidArgument, "invalid generate request")
	}
	if rpcCtxErr := rpcCtx.Err(); rpcCtxErr != nil {
		return mapContextError(rpcCtxErr)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return status.Error(codes.DeadlineExceeded, "request deadline exceeded")
	}
	if errors.Is(err, context.Canceled) {
		if s.forceStopCtx != nil && s.forceStopCtx.Err() != nil {
			return status.Error(codes.Unavailable, "worker shutting down")
		}
		return status.Error(codes.Canceled, "request canceled")
	}
	return status.Error(codes.Internal, "inference execution failed")
}

func mapContextError(err error) error {
	if errors.Is(err, context.DeadlineExceeded) {
		return status.Error(codes.DeadlineExceeded, "request deadline exceeded")
	}
	return status.Error(codes.Canceled, "request canceled")
}
