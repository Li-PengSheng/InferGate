// Package grpcserver 实现 Worker 侧的 inference.v1.InferenceService gRPC 服务端适配。
//
// 边界说明：
//   - 实现 Generate（Unary）、GenerateStream（Server Streaming）与 GetStatus；
//   - Unary 与 Streaming 共享同一个 *worker.Admission 硬并发上限，绝不各自独立计数，也不设等待队列；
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
	"github.com/Li-PengSheng/InferGate/internal/gpuguard"
	"github.com/Li-PengSheng/InferGate/internal/observability"
	"github.com/Li-PengSheng/InferGate/internal/worker"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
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
	// ErrorReasonGPUGuard 表示 Worker 显存占比触发高水位保护（>=90% 且尚未回落至 <=85%）。
	ErrorReasonGPUGuard = "GPU_GUARD"
	// ErrorReasonGPUStale 表示 Worker 显存保护尚无首样本或有效样本超过 5 秒过期。
	ErrorReasonGPUStale = "GPU_STALE"
	// ErrorReasonDraining 表示 Worker 已进入停机排空、不再接受新请求；用于区分普通 Unavailable 执行/传输失败。
	ErrorReasonDraining = "DRAINING"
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

// WithMetrics 注入 Worker 独立 Prometheus 指标收集器（可选，nil 时静默跳过）。
func WithMetrics(m *observability.WorkerMetrics) Option {
	return func(s *InferenceServer) {
		s.metrics = m
	}
}

// InferenceServer 实现 inference.v1.InferenceServiceServer 的 Unary、Streaming 与状态查询能力。
// 嵌入 UnimplementedInferenceServiceServer 保持协议前向兼容。
type InferenceServer struct {
	inferencev1.UnimplementedInferenceServiceServer

	workerID     string
	admission    *worker.Admission
	executor     worker.UnaryExecutor
	now          func() time.Time
	forceStopCtx context.Context
	metrics      *observability.WorkerMetrics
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
		s.metrics.ObserveRejection("unary", "invalid_argument")
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}

	// 若执行器实现了无副作用前置校验接口（如 MockExecutor.Validate），必须在 Acquire 之前执行：
	// 保证执行器专有的非法输入不占用执行名额，且在满载时仍准确返回 InvalidArgument 而非 CAPACITY_FULL。
	if validator, ok := s.executor.(worker.RequestValidator); ok {
		if err := validator.Validate(req); err != nil {
			if errors.Is(err, worker.ErrInvalidRequest) {
				s.metrics.ObserveRejection("unary", "invalid_argument")
				return nil, status.Error(codes.InvalidArgument, "invalid generate request")
			}
			return nil, status.Error(codes.Internal, "request validation failed")
		}
	}

	release, err := s.admission.Acquire()
	if err != nil {
		s.metrics.ObserveRejection("unary", admissionRejectionReason(err))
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

	execCtx, execSpan := observability.Tracer().Start(execCtx, "worker.executor.generate")
	defer execSpan.End()

	execStart := time.Now()
	resp, err := s.executor.Generate(execCtx, req)
	execDur := time.Since(execStart)
	if err != nil {
		outcome := executionOutcome(ctx, err)
		execSpan.SetAttributes(attribute.String("outcome", outcome))
		execSpan.SetStatus(otelcodes.Error, outcome)
		s.metrics.ObserveExecution("unary", outcome, execDur)
		return nil, s.mapExecutorError(ctx, err)
	}
	if resp == nil {
		execSpan.SetStatus(otelcodes.Error, "empty_response")
		s.metrics.ObserveExecution("unary", "error", execDur)
		return nil, status.Error(codes.Internal, "inference executor returned empty response")
	}
	execSpan.SetAttributes(attribute.String("outcome", "ok"))
	s.metrics.ObserveExecution("unary", "ok", execDur)
	return resp, nil
}

// GenerateStream 执行单次服务端流式推理 RPC。
//
// 为什么与 Generate 共享同一个 Admission：
//   - 流式与非流式推理共同消耗同一 Worker 实例的本地算力与显存资源；若分开计数，
//     两类请求并发到达时会叠加突破单实例硬上限；
//   - 整条流的完整生命周期只申请一次名额，通过 defer release() 保证执行器真正退出后才归还；
//   - 执行器生成分片与 stream.Send 严格串行执行，不引入无界缓冲和不可回收后台 goroutine；
//     一旦 Send 返回错误，立即返回给执行器中止后续生成并沿 defer 回收名额。
func (s *InferenceServer) GenerateStream(req *inferencev1.GenerateRequest, stream grpc.ServerStreamingServer[inferencev1.GenerateChunk]) error {
	ctx := stream.Context()
	if err := ctx.Err(); err != nil {
		return mapContextError(err)
	}

	streamExec, ok := s.executor.(worker.StreamExecutor)
	if !ok {
		return status.Error(codes.Unimplemented, "streaming inference is not supported by executor")
	}

	// 必要参数与执行器前置校验必须发生在 Acquire 之前：
	// 防止非法请求在满载时误报 CAPACITY_FULL，也避免非法输入短暂占用执行名额。
	if err := validateGenerateRequest(req); err != nil {
		s.metrics.ObserveRejection("stream", "invalid_argument")
		return status.Error(codes.InvalidArgument, err.Error())
	}
	if validator, ok := s.executor.(worker.RequestValidator); ok {
		if err := validator.Validate(req); err != nil {
			if errors.Is(err, worker.ErrInvalidRequest) {
				s.metrics.ObserveRejection("stream", "invalid_argument")
				return status.Error(codes.InvalidArgument, "invalid generate request")
			}
			return status.Error(codes.Internal, "request validation failed")
		}
	}

	release, err := s.admission.Acquire()
	if err != nil {
		s.metrics.ObserveRejection("stream", admissionRejectionReason(err))
		return mapAdmissionError(err)
	}
	// 唯一释放路径：仅在 GenerateStream 返回（即 streamExec.GenerateStream 已真正退出）时归还名额，
	// 避免客户端取消或 Send 失败后执行器仍在运行就提前放行下一个请求。
	defer release()

	if err := ctx.Err(); err != nil {
		return mapContextError(err)
	}

	// 挂载停机超时强停信号：优雅排空阶段不打断在途流，超预算强停时立即唤醒执行器退出。
	execCtx := ctx
	if s.forceStopCtx != nil && s.forceStopCtx.Done() != nil {
		var cancelExec context.CancelFunc
		execCtx, cancelExec = context.WithCancel(ctx)
		defer cancelExec()
		stopAfter := context.AfterFunc(s.forceStopCtx, cancelExec)
		defer stopAfter()
	}

	var (
		sendErr   error
		emitErr   error
		finalSent bool
	)
	emit := func(chunk *inferencev1.GenerateChunk) error {
		// 一旦前面已出现取消、协议非法或 Send 失败，后续误调用 emit 立即复用首个错误并拒绝继续 Send，
		// 防止不合作执行器忽略错误后继续向已失效流塞入帧。
		if emitErr != nil {
			return emitErr
		}
		if err := execCtx.Err(); err != nil {
			emitErr = err
			return err
		}
		isFinal, valErr := validateWorkerStreamChunk(chunk, finalSent)
		if valErr != nil {
			emitErr = valErr
			return valErr
		}
		if err := stream.Send(chunk); err != nil {
			sendErr = err
			emitErr = err
			return err
		}
		// 仅在 stream.Send 实际成功后才标记 finalSent：
		// 若 final 帧发送失败且执行器吞掉 emit 错误返回 nil，仍能通过 emitErr / !finalSent 拒绝伪成功。
		if isFinal {
			finalSent = true
		}
		return nil
	}

	execCtx, execSpan := observability.Tracer().Start(execCtx, "worker.executor.generate_stream")
	defer execSpan.End()

	execStart := time.Now()
	if err := streamExec.GenerateStream(execCtx, req, emit); err != nil {
		outcome := executionOutcome(ctx, err)
		execSpan.SetAttributes(attribute.String("outcome", outcome))
		execSpan.SetStatus(otelcodes.Error, outcome)
		s.metrics.ObserveExecution("stream", outcome, time.Since(execStart))
		return s.mapStreamError(ctx, sendErr, err)
	}
	// 防御执行器吞掉 emit 返回的校验/取消/Send 错误而返回 nil，避免向 Gateway 发出正常 EOF 掩盖故障。
	if emitErr != nil {
		outcome := executionOutcome(ctx, emitErr)
		execSpan.SetAttributes(attribute.String("outcome", outcome))
		execSpan.SetStatus(otelcodes.Error, outcome)
		s.metrics.ObserveExecution("stream", outcome, time.Since(execStart))
		return s.mapStreamError(ctx, sendErr, emitErr)
	}
	if !finalSent {
		execSpan.SetStatus(otelcodes.Error, "missing_final_chunk")
		s.metrics.ObserveExecution("stream", "error", time.Since(execStart))
		return status.Error(codes.Internal, "stream executor completed without final chunk")
	}
	execSpan.SetAttributes(attribute.String("outcome", "ok"))
	s.metrics.ObserveExecution("stream", "ok", time.Since(execStart))
	return nil
}

// validateWorkerStreamChunk 对执行器经 emit 输出的单个 GenerateChunk 做最小必要协议防线校验。
//
// 职责边界：
//   - 在调用 stream.Send 前拦截 nil 载荷、nil delta/final、空白 finish_reason 及 final 后的多余帧；
//   - 与 Gateway 侧独立的 SSE 状态机校验互为纵深防御，不替代 Gateway 的协议校验。
func validateWorkerStreamChunk(chunk *inferencev1.GenerateChunk, finalSent bool) (bool, error) {
	if chunk == nil {
		return false, errors.New("stream executor emitted nil chunk")
	}
	if finalSent {
		return false, errors.New("stream executor emitted chunk after final")
	}
	if chunk.Payload == nil {
		return false, errors.New("stream executor emitted chunk with nil payload")
	}
	switch p := chunk.Payload.(type) {
	case *inferencev1.GenerateChunk_Delta:
		if p.Delta == nil {
			return false, errors.New("stream executor emitted nil delta chunk")
		}
		return false, nil
	case *inferencev1.GenerateChunk_Final:
		if p.Final == nil {
			return false, errors.New("stream executor emitted nil final chunk")
		}
		if strings.TrimSpace(p.Final.GetFinishReason()) == "" {
			return false, errors.New("stream executor emitted final chunk with empty finish_reason")
		}
		return true, nil
	default:
		return false, errors.New("stream executor emitted unknown chunk payload")
	}
}

// mapStreamError 将流式执行或 Send 错误映射为脱敏的结构化 gRPC Status。
func (s *InferenceServer) mapStreamError(rpcCtx context.Context, sendErr, err error) error {
	if errors.Is(err, worker.ErrInvalidRequest) {
		return status.Error(codes.InvalidArgument, "invalid generate request")
	}
	if rpcCtxErr := rpcCtx.Err(); rpcCtxErr != nil {
		return mapContextError(rpcCtxErr)
	}
	if s.forceStopCtx != nil && s.forceStopCtx.Err() != nil {
		return status.Error(codes.Unavailable, "worker shutting down")
	}
	if sendErr != nil && errors.Is(err, sendErr) {
		if st, ok := status.FromError(sendErr); ok && st.Code() != codes.OK {
			switch st.Code() {
			case codes.Canceled:
				return status.Error(codes.Canceled, "request canceled")
			case codes.DeadlineExceeded:
				return status.Error(codes.DeadlineExceeded, "request deadline exceeded")
			case codes.Unavailable:
				return status.Error(codes.Unavailable, "stream transport unavailable")
			}
		}
		return status.Error(codes.Unavailable, "failed to send stream chunk")
	}
	return s.mapExecutorError(rpcCtx, err)
}

// GetStatus 返回 Worker 当前的一致性容量快照与 GPU 保护状态。
// GetStatus 不占用推理名额，也不在 RPC 路径同步调用 GPU 硬件；
// status_sampled_at_unix_ms 与 gpu_sampled_at_unix_ms 严格独立，瞬时满载时 accepting_requests 仍为 true。
func (s *InferenceServer) GetStatus(ctx context.Context, _ *inferencev1.StatusRequest) (*inferencev1.StatusResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, mapContextError(err)
	}

	snap := s.admission.Snapshot()
	resp := &inferencev1.StatusResponse{
		WorkerId:              s.workerID,
		MaxConcurrency:        snap.MaxConcurrency,
		ActiveRequests:        snap.ActiveRequests,
		AcceptingRequests:     snap.AcceptingRequests,
		StatusSampledAtUnixMs: s.now().UTC().UnixMilli(),
		GpuGuardEnabled:       snap.GPU.Enabled,
		GpuGuardState:         mapGPUGuardState(snap.GPU.State),
	}
	if snap.GPU.Enabled && snap.GPU.HasSample {
		used := snap.GPU.UsedBytes
		total := snap.GPU.TotalBytes
		sampledAtMs := snap.GPU.SampledAt.UTC().UnixMilli()
		resp.GpuMemoryUsedBytes = &used
		resp.GpuMemoryTotalBytes = &total
		resp.GpuSampledAtUnixMs = &sampledAtMs
	}
	return resp, nil
}

func mapGPUGuardState(state gpuguard.State) inferencev1.GpuGuardState {
	switch state {
	case gpuguard.StateDisabled:
		return inferencev1.GpuGuardState_GPU_GUARD_STATE_DISABLED
	case gpuguard.StateOK:
		return inferencev1.GpuGuardState_GPU_GUARD_STATE_OK
	case gpuguard.StatePaused:
		return inferencev1.GpuGuardState_GPU_GUARD_STATE_PAUSED
	case gpuguard.StateStale:
		return inferencev1.GpuGuardState_GPU_GUARD_STATE_STALE
	default:
		return inferencev1.GpuGuardState_GPU_GUARD_STATE_UNSPECIFIED
	}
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
		return admissionStatusError(codes.ResourceExhausted, "worker capacity full", ErrorReasonCapacityFull)
	case errors.Is(err, worker.ErrGPUGuard):
		return admissionStatusError(codes.ResourceExhausted, "worker paused by gpu memory protection", ErrorReasonGPUGuard)
	case errors.Is(err, worker.ErrGPUStale):
		return admissionStatusError(codes.ResourceExhausted, "worker gpu telemetry stale", ErrorReasonGPUStale)
	case errors.Is(err, worker.ErrDraining):
		return admissionStatusError(codes.Unavailable, "worker is not accepting requests", ErrorReasonDraining)
	default:
		return status.Error(codes.Internal, "worker admission failed")
	}
}

// admissionStatusError 构造携带 google.rpc.ErrorInfo 的 Worker 准入拒绝状态。
// ErrorInfo 的 reason 是 Gateway 区分准入拒绝与普通执行/传输失败的可靠结构化依据；
// 若附加错误详情失败，仍返回基础 gRPC 状态而非忽略错误。
func admissionStatusError(code codes.Code, msg, reason string) error {
	st := status.New(code, msg)
	detailed, err := st.WithDetails(&errdetails.ErrorInfo{
		Reason: reason,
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
	if errors.Is(err, worker.ErrModelNotFound) {
		return status.Error(codes.NotFound, "model not found")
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
	if errors.Is(err, worker.ErrUpstreamUnavailable) {
		return status.Error(codes.Unavailable, "backend service unavailable")
	}
	if errors.Is(err, worker.ErrUpstreamProtocol) {
		return status.Error(codes.DataLoss, "invalid backend response")
	}
	return status.Error(codes.Internal, "inference execution failed")
}

func mapContextError(err error) error {
	if errors.Is(err, context.DeadlineExceeded) {
		return status.Error(codes.DeadlineExceeded, "request deadline exceeded")
	}
	return status.Error(codes.Canceled, "request canceled")
}

func admissionRejectionReason(err error) string {
	switch {
	case errors.Is(err, worker.ErrDraining):
		return "draining"
	case errors.Is(err, worker.ErrGPUGuard):
		return "gpu_guard"
	case errors.Is(err, worker.ErrGPUStale):
		return "gpu_stale"
	case errors.Is(err, worker.ErrCapacityFull):
		return "capacity_full"
	default:
		return "unknown"
	}
}

func executionOutcome(ctx context.Context, err error) string {
	if errors.Is(err, context.Canceled) || errors.Is(ctx.Err(), context.Canceled) {
		return "cancelled"
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return "expired"
	}
	return "error"
}
