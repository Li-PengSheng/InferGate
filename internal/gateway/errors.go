// Package gateway 实现 InferGate Gateway 的 HTTP 接入层、请求 DTO 校验、
// HTTP 与 inference.v1 Protobuf 双向转换、入口并发限制及结构化错误映射。
//
// 边界说明：
//   - HTTP DTO 与生成的 Protobuf 消息严格解耦，外部 JSON 绝不直接反序列化到 pb 结构体。
//   - A4 仅实现单个静态 Mock 模型池的非流式 Unary 推理链路，不引入队列、调度器、SSE、
//     自动重试、多实例发现或上游凭据透传。
package gateway

import (
	"context"
	"errors"
	"net/http"

	"github.com/Li-PengSheng/InferGate/internal/backend"
	"github.com/Li-PengSheng/InferGate/internal/scheduler"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ErrorResponse 遵循 docs/SPEC.md 定义的统一非流式 HTTP JSON 错误信封。
type ErrorResponse struct {
	Error ErrorBody `json:"error"`
}

// ErrorBody 描述结构化错误详情，面向调用方提供稳定、脱敏的错误类别与机器可读码。
type ErrorBody struct {
	Message string `json:"message"`
	Type    string `json:"type"`
	Code    string `json:"code"`
}

// APIError 表示网关可返回给 HTTP 客户端的结构化错误。
// 所有面向外部的错误消息均为脱敏后的受控文案，严禁透传 gRPC 原文、内部地址、密钥或提示词。
type APIError struct {
	Status  int
	Message string
	Type    string
	Code    string
}

func (e *APIError) Error() string {
	return e.Message
}

// Response 构造对外输出的 JSON 错误信封。
func (e APIError) Response() ErrorResponse {
	return ErrorResponse{
		Error: ErrorBody{
			Message: e.Message,
			Type:    e.Type,
			Code:    e.Code,
		},
	}
}

func newBadRequestError(code, msg string) *APIError {
	return &APIError{
		Status:  http.StatusBadRequest,
		Message: msg,
		Type:    "invalid_request_error",
		Code:    code,
	}
}

func newUnauthorizedError(msg string) *APIError {
	return &APIError{
		Status:  http.StatusUnauthorized,
		Message: msg,
		Type:    "authentication_error",
		Code:    "invalid_api_key",
	}
}

func newNotFoundError(msg string) *APIError {
	return &APIError{
		Status:  http.StatusNotFound,
		Message: msg,
		Type:    "not_found_error",
		Code:    "model_not_found",
	}
}

func newRequestTooLargeError() *APIError {
	return &APIError{
		Status:  http.StatusRequestEntityTooLarge,
		Message: "request body exceeds maximum allowed size of 1 MiB",
		Type:    "invalid_request_error",
		Code:    "request_too_large",
	}
}

func newMaxHandlersError() *APIError {
	return &APIError{
		Status:  http.StatusTooManyRequests,
		Message: "gateway handler concurrency limit reached",
		Type:    "overload",
		Code:    "max_handlers_reached",
	}
}

func newRemoteCapacityFullError() *APIError {
	return &APIError{
		Status:  http.StatusTooManyRequests,
		Message: "remote model pool concurrency limit reached",
		Type:    "overload",
		Code:    "remote_capacity_full",
	}
}

func newLocalCapacityFullError() *APIError {
	return &APIError{
		Status:  http.StatusTooManyRequests,
		Message: "local model pool capacity full",
		Type:    "overload",
		Code:    "capacity_full",
	}
}

func newQueueFullError() *APIError {
	return &APIError{
		Status:  http.StatusTooManyRequests,
		Message: "queue full",
		Type:    "overload",
		Code:    "queue_full",
	}
}

func newQueueTimeoutError() *APIError {
	return &APIError{
		Status:  http.StatusGatewayTimeout,
		Message: "inference request timed out while waiting in queue",
		Type:    "timeout_error",
		Code:    "queue_timeout",
	}
}

func newServiceShuttingDownError() *APIError {
	return &APIError{
		Status:  http.StatusServiceUnavailable,
		Message: "gateway is shutting down",
		Type:    "service_unavailable",
		Code:    "service_shutting_down",
	}
}

func newBadGatewayError(code, msg string) *APIError {
	return &APIError{
		Status:  http.StatusBadGateway,
		Message: msg,
		Type:    "bad_gateway",
		Code:    code,
	}
}

func newRequestTimeoutError(msg string) *APIError {
	return &APIError{
		Status:  http.StatusGatewayTimeout,
		Message: msg,
		Type:    "timeout_error",
		Code:    "request_timeout",
	}
}

func newInternalError(code, msg string) *APIError {
	return &APIError{
		Status:  http.StatusInternalServerError,
		Message: msg,
		Type:    "internal_error",
		Code:    code,
	}
}

// MapGRPCError 按 docs/SPEC.md 将 Worker 返回的 gRPC Status 或上下文错误映射为受控的 HTTP 错误。
//
// 映射依据严格基于 gRPC Status Code、google.rpc.ErrorInfo.reason 以及上下文错误类型，
// 严禁按错误字符串匹配状态，也严禁将上游错误原文直接暴露给外部调用方。
//
// 当返回 clientCanceled == true 时，表示 HTTP 调用方已主动断开连接，
// 调用方（Router）仅记录取消日志，不得伪造成功响应。
func MapGRPCError(reqCtx, rpcCtx context.Context, err error) (apiErr APIError, clientCanceled bool) {
	// 非 gRPC 上下文错误兜底处理（例如在发出 RPC 前上下文已经到期或取消）。
	if _, ok := status.FromError(err); !ok {
		if errors.Is(err, context.DeadlineExceeded) {
			return APIError{
				Status:  http.StatusGatewayTimeout,
				Message: "inference request timed out",
				Type:    "timeout_error",
				Code:    "request_timeout",
			}, false
		}
		if errors.Is(err, context.Canceled) {
			return classifyCanceled(reqCtx, rpcCtx)
		}
		return APIError{
			Status:  http.StatusBadGateway,
			Message: "upstream worker error",
			Type:    "bad_gateway",
			Code:    "upstream_error",
		}, false
	}

	st := status.Convert(err)
	switch st.Code() {
	case codes.InvalidArgument:
		return *newBadRequestError("invalid_request", "invalid inference request"), false

	case codes.NotFound:
		return *newNotFoundError("model not found"), false

	case codes.ResourceExhausted:
		return mapResourceExhausted(st), false

	case codes.Unavailable:
		return APIError{
			Status:  http.StatusServiceUnavailable,
			Message: "worker unavailable",
			Type:    "service_unavailable",
			Code:    "worker_unavailable",
		}, false

	case codes.DeadlineExceeded:
		return APIError{
			Status:  http.StatusGatewayTimeout,
			Message: "inference request timed out",
			Type:    "timeout_error",
			Code:    "request_timeout",
		}, false

	case codes.Internal:
		return *newInternalError("worker_internal_error", "internal server error"), false

	case codes.DataLoss:
		return *newBadGatewayError("upstream_data_loss", "invalid response from upstream worker"), false

	case codes.Canceled:
		return classifyCanceled(reqCtx, rpcCtx)

	default:
		return *newBadGatewayError("upstream_error", "upstream worker error"), false
	}
}

// mapResourceExhausted 解析 ResourceExhausted 附带的 google.rpc.ErrorInfo.reason：
//   - CAPACITY_FULL -> 429 overload（Worker 瞬时满载，不隔离实例）
//   - GPU_GUARD / GPU_STALE -> 503 service_unavailable
//   - 缺失 ErrorInfo 或未知原因 -> 默认 503，防止把未知资源故障误判为可客户端重试的常规限流。
func mapResourceExhausted(st *status.Status) APIError {
	for _, detail := range st.Details() {
		info, ok := detail.(*errdetails.ErrorInfo)
		if !ok {
			continue
		}
		switch info.GetReason() {
		case "CAPACITY_FULL":
			return APIError{
				Status:  http.StatusTooManyRequests,
				Message: "worker capacity full",
				Type:    "overload",
				Code:    "capacity_full",
			}
		case "GPU_GUARD":
			return APIError{
				Status:  http.StatusServiceUnavailable,
				Message: "worker paused by gpu memory protection",
				Type:    "service_unavailable",
				Code:    "gpu_guard",
			}
		case "GPU_STALE":
			return APIError{
				Status:  http.StatusServiceUnavailable,
				Message: "worker gpu telemetry stale",
				Type:    "service_unavailable",
				Code:    "gpu_stale",
			}
		}
	}
	return APIError{
		Status:  http.StatusServiceUnavailable,
		Message: "worker temporarily unavailable",
		Type:    "service_unavailable",
		Code:    "resource_exhausted",
	}
}

// workerRejectionReason 判断本地 Worker 错误是否计入 rejected_total 并返回稳定原因标签。
// InvalidArgument/NotFound 属于确定性的请求参数/模型拒绝；准入拒绝则必须携带与状态码匹配的
// google.rpc.ErrorInfo.reason（ResourceExhausted 的 CAPACITY_FULL/GPU_GUARD/GPU_STALE，
// 或 Unavailable 的 DRAINING）。普通 Unavailable（传输失败、ErrUpstreamUnavailable、执行期间强停等）、
// 上游执行失败、无已知原因的 ResourceExhausted 绝不按错误码推断为准入拒绝。
func workerRejectionReason(mapped APIError, err error) (string, bool) {
	switch mapped.Code {
	case "invalid_request", "model_not_found":
		return mapped.Code, true
	}
	st, ok := status.FromError(err)
	if !ok {
		return "", false
	}
	for _, detail := range st.Details() {
		info, ok := detail.(*errdetails.ErrorInfo)
		if !ok {
			continue
		}
		switch {
		case st.Code() == codes.ResourceExhausted && info.GetReason() == "CAPACITY_FULL",
			st.Code() == codes.ResourceExhausted && info.GetReason() == "GPU_GUARD",
			st.Code() == codes.ResourceExhausted && info.GetReason() == "GPU_STALE",
			st.Code() == codes.Unavailable && info.GetReason() == "DRAINING":
			return mapped.Code, true
		}
	}
	return "", false
}

// MapUpstreamError 将远程 OpenAI 兼容 HTTP 上游返回的结构化 *backend.UpstreamError 或上下文错误
// 映射为符合 docs/SPEC.md 的受控对外 HTTP 错误，绝不泄露上游原始响应正文或上游密钥。
func MapUpstreamError(reqCtx, rpcCtx context.Context, err error) (apiErr APIError, clientCanceled bool) {
	if errors.Is(err, context.DeadlineExceeded) {
		return *newRequestTimeoutError("inference request timed out"), false
	}
	if errors.Is(err, context.Canceled) {
		return classifyCanceled(reqCtx, rpcCtx)
	}

	var ue *backend.UpstreamError
	if !errors.As(err, &ue) {
		return *newBadGatewayError("upstream_error", "upstream provider error"), false
	}

	switch ue.Kind {
	case backend.UpstreamErrInvalidRequest:
		return *newBadRequestError("upstream_invalid_request", "upstream rejected inference request"), false
	case backend.UpstreamErrAuth:
		// 上游 401/403 属于网关与提供方之间的凭据配置错误，对外统一映射为 502，
		// 严禁返回 401 误导调用方以为自身 Gateway API Key 无效。
		return *newBadGatewayError("upstream_auth_error", "upstream provider authentication failed"), false
	case backend.UpstreamErrModelNotFound:
		return *newNotFoundError("model not found"), false
	case backend.UpstreamErrRateLimited:
		return APIError{
			Status:  http.StatusTooManyRequests,
			Message: "upstream rate limit reached",
			Type:    "overload",
			Code:    "upstream_rate_limited",
		}, false
	case backend.UpstreamErrTimeout:
		return *newRequestTimeoutError("upstream inference request timed out"), false
	case backend.UpstreamErrUnavailable:
		return APIError{
			Status:  http.StatusServiceUnavailable,
			Message: "upstream provider unavailable",
			Type:    "service_unavailable",
			Code:    "upstream_unavailable",
		}, false
	default:
		return *newBadGatewayError("upstream_protocol_error", "invalid response from upstream provider"), false
	}
}

// MapSchedulerError 将调度器返回的结构化错误映射为对外受控 HTTP 错误或客户端取消语义。
// 明确区分入口限流（max_handlers_reached）、等待队列满（queue_full）、禁排队容量满
// （capacity_full / remote_capacity_full）、排队超时（queue_timeout）、总超时（request_timeout）
// 与无可用后端 / 停机排空（503）。
func MapSchedulerError(poolKind PoolKind, reqCtx, rpcCtx context.Context, err error) (apiErr APIError, clientCanceled bool) {
	switch {
	case errors.Is(err, scheduler.ErrQueueFull):
		return *newQueueFullError(), false
	case errors.Is(err, scheduler.ErrCapacityFull):
		if poolKind == PoolKindRemote {
			return *newRemoteCapacityFullError(), false
		}
		return *newLocalCapacityFullError(), false
	case errors.Is(err, scheduler.ErrQueueTimeout):
		return *newQueueTimeoutError(), false
	case errors.Is(err, scheduler.ErrRequestTimeout), errors.Is(err, context.DeadlineExceeded):
		return *newRequestTimeoutError("inference request timed out"), false
	case errors.Is(err, scheduler.ErrNoAvailableBackend):
		var unavailErr *scheduler.BackendUnavailableError
		if errors.As(err, &unavailErr) {
			switch unavailErr.Reason {
			case scheduler.UnavailableReasonGPUGuard:
				return APIError{
					Status:  http.StatusServiceUnavailable,
					Message: "worker paused by gpu memory protection",
					Type:    "service_unavailable",
					Code:    "gpu_guard",
				}, false
			case scheduler.UnavailableReasonGPUStale:
				return APIError{
					Status:  http.StatusServiceUnavailable,
					Message: "worker gpu telemetry stale",
					Type:    "service_unavailable",
					Code:    "gpu_stale",
				}, false
			}
		}
		return APIError{
			Status:  http.StatusServiceUnavailable,
			Message: "worker unavailable",
			Type:    "service_unavailable",
			Code:    "worker_unavailable",
		}, false
	case errors.Is(err, scheduler.ErrClosed):
		return *newServiceShuttingDownError(), false
	case errors.Is(err, context.Canceled):
		return classifyCanceled(reqCtx, rpcCtx)
	default:
		return *newInternalError("scheduler_error", "internal server error"), false
	}
}

// ClassifyWorkerAvailabilityFault 判断 Worker gRPC 错误是否属于需要立即隔离节点的真实实例可用性故障。
//
// 严格区分规则：
//   - codes.Unavailable -> 隔离（UnavailableReasonUnavailable）；
//   - codes.ResourceExhausted + ErrorInfo.reason == GPU_GUARD -> 隔离并保留 GPU_GUARD；
//   - codes.ResourceExhausted + ErrorInfo.reason == GPU_STALE -> 隔离并保留 GPU_STALE；
//   - CAPACITY_FULL、InvalidArgument、NotFound、Internal、DataLoss、DeadlineExceeded、
//     Canceled 以及客户端断开/网关超时均绝不误判为节点故障。
func ClassifyWorkerAvailabilityFault(reqCtx, rpcCtx context.Context, err error) (scheduler.UnavailableReason, bool) {
	if err == nil {
		return scheduler.UnavailableReasonNone, false
	}
	if reqCtx != nil && reqCtx.Err() != nil {
		return scheduler.UnavailableReasonNone, false
	}
	if rpcCtx != nil && rpcCtx.Err() != nil {
		return scheduler.UnavailableReasonNone, false
	}
	st, ok := status.FromError(err)
	if !ok {
		return scheduler.UnavailableReasonNone, false
	}
	switch st.Code() {
	case codes.Unavailable:
		return scheduler.UnavailableReasonUnavailable, true
	case codes.ResourceExhausted:
		for _, detail := range st.Details() {
			info, ok := detail.(*errdetails.ErrorInfo)
			if !ok {
				continue
			}
			switch info.GetReason() {
			case "GPU_GUARD":
				return scheduler.UnavailableReasonGPUGuard, true
			case "GPU_STALE":
				return scheduler.UnavailableReasonGPUStale, true
			case "CAPACITY_FULL":
				return scheduler.UnavailableReasonNone, false
			}
		}
		return scheduler.UnavailableReasonNone, false
	default:
		return scheduler.UnavailableReasonNone, false
	}
}

// classifyCanceled 按 SPEC 区分三种取消来源：
//  1. HTTP 客户端主动断开（reqCtx 已 Canceled）-> 记为取消，不伪造响应；
//  2. Gateway 自身或入口上下文截止时间到期（DeadlineExceeded）-> 504；
//  3. 其余无客户端断开且未超时的上游异常中断 -> 502。
func classifyCanceled(reqCtx, rpcCtx context.Context) (APIError, bool) {
	if reqCtx != nil {
		if errors.Is(reqCtx.Err(), context.Canceled) {
			return APIError{}, true
		}
		if errors.Is(reqCtx.Err(), context.DeadlineExceeded) {
			return APIError{
				Status:  http.StatusGatewayTimeout,
				Message: "inference request timed out",
				Type:    "timeout_error",
				Code:    "request_timeout",
			}, false
		}
	}
	if rpcCtx != nil && errors.Is(rpcCtx.Err(), context.DeadlineExceeded) {
		return APIError{
			Status:  http.StatusGatewayTimeout,
			Message: "inference request timed out",
			Type:    "timeout_error",
			Code:    "request_timeout",
		}, false
	}
	return *newBadGatewayError("upstream_canceled", "upstream inference canceled unexpectedly"), false
}
