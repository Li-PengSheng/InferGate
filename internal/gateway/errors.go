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
