package backend

import "fmt"

// UpstreamErrorKind 对远程 HTTP 模型上游故障做结构化分类，供 Gateway 映射为受控 HTTP 状态码，
// 严禁调用方通过匹配错误字符串判断上游故障类别。
type UpstreamErrorKind int

const (
	// UpstreamErrInvalidRequest 表示上游返回 400/422 参数错误（Gateway 映射为 400）。
	UpstreamErrInvalidRequest UpstreamErrorKind = iota + 1
	// UpstreamErrAuth 表示上游返回 401/403 凭据错误（Gateway 映射为 502，绝不向客户端误报 401）。
	UpstreamErrAuth
	// UpstreamErrModelNotFound 表示上游返回 404 模型不存在（Gateway 映射为 404）。
	UpstreamErrModelNotFound
	// UpstreamErrRateLimited 表示上游返回 429 限流（Gateway 映射为 429 overload）。
	UpstreamErrRateLimited
	// UpstreamErrTimeout 表示上游返回 408/504 超时（Gateway 映射为 504）。
	UpstreamErrTimeout
	// UpstreamErrUnavailable 表示上游返回 503 或建连/网络不可达（Gateway 映射为 503）。
	UpstreamErrUnavailable
	// UpstreamErrProtocol 表示上游返回 3xx 重定向、5xx 故障、畸形 JSON、非法 UTF-8、
	// 超限响应、流内 error 或缺失终帧的意外 EOF（Gateway 映射为 502）。
	UpstreamErrProtocol
)

// UpstreamError 表示远程 HTTP 上游返回或触发的脱敏结构化错误。
// Message 仅包含固定脱敏说明，绝不携带上游原始响应正文、密钥或用户提示词。
type UpstreamError struct {
	Kind       UpstreamErrorKind
	StatusCode int
	Message    string
}

func (e *UpstreamError) Error() string {
	if e.StatusCode > 0 {
		return fmt.Sprintf("upstream error (status %d): %s", e.StatusCode, e.Message)
	}
	return "upstream error: " + e.Message
}
