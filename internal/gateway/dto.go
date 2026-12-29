package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	inferencev1 "github.com/Li-PengSheng/InferGate/gen/inference/v1"
)

// MaxRequestBodyBytes 定义 POST /v1/chat/completions 允许的最大请求体字节数（1 MiB）。
const MaxRequestBodyBytes int64 = 1 << 20

// PoolKind 标识模型池的后端路由路径（本地 gRPC Worker 或远程直连 HTTP API）。
type PoolKind string

const (
	// PoolKindLocal 表示经内部 gRPC Worker 路由的本地/模拟模型池。
	PoolKindLocal PoolKind = "local"
	// PoolKindRemote 表示由 Gateway 直连远程 OpenAI 兼容 HTTP API 的远程模型池。
	PoolKindRemote PoolKind = "remote"
)

// StaticPoolConfig 描述单个静态模型池的路由与 max_tokens 边界配置。
type StaticPoolConfig struct {
	ModelAlias       string
	UpstreamModel    string
	DefaultMaxTokens int
	MaxOutputTokens  int
}

// ModelPoolConfig 描述已注册到路由器的模型池完整元信息（含池类型与端到端超时预算）。
type ModelPoolConfig struct {
	StaticPoolConfig
	Kind           PoolKind
	RequestTimeout time.Duration
}

// ChatCompletionRequest 是 POST /v1/chat/completions 的外部 HTTP JSON DTO。
//
// 为什么与生成的 inferencev1.GenerateRequest 分离：
//   - 外部 HTTP 协议（OpenAI 兼容 JSON）与内部 gRPC 契约演进节奏不同；
//   - 外部 JSON 需要严格区分字段省略与显式 null（如 max_tokens、stream、content）、
//     拒绝未知字段（DisallowUnknownFields）并避免外部字段直接耦合到 Protobuf 结构体。
type ChatCompletionRequest struct {
	Model         string            `json:"model"`
	Messages      []ChatMessageDTO  `json:"messages"`
	Tools         []ToolDTO         `json:"tools"`
	MaxTokens     OptionalMaxTokens `json:"max_tokens"`
	Stream        OptionalBool      `json:"stream"`
	StreamOptions *StreamOptionsDTO `json:"stream_options"`
}

// StreamOptionsDTO 表示流式请求可选参数结构（仅在 stream=true 时允许出现）。
type StreamOptionsDTO struct {
	IncludeUsage OptionalBool `json:"include_usage"`
}

// ParsedRequest 保存校验通过后的内部 GenerateRequest、目标模型池与 HTTP 层流式控制标志。
// 流式模式与 include_usage 属于外部 HTTP/SSE 语义，由 RPC 方法（Generate vs GenerateStream）与
// Gateway SSE 状态机分别处理，不污染冻结的 GenerateRequest Protobuf 消息。
type ParsedRequest struct {
	Generate     *inferencev1.GenerateRequest
	Pool         ModelPoolConfig
	Stream       bool
	IncludeUsage bool
}

// OptionalMaxTokens 保留 max_tokens 字段是否出现及其原始 JSON 字节。
//
// 为什么不能简单使用 *int：
//
//	Go 标准库 encoding/json 在反序列化 *int 时，会把“字段省略”和“显式传 "max_tokens": null”
//	同样解成 nil，无法按 SPEC 区分“省略时套用池默认值”与“显式 null 返回 400”。
//	此外保留原始 JSON 字节可同时精确拒绝小数（12.0/12.5）、科学计数法（1e2）、字符串（"128"）
//	以及超出 int32 的超大整数。
type OptionalMaxTokens struct {
	Present bool
	Raw     json.RawMessage
}

// UnmarshalJSON 仅当 JSON 对象中显式出现 max_tokens 键时被调用（包括值为 null 的情况）。
func (o *OptionalMaxTokens) UnmarshalJSON(data []byte) error {
	o.Present = true
	o.Raw = append(o.Raw[:0], data...)
	return nil
}

// OptionalBool 区分布尔字段省略、显式 null 与合法布尔值，防止 "stream": null 被静默当成 false。
type OptionalBool struct {
	Present bool
	Value   bool
	IsNull  bool
}

// UnmarshalJSON 解析 stream 字段并记录是否显式传入 null。
func (o *OptionalBool) UnmarshalJSON(data []byte) error {
	o.Present = true
	trimmed := bytes.TrimSpace(data)
	if bytes.Equal(trimmed, []byte("null")) {
		o.IsNull = true
		return nil
	}
	var v bool
	if err := json.Unmarshal(trimmed, &v); err != nil {
		return err
	}
	o.Value = v
	return nil
}

// OptionalContent 区分消息 content 省略、显式 null、字符串（含显式空串 ""）以及不支持的多模态结构。
type OptionalContent struct {
	Present bool
	IsNull  bool
	IsStr   bool
	Value   string
}

// UnmarshalJSON 只接受 JSON 字符串或 null；遇到多模态内容数组或对象时返回明确错误。
func (o *OptionalContent) UnmarshalJSON(data []byte) error {
	o.Present = true
	trimmed := bytes.TrimSpace(data)
	if bytes.Equal(trimmed, []byte("null")) {
		o.IsNull = true
		return nil
	}
	var s string
	if err := json.Unmarshal(trimmed, &s); err != nil {
		return errors.New("message content must be a UTF-8 string or null (multimodal content is not supported)")
	}
	o.IsStr = true
	o.Value = s
	return nil
}

// ChatMessageDTO 描述外部 HTTP 请求中的单条对话消息。
type ChatMessageDTO struct {
	Role       string          `json:"role"`
	Content    OptionalContent `json:"content"`
	ToolCallID string          `json:"tool_call_id"`
	ToolCalls  []ToolCallDTO   `json:"tool_calls"`
}

// ToolDTO 描述外部 HTTP 请求中的单个工具定义（v1 仅支持 function）。
type ToolDTO struct {
	Type     string          `json:"type"`
	Function *FunctionDefDTO `json:"function"`
}

// FunctionDefDTO 描述单个可调用函数的元信息与 JSON Schema 参数定义。
type FunctionDefDTO struct {
	Name        string          `json:"name"`
	Description string          `json:"description"`
	Parameters  json.RawMessage `json:"parameters"`
}

// ToolCallDTO 描述 assistant 消息中的单次函数工具调用。
type ToolCallDTO struct {
	ID       string           `json:"id"`
	Type     string           `json:"type"`
	Function *FunctionCallDTO `json:"function"`
}

// FunctionCallDTO 描述单次函数调用的名称和原始 JSON 参数字符串。
// Arguments 使用 *string 以区分字段缺失/null 与显式字符串，同时禁止传入 JSON 对象导致二次序列化。
type FunctionCallDTO struct {
	Name      string  `json:"name"`
	Arguments *string `json:"arguments"`
}

// ChatCompletionResponse 表示非流式 POST /v1/chat/completions 的成功响应 DTO。
type ChatCompletionResponse struct {
	ID      string                  `json:"id"`
	Object  string                  `json:"object"`
	Created int64                   `json:"created"`
	Model   string                  `json:"model"`
	Choices []ChatChoiceResponseDTO `json:"choices"`
	Usage   *UsageResponseDTO       `json:"usage,omitempty"`
}

// ChatChoiceResponseDTO 表示单个候选回复（v1 固定仅返回单个候选，index 为 0）。
type ChatChoiceResponseDTO struct {
	Index        int                    `json:"index"`
	Message      ChatMessageResponseDTO `json:"message"`
	FinishReason string                 `json:"finish_reason"`
}

// ChatMessageResponseDTO 表示回复中的 assistant 消息。
// Content 使用 *string 且故意不加 omitempty：
//   - 当上游省略 optional content（无文本工具调用）时序列化为 JSON null；
//   - 当上游显式返回空字符串 "" 时序列化为 ""。
type ChatMessageResponseDTO struct {
	Role      string                `json:"role"`
	Content   *string               `json:"content"`
	ToolCalls []ToolCallResponseDTO `json:"tool_calls,omitempty"`
}

// ToolCallResponseDTO 表示回复中的单个函数工具调用。
type ToolCallResponseDTO struct {
	ID       string                  `json:"id"`
	Type     string                  `json:"type"`
	Function FunctionCallResponseDTO `json:"function"`
}

// FunctionCallResponseDTO 表示回复中的函数名与原始 JSON 参数字符串。
type FunctionCallResponseDTO struct {
	Name      string `json:"name"`
	Arguments string `json:"arguments"`
}

// UsageResponseDTO 表示可选的 token 用量统计。
// 三个计数字段均使用 *int64 + omitempty：
//   - 指针为 nil（协议层缺失）时字段在 JSON 中省略；
//   - 指针非 nil 且值为 0（协议层显式零值）时在 JSON 中原样输出 0。
type UsageResponseDTO struct {
	PromptTokens     *int64 `json:"prompt_tokens,omitempty"`
	CompletionTokens *int64 `json:"completion_tokens,omitempty"`
	TotalTokens      *int64 `json:"total_tokens,omitempty"`
}

// DecodeAndConvertRequest 完整读取请求体、严格校验外部 JSON 并一次性转换为内部 GenerateRequest。
// 保留给仅需内部 GenerateRequest 的既有调用方与测试，内部委托给 DecodeAndParseRequest。
func DecodeAndConvertRequest(body io.Reader, requestID string, pool StaticPoolConfig) (*inferencev1.GenerateRequest, *APIError) {
	parsed, apiErr := DecodeAndParseRequest(body, requestID, pool)
	if apiErr != nil {
		return nil, apiErr
	}
	return parsed.Generate, nil
}

// DecodeAndParseRequest 完整读取请求体、严格校验外部 JSON 并针对单个静态池解析请求。
// 保留给既有单池单元测试与调用方，内部委托给 DecodeAndParseRequestWithPools。
func DecodeAndParseRequest(body io.Reader, requestID string, pool StaticPoolConfig) (ParsedRequest, *APIError) {
	pools := map[string]ModelPoolConfig{
		pool.ModelAlias: {
			StaticPoolConfig: pool,
			Kind:             PoolKindLocal,
		},
	}
	return DecodeAndParseRequestWithPools(body, requestID, pools)
}

// DecodeAndParseRequestWithPools 完整读取请求体、严格校验外部 JSON，按静态模型别名匹配目标池并一次性解析 max_tokens。
//
// 之所以先 io.ReadAll(body) 再解码，是因为调用方在入口会以 http.MaxBytesReader 包装 body：
// 若直接把 body 交给 json.Decoder，Decoder 在读完首个合法 JSON 对象后就会停止读取，
// 从而漏掉紧跟在合法 JSON 后方的超限尾部字节（无法触发 413）或第二个 JSON 文档。
// 先读完受限流可在不超出 1 MiB 内存的前提下完整覆盖超限与尾随数据检查。
func DecodeAndParseRequestWithPools(body io.Reader, requestID string, pools map[string]ModelPoolConfig) (ParsedRequest, *APIError) {
	rawBody, err := io.ReadAll(body)
	if err != nil {
		var maxBytesErr *http.MaxBytesError
		if errors.As(err, &maxBytesErr) {
			return ParsedRequest{}, newRequestTooLargeError()
		}
		var netErr net.Error
		if errors.Is(err, os.ErrDeadlineExceeded) || errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &netErr) && netErr.Timeout()) {
			return ParsedRequest{}, newRequestTimeoutError("request body read timed out")
		}
		return ParsedRequest{}, newBadRequestError("invalid_request", "failed to read request body")
	}

	// 必须在 JSON 解码前校验原始字节的 UTF-8 合法性与 JSON 字符串中的孤立代理项：
	//   1. Go 标准库 encoding/json 在遇到非法原始 UTF-8 字节（如 0xFF 或截断多字节序列）时，
	//      会静默替换为 U+FFFD（）而非报错，违背 SPEC 的 UTF-8 原文保真契约；
	//   2. 对于合法 UTF-8 传输但包含未配对 UTF-16 代理转义（如 \uD800、\uDC00）的 JSON，
	//      encoding/json 同样会静默替换为 U+FFFD；通过轻量词法扫描拒绝未配对代理项，
	//      同时保留合法 U+FFFD 文本、合法代理对（如 \uD83D\uDE80）及字面双反斜杠（\\uD800）。
	// 该检查位于 1 MiB 完整读取之后，因此超限的非法 UTF-8 请求仍优先返回 413。
	if !utf8.Valid(rawBody) {
		return ParsedRequest{}, newBadRequestError("invalid_utf8", "request body must be valid UTF-8")
	}

	trimmed := bytes.TrimSpace(rawBody)
	if len(trimmed) == 0 {
		return ParsedRequest{}, newBadRequestError("invalid_request", "request body must not be empty")
	}
	if trimmed[0] != '{' {
		return ParsedRequest{}, newBadRequestError("invalid_request", "request body must be a JSON object")
	}
	if hasLoneJSONSurrogate(trimmed) {
		return ParsedRequest{}, newBadRequestError("invalid_utf8", "request body contains unpaired Unicode surrogate escape")
	}

	var dto ChatCompletionRequest
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&dto); err != nil {
		return ParsedRequest{}, newBadRequestError("invalid_request", classifyJSONDecodeError(err))
	}

	// 确认首个合法 JSON 对象之后不存在第二个 JSON 值或多余非空白内容。
	var trailing any
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		return ParsedRequest{}, newBadRequestError("invalid_request", "request body must contain a single JSON object")
	}

	return validateAndConvertDTO(&dto, requestID, pools)
}

// hasLoneJSONSurrogate 对已通过 UTF-8 校验的 JSON 原始字节执行单趟轻量词法扫描，
// 仅检查字符串字面量内的 \uXXXX 转义是否存在未配对的 UTF-16 代理项（0xD800–0xDFFF）。
// 不替代 encoding/json 的完整语法校验；遇到畸形转义时返回 false 交由后续 json.Decoder 报语法错。
func hasLoneJSONSurrogate(data []byte) bool {
	inString := false
	for i := 0; i < len(data); i++ {
		b := data[i]
		if !inString {
			if b == '"' {
				inString = true
			}
			continue
		}
		if b == '"' {
			inString = false
			continue
		}
		if b != '\\' {
			continue
		}
		if i+1 >= len(data) {
			return false
		}
		if data[i+1] != 'u' {
			// 跳过普通转义（包含 \" 与 \\），避免把 \\uD800 误判为代理转义。
			i++
			continue
		}
		if i+5 >= len(data) {
			return false
		}
		u1, ok := parseHex4(data[i+2 : i+6])
		if !ok {
			return false
		}
		i += 5

		switch {
		case u1 >= 0xD800 && u1 <= 0xDBFF:
			// 高位代理必须紧跟合法低位代理 \uDC00–\uDFFF 组成有效代理对。
			if i+6 >= len(data) || data[i+1] != '\\' || data[i+2] != 'u' {
				return true
			}
			u2, ok := parseHex4(data[i+3 : i+7])
			if !ok || u2 < 0xDC00 || u2 > 0xDFFF {
				return true
			}
			i += 6
		case u1 >= 0xDC00 && u1 <= 0xDFFF:
			// 单独出现或反序出现的低位代理非法。
			return true
		}
	}
	return false
}

func parseHex4(b []byte) (uint16, bool) {
	if len(b) != 4 {
		return 0, false
	}
	var v uint16
	for _, c := range b {
		v <<= 4
		switch {
		case c >= '0' && c <= '9':
			v |= uint16(c - '0')
		case c >= 'a' && c <= 'f':
			v |= uint16(c-'a') + 10
		case c >= 'A' && c <= 'F':
			v |= uint16(c-'A') + 10
		default:
			return 0, false
		}
	}
	return v, true
}

// classifyJSONDecodeError 将底层 json 错误归一为脱敏后的安全提示，不回显原始请求正文。
func classifyJSONDecodeError(err error) string {
	var syntaxErr *json.SyntaxError
	if errors.As(err, &syntaxErr) {
		return "malformed JSON in request body"
	}
	var typeErr *json.UnmarshalTypeError
	if errors.As(err, &typeErr) {
		if typeErr.Field != "" {
			return fmt.Sprintf("invalid type for field %q", typeErr.Field)
		}
		return "invalid JSON value type in request body"
	}
	msg := err.Error()
	if strings.HasPrefix(msg, "json: unknown field ") {
		return "unsupported parameter in request body"
	}
	if strings.Contains(msg, "multimodal content is not supported") {
		return msg
	}
	return "invalid request JSON payload"
}

func validateAndConvertDTO(dto *ChatCompletionRequest, requestID string, pools map[string]ModelPoolConfig) (ParsedRequest, *APIError) {
	var stream bool
	if dto.Stream.Present {
		if dto.Stream.IsNull {
			return ParsedRequest{}, newBadRequestError("invalid_request", "stream must be a boolean")
		}
		stream = dto.Stream.Value
	}

	var includeUsage bool
	if dto.StreamOptions != nil {
		if !stream {
			return ParsedRequest{}, newBadRequestError("invalid_request", "stream_options is only supported when stream is true")
		}
		if dto.StreamOptions.IncludeUsage.Present {
			if dto.StreamOptions.IncludeUsage.IsNull {
				return ParsedRequest{}, newBadRequestError("invalid_request", "stream_options.include_usage must be a boolean")
			}
			includeUsage = dto.StreamOptions.IncludeUsage.Value
		}
	}

	if dto.Model == "" || strings.TrimSpace(dto.Model) != dto.Model {
		return ParsedRequest{}, newBadRequestError("invalid_request", "model is required")
	}
	if len(dto.Messages) == 0 {
		return ParsedRequest{}, newBadRequestError("invalid_request", "messages must not be empty")
	}

	pbMessages, apiErr := convertMessagesToProto(dto.Messages)
	if apiErr != nil {
		return ParsedRequest{}, apiErr
	}
	pbTools, apiErr := convertToolsToProto(dto.Tools)
	if apiErr != nil {
		return ParsedRequest{}, apiErr
	}

	// 静态模型别名映射：客户端只允许提交配置中的对外别名，未知模型或误填内部/上游模型名均返回 404。
	matchedPool, ok := pools[dto.Model]
	if !ok {
		return ParsedRequest{}, newNotFoundError("requested model alias does not exist")
	}

	// 按 SPEC 约定，在确定目标模型池之后一次性解析最终生效的 max_tokens，
	// 后续工作量预算（C3）、RPC/HTTP 传输与后端执行共用该唯一值，不静默截断也不重复计算。
	effectiveMaxTokens, apiErr := resolveMaxTokens(dto.MaxTokens, matchedPool.StaticPoolConfig)
	if apiErr != nil {
		return ParsedRequest{}, apiErr
	}

	return ParsedRequest{
		Generate: &inferencev1.GenerateRequest{
			RequestId: requestID,
			Model:     matchedPool.UpstreamModel,
			Messages:  pbMessages,
			Tools:     pbTools,
			MaxTokens: effectiveMaxTokens,
		},
		Pool:         matchedPool,
		Stream:       stream,
		IncludeUsage: includeUsage,
	}, nil
}

// resolveMaxTokens 根据已选定的池配置一次性解析最终生效的 max_tokens。
// 省略时套用池默认值；显式值必须是 [1, min(pool.MaxOutputTokens, math.MaxInt32)] 内的十进制正整数。
func resolveMaxTokens(opt OptionalMaxTokens, pool StaticPoolConfig) (int32, *APIError) {
	if !opt.Present {
		return int32(pool.DefaultMaxTokens), nil
	}

	trimmed := bytes.TrimSpace(opt.Raw)
	if bytes.Equal(trimmed, []byte("null")) {
		return 0, newBadRequestError("invalid_max_tokens", "max_tokens must not be null")
	}
	if len(trimmed) == 0 {
		return 0, newBadRequestError("invalid_max_tokens", "max_tokens must be a positive integer")
	}

	// 严格只接受纯 ASCII 十进制数字，借此一次性拒绝字符串、布尔、负数、小数（含 12.0）和科学计数法。
	for _, b := range trimmed {
		if b < '0' || b > '9' {
			return 0, newBadRequestError("invalid_max_tokens", "max_tokens must be a positive integer")
		}
	}

	v, err := strconv.ParseInt(string(trimmed), 10, 64)
	if err != nil || v <= 0 || v > math.MaxInt32 {
		return 0, newBadRequestError("invalid_max_tokens", "max_tokens must be a positive int32 integer")
	}
	if v > int64(pool.MaxOutputTokens) {
		return 0, newBadRequestError("invalid_max_tokens", "max_tokens exceeds model pool output limit")
	}
	return int32(v), nil
}

func convertMessagesToProto(msgs []ChatMessageDTO) ([]*inferencev1.Message, *APIError) {
	out := make([]*inferencev1.Message, 0, len(msgs))
	for i, m := range msgs {
		pbMsg := &inferencev1.Message{
			Role: m.Role,
		}

		switch m.Role {
		case "system", "user":
			if !m.Content.IsStr {
				return nil, newBadRequestError("invalid_request", fmt.Sprintf("messages[%d].content must be a string", i))
			}
			if m.ToolCallID != "" || len(m.ToolCalls) > 0 {
				return nil, newBadRequestError("invalid_request", fmt.Sprintf("messages[%d] role %q does not support tool fields", i, m.Role))
			}
			val := m.Content.Value
			pbMsg.Content = &val

		case "tool":
			if m.ToolCallID == "" {
				return nil, newBadRequestError("invalid_request", fmt.Sprintf("messages[%d].tool_call_id is required for tool role", i))
			}
			if !m.Content.IsStr {
				return nil, newBadRequestError("invalid_request", fmt.Sprintf("messages[%d].content must be a string", i))
			}
			if len(m.ToolCalls) > 0 {
				return nil, newBadRequestError("invalid_request", fmt.Sprintf("messages[%d] role tool does not support tool_calls", i))
			}
			val := m.Content.Value
			pbMsg.Content = &val
			pbMsg.ToolCallId = m.ToolCallID

		case "assistant":
			if m.ToolCallID != "" {
				return nil, newBadRequestError("invalid_request", fmt.Sprintf("messages[%d] role assistant does not support tool_call_id", i))
			}
			if m.Content.IsStr {
				val := m.Content.Value
				pbMsg.Content = &val
			} else if len(m.ToolCalls) == 0 {
				return nil, newBadRequestError("invalid_request", fmt.Sprintf("messages[%d] assistant message must provide content or tool_calls", i))
			}
			// 当 assistant content 省略或为 JSON null 时，保持 pbMsg.Content == nil，
			// 使 RPC 层严格保留“无文本工具调用”语义。
			if len(m.ToolCalls) > 0 {
				calls, apiErr := convertToolCallsToProto(i, m.ToolCalls)
				if apiErr != nil {
					return nil, apiErr
				}
				pbMsg.ToolCalls = calls
			}

		default:
			return nil, newBadRequestError("invalid_request", fmt.Sprintf("messages[%d].role is invalid", i))
		}

		out = append(out, pbMsg)
	}
	return out, nil
}

func convertToolCallsToProto(msgIdx int, calls []ToolCallDTO) ([]*inferencev1.ToolCall, *APIError) {
	out := make([]*inferencev1.ToolCall, 0, len(calls))
	for j, tc := range calls {
		if tc.ID == "" {
			return nil, newBadRequestError("invalid_request", fmt.Sprintf("messages[%d].tool_calls[%d].id is required", msgIdx, j))
		}
		if tc.Type != "function" {
			return nil, newBadRequestError("invalid_request", fmt.Sprintf("messages[%d].tool_calls[%d].type must be \"function\"", msgIdx, j))
		}
		if tc.Function == nil || tc.Function.Name == "" || tc.Function.Arguments == nil {
			return nil, newBadRequestError("invalid_request", fmt.Sprintf("messages[%d].tool_calls[%d].function requires name and string arguments", msgIdx, j))
		}
		// arguments 已经是由 JSON 字符串解码得到的原始 JSON 文本，直接存入 ArgumentsJson，禁止二次编码。
		out = append(out, &inferencev1.ToolCall{
			Id:   tc.ID,
			Type: tc.Type,
			Function: &inferencev1.FunctionCall{
				Name:          tc.Function.Name,
				ArgumentsJson: *tc.Function.Arguments,
			},
		})
	}
	return out, nil
}

func convertToolsToProto(tools []ToolDTO) ([]*inferencev1.Tool, *APIError) {
	if len(tools) == 0 {
		return nil, nil
	}
	out := make([]*inferencev1.Tool, 0, len(tools))
	for i, tool := range tools {
		if tool.Type != "function" {
			return nil, newBadRequestError("invalid_request", fmt.Sprintf("tools[%d].type must be \"function\"", i))
		}
		if tool.Function == nil || tool.Function.Name == "" {
			return nil, newBadRequestError("invalid_request", fmt.Sprintf("tools[%d].function.name is required", i))
		}

		var paramsJSON string
		if len(tool.Function.Parameters) > 0 {
			trimmed := bytes.TrimSpace(tool.Function.Parameters)
			if !bytes.Equal(trimmed, []byte("null")) {
				if len(trimmed) == 0 || trimmed[0] != '{' || !json.Valid(trimmed) {
					return nil, newBadRequestError("invalid_request", fmt.Sprintf("tools[%d].function.parameters must be a JSON object", i))
				}
				// 直接保留原始 UTF-8 JSON 对象文本，避免经 map[string]any 重序列化破坏转义或数字字面量。
				paramsJSON = string(trimmed)
			}
		}

		out = append(out, &inferencev1.Tool{
			Type: tool.Type,
			Function: &inferencev1.FunctionDefinition{
				Name:           tool.Function.Name,
				Description:    tool.Function.Description,
				ParametersJson: paramsJSON,
			},
		})
	}
	return out, nil
}

// FromGenerateResponse 将内部 Worker GenerateResponse 转换为对外 HTTP JSON 响应。
//
// 关键不变量：
//   - 出站 model 强制使用网关配置的对外别名 modelAlias，屏蔽上游实际模型名；
//   - 上游省略 optional content（无文本工具调用）时返回 nil 指针以输出 JSON null，显式 "" 原样保留；
//   - 上游未提供 usage 时整体省略，提供时保留单字段缺失与显式 0 的区分；
//   - 上游返回明显非法的空消息、非 assistant 角色、空 finish_reason 或畸形工具调用时返回 502。
func FromGenerateResponse(requestID, modelAlias string, resp *inferencev1.GenerateResponse) (ChatCompletionResponse, *APIError) {
	if resp == nil || resp.Message == nil {
		return ChatCompletionResponse{}, newBadGatewayError("invalid_upstream_response", "upstream worker returned empty response")
	}
	if resp.Message.Role != "assistant" {
		return ChatCompletionResponse{}, newBadGatewayError("invalid_upstream_response", "upstream worker returned non-assistant message")
	}
	if resp.FinishReason == "" {
		return ChatCompletionResponse{}, newBadGatewayError("invalid_upstream_response", "upstream worker omitted finish_reason")
	}
	if resp.Message.Content == nil && len(resp.Message.ToolCalls) == 0 {
		return ChatCompletionResponse{}, newBadGatewayError("invalid_upstream_response", "upstream worker returned empty assistant message")
	}

	var contentPtr *string
	if resp.Message.Content != nil {
		v := *resp.Message.Content
		contentPtr = &v
	}

	var toolCalls []ToolCallResponseDTO
	if len(resp.Message.ToolCalls) > 0 {
		toolCalls = make([]ToolCallResponseDTO, 0, len(resp.Message.ToolCalls))
		for _, tc := range resp.Message.ToolCalls {
			if tc == nil || tc.Id == "" || tc.Type != "function" || tc.Function == nil || tc.Function.Name == "" {
				return ChatCompletionResponse{}, newBadGatewayError("invalid_upstream_response", "upstream worker returned malformed tool call")
			}
			toolCalls = append(toolCalls, ToolCallResponseDTO{
				ID:   tc.Id,
				Type: tc.Type,
				Function: FunctionCallResponseDTO{
					Name:      tc.Function.Name,
					Arguments: tc.Function.ArgumentsJson,
				},
			})
		}
	}

	var usage *UsageResponseDTO
	if resp.Usage != nil {
		u := &UsageResponseDTO{}
		if resp.Usage.PromptTokens != nil {
			v := *resp.Usage.PromptTokens
			u.PromptTokens = &v
		}
		if resp.Usage.CompletionTokens != nil {
			v := *resp.Usage.CompletionTokens
			u.CompletionTokens = &v
		}
		if resp.Usage.TotalTokens != nil {
			v := *resp.Usage.TotalTokens
			u.TotalTokens = &v
		}
		usage = u
	}

	return ChatCompletionResponse{
		ID:      "chatcmpl-" + requestID,
		Object:  "chat.completion",
		Created: time.Now().Unix(),
		Model:   modelAlias,
		Choices: []ChatChoiceResponseDTO{
			{
				Index: 0,
				Message: ChatMessageResponseDTO{
					Role:      "assistant",
					Content:   contentPtr,
					ToolCalls: toolCalls,
				},
				FinishReason: resp.FinishReason,
			},
		},
		Usage: usage,
	}, nil
}
