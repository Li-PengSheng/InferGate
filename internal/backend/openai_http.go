package backend

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"strings"
	"sync"
	"unicode/utf8"

	inferencev1 "github.com/Li-PengSheng/InferGate/gen/inference/v1"
	"google.golang.org/protobuf/proto"
)

// OpenAICompatOption 配置 OpenAICompatClient 的可选工程参数（主要用于测试自定义边界）。
type OpenAICompatOption func(*OpenAICompatClient)

// WithOpenAIMaxResponseBytes 覆盖非流式远程上游响应体最大字节数（主要用于单元测试）。
func WithOpenAIMaxResponseBytes(limit int64) OpenAICompatOption {
	return func(c *OpenAICompatClient) {
		if limit > 0 {
			c.maxResponseBytes = limit
		}
	}
}

// WithOpenAIMaxEventBytes 覆盖流式远程上游单个 SSE 事件最大字节数（主要用于单元测试）。
func WithOpenAIMaxEventBytes(limit int) OpenAICompatOption {
	return func(c *OpenAICompatClient) {
		if limit > 0 {
			c.maxEventBytes = limit
		}
	}
}

// OpenAICompatClient 实现 Gateway 直连远程 OpenAI 兼容 /chat/completions API 的 HTTP 客户端。
//
// 安全与资源边界：
//   - 独立保管上游 apiKey，始终通过 Authorization: Bearer <apiKey> 发送，绝不接收或透传调用方密钥；
//   - 禁用 HTTP 自动重定向（CheckRedirect 返回 http.ErrUseLastResponse），防止 3xx 跳转导致凭据泄露；
//   - 复用单一 *http.Client 与 *http.Transport，不做每请求建池，不做业务自动重试；
//   - 响应体大小与流式单事件大小均施加硬上限；非流式由本方法 defer Close，
//     流式由返回的 *OpenAICompatStream.Close()（幂等）负责在任意退出路径关闭 resp.Body。
type OpenAICompatClient struct {
	endpoint         string
	apiKey           string
	client           *http.Client
	transport        *http.Transport
	maxResponseBytes int64
	maxEventBytes    int
}

// NewOpenAICompatClient 创建指向预配置 baseURL（如 "https://api.example.com/v1"）的远程兼容客户端。
func NewOpenAICompatClient(baseURL, apiKey string, opts ...OpenAICompatOption) (*OpenAICompatClient, error) {
	trimmed := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if trimmed == "" || (!strings.HasPrefix(trimmed, "http://") && !strings.HasPrefix(trimmed, "https://")) {
		return nil, errors.New("invalid remote base url")
	}
	if strings.TrimSpace(apiKey) == "" {
		return nil, errors.New("remote api key is required")
	}
	client, transport := newSharedHTTPClient(32)
	c := &OpenAICompatClient{
		endpoint:         trimmed + "/chat/completions",
		apiKey:           apiKey,
		client:           client,
		transport:        transport,
		maxResponseBytes: DefaultMaxUpstreamResponseBytes,
		maxEventBytes:    DefaultMaxUpstreamEventBytes,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(c)
		}
	}
	return c, nil
}

// Close 关闭底层 HTTP Transport 的空闲连接，应在 Gateway 排空 HTTP 请求退出后由所有者调用一次。
func (c *OpenAICompatClient) Close() error {
	if c.transport != nil {
		c.transport.CloseIdleConnections()
	}
	return nil
}

type openAIChatRequest struct {
	Model         string               `json:"model"`
	Messages      []openAIReqMessage   `json:"messages"`
	Tools         []openAIReqTool      `json:"tools,omitempty"`
	MaxTokens     int32                `json:"max_tokens"`
	Stream        bool                 `json:"stream"`
	StreamOptions *openAIStreamOptions `json:"stream_options,omitempty"`
}

type openAIStreamOptions struct {
	IncludeUsage bool `json:"include_usage"`
}

type openAIReqMessage struct {
	Role       string             `json:"role"`
	Content    *string            `json:"content"`
	ToolCallID string             `json:"tool_call_id,omitempty"`
	ToolCalls  []openAIToolCallIO `json:"tool_calls,omitempty"`
}

type openAIReqTool struct {
	Type     string             `json:"type"`
	Function openAIReqFuncDefIO `json:"function"`
}

type openAIReqFuncDefIO struct {
	Name        string          `json:"name"`
	Description string          `json:"description,omitempty"`
	Parameters  json.RawMessage `json:"parameters,omitempty"`
}

type openAIToolCallIO struct {
	ID       string            `json:"id"`
	Type     string            `json:"type"`
	Function *openAIFuncCallIO `json:"function"`
}

type openAIFuncCallIO struct {
	Name      string  `json:"name"`
	Arguments *string `json:"arguments"`
}

// openAIOptionalString 区分 JSON 字符串（含 ""）、null/省略与非法非字符串类型。
type openAIOptionalString struct {
	Present bool
	IsNull  bool
	IsStr   bool
	Value   string
}

func (o *openAIOptionalString) UnmarshalJSON(data []byte) error {
	o.Present = true
	trimmed := bytes.TrimSpace(data)
	if bytes.Equal(trimmed, []byte("null")) {
		o.IsNull = true
		return nil
	}
	var s string
	if err := json.Unmarshal(trimmed, &s); err != nil {
		return errors.New("expected string or null")
	}
	o.IsStr = true
	o.Value = s
	return nil
}

type openAIChatResponse struct {
	Model   string              `json:"model"`
	Choices []openAIRespChoice  `json:"choices"`
	Usage   *openAIUsagePayload `json:"usage"`
	Error   json.RawMessage     `json:"error"`
}

type openAIRespChoice struct {
	Index        *int                 `json:"index"`
	Message      *openAIRespMessage   `json:"message"`
	FinishReason openAIOptionalString `json:"finish_reason"`
}

type openAIRespMessage struct {
	Role      string               `json:"role"`
	Content   openAIOptionalString `json:"content"`
	ToolCalls []openAIToolCallIO   `json:"tool_calls"`
}

type openAIUsagePayload struct {
	PromptTokens     *int64 `json:"prompt_tokens"`
	CompletionTokens *int64 `json:"completion_tokens"`
	TotalTokens      *int64 `json:"total_tokens"`
}

// Generate 发起非流式远程 OpenAI 兼容 /chat/completions HTTP 请求并转换为内部 GenerateResponse。
func (c *OpenAICompatClient) Generate(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
	if req == nil {
		return nil, &UpstreamError{Kind: UpstreamErrInvalidRequest, Message: "request must not be nil"}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	resp, err := c.doRequest(ctx, req, false, false)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, mapRemoteHTTPStatus(resp.StatusCode)
	}

	rawBody, err := readBoundedBody(resp.Body, c.maxResponseBytes)
	if err != nil {
		if ctxErr := isContextError(ctx, err); ctxErr != nil {
			return nil, ctxErr
		}
		if errors.Is(err, errUpstreamResponseTooLarge) {
			return nil, &UpstreamError{Kind: UpstreamErrProtocol, Message: "upstream response exceeded size limit"}
		}
		return nil, &UpstreamError{Kind: UpstreamErrProtocol, Message: "failed to read upstream response"}
	}
	if !utf8.Valid(rawBody) || hasLoneJSONSurrogate(rawBody) {
		return nil, &UpstreamError{Kind: UpstreamErrProtocol, Message: "upstream response contains invalid utf-8 or lone surrogate"}
	}

	var parsed openAIChatResponse
	if err := json.Unmarshal(rawBody, &parsed); err != nil {
		return nil, &UpstreamError{Kind: UpstreamErrProtocol, Message: "malformed json in upstream response"}
	}
	if hasNonNullJSON(parsed.Error) {
		return nil, &UpstreamError{Kind: UpstreamErrProtocol, Message: "upstream returned error payload"}
	}
	if len(parsed.Choices) != 1 {
		return nil, &UpstreamError{Kind: UpstreamErrProtocol, Message: "upstream response must contain exactly one choice"}
	}

	choice := parsed.Choices[0]
	// v1 仅支持单候选（index=0）；允许少数兼容后端省略 index（按默认 0 处理），但显式非零必须拒绝。
	if choice.Index != nil && *choice.Index != 0 {
		return nil, &UpstreamError{Kind: UpstreamErrProtocol, Message: "upstream response returned unsupported non-zero choice index"}
	}
	if choice.Message == nil || choice.Message.Role != "assistant" {
		return nil, &UpstreamError{Kind: UpstreamErrProtocol, Message: "upstream response missing assistant message"}
	}
	if !choice.FinishReason.IsStr || strings.TrimSpace(choice.FinishReason.Value) == "" {
		return nil, &UpstreamError{Kind: UpstreamErrProtocol, Message: "upstream response missing finish_reason"}
	}

	var contentPtr *string
	if choice.Message.Content.IsStr {
		v := choice.Message.Content.Value
		contentPtr = &v
	}

	toolCalls, err := convertRemoteToolCalls(choice.Message.ToolCalls)
	if err != nil {
		return nil, err
	}
	if contentPtr == nil && len(toolCalls) == 0 {
		return nil, &UpstreamError{Kind: UpstreamErrProtocol, Message: "upstream response assistant message has neither content nor tool_calls"}
	}

	usage, err := convertRemoteUsage(parsed.Usage)
	if err != nil {
		return nil, err
	}

	model := req.Model
	if strings.TrimSpace(parsed.Model) != "" {
		model = parsed.Model
	}

	return &inferencev1.GenerateResponse{
		Model: model,
		Message: &inferencev1.Message{
			Role:      "assistant",
			Content:   contentPtr,
			ToolCalls: toolCalls,
		},
		FinishReason: choice.FinishReason.Value,
		Usage:        usage,
	}, nil
}

// GenerateStream 发起流式远程 OpenAI 兼容 /chat/completions 请求并返回串行 *OpenAICompatStream。
//
// 建流边界：
//   - 在返回流句柄之前即完成 HTTP 状态码与 Content-Type 校验；若上游返回非 200 状态或非 SSE 内容类型，
//     立即关闭响应体并返回结构化错误，确保 Gateway 不会提前提交 HTTP 200；
//   - 返回成功后，调用方必须负责在退出时调用 stream.Close()（且可通过取消 ctx 立即中断阻塞读取）。
func (c *OpenAICompatClient) GenerateStream(ctx context.Context, req *inferencev1.GenerateRequest, includeUsage bool) (*OpenAICompatStream, error) {
	if req == nil {
		return nil, &UpstreamError{Kind: UpstreamErrInvalidRequest, Message: "request must not be nil"}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	resp, err := c.doRequest(ctx, req, true, includeUsage)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		_ = resp.Body.Close()
		return nil, mapRemoteHTTPStatus(resp.StatusCode)
	}
	if ct := strings.TrimSpace(resp.Header.Get("Content-Type")); ct != "" {
		mediaType, _, parseErr := mime.ParseMediaType(ct)
		if parseErr != nil || mediaType != "text/event-stream" {
			_ = resp.Body.Close()
			return nil, &UpstreamError{Kind: UpstreamErrProtocol, Message: "upstream streaming response is not text/event-stream"}
		}
	}

	return &OpenAICompatStream{
		ctx:           ctx,
		resp:          resp,
		reader:        bufio.NewReader(resp.Body),
		maxEventBytes: c.maxEventBytes,
	}, nil
}

// OpenAICompatStream 将远程 OpenAI 兼容 SSE 流串行解码为内部 inferencev1.GenerateChunk 流，
// 以便直接复用 Gateway B1 已验收的 SSE 状态机，避免维护重复的流式输出状态机。
//
// 协议与资源不变量：
//   - 严禁创建后台 goroutine 或无界缓冲；所有读取在 Recv() 内串行执行；
//   - 收到 finish_reason 后暂存 FinalChunk 并允许接收可选的尾 usage 帧，
//     仅在读到 data: [DONE] 后才输出唯一 FinalChunk 并在下一次 Recv() 返回 io.EOF；
//   - 缺失 [DONE] 即 EOF、缺失 finish_reason 即 [DONE]、重复 finish_reason、
//     finish_reason 后出现新 delta、流内 error 对象、畸形 JSON、非法 UTF-8 或单事件超限均立即关闭响应体并报错。
type OpenAICompatStream struct {
	ctx           context.Context
	resp          *http.Response
	reader        *bufio.Reader
	maxEventBytes int

	closeOnce    sync.Once
	finalSeen    bool
	pendingFinal *inferencev1.FinalChunk
	pendingUsage *inferencev1.Usage
	done         bool
	terminalErr  error
}

// Close 幂等关闭底层上游 HTTP 响应体，释放连接回连接池或断开阻塞流。
func (s *OpenAICompatStream) Close() error {
	var err error
	s.closeOnce.Do(func() {
		if s.resp != nil && s.resp.Body != nil {
			err = s.resp.Body.Close()
		}
	})
	return err
}

type openAIStreamChunk struct {
	Choices []openAIStreamChoice `json:"choices"`
	Usage   *openAIUsagePayload  `json:"usage"`
	Error   json.RawMessage      `json:"error"`
}

type openAIStreamChoice struct {
	Index        *int                 `json:"index"`
	Delta        *openAIStreamDelta   `json:"delta"`
	FinishReason openAIOptionalString `json:"finish_reason"`
}

type openAIStreamDelta struct {
	Role      openAIOptionalString    `json:"role"`
	Content   openAIOptionalString    `json:"content"`
	ToolCalls []openAIStreamToolDelta `json:"tool_calls"`
}

type openAIStreamToolDelta struct {
	Index    *int32                     `json:"index"`
	ID       string                     `json:"id"`
	Type     string                     `json:"type"`
	Function *openAIStreamToolFuncDelta `json:"function"`
}

type openAIStreamToolFuncDelta struct {
	Name      string               `json:"name"`
	Arguments openAIOptionalString `json:"arguments"`
}

// Recv 顺序读取并解析下一个 GenerateChunk，直至返回唯一 FinalChunk 后的 io.EOF 或首个错误。
func (s *OpenAICompatStream) Recv() (*inferencev1.GenerateChunk, error) {
	if s.terminalErr != nil {
		return nil, s.terminalErr
	}
	if s.done {
		return nil, io.EOF
	}

	fail := func(err error) (*inferencev1.GenerateChunk, error) {
		_ = s.Close()
		s.terminalErr = err
		return nil, err
	}

	for {
		// 读取前优先检查上下文：若调用方已取消或请求总超时已到期，即便 bufio.Reader 已在内存缓冲了
		// 后续 SSE 事件，也必须立即关闭上游响应体并停止解析，防止继续吐出过期帧或伪造成功终态。
		if s.ctx != nil {
			if ctxErr := s.ctx.Err(); ctxErr != nil {
				return fail(ctxErr)
			}
		}

		payload, eof, err := s.readNextSSEData()
		if err != nil {
			if ctxErr := isContextError(s.ctx, err); ctxErr != nil {
				return fail(ctxErr)
			}
			if errors.Is(err, errUpstreamEventTooLarge) {
				return fail(&UpstreamError{Kind: UpstreamErrProtocol, Message: "upstream sse event exceeded size limit"})
			}
			var ue *UpstreamError
			if errors.As(err, &ue) {
				return fail(ue)
			}
			return fail(&UpstreamError{Kind: UpstreamErrProtocol, Message: "upstream sse read failed"})
		}
		if eof {
			// 上游观察到取消后可能直接退出 Handler 并输出 HTTP/1.1 chunked 结束块产生干净 io.EOF；
			// 若此时请求上下文已超时或取消，优先归因为上下文错误，避免 Gateway 误映射为 502 upstream_protocol_error。
			if s.ctx != nil {
				if ctxErr := s.ctx.Err(); ctxErr != nil {
					return fail(ctxErr)
				}
			}
			return fail(&UpstreamError{Kind: UpstreamErrProtocol, Message: "upstream sse stream ended before [DONE]"})
		}

		// 读取完成后、解析或返回任何帧（含 [DONE]）前再次检查上下文：
		// 若 Read 期间上下文已取消或超时但底层恰好返回了完整事件，立即关闭响应体并停止输出过期帧。
		if s.ctx != nil {
			if ctxErr := s.ctx.Err(); ctxErr != nil {
				return fail(ctxErr)
			}
		}

		if bytes.Equal(bytes.TrimSpace(payload), []byte("[DONE]")) {
			_ = s.Close()
			if !s.finalSeen || s.pendingFinal == nil {
				return fail(&UpstreamError{Kind: UpstreamErrProtocol, Message: "upstream sse stream sent [DONE] without finish_reason"})
			}
			s.done = true
			return &inferencev1.GenerateChunk{
				Payload: &inferencev1.GenerateChunk_Final{Final: s.pendingFinal},
			}, nil
		}

		if !utf8.Valid(payload) || hasLoneJSONSurrogate(payload) {
			return fail(&UpstreamError{Kind: UpstreamErrProtocol, Message: "upstream sse chunk contains invalid utf-8 or lone surrogate"})
		}

		var chunk openAIStreamChunk
		if err := json.Unmarshal(payload, &chunk); err != nil {
			return fail(&UpstreamError{Kind: UpstreamErrProtocol, Message: "malformed json in upstream sse chunk"})
		}
		if hasNonNullJSON(chunk.Error) {
			return fail(&UpstreamError{Kind: UpstreamErrProtocol, Message: "upstream sse stream emitted error event"})
		}

		usage, err := convertRemoteUsage(chunk.Usage)
		if err != nil {
			return fail(err)
		}
		if usage != nil {
			if s.finalSeen && s.pendingFinal != nil {
				s.pendingFinal.Usage = usage
			} else {
				s.pendingUsage = usage
			}
		}

		if len(chunk.Choices) > 1 {
			return fail(&UpstreamError{Kind: UpstreamErrProtocol, Message: "upstream sse chunk returned multiple choices"})
		}
		if len(chunk.Choices) == 0 {
			if usage == nil {
				return fail(&UpstreamError{Kind: UpstreamErrProtocol, Message: "upstream sse chunk has neither choices nor usage"})
			}
			continue
		}

		choice := chunk.Choices[0]
		// v1 仅支持单候选（index=0）；允许单候选兼容后端省略 index，但显式非零或流中途切换候选必须拒绝。
		if choice.Index != nil && *choice.Index != 0 {
			return fail(&UpstreamError{Kind: UpstreamErrProtocol, Message: "upstream sse chunk returned unsupported non-zero choice index"})
		}

		hasFinishReason := choice.FinishReason.IsStr && strings.TrimSpace(choice.FinishReason.Value) != ""
		// 拒绝缺失 delta、缺失 finish_reason 且无 usage 的空 choice 对象（如 {"choices":[{"index":0}]}），
		// 避免吞掉异常上游帧。
		if choice.Delta == nil && !hasFinishReason && usage == nil {
			return fail(&UpstreamError{Kind: UpstreamErrProtocol, Message: "upstream sse choice missing delta, finish_reason, and usage"})
		}

		var deltaChunk *inferencev1.DeltaChunk
		if choice.Delta != nil {
			dc, dErr := convertRemoteStreamDelta(choice.Delta)
			if dErr != nil {
				return fail(dErr)
			}
			deltaChunk = dc
		}

		if deltaChunk != nil && s.finalSeen {
			return fail(&UpstreamError{Kind: UpstreamErrProtocol, Message: "upstream sse stream emitted delta after finish_reason"})
		}

		if hasFinishReason {
			if s.finalSeen {
				return fail(&UpstreamError{Kind: UpstreamErrProtocol, Message: "upstream sse stream emitted duplicate finish_reason"})
			}
			finalUsage := usage
			if finalUsage == nil {
				finalUsage = s.pendingUsage
			}
			s.pendingFinal = &inferencev1.FinalChunk{
				FinishReason: choice.FinishReason.Value,
				Usage:        finalUsage,
			}
			s.finalSeen = true
		}

		if deltaChunk != nil {
			return &inferencev1.GenerateChunk{
				Payload: &inferencev1.GenerateChunk_Delta{Delta: deltaChunk},
			}, nil
		}
		// 兼容策略说明（P2-01）：当上游发送合法 JSON 对象 delta: {}（无 content/role/tool_calls，
		// 也无 finish_reason/usage，常见于 Azure 内容过滤预热帧、提供方心跳或 v1 未透传的扩展字段帧）时，
		// 作为无操作帧跳过且绝不发射虚假 DeltaChunk：
		//   - 不会提前触发 Gateway 提交 HTTP 200；
		//   - 不会置位 finalSeen，若整条流仅含空 delta 随后 [DONE] 或 EOF，仍会严格报 UpstreamErrProtocol；
		//   - 同时缺失/null delta 且无 finish_reason/usage 的异常 choice 已在上方拒绝。
	}
}

// readNextSSEData 按 WHATWG SSE 规范读取下一个由空行分隔的完整事件，返回拼接后的 data 载荷。
//
// 严格事件边界与有界内存保证：
//   - 仅当遇到明确空行（\n\n 或 \r\n\r\n）时才派发事件；若在已累积 data 或 event:error 后直接遇到 io.EOF，
//     视为上游截断/未完成事件，立即报错绝不伪造成功（防止无空行结束的 data:[DONE] 或截断事件被放行）；
//   - 使用单一 bytes.Buffer 累加 data 内容，并按原始行字节总数（含大量极短 "data:\n" 与注释行）施加
//     maxEventBytes 硬上限，避免大量短 data 行引发切片头内存放大。
func (s *OpenAICompatStream) readNextSSEData() (payload []byte, eof bool, err error) {
	var (
		dataBuf       bytes.Buffer
		hasData       bool
		eventRawBytes int
		eventError    bool
	)

	for {
		rawLine, readErr := readBoundedLine(s.reader, s.maxEventBytes)
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				if hasData || eventError {
					return nil, false, &UpstreamError{Kind: UpstreamErrProtocol, Message: "upstream sse stream ended mid-event before terminating blank line"}
				}
				return nil, true, nil
			}
			return nil, false, readErr
		}

		line := bytes.TrimSuffix(rawLine, []byte("\n"))
		line = bytes.TrimSuffix(line, []byte("\r"))

		if len(line) == 0 {
			if eventError {
				return nil, false, &UpstreamError{Kind: UpstreamErrProtocol, Message: "upstream sse emitted error event"}
			}
			if hasData {
				return dataBuf.Bytes(), false, nil
			}
			eventRawBytes = 0
			continue
		}

		eventRawBytes += len(rawLine)
		if eventRawBytes > s.maxEventBytes {
			return nil, false, errUpstreamEventTooLarge
		}

		if line[0] == ':' {
			// SSE 注释/心跳行，按规范忽略内容但计入当前事件原始字节上限。
			continue
		}

		colon := bytes.IndexByte(line, ':')
		if colon <= 0 {
			return nil, false, &UpstreamError{Kind: UpstreamErrProtocol, Message: "malformed sse line from upstream"}
		}
		field := string(line[:colon])
		value := line[colon+1:]
		if len(value) > 0 && value[0] == ' ' {
			value = value[1:]
		}

		switch field {
		case "data":
			if hasData {
				dataBuf.WriteByte('\n')
			}
			dataBuf.Write(value)
			hasData = true
		case "event":
			if strings.EqualFold(strings.TrimSpace(string(value)), "error") {
				eventError = true
			}
		case "id", "retry":
			// 可选 SSE 元数据字段，按规范忽略。
		}
	}
}

func (c *OpenAICompatClient) doRequest(ctx context.Context, req *inferencev1.GenerateRequest, stream, includeUsage bool) (*http.Response, error) {
	payload := buildOpenAIRequestPayload(req, stream, includeUsage)
	bodyBytes, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("marshal remote request: %w", err)
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, bytes.NewReader(bodyBytes))
	if err != nil {
		return nil, fmt.Errorf("create remote http request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Authorization", "Bearer "+c.apiKey)
	if stream {
		httpReq.Header.Set("Accept", "text/event-stream")
	} else {
		httpReq.Header.Set("Accept", "application/json")
	}

	resp, err := c.client.Do(httpReq)
	if err != nil {
		if ctxErr := isContextError(ctx, err); ctxErr != nil {
			return nil, ctxErr
		}
		return nil, &UpstreamError{Kind: UpstreamErrUnavailable, Message: "remote upstream request failed"}
	}
	return resp, nil
}

func buildOpenAIRequestPayload(req *inferencev1.GenerateRequest, stream, includeUsage bool) openAIChatRequest {
	msgs := make([]openAIReqMessage, 0, len(req.Messages))
	for _, m := range req.Messages {
		om := openAIReqMessage{
			Role:       m.Role,
			ToolCallID: m.ToolCallId,
		}
		if m.Content != nil {
			v := *m.Content
			om.Content = &v
		}
		if len(m.ToolCalls) > 0 {
			om.ToolCalls = make([]openAIToolCallIO, 0, len(m.ToolCalls))
			for _, tc := range m.ToolCalls {
				args := tc.GetFunction().GetArgumentsJson()
				om.ToolCalls = append(om.ToolCalls, openAIToolCallIO{
					ID:   tc.Id,
					Type: tc.Type,
					Function: &openAIFuncCallIO{
						Name:      tc.GetFunction().GetName(),
						Arguments: &args,
					},
				})
			}
		}
		msgs = append(msgs, om)
	}

	var tools []openAIReqTool
	if len(req.Tools) > 0 {
		tools = make([]openAIReqTool, 0, len(req.Tools))
		for _, t := range req.Tools {
			rt := openAIReqTool{
				Type: t.Type,
				Function: openAIReqFuncDefIO{
					Name:        t.GetFunction().GetName(),
					Description: t.GetFunction().GetDescription(),
				},
			}
			if params := strings.TrimSpace(t.GetFunction().GetParametersJson()); params != "" {
				rt.Function.Parameters = json.RawMessage(params)
			}
			tools = append(tools, rt)
		}
	}

	out := openAIChatRequest{
		Model:     req.Model,
		Messages:  msgs,
		Tools:     tools,
		MaxTokens: req.MaxTokens,
		Stream:    stream,
	}
	if stream && includeUsage {
		out.StreamOptions = &openAIStreamOptions{IncludeUsage: true}
	}
	return out
}

func mapRemoteHTTPStatus(code int) error {
	switch {
	case code == http.StatusBadRequest || code == http.StatusUnprocessableEntity:
		return &UpstreamError{Kind: UpstreamErrInvalidRequest, StatusCode: code, Message: "upstream rejected request parameters"}
	case code == http.StatusUnauthorized || code == http.StatusForbidden:
		return &UpstreamError{Kind: UpstreamErrAuth, StatusCode: code, Message: "upstream authentication or authorization failed"}
	case code == http.StatusNotFound:
		return &UpstreamError{Kind: UpstreamErrModelNotFound, StatusCode: code, Message: "upstream model not found"}
	case code == http.StatusTooManyRequests:
		return &UpstreamError{Kind: UpstreamErrRateLimited, StatusCode: code, Message: "upstream rate limit reached"}
	case code == http.StatusRequestTimeout || code == http.StatusGatewayTimeout:
		return &UpstreamError{Kind: UpstreamErrTimeout, StatusCode: code, Message: "upstream request timed out"}
	case code == http.StatusServiceUnavailable:
		return &UpstreamError{Kind: UpstreamErrUnavailable, StatusCode: code, Message: "upstream service unavailable"}
	case code >= 300 && code < 400:
		return &UpstreamError{Kind: UpstreamErrProtocol, StatusCode: code, Message: "upstream redirect blocked"}
	default:
		return &UpstreamError{Kind: UpstreamErrProtocol, StatusCode: code, Message: "upstream returned error status"}
	}
}

func convertRemoteToolCalls(calls []openAIToolCallIO) ([]*inferencev1.ToolCall, error) {
	if len(calls) == 0 {
		return nil, nil
	}
	out := make([]*inferencev1.ToolCall, 0, len(calls))
	for _, tc := range calls {
		if tc.ID == "" || tc.Type != "function" || tc.Function == nil || tc.Function.Name == "" || tc.Function.Arguments == nil {
			return nil, &UpstreamError{Kind: UpstreamErrProtocol, Message: "upstream response contains malformed tool_call"}
		}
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

func convertRemoteStreamDelta(delta *openAIStreamDelta) (*inferencev1.DeltaChunk, error) {
	out := &inferencev1.DeltaChunk{}
	if delta.Role.IsStr && delta.Role.Value != "" {
		if delta.Role.Value != "assistant" {
			return nil, &UpstreamError{Kind: UpstreamErrProtocol, Message: "upstream sse returned non-assistant delta role"}
		}
		out.Role = proto.String(delta.Role.Value)
	}
	if delta.Content.IsStr {
		out.Content = proto.String(delta.Content.Value)
	}
	if len(delta.ToolCalls) > 0 {
		out.ToolCalls = make([]*inferencev1.ToolCallDelta, 0, len(delta.ToolCalls))
		for _, tc := range delta.ToolCalls {
			// 严禁使用本事件内的数组下标代替跨事件的 tool_calls[].index：
			// 当流式事件仅携带 index=1 的后续分片却缺失 index 时，回退为数组下标 0 会把参数错误拼接到第 0 个工具调用。
			if tc.Index == nil || *tc.Index < 0 {
				return nil, &UpstreamError{Kind: UpstreamErrProtocol, Message: "upstream sse tool_call delta missing valid non-negative index"}
			}
			if tc.Type != "" && tc.Type != "function" {
				return nil, &UpstreamError{Kind: UpstreamErrProtocol, Message: "upstream sse returned unsupported tool_call type"}
			}
			var fnName, fnArgs string
			if tc.Function != nil {
				fnName = tc.Function.Name
				if tc.Function.Arguments.IsStr {
					fnArgs = tc.Function.Arguments.Value
				}
			}
			if tc.ID == "" && tc.Type == "" && fnName == "" && fnArgs == "" {
				continue
			}
			out.ToolCalls = append(out.ToolCalls, &inferencev1.ToolCallDelta{
				Index:          *tc.Index,
				Id:             tc.ID,
				Type:           tc.Type,
				FunctionName:   fnName,
				ArgumentsDelta: fnArgs,
			})
		}
	}
	if out.Role == nil && out.Content == nil && len(out.ToolCalls) == 0 {
		return nil, nil
	}
	return out, nil
}

func convertRemoteUsage(u *openAIUsagePayload) (*inferencev1.Usage, error) {
	if u == nil {
		return nil, nil
	}
	if u.PromptTokens == nil && u.CompletionTokens == nil && u.TotalTokens == nil {
		return nil, nil
	}
	out := &inferencev1.Usage{}
	if u.PromptTokens != nil {
		if *u.PromptTokens < 0 {
			return nil, &UpstreamError{Kind: UpstreamErrProtocol, Message: "upstream returned negative prompt_tokens"}
		}
		v := *u.PromptTokens
		out.PromptTokens = &v
	}
	if u.CompletionTokens != nil {
		if *u.CompletionTokens < 0 {
			return nil, &UpstreamError{Kind: UpstreamErrProtocol, Message: "upstream returned negative completion_tokens"}
		}
		v := *u.CompletionTokens
		out.CompletionTokens = &v
	}
	if u.TotalTokens != nil {
		if *u.TotalTokens < 0 {
			return nil, &UpstreamError{Kind: UpstreamErrProtocol, Message: "upstream returned negative total_tokens"}
		}
		v := *u.TotalTokens
		out.TotalTokens = &v
	}
	return out, nil
}

func hasNonNullJSON(raw json.RawMessage) bool {
	trimmed := bytes.TrimSpace(raw)
	return len(trimmed) > 0 && !bytes.Equal(trimmed, []byte("null"))
}
