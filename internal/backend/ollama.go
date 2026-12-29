package backend

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strings"
	"unicode/utf8"

	inferencev1 "github.com/Li-PengSheng/InferGate/gen/inference/v1"
	"github.com/Li-PengSheng/InferGate/internal/worker"
	"google.golang.org/protobuf/proto"
)

var (
	_ worker.UnaryExecutor    = (*OllamaExecutor)(nil)
	_ worker.StreamExecutor   = (*OllamaExecutor)(nil)
	_ worker.RequestValidator = (*OllamaExecutor)(nil)
	_ io.Closer               = (*OllamaExecutor)(nil)
)

// OllamaOption 配置 OllamaExecutor 的可选工程参数（主要用于测试自定义边界）。
type OllamaOption func(*OllamaExecutor)

// WithOllamaMaxResponseBytes 覆盖非流式 Ollama 响应体字节上限（主要用于单元测试）。
func WithOllamaMaxResponseBytes(limit int64) OllamaOption {
	return func(e *OllamaExecutor) {
		if limit > 0 {
			e.maxResponseBytes = limit
		}
	}
}

// WithOllamaMaxEventBytes 覆盖流式 Ollama NDJSON 单行字节上限（主要用于单元测试）。
func WithOllamaMaxEventBytes(limit int) OllamaOption {
	return func(e *OllamaExecutor) {
		if limit > 0 {
			e.maxEventBytes = limit
		}
	}
}

// WithOllamaNumThread 配置可选的 Ollama CPU 推理线程数（options.num_thread，单位：线程数）。
// 传入 0 表示未配置并在请求 JSON 中省略该字段；负数将在 NewOllamaExecutor 中被拒绝。
func WithOllamaNumThread(numThread int) OllamaOption {
	return func(e *OllamaExecutor) {
		e.numThread = numThread
	}
}

// OllamaExecutor 实现基于 Ollama 本地 HTTP API（POST /api/chat）的 Unary 与流式执行器。
//
// 边界与资源所有权：
//   - 复用内部唯一 *http.Client 与 *http.Transport，不做每请求建池，也不做业务自动重试；
//   - 停机时由调用方（cmd/worker）调用 Close() 关闭空闲连接；
//   - 单次推理请求严格从传入的 RPC ctx 派生 HTTP 请求并 defer resp.Body.Close()，
//     确保客户端断开、超时或强停时立即中止上游 HTTP 并回收响应体；
//   - 不支持的模型能力（如 tools、assistant.tool_calls、tool 角色消息与缺失 content）
//     在 Validate 阶段即于准入前明确拒绝（worker.ErrInvalidRequest），绝不静默丢弃字段。
type OllamaExecutor struct {
	endpoint         string
	client           *http.Client
	transport        *http.Transport
	maxResponseBytes int64
	maxEventBytes    int
	numThread        int
}

// NewOllamaExecutor 创建面向指定 baseURL（如 "http://127.0.0.1:11434"）的 OllamaExecutor。
func NewOllamaExecutor(baseURL string, opts ...OllamaOption) (*OllamaExecutor, error) {
	trimmed := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if trimmed == "" || (!strings.HasPrefix(trimmed, "http://") && !strings.HasPrefix(trimmed, "https://")) {
		return nil, fmt.Errorf("invalid ollama base url")
	}
	client, transport := newSharedHTTPClient(16)
	e := &OllamaExecutor{
		endpoint:         trimmed + "/api/chat",
		client:           client,
		transport:        transport,
		maxResponseBytes: DefaultMaxUpstreamResponseBytes,
		maxEventBytes:    DefaultMaxUpstreamEventBytes,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(e)
		}
	}
	if e.numThread < 0 {
		transport.CloseIdleConnections()
		return nil, fmt.Errorf("ollama num_thread must be non-negative, got %d", e.numThread)
	}
	return e, nil
}

// Close 关闭底层 HTTP Transport 持有的空闲连接，应在 Worker 排空退出后调用。
func (e *OllamaExecutor) Close() error {
	if e.transport != nil {
		e.transport.CloseIdleConnections()
	}
	return nil
}

// Validate 在申请本地并发名额之前执行 Ollama 执行器能力边界校验。
//
// B2 Ollama 执行器专注于本地聊天文本生成与文本流，明确拒绝 tools、tool_calls、tool 消息及
// 无文本 content 的消息，避免静默丢弃请求字段造成语义失真或在满载时误报过载。
func (e *OllamaExecutor) Validate(req *inferencev1.GenerateRequest) error {
	if req == nil {
		return fmt.Errorf("%w: request must not be nil", worker.ErrInvalidRequest)
	}
	if strings.TrimSpace(req.Model) == "" {
		return fmt.Errorf("%w: model must not be empty", worker.ErrInvalidRequest)
	}
	if req.MaxTokens <= 0 {
		return fmt.Errorf("%w: max_tokens must be positive", worker.ErrInvalidRequest)
	}
	if len(req.Messages) == 0 {
		return fmt.Errorf("%w: messages must not be empty", worker.ErrInvalidRequest)
	}
	if len(req.Tools) > 0 {
		return fmt.Errorf("%w: ollama backend does not support tools", worker.ErrInvalidRequest)
	}
	for i, msg := range req.Messages {
		if msg == nil {
			return fmt.Errorf("%w: messages[%d] must not be nil", worker.ErrInvalidRequest, i)
		}
		if msg.Role == "tool" || msg.ToolCallId != "" || len(msg.ToolCalls) > 0 {
			return fmt.Errorf("%w: ollama backend does not support tool messages or tool calls", worker.ErrInvalidRequest)
		}
		switch msg.Role {
		case "system", "user", "assistant":
		default:
			return fmt.Errorf("%w: unsupported message role %q", worker.ErrInvalidRequest, msg.Role)
		}
		if msg.Content == nil {
			return fmt.Errorf("%w: messages[%d].content is required for ollama backend", worker.ErrInvalidRequest, i)
		}
	}
	return nil
}

type ollamaChatRequest struct {
	Model    string              `json:"model"`
	Messages []ollamaChatMessage `json:"messages"`
	Stream   bool                `json:"stream"`
	Options  ollamaChatOptions   `json:"options"`
}

type ollamaChatMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type ollamaChatOptions struct {
	NumPredict int32 `json:"num_predict"`
	// NumThread 为可选 CPU 推理线程数；为 0（未配置）时通过 omitempty 省略，保持 Ollama 默认线程策略。
	NumThread int `json:"num_thread,omitempty"`
}

type ollamaChatResponse struct {
	Model           string                `json:"model"`
	Message         *ollamaRespMessageDTO `json:"message"`
	Done            *bool                 `json:"done"`
	DoneReason      string                `json:"done_reason"`
	PromptEvalCount *int64                `json:"prompt_eval_count"`
	EvalCount       *int64                `json:"eval_count"`
	Error           string                `json:"error"`
}

type ollamaRespMessageDTO struct {
	Role    string  `json:"role"`
	Content *string `json:"content"`
}

// Generate 调用 Ollama POST /api/chat（stream=false）完成单次非流式推理。
func (e *OllamaExecutor) Generate(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
	if err := e.Validate(req); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	resp, err := e.doChatRequest(ctx, req, false)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, mapOllamaHTTPStatus(resp.StatusCode)
	}

	rawBody, err := readBoundedBody(resp.Body, e.maxResponseBytes)
	if err != nil {
		if ctxErr := isContextError(ctx, err); ctxErr != nil {
			return nil, ctxErr
		}
		if errors.Is(err, errUpstreamResponseTooLarge) {
			return nil, fmt.Errorf("%w: ollama response exceeded limit", worker.ErrUpstreamProtocol)
		}
		return nil, fmt.Errorf("%w: read ollama response failed", worker.ErrUpstreamProtocol)
	}
	if !utf8.Valid(rawBody) || hasLoneJSONSurrogate(rawBody) {
		return nil, fmt.Errorf("%w: ollama response contains invalid utf-8 or lone surrogate", worker.ErrUpstreamProtocol)
	}

	var parsed ollamaChatResponse
	if err := json.Unmarshal(rawBody, &parsed); err != nil {
		return nil, fmt.Errorf("%w: decode ollama json failed", worker.ErrUpstreamProtocol)
	}
	if parsed.Error != "" {
		return nil, fmt.Errorf("%w: ollama returned error payload", worker.ErrUpstreamProtocol)
	}
	if parsed.Done == nil || !*parsed.Done {
		return nil, fmt.Errorf("%w: ollama unary response did not complete (done must be true)", worker.ErrUpstreamProtocol)
	}
	if parsed.Message == nil || parsed.Message.Role != "assistant" || parsed.Message.Content == nil {
		return nil, fmt.Errorf("%w: ollama unary response missing valid assistant content", worker.ErrUpstreamProtocol)
	}

	usage, err := buildOllamaUsage(parsed.PromptEvalCount, parsed.EvalCount)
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
			Role:    "assistant",
			Content: proto.String(*parsed.Message.Content),
		},
		FinishReason: normalizeOllamaDoneReason(parsed.DoneReason),
		Usage:        usage,
	}, nil
}

// GenerateStream 调用 Ollama POST /api/chat（stream=true）按 NDJSON 逐行串行解析并推送增量与终帧。
//
// 串行与异常边界：
//   - HTTP 状态校验在任何 emit 之前完成，保证首帧前故障在 Gateway 侧仍可映射为非 200 JSON；
//   - 单行读取严格受 maxEventBytes 限制，禁止无界缓冲；
//   - 仅当读取到 done=true 且后续到达正常 io.EOF 后才发送唯一 FinalChunk；
//   - 若中途遇到 Ollama {"error":...}、畸形 JSON、非法 UTF-8、未达 done=true 即 EOF、
//     done=true 后仍出现多余非空行或 emit 失败，立即停止读取并由 defer 关闭响应体。
func (e *OllamaExecutor) GenerateStream(ctx context.Context, req *inferencev1.GenerateRequest, emit worker.StreamEmitter) error {
	if emit == nil {
		return errors.New("stream emitter must not be nil")
	}
	if err := e.Validate(req); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	resp, err := e.doChatRequest(ctx, req, true)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return mapOllamaHTTPStatus(resp.StatusCode)
	}

	reader := bufio.NewReader(resp.Body)
	var (
		roleSent     bool
		doneSeen     bool
		pendingFinal *inferencev1.FinalChunk
	)

	for {
		// 每轮读取前先检查上下文：若单次 TCP 分包已向 bufio.Reader 预读多行 NDJSON，
		// 在取消或超时后必须立即停止继续解析并退出，由 defer 关闭响应体。
		if err := ctx.Err(); err != nil {
			return err
		}

		line, readErr := readBoundedLine(reader, e.maxEventBytes)
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				break
			}
			if ctxErr := isContextError(ctx, readErr); ctxErr != nil {
				return ctxErr
			}
			if errors.Is(readErr, errUpstreamEventTooLarge) {
				return fmt.Errorf("%w: ollama stream line exceeded limit", worker.ErrUpstreamProtocol)
			}
			return fmt.Errorf("%w: read ollama stream failed", worker.ErrUpstreamProtocol)
		}

		// 读取完成后、解析并 emit 之前再次检查上下文：
		// 若 Read 期间上下文已取消或超时但底层仍返回完整 NDJSON 行，立即退出避免输出过期帧。
		if err := ctx.Err(); err != nil {
			return err
		}

		trimmed := bytes.TrimSpace(line)
		if len(trimmed) == 0 {
			continue
		}
		if doneSeen {
			return fmt.Errorf("%w: ollama emitted trailing payload after done=true", worker.ErrUpstreamProtocol)
		}
		if !utf8.Valid(trimmed) || hasLoneJSONSurrogate(trimmed) {
			return fmt.Errorf("%w: ollama stream chunk contains invalid utf-8 or lone surrogate", worker.ErrUpstreamProtocol)
		}

		var chunk ollamaChatResponse
		if err := json.Unmarshal(trimmed, &chunk); err != nil {
			return fmt.Errorf("%w: decode ollama stream chunk failed", worker.ErrUpstreamProtocol)
		}
		if chunk.Error != "" {
			return fmt.Errorf("%w: ollama stream returned error payload", worker.ErrUpstreamProtocol)
		}
		// Ollama /api/chat 的每条合法 NDJSON 事件必须显式携带布尔字段 done；
		// 严禁把缺失 done 的空对象 {} 或不完整帧误当成 done=false 并自动补齐 assistant 角色帧。
		if chunk.Done == nil {
			return fmt.Errorf("%w: ollama stream chunk missing required done field", worker.ErrUpstreamProtocol)
		}

		if !*chunk.Done {
			// 非终态事件（done=false）必须显式携带 assistant message 及字符串 content（允许合法空串 ""）。
			if chunk.Message == nil || chunk.Message.Role != "assistant" || chunk.Message.Content == nil {
				return fmt.Errorf("%w: ollama non-final stream chunk missing valid assistant message", worker.ErrUpstreamProtocol)
			}
			delta := &inferencev1.DeltaChunk{
				Content: proto.String(*chunk.Message.Content),
			}
			if !roleSent {
				delta.Role = proto.String("assistant")
			}
			if err := emit(&inferencev1.GenerateChunk{
				Payload: &inferencev1.GenerateChunk_Delta{Delta: delta},
			}); err != nil {
				return err
			}
			roleSent = true
			continue
		}

		// 终态事件（done=true）：先完成角色、内容存在性与 usage（含负数与 int64 溢出）全部校验，
		// 全部合法后再按需 emit 文本增量并暂存 FinalChunk：
		//   - 避免含非法 usage 的单帧终帧提前发出 delta，导致首帧前 502 错误退化为已提交 200 后的 SSE 错误；
		//   - 避免已有增量后的非法终帧提前发出其携带的尾文本；
		//   - 终帧空串 content="" 在已有增量时无需重复发空 delta，在单帧流时保留显式空串语义。
		var finalDelta *inferencev1.DeltaChunk
		if chunk.Message != nil {
			if chunk.Message.Role != "assistant" {
				return fmt.Errorf("%w: ollama final stream chunk has invalid message role", worker.ErrUpstreamProtocol)
			}
			if chunk.Message.Content != nil && (*chunk.Message.Content != "" || !roleSent) {
				finalDelta = &inferencev1.DeltaChunk{
					Content: proto.String(*chunk.Message.Content),
				}
				if !roleSent {
					finalDelta.Role = proto.String("assistant")
				}
			}
		}
		if !roleSent && finalDelta == nil {
			return fmt.Errorf("%w: ollama stream finished without assistant content", worker.ErrUpstreamProtocol)
		}

		usage, err := buildOllamaUsage(chunk.PromptEvalCount, chunk.EvalCount)
		if err != nil {
			return err
		}

		if finalDelta != nil {
			if err := emit(&inferencev1.GenerateChunk{
				Payload: &inferencev1.GenerateChunk_Delta{Delta: finalDelta},
			}); err != nil {
				return err
			}
			roleSent = true
		}
		pendingFinal = &inferencev1.FinalChunk{
			FinishReason: normalizeOllamaDoneReason(chunk.DoneReason),
			Usage:        usage,
		}
		doneSeen = true
	}

	if err := ctx.Err(); err != nil {
		return err
	}
	if !doneSeen || pendingFinal == nil {
		return fmt.Errorf("%w: ollama stream ended before done=true", worker.ErrUpstreamProtocol)
	}

	return emit(&inferencev1.GenerateChunk{
		Payload: &inferencev1.GenerateChunk_Final{Final: pendingFinal},
	})
}

func (e *OllamaExecutor) doChatRequest(ctx context.Context, req *inferencev1.GenerateRequest, stream bool) (*http.Response, error) {
	payload := ollamaChatRequest{
		Model:    req.Model,
		Messages: make([]ollamaChatMessage, 0, len(req.Messages)),
		Stream:   stream,
		Options: ollamaChatOptions{
			NumPredict: req.MaxTokens,
			NumThread:  e.numThread,
		},
	}
	for _, msg := range req.Messages {
		payload.Messages = append(payload.Messages, ollamaChatMessage{
			Role:    msg.Role,
			Content: *msg.Content,
		})
	}

	bodyBytes, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("marshal ollama request: %w", err)
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, e.endpoint, bytes.NewReader(bodyBytes))
	if err != nil {
		return nil, fmt.Errorf("create ollama http request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")

	resp, err := e.client.Do(httpReq)
	if err != nil {
		if ctxErr := isContextError(ctx, err); ctxErr != nil {
			return nil, ctxErr
		}
		return nil, fmt.Errorf("%w: ollama request failed", worker.ErrUpstreamUnavailable)
	}
	return resp, nil
}

func mapOllamaHTTPStatus(code int) error {
	switch {
	case code >= 300 && code < 400:
		return fmt.Errorf("%w: ollama redirect blocked (status %d)", worker.ErrUpstreamProtocol, code)
	case code == http.StatusBadRequest:
		return fmt.Errorf("%w: ollama rejected request (status 400)", worker.ErrInvalidRequest)
	case code == http.StatusNotFound:
		return fmt.Errorf("%w: ollama model not found (status 404)", worker.ErrModelNotFound)
	case code == http.StatusTooManyRequests || code >= 500:
		return fmt.Errorf("%w: ollama unavailable (status %d)", worker.ErrUpstreamUnavailable, code)
	default:
		return fmt.Errorf("%w: ollama unexpected status %d", worker.ErrUpstreamProtocol, code)
	}
}

func normalizeOllamaDoneReason(reason string) string {
	trimmed := strings.TrimSpace(reason)
	if trimmed == "" {
		return "stop"
	}
	return trimmed
}

// buildOllamaUsage 将 Ollama 可选的 prompt_eval_count / eval_count 转换为 proto3 optional Usage。
// 严格区分“缺失（nil）”与“显式零值（0）”，且仅当两者同时存在时计算 total_tokens，不伪造未报告计数。
func buildOllamaUsage(promptEval, evalCount *int64) (*inferencev1.Usage, error) {
	if promptEval == nil && evalCount == nil {
		return nil, nil
	}
	usage := &inferencev1.Usage{}
	if promptEval != nil {
		if *promptEval < 0 {
			return nil, fmt.Errorf("%w: negative prompt_eval_count", worker.ErrUpstreamProtocol)
		}
		v := *promptEval
		usage.PromptTokens = &v
	}
	if evalCount != nil {
		if *evalCount < 0 {
			return nil, fmt.Errorf("%w: negative eval_count", worker.ErrUpstreamProtocol)
		}
		v := *evalCount
		usage.CompletionTokens = &v
	}
	if promptEval != nil && evalCount != nil {
		if *promptEval > math.MaxInt64-*evalCount {
			return nil, fmt.Errorf("%w: ollama usage total_tokens overflow", worker.ErrUpstreamProtocol)
		}
		total := *promptEval + *evalCount
		usage.TotalTokens = &total
	}
	return usage, nil
}
