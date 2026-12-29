package gateway

import (
	"bytes"
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	inferencev1 "github.com/Li-PengSheng/InferGate/gen/inference/v1"
)

func testPoolConfig() StaticPoolConfig {
	return StaticPoolConfig{
		ModelAlias:       "mock-chat",
		UpstreamModel:    "mock",
		DefaultMaxTokens: 512,
		MaxOutputTokens:  4096,
	}
}

func strPtr(s string) *string { return &s }
func int64Ptr(v int64) *int64 { return &v }

func TestParseAndToGenerateRequestMaxTokens(t *testing.T) {
	pool := testPoolConfig()

	t.Run("省略 max_tokens 使用池默认值", func(t *testing.T) {
		body := `{"model":"mock-chat","messages":[{"role":"user","content":"hello"}]}`
		req, apiErr := DecodeAndConvertRequest(strings.NewReader(body), "req-1", pool)
		if apiErr != nil {
			t.Fatalf("unexpected error: %+v", apiErr)
		}
		if req.GetMaxTokens() != 512 {
			t.Fatalf("MaxTokens = %d, want 512", req.GetMaxTokens())
		}
		if req.GetModel() != "mock" {
			t.Fatalf("Model = %q, want upstream model %q", req.GetModel(), "mock")
		}
		if req.GetRequestId() != "req-1" {
			t.Fatalf("RequestId = %q, want %q", req.GetRequestId(), "req-1")
		}
	})

	t.Run("显式合法 max_tokens 覆盖默认值", func(t *testing.T) {
		body := `{"model":"mock-chat","messages":[{"role":"user","content":"hello"}],"max_tokens":1024}`
		req, apiErr := DecodeAndConvertRequest(strings.NewReader(body), "req-2", pool)
		if apiErr != nil {
			t.Fatalf("unexpected error: %+v", apiErr)
		}
		if req.GetMaxTokens() != 1024 {
			t.Fatalf("MaxTokens = %d, want 1024", req.GetMaxTokens())
		}
	})

	t.Run("显式等于池上限合法", func(t *testing.T) {
		body := `{"model":"mock-chat","messages":[{"role":"user","content":"hello"}],"max_tokens":4096}`
		req, apiErr := DecodeAndConvertRequest(strings.NewReader(body), "req-3", pool)
		if apiErr != nil {
			t.Fatalf("unexpected error: %+v", apiErr)
		}
		if req.GetMaxTokens() != 4096 {
			t.Fatalf("MaxTokens = %d, want 4096", req.GetMaxTokens())
		}
	})

	invalidCases := []struct {
		name string
		raw  string
	}{
		{"显式 null", `{"model":"mock-chat","messages":[{"role":"user","content":"hi"}],"max_tokens":null}`},
		{"显式 0", `{"model":"mock-chat","messages":[{"role":"user","content":"hi"}],"max_tokens":0}`},
		{"负数", `{"model":"mock-chat","messages":[{"role":"user","content":"hi"}],"max_tokens":-10}`},
		{"小数", `{"model":"mock-chat","messages":[{"role":"user","content":"hi"}],"max_tokens":12.5}`},
		{"整数形式小数", `{"model":"mock-chat","messages":[{"role":"user","content":"hi"}],"max_tokens":12.0}`},
		{"科学计数法", `{"model":"mock-chat","messages":[{"role":"user","content":"hi"}],"max_tokens":1e2}`},
		{"数字字符串", `{"model":"mock-chat","messages":[{"role":"user","content":"hi"}],"max_tokens":"128"}`},
		{"布尔值", `{"model":"mock-chat","messages":[{"role":"user","content":"hi"}],"max_tokens":true}`},
		{"超过池上限", `{"model":"mock-chat","messages":[{"role":"user","content":"hi"}],"max_tokens":4097}`},
		{"超过 int32 上限", `{"model":"mock-chat","messages":[{"role":"user","content":"hi"}],"max_tokens":2147483648}`},
	}

	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			highCapPool := pool
			if tc.name == "超过 int32 上限" {
				highCapPool.MaxOutputTokens = math.MaxInt32
			}
			_, apiErr := DecodeAndConvertRequest(strings.NewReader(tc.raw), "req-err", highCapPool)
			if apiErr == nil {
				t.Fatalf("expected 400 error for %s, got nil", tc.name)
			}
			if apiErr.Status != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400 (err=%+v)", apiErr.Status, apiErr)
			}
		})
	}
}

func TestDecodeAndConvertRequestValidation(t *testing.T) {
	pool := testPoolConfig()

	tests := []struct {
		name       string
		body       string
		wantStatus int
	}{
		{
			name:       "空请求体",
			body:       "",
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "仅空白请求体",
			body:       "   \n\t  ",
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "非法 JSON",
			body:       `{"model":`,
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "顶层 JSON null",
			body:       `null`,
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "合法 JSON 后出现第二个 JSON 值",
			body:       `{"model":"mock-chat","messages":[{"role":"user","content":"hi"}]}{"extra":1}`,
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "未支持的顶层参数",
			body:       `{"model":"mock-chat","messages":[{"role":"user","content":"hi"}],"temperature":0.7}`,
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "stream 显式 null 返回 400",
			body:       `{"model":"mock-chat","messages":[{"role":"user","content":"hi"}],"stream":null}`,
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "非流式请求携带 stream_options 返回 400",
			body:       `{"model":"mock-chat","messages":[{"role":"user","content":"hi"}],"stream":false,"stream_options":{"include_usage":true}}`,
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "stream_options.include_usage 显式 null 返回 400",
			body:       `{"model":"mock-chat","messages":[{"role":"user","content":"hi"}],"stream":true,"stream_options":{"include_usage":null}}`,
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "缺失 model",
			body:       `{"messages":[{"role":"user","content":"hi"}]}`,
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "未知模型别名返回 404",
			body:       `{"model":"unknown-model","messages":[{"role":"user","content":"hi"}]}`,
			wantStatus: http.StatusNotFound,
		},
		{
			name:       "直接使用上游内部模型名而非别名返回 404",
			body:       `{"model":"mock","messages":[{"role":"user","content":"hi"}]}`,
			wantStatus: http.StatusNotFound,
		},
		{
			name:       "空 messages",
			body:       `{"model":"mock-chat","messages":[]}`,
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "缺失 messages",
			body:       `{"model":"mock-chat"}`,
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "非法消息角色",
			body:       `{"model":"mock-chat","messages":[{"role":"developer","content":"hi"}]}`,
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "不支持的多模态内容数组",
			body:       `{"model":"mock-chat","messages":[{"role":"user","content":[{"type":"text","text":"hi"}]}]}`,
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "user 消息 content 为 null",
			body:       `{"model":"mock-chat","messages":[{"role":"user","content":null}]}`,
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "tool 消息缺少 tool_call_id",
			body:       `{"model":"mock-chat","messages":[{"role":"tool","content":"ok"}]}`,
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "tool_calls arguments 不是字符串而是对象",
			body:       `{"model":"mock-chat","messages":[{"role":"assistant","content":null,"tool_calls":[{"id":"c1","type":"function","function":{"name":"get_pod","arguments":{"ns":"default"}}}]}]}`,
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "不支持非 function 工具类型",
			body:       `{"model":"mock-chat","messages":[{"role":"user","content":"hi"}],"tools":[{"type":"code_interpreter","function":{"name":"run"}}]}`,
			wantStatus: http.StatusBadRequest,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, apiErr := DecodeAndConvertRequest(strings.NewReader(tc.body), "req-val", pool)
			if apiErr == nil {
				t.Fatalf("expected error status %d, got nil", tc.wantStatus)
			}
			if apiErr.Status != tc.wantStatus {
				t.Fatalf("status = %d, want %d (err=%+v)", apiErr.Status, tc.wantStatus, apiErr)
			}
		})
	}
}

func TestDecodeAndParseRequestStreamingOptions(t *testing.T) {
	pool := testPoolConfig()

	cases := []struct {
		name         string
		body         string
		wantStream   bool
		wantIncUsage bool
	}{
		{
			name:         "省略 stream 默认非流式",
			body:         `{"model":"mock-chat","messages":[{"role":"user","content":"hi"}]}`,
			wantStream:   false,
			wantIncUsage: false,
		},
		{
			name:         "stream=true 无 stream_options",
			body:         `{"model":"mock-chat","messages":[{"role":"user","content":"hi"}],"stream":true}`,
			wantStream:   true,
			wantIncUsage: false,
		},
		{
			name:         "stream=true 且 include_usage=true",
			body:         `{"model":"mock-chat","messages":[{"role":"user","content":"hi"}],"stream":true,"stream_options":{"include_usage":true}}`,
			wantStream:   true,
			wantIncUsage: true,
		},
		{
			name:         "stream=true 且 include_usage=false",
			body:         `{"model":"mock-chat","messages":[{"role":"user","content":"hi"}],"stream":true,"stream_options":{"include_usage":false}}`,
			wantStream:   true,
			wantIncUsage: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			parsed, apiErr := DecodeAndParseRequest(strings.NewReader(tc.body), "req-stream-opt", pool)
			if apiErr != nil {
				t.Fatalf("unexpected error: %+v", apiErr)
			}
			if parsed.Stream != tc.wantStream || parsed.IncludeUsage != tc.wantIncUsage {
				t.Fatalf("parsed = (stream=%v, includeUsage=%v), want (%v, %v)",
					parsed.Stream, parsed.IncludeUsage, tc.wantStream, tc.wantIncUsage)
			}
		})
	}
}

func TestDecodeAndConvertRequestPreservesRawTextAndTools(t *testing.T) {
	pool := testPoolConfig()

	// 验证中文、LF/CRLF、前后空格、Tab、Emoji、引号、反斜杠、显式空串、assistant null content、
	// tool_calls 原始 JSON arguments 以及 tools.function.parameters schema 在转换中零失真、无二次转义。
	rawText := "  第一行中文\n第二行CRLF\r\n\t带制表符与引号\"和反斜杠\\与表情🚀  "
	rawArgs := `{"namespace":"prod-cn","limit":10,"expr":"a\"b\\c","precise":1234567890123456789}`
	rawSchema := `{"type":"object","properties":{"namespace":{"type":"string","description":"命名空间 \"prod\""}},"required":["namespace"]}`

	payload := map[string]any{
		"model":  "mock-chat",
		"stream": false,
		"messages": []any{
			map[string]any{"role": "system", "content": ""},
			map[string]any{"role": "user", "content": rawText},
			map[string]any{
				"role":    "assistant",
				"content": nil,
				"tool_calls": []any{
					map[string]any{
						"id":   "call_1",
						"type": "function",
						"function": map[string]any{
							"name":      "list_pods",
							"arguments": rawArgs,
						},
					},
				},
			},
			map[string]any{
				"role":         "tool",
				"tool_call_id": "call_1",
				"content":      `{"items":[]}`,
			},
		},
		"tools": []any{
			map[string]any{
				"type": "function",
				"function": map[string]any{
					"name":        "list_pods",
					"description": "列举集群 Pod",
					"parameters":  json.RawMessage(rawSchema),
				},
			},
		},
		"max_tokens": 256,
	}
	encoded, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}

	req, apiErr := DecodeAndConvertRequest(bytes.NewReader(encoded), "req-raw", pool)
	if apiErr != nil {
		t.Fatalf("unexpected error: %+v", apiErr)
	}

	if req.GetModel() != "mock" || req.GetMaxTokens() != 256 || req.GetRequestId() != "req-raw" {
		t.Fatalf("header fields mismatch: model=%q max_tokens=%d req_id=%q", req.GetModel(), req.GetMaxTokens(), req.GetRequestId())
	}
	if len(req.Messages) != 4 {
		t.Fatalf("len(Messages) = %d, want 4", len(req.Messages))
	}

	// system 显式空字符串：optional Content 必须存在且为空串。
	if req.Messages[0].Content == nil || *req.Messages[0].Content != "" {
		t.Fatalf("system content = %v, want non-nil empty string", req.Messages[0].Content)
	}
	// user 原始文本零修改。
	if req.Messages[1].Content == nil || *req.Messages[1].Content != rawText {
		t.Fatalf("user content = %q, want %q", req.Messages[1].GetContent(), rawText)
	}
	// assistant null content：optional Content 必须为 nil，tool_calls arguments 原样保留无二次编码。
	if req.Messages[2].Content != nil {
		t.Fatalf("assistant null content should map to nil optional, got %q", *req.Messages[2].Content)
	}
	if len(req.Messages[2].ToolCalls) != 1 {
		t.Fatalf("len(ToolCalls) = %d, want 1", len(req.Messages[2].ToolCalls))
	}
	tc := req.Messages[2].ToolCalls[0]
	if tc.GetId() != "call_1" || tc.GetType() != "function" || tc.GetFunction().GetName() != "list_pods" {
		t.Fatalf("unexpected tool call: %+v", tc)
	}
	if tc.GetFunction().GetArgumentsJson() != rawArgs {
		t.Fatalf("ArgumentsJson = %q, want %q", tc.GetFunction().GetArgumentsJson(), rawArgs)
	}
	// tool 回填消息。
	if req.Messages[3].GetToolCallId() != "call_1" || req.Messages[3].GetContent() != `{"items":[]}` {
		t.Fatalf("unexpected tool message: %+v", req.Messages[3])
	}
	// tools schema。
	if len(req.Tools) != 1 || req.Tools[0].GetFunction().GetParametersJson() != rawSchema {
		t.Fatalf("ParametersJson = %q, want %q", req.Tools[0].GetFunction().GetParametersJson(), rawSchema)
	}
}

func TestFromGenerateResponseSemantics(t *testing.T) {
	t.Run("对外使用配置别名且省略缺失 usage 并保留显式空串", func(t *testing.T) {
		resp := &inferencev1.GenerateResponse{
			Model: "mock",
			Message: &inferencev1.Message{
				Role:    "assistant",
				Content: strPtr(""),
			},
			FinishReason: "stop",
			Usage:        nil,
		}

		out, apiErr := FromGenerateResponse("req-empty", "mock-chat", resp)
		if apiErr != nil {
			t.Fatalf("unexpected error: %+v", apiErr)
		}
		raw, err := json.Marshal(out)
		if err != nil {
			t.Fatalf("marshal response: %v", err)
		}

		var m map[string]any
		if err := json.Unmarshal(raw, &m); err != nil {
			t.Fatalf("unmarshal response: %v", err)
		}
		if m["model"] != "mock-chat" {
			t.Fatalf("model = %v, want mock-chat", m["model"])
		}
		if _, hasUsage := m["usage"]; hasUsage {
			t.Fatalf("usage must be omitted when absent, got: %s", string(raw))
		}
		choices := m["choices"].([]any)
		msg := choices[0].(map[string]any)["message"].(map[string]any)
		if val, ok := msg["content"]; !ok || val != "" {
			t.Fatalf("explicit empty content = %#v (present=%v), want empty string", val, ok)
		}
	})

	t.Run("无文本工具调用恢复为 JSON null 且保留显式 0 与缺失 usage 计数", func(t *testing.T) {
		resp := &inferencev1.GenerateResponse{
			Model: "mock",
			Message: &inferencev1.Message{
				Role:    "assistant",
				Content: nil,
				ToolCalls: []*inferencev1.ToolCall{
					{
						Id:   "call_99",
						Type: "function",
						Function: &inferencev1.FunctionCall{
							Name:          "query_logs",
							ArgumentsJson: `{"service":"gateway"}`,
						},
					},
				},
			},
			FinishReason: "tool_calls",
			Usage: &inferencev1.Usage{
				PromptTokens:     int64Ptr(12),
				CompletionTokens: int64Ptr(0),
				TotalTokens:      nil,
			},
		}

		out, apiErr := FromGenerateResponse("req-tool", "mock-chat", resp)
		if apiErr != nil {
			t.Fatalf("unexpected error: %+v", apiErr)
		}
		raw, err := json.Marshal(out)
		if err != nil {
			t.Fatalf("marshal response: %v", err)
		}

		var m map[string]any
		if err := json.Unmarshal(raw, &m); err != nil {
			t.Fatalf("unmarshal response: %v", err)
		}
		choices := m["choices"].([]any)
		choice := choices[0].(map[string]any)
		if choice["finish_reason"] != "tool_calls" {
			t.Fatalf("finish_reason = %v, want tool_calls", choice["finish_reason"])
		}
		msg := choice["message"].(map[string]any)
		if val, exists := msg["content"]; !exists || val != nil {
			t.Fatalf("tool-call assistant content = %#v (exists=%v), want explicit JSON null", val, exists)
		}
		usage := m["usage"].(map[string]any)
		if usage["prompt_tokens"] != float64(12) {
			t.Fatalf("prompt_tokens = %v, want 12", usage["prompt_tokens"])
		}
		if val, exists := usage["completion_tokens"]; !exists || val != float64(0) {
			t.Fatalf("completion_tokens = %#v (exists=%v), want explicit 0", val, exists)
		}
		if _, exists := usage["total_tokens"]; exists {
			t.Fatalf("absent total_tokens must remain omitted, got: %s", string(raw))
		}
	})

	t.Run("上游返回非法响应结构映射为 502", func(t *testing.T) {
		badResponses := []*inferencev1.GenerateResponse{
			nil,
			{Model: "mock", FinishReason: "stop", Message: nil},
			{Model: "mock", FinishReason: "stop", Message: &inferencev1.Message{Role: "user", Content: strPtr("x")}},
			{Model: "mock", FinishReason: "", Message: &inferencev1.Message{Role: "assistant", Content: strPtr("x")}},
			{Model: "mock", FinishReason: "stop", Message: &inferencev1.Message{Role: "assistant", Content: nil}},
			{
				Model:        "mock",
				FinishReason: "tool_calls",
				Message: &inferencev1.Message{
					Role: "assistant",
					ToolCalls: []*inferencev1.ToolCall{
						{Id: "", Type: "function", Function: &inferencev1.FunctionCall{Name: "f"}},
					},
				},
			},
		}

		for i, bad := range badResponses {
			_, apiErr := FromGenerateResponse("req-bad", "mock-chat", bad)
			if apiErr == nil || apiErr.Status != http.StatusBadGateway {
				t.Fatalf("case %d: got %+v, want 502 Bad Gateway", i, apiErr)
			}
		}
	})
}

func TestDecodeAndConvertRequestUTF8AndSurrogates(t *testing.T) {
	pool := testPoolConfig()

	t.Run("合法中文、Emoji、代理对、合法 U+FFFD 与字面反斜杠原样保留", func(t *testing.T) {
		validCases := []struct {
			name        string
			rawBody     []byte
			wantContent string
		}{
			{
				name:        "合法中文与Emoji与转义换行",
				rawBody:     []byte(`{"model":"mock-chat","messages":[{"role":"user","content":"中文\n🚀\t\"ok\"\\end"}]}`),
				wantContent: "中文\n🚀\t\"ok\"\\end",
			},
			{
				name:        "合法 UTF-8 编码的 U+FFFD 字符",
				rawBody:     append(append([]byte(`{"model":"mock-chat","messages":[{"role":"user","content":"keep `), 0xef, 0xbf, 0xbd), []byte(` char"}]}`)...),
				wantContent: "keep \ufffd char",
			},
			{
				name:        "合法 JSON 转义的 \\uFFFD",
				rawBody:     []byte(`{"model":"mock-chat","messages":[{"role":"user","content":"explicit \uFFFD"}]}`),
				wantContent: "explicit \ufffd",
			},
			{
				name:        "合法 JSON UTF-16 代理对（Emoji）",
				rawBody:     []byte(`{"model":"mock-chat","messages":[{"role":"user","content":"pair \uD83D\uDE80"}]}`),
				wantContent: "pair 🚀",
			},
			{
				name:        "字面双反斜杠后接 uD800 不是代理转义",
				rawBody:     []byte(`{"model":"mock-chat","messages":[{"role":"user","content":"literal \\uD800 text"}]}`),
				wantContent: `literal \uD800 text`,
			},
		}

		for _, tc := range validCases {
			t.Run(tc.name, func(t *testing.T) {
				req, apiErr := DecodeAndConvertRequest(bytes.NewReader(tc.rawBody), "req-utf8-ok", pool)
				if apiErr != nil {
					t.Fatalf("unexpected error: %+v", apiErr)
				}
				if got := req.Messages[0].GetContent(); got != tc.wantContent {
					t.Fatalf("content = %q, want %q", got, tc.wantContent)
				}
			})
		}
	})

	t.Run("非法原始 UTF-8 与未配对 JSON 代理项返回 400 且不静默替换为 U+FFFD", func(t *testing.T) {
		invalidCases := []struct {
			name    string
			rawBody []byte
		}{
			{
				name:    "非法原始字节 0xFF 0xFE",
				rawBody: append(append([]byte(`{"model":"mock-chat","messages":[{"role":"user","content":"bad `), 0xff, 0xfe), []byte(`"}]}`)...),
			},
			{
				name:    "截断的三字节 UTF-8 中文序列",
				rawBody: append(append([]byte(`{"model":"mock-chat","messages":[{"role":"user","content":"trunc `), 0xe4, 0xb8), []byte(`"}]}`)...),
			},
			{
				name:    "过长编码的非法 UTF-8",
				rawBody: append(append([]byte(`{"model":"mock-chat","messages":[{"role":"user","content":"overlong `), 0xc0, 0xaf), []byte(`"}]}`)...),
			},
			{
				name:    "孤立高位代理项 \\uD800",
				rawBody: []byte(`{"model":"mock-chat","messages":[{"role":"user","content":"lone \uD800"}]}`),
			},
			{
				name:    "孤立低位代理项 \\uDC00",
				rawBody: []byte(`{"model":"mock-chat","messages":[{"role":"user","content":"lone \uDC00"}]}`),
			},
			{
				name:    "反序代理项 \\uDC00\\uD83D",
				rawBody: []byte(`{"model":"mock-chat","messages":[{"role":"user","content":"rev \uDC00\uD83D"}]}`),
			},
			{
				name:    "高位代理后跟普通字符 \\uD83D\\u0041",
				rawBody: []byte(`{"model":"mock-chat","messages":[{"role":"user","content":"badpair \uD83D\u0041"}]}`),
			},
		}

		for _, tc := range invalidCases {
			t.Run(tc.name, func(t *testing.T) {
				req, apiErr := DecodeAndConvertRequest(bytes.NewReader(tc.rawBody), "req-utf8-bad", pool)
				if apiErr == nil {
					t.Fatalf("expected 400 for %s, got nil (silently decoded content=%q)", tc.name, req.Messages[0].GetContent())
				}
				if apiErr.Status != http.StatusBadRequest {
					t.Fatalf("status = %d, want 400 (err=%+v)", apiErr.Status, apiErr)
				}
			})
		}
	})

	t.Run("超过 1 MiB 的非法 UTF-8 请求体仍返回 413 且非法 UTF-8 不进入 Worker RPC", func(t *testing.T) {
		stub := &stubWorkerClient{}
		router, limiter, _ := newTestRouter(t, 4, 2*time.Second, stub)

		// 1) 超出 1 MiB 且含非法 UTF-8 字节 -> 仍优先返回 413。
		oversizedBadUTF8 := append(
			[]byte(`{"model":"mock-chat","messages":[{"role":"user","content":"`),
			bytes.Repeat([]byte{0xff}, int(MaxRequestBodyBytes))...,
		)
		oversizedBadUTF8 = append(oversizedBadUTF8, []byte(`"}]}`)...)

		req1 := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewReader(oversizedBadUTF8))
		req1.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
		rec1 := httptest.NewRecorder()
		router.ServeHTTP(rec1, req1)
		if rec1.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("oversized invalid UTF-8 status = %d, want 413", rec1.Code)
		}

		// 2) 小于 1 MiB 的非法 UTF-8 请求 -> 400 且绝不调用 Worker RPC。
		badUTF8 := append(append([]byte(`{"model":"mock-chat","messages":[{"role":"user","content":"bad `), 0xff), []byte(`"}]}`)...)
		req2 := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewReader(badUTF8))
		req2.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
		rec2 := httptest.NewRecorder()
		router.ServeHTTP(rec2, req2)
		if rec2.Code != http.StatusBadRequest {
			t.Fatalf("invalid UTF-8 status = %d, want 400 (body=%s)", rec2.Code, rec2.Body.String())
		}
		if got := stub.calls.Load(); got != 0 {
			t.Fatalf("worker RPC calls = %d, want 0 for invalid UTF-8", got)
		}
		if got := limiter.Active(); got != 0 {
			t.Fatalf("limiter.Active() = %d, want 0", got)
		}
	})
}
