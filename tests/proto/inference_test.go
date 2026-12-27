// Package inference_test 通过真实 google.golang.org/protobuf/proto 二进制编解码，
// 验证 inference.v1 Protobuf 契约的字段存在性、UTF-8 原文保真、工具 JSON 字符串保真、
// 流式 oneof 分支及状态快照语义。所有测试离线运行，不依赖网络、GPU 或真实模型。
package inference_test

import (
	"testing"

	inferencev1 "github.com/Li-PengSheng/InferGate/gen/inference/v1"
	"google.golang.org/protobuf/proto"
)

// roundTrip 执行真实的 Protobuf 二进制 Marshal 与 Unmarshal，确保测试覆盖线缆格式而非内存引用。
func roundTrip[T proto.Message](t *testing.T, in T, out T) T {
	t.Helper()
	raw, err := proto.Marshal(in)
	if err != nil {
		t.Fatalf("proto.Marshal failed: %v", err)
	}
	if err := proto.Unmarshal(raw, out); err != nil {
		t.Fatalf("proto.Unmarshal failed: %v", err)
	}
	return out
}

func assertOptionalInt64(t *testing.T, name string, got, want *int64) {
	t.Helper()
	if want == nil {
		if got != nil {
			t.Fatalf("%s = %d, want nil (absent)", name, *got)
		}
		return
	}
	if got == nil {
		t.Fatalf("%s = nil, want %d", name, *want)
	}
	if *got != *want {
		t.Fatalf("%s = %d, want %d", name, *got, *want)
	}
}

func assertOptionalString(t *testing.T, name string, got, want *string) {
	t.Helper()
	if want == nil {
		if got != nil {
			t.Fatalf("%s = %q, want nil (absent)", name, *got)
		}
		return
	}
	if got == nil {
		t.Fatalf("%s = nil, want %q", name, *want)
	}
	if *got != *want {
		t.Fatalf("%s = %q, want %q", name, *got, *want)
	}
}

func assertOptionalUint64(t *testing.T, name string, got, want *uint64) {
	t.Helper()
	if want == nil {
		if got != nil {
			t.Fatalf("%s = %d, want nil (absent)", name, *got)
		}
		return
	}
	if got == nil {
		t.Fatalf("%s = nil, want %d", name, *want)
	}
	if *got != *want {
		t.Fatalf("%s = %d, want %d", name, *got, *want)
	}
}

// TestMissingUsagePreservesPresence 验证 Usage 整体缺失、空消息、单字段缺失、显式零值与正值
// 经过 Protobuf 二进制往返后均可精确区分，不将缺失值折叠为零值。
func TestMissingUsagePreservesPresence(t *testing.T) {
	tests := []struct {
		name      string
		usage     *inferencev1.Usage
		wantNil   bool
		wantP     *int64
		wantC     *int64
		wantTotal *int64
	}{
		{
			name:    "usage 整体缺失",
			usage:   nil,
			wantNil: true,
		},
		{
			name:    "usage 存在但三个计数均缺失（空消息）",
			usage:   &inferencev1.Usage{},
			wantNil: false,
		},
		{
			name: "仅缺失 prompt_tokens",
			usage: &inferencev1.Usage{
				CompletionTokens: proto.Int64(5),
				TotalTokens:      proto.Int64(17),
			},
			wantC:     proto.Int64(5),
			wantTotal: proto.Int64(17),
		},
		{
			name: "仅缺失 completion_tokens",
			usage: &inferencev1.Usage{
				PromptTokens: proto.Int64(12),
				TotalTokens:  proto.Int64(12),
			},
			wantP:     proto.Int64(12),
			wantTotal: proto.Int64(12),
		},
		{
			name: "仅缺失 total_tokens",
			usage: &inferencev1.Usage{
				PromptTokens:     proto.Int64(12),
				CompletionTokens: proto.Int64(5),
			},
			wantP: proto.Int64(12),
			wantC: proto.Int64(5),
		},
		{
			name: "三个计数均为显式零值",
			usage: &inferencev1.Usage{
				PromptTokens:     proto.Int64(0),
				CompletionTokens: proto.Int64(0),
				TotalTokens:      proto.Int64(0),
			},
			wantP:     proto.Int64(0),
			wantC:     proto.Int64(0),
			wantTotal: proto.Int64(0),
		},
		{
			name: "部分字段提供且含显式零值",
			usage: &inferencev1.Usage{
				CompletionTokens: proto.Int64(0),
			},
			wantC: proto.Int64(0),
		},
		{
			name: "三个计数均为正常正值",
			usage: &inferencev1.Usage{
				PromptTokens:     proto.Int64(128),
				CompletionTokens: proto.Int64(64),
				TotalTokens:      proto.Int64(192),
			},
			wantP:     proto.Int64(128),
			wantC:     proto.Int64(64),
			wantTotal: proto.Int64(192),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			in := &inferencev1.GenerateResponse{
				Model:        "mock-model",
				FinishReason: "stop",
				Usage:        tc.usage,
			}
			got := roundTrip(t, in, &inferencev1.GenerateResponse{})

			if tc.wantNil {
				if got.Usage != nil {
					t.Fatalf("got.Usage = %+v, want nil", got.Usage)
				}
				return
			}
			if got.Usage == nil {
				t.Fatalf("got.Usage = nil, want non-nil")
			}
			assertOptionalInt64(t, "prompt_tokens", got.Usage.PromptTokens, tc.wantP)
			assertOptionalInt64(t, "completion_tokens", got.Usage.CompletionTokens, tc.wantC)
			assertOptionalInt64(t, "total_tokens", got.Usage.TotalTokens, tc.wantTotal)
		})
	}
}

// TestToolCallNullContentRoundTrip 验证无文本 assistant 工具调用的 content 缺失语义，
// 确保缺失（对外映射为 JSON null）、显式空串 "" 与非空文本在二进制往返中严格区分，
// 且工具调用 ID、函数名与原始 JSON 参数字符串完整保真。
func TestToolCallNullContentRoundTrip(t *testing.T) {
	const rawArgs = `{"service":"api","region":"cn-north","retries":3,"filter":"status==\"ok\""}`

	tests := []struct {
		name        string
		msg         *inferencev1.Message
		wantContent *string
	}{
		{
			name: "assistant 工具调用缺失 content（RPC 省略，对外恢复 JSON null）",
			msg: &inferencev1.Message{
				Role: "assistant",
				ToolCalls: []*inferencev1.ToolCall{
					{
						Id:   "call_7",
						Type: "function",
						Function: &inferencev1.FunctionCall{
							Name:          "get_status",
							ArgumentsJson: rawArgs,
						},
					},
				},
			},
			wantContent: nil,
		},
		{
			name: "assistant 工具调用显式空串 content",
			msg: &inferencev1.Message{
				Role:    "assistant",
				Content: proto.String(""),
				ToolCalls: []*inferencev1.ToolCall{
					{
						Id:   "call_8",
						Type: "function",
						Function: &inferencev1.FunctionCall{
							Name:          "get_status",
							ArgumentsJson: rawArgs,
						},
					},
				},
			},
			wantContent: proto.String(""),
		},
		{
			name: "assistant 同时携带非空文本与工具调用",
			msg: &inferencev1.Message{
				Role:    "assistant",
				Content: proto.String("正在检查服务状态..."),
				ToolCalls: []*inferencev1.ToolCall{
					{
						Id:   "call_9",
						Type: "function",
						Function: &inferencev1.FunctionCall{
							Name:          "get_status",
							ArgumentsJson: rawArgs,
						},
					},
				},
			},
			wantContent: proto.String("正在检查服务状态..."),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := roundTrip(t, tc.msg, &inferencev1.Message{})
			if got.Role != "assistant" {
				t.Fatalf("Role = %q, want assistant", got.Role)
			}
			assertOptionalString(t, "content", got.Content, tc.wantContent)

			if len(got.ToolCalls) != 1 {
				t.Fatalf("len(ToolCalls) = %d, want 1", len(got.ToolCalls))
			}
			gotCall := got.ToolCalls[0]
			wantCall := tc.msg.ToolCalls[0]
			if gotCall.Id != wantCall.Id || gotCall.Type != wantCall.Type {
				t.Fatalf("ToolCall meta = (%q, %q), want (%q, %q)", gotCall.Id, gotCall.Type, wantCall.Id, wantCall.Type)
			}
			if gotCall.Function == nil {
				t.Fatal("ToolCall.Function = nil")
			}
			if gotCall.Function.Name != wantCall.Function.Name {
				t.Fatalf("Function.Name = %q, want %q", gotCall.Function.Name, wantCall.Function.Name)
			}
			if gotCall.Function.ArgumentsJson != rawArgs {
				t.Fatalf("Function.ArgumentsJson = %q, want %q", gotCall.Function.ArgumentsJson, rawArgs)
			}
		})
	}
}

// TestTextContentRoundTrip 验证中文、换行、前后空格、Tab、Emoji、引号、反斜杠和显式空串
// 经 Protobuf 序列化后逐字节原样恢复，不发生截断、TrimSpace 或二次转义。
func TestTextContentRoundTrip(t *testing.T) {
	cases := []struct {
		name string
		text string
	}{
		{name: "中文文本", text: "用一句话解释单层排队与背压控制。"},
		{name: "多行 LF 与 CRLF 换行", text: "第一行\n第二行\r\n第三行\n"},
		{name: "前后空格保留", text: "   前后均有空格   "},
		{name: "Tab 制表符保留", text: "\tcol1\tcol2\t"},
		{name: "Emoji 与复合字符", text: "状态正常 🚀🔥✅👨‍💻"},
		{name: "双引号与反斜杠原文", text: `He said "hello" at C:\logs\infergate\trace.log`},
		{name: "显式空字符串", text: ""},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			in := &inferencev1.Message{
				Role:    "user",
				Content: proto.String(tc.text),
			}
			got := roundTrip(t, in, &inferencev1.Message{})
			assertOptionalString(t, "content", got.Content, proto.String(tc.text))
		})
	}
}

// TestToolDefinitionRoundTrip 验证 Tool 的函数描述、嵌套 JSON Schema、Unicode 及转义字符
// 按原始字符串保存，避免二次 JSON 编码或丢失转义。
func TestToolDefinitionRoundTrip(t *testing.T) {
	const schema = `{"type":"object","properties":{"service":{"type":"string","description":"服务名（支持中文与\"引号\"）"},"filters":{"type":"object","properties":{"path":{"type":"string","pattern":"^/v1\\\\/health$"},"limit":{"type":"integer","minimum":1}}}},"required":["service"]}`

	in := &inferencev1.Tool{
		Type: "function",
		Function: &inferencev1.FunctionDefinition{
			Name:           "query_service_metrics",
			Description:    "查询服务指标\n支持中文、Emoji 📊 与 \"转义\"",
			ParametersJson: schema,
		},
	}

	got := roundTrip(t, in, &inferencev1.Tool{})
	if got.Type != in.Type {
		t.Fatalf("Type = %q, want %q", got.Type, in.Type)
	}
	if got.Function == nil {
		t.Fatal("Function = nil")
	}
	if got.Function.Name != in.Function.Name {
		t.Fatalf("Function.Name = %q, want %q", got.Function.Name, in.Function.Name)
	}
	if got.Function.Description != in.Function.Description {
		t.Fatalf("Function.Description = %q, want %q", got.Function.Description, in.Function.Description)
	}
	if got.Function.ParametersJson != schema {
		t.Fatalf("Function.ParametersJson = %q, want %q", got.Function.ParametersJson, schema)
	}
}

// TestGenerateRequestRoundTrip 验证 GenerateRequest 保留 request_id、model、四类角色消息顺序、
// 多个工具定义与统一解析后的 max_tokens。
func TestGenerateRequestRoundTrip(t *testing.T) {
	in := &inferencev1.GenerateRequest{
		RequestId: "req-20261227-001",
		Model:     "qwen2.5:7b",
		MaxTokens: 1024,
		Messages: []*inferencev1.Message{
			{Role: "system", Content: proto.String("你是 SRE 助手。")},
			{Role: "user", Content: proto.String("检查 api 服务状态")},
			{
				Role: "assistant",
				ToolCalls: []*inferencev1.ToolCall{
					{
						Id:   "call_7",
						Type: "function",
						Function: &inferencev1.FunctionCall{
							Name:          "get_status",
							ArgumentsJson: `{"service":"api"}`,
						},
					},
				},
			},
			{
				Role:       "tool",
				ToolCallId: "call_7",
				Content:    proto.String(`{"healthy":true}`),
			},
		},
		Tools: []*inferencev1.Tool{
			{
				Type: "function",
				Function: &inferencev1.FunctionDefinition{
					Name:           "get_status",
					Description:    "获取服务健康状态",
					ParametersJson: `{"type":"object","properties":{"service":{"type":"string"}}}`,
				},
			},
			{
				Type: "function",
				Function: &inferencev1.FunctionDefinition{
					Name:           "list_pods",
					Description:    "列出命名空间下的 Pod",
					ParametersJson: `{"type":"object","properties":{"namespace":{"type":"string"}}}`,
				},
			},
		},
	}

	got := roundTrip(t, in, &inferencev1.GenerateRequest{})
	if !proto.Equal(in, got) {
		t.Fatalf("GenerateRequest mismatch after round-trip:\ngot:  %v\nwant: %v", got, in)
	}
	if got.Messages[2].Content != nil {
		t.Fatalf("assistant tool-call message content = %q, want nil", *got.Messages[2].Content)
	}
	if got.Messages[3].ToolCallId != "call_7" {
		t.Fatalf("tool message tool_call_id = %q, want call_7", got.Messages[3].ToolCallId)
	}
}

// TestGenerateResponseRoundTrip 验证非流式响应中 model、assistant 消息、finish_reason 与可选 usage 的往返。
func TestGenerateResponseRoundTrip(t *testing.T) {
	in := &inferencev1.GenerateResponse{
		Model:        "qwen2.5:7b",
		FinishReason: "stop",
		Message: &inferencev1.Message{
			Role:    "assistant",
			Content: proto.String("api 服务当前运行正常。"),
		},
		Usage: &inferencev1.Usage{
			PromptTokens:     proto.Int64(42),
			CompletionTokens: proto.Int64(11),
			TotalTokens:      proto.Int64(53),
		},
	}

	got := roundTrip(t, in, &inferencev1.GenerateResponse{})
	if !proto.Equal(in, got) {
		t.Fatalf("GenerateResponse mismatch after round-trip:\ngot:  %v\nwant: %v", got, in)
	}
}

// TestGenerateChunkRoundTrip 验证流式 GenerateChunk 的 oneof 分支恢复、role/content 存在性、
// 多 index 工具调用增量、不完整 JSON 参数分片以及带/不带 usage 的 final 尾帧。
func TestGenerateChunkRoundTrip(t *testing.T) {
	t.Run("role delta（无 content）", func(t *testing.T) {
		in := &inferencev1.GenerateChunk{
			Payload: &inferencev1.GenerateChunk_Delta{
				Delta: &inferencev1.DeltaChunk{
					Role: proto.String("assistant"),
				},
			},
		}
		got := roundTrip(t, in, &inferencev1.GenerateChunk{})
		delta, ok := got.Payload.(*inferencev1.GenerateChunk_Delta)
		if !ok || delta.Delta == nil {
			t.Fatalf("Payload = %T, want *GenerateChunk_Delta", got.Payload)
		}
		assertOptionalString(t, "role", delta.Delta.Role, proto.String("assistant"))
		assertOptionalString(t, "content", delta.Delta.Content, nil)
	})

	t.Run("content delta 区分显式空串与非空增量", func(t *testing.T) {
		for _, text := range []string{"", "等待可用容量。\n"} {
			in := &inferencev1.GenerateChunk{
				Payload: &inferencev1.GenerateChunk_Delta{
					Delta: &inferencev1.DeltaChunk{
						Content: proto.String(text),
					},
				},
			}
			got := roundTrip(t, in, &inferencev1.GenerateChunk{})
			delta, ok := got.Payload.(*inferencev1.GenerateChunk_Delta)
			if !ok || delta.Delta == nil {
				t.Fatalf("Payload = %T, want *GenerateChunk_Delta", got.Payload)
			}
			assertOptionalString(t, "role", delta.Delta.Role, nil)
			assertOptionalString(t, "content", delta.Delta.Content, proto.String(text))
		}
	})

	t.Run("多 index 工具调用增量与不完整 JSON 参数分片", func(t *testing.T) {
		in := &inferencev1.GenerateChunk{
			Payload: &inferencev1.GenerateChunk_Delta{
				Delta: &inferencev1.DeltaChunk{
					ToolCalls: []*inferencev1.ToolCallDelta{
						{
							Index:          0,
							Id:             "call_0",
							Type:           "function",
							FunctionName:   "get_status",
							ArgumentsDelta: `{"service":`,
						},
						{
							Index:          1,
							Id:             "call_1",
							Type:           "function",
							FunctionName:   "list_pods",
							ArgumentsDelta: `{"namespace":"infer`,
						},
					},
				},
			},
		}
		got := roundTrip(t, in, &inferencev1.GenerateChunk{})
		delta, ok := got.Payload.(*inferencev1.GenerateChunk_Delta)
		if !ok || delta.Delta == nil {
			t.Fatalf("Payload = %T, want *GenerateChunk_Delta", got.Payload)
		}
		if !proto.Equal(in, got) {
			t.Fatalf("tool delta mismatch:\ngot:  %v\nwant: %v", got, in)
		}
		if delta.Delta.ToolCalls[0].ArgumentsDelta != `{"service":` {
			t.Fatalf("incomplete JSON fragment altered: %q", delta.Delta.ToolCalls[0].ArgumentsDelta)
		}
		if delta.Delta.ToolCalls[1].Index != 1 || delta.Delta.ToolCalls[1].ArgumentsDelta != `{"namespace":"infer` {
			t.Fatalf("second tool delta altered: %+v", delta.Delta.ToolCalls[1])
		}
	})

	t.Run("final 尾帧含 usage", func(t *testing.T) {
		in := &inferencev1.GenerateChunk{
			Payload: &inferencev1.GenerateChunk_Final{
				Final: &inferencev1.FinalChunk{
					FinishReason: "stop",
					Usage: &inferencev1.Usage{
						PromptTokens:     proto.Int64(12),
						CompletionTokens: proto.Int64(5),
						TotalTokens:      proto.Int64(17),
					},
				},
			},
		}
		got := roundTrip(t, in, &inferencev1.GenerateChunk{})
		final, ok := got.Payload.(*inferencev1.GenerateChunk_Final)
		if !ok || final.Final == nil {
			t.Fatalf("Payload = %T, want *GenerateChunk_Final", got.Payload)
		}
		if !proto.Equal(in, got) {
			t.Fatalf("final with usage mismatch:\ngot:  %v\nwant: %v", got, in)
		}
	})

	t.Run("final 尾帧不含 usage", func(t *testing.T) {
		in := &inferencev1.GenerateChunk{
			Payload: &inferencev1.GenerateChunk_Final{
				Final: &inferencev1.FinalChunk{
					FinishReason: "tool_calls",
				},
			},
		}
		got := roundTrip(t, in, &inferencev1.GenerateChunk{})
		final, ok := got.Payload.(*inferencev1.GenerateChunk_Final)
		if !ok || final.Final == nil {
			t.Fatalf("Payload = %T, want *GenerateChunk_Final", got.Payload)
		}
		if final.Final.FinishReason != "tool_calls" {
			t.Fatalf("FinishReason = %q, want tool_calls", final.Final.FinishReason)
		}
		if final.Final.Usage != nil {
			t.Fatalf("Final.Usage = %+v, want nil", final.Final.Usage)
		}
	})
}

// TestStatusResponseRoundTrip 验证 Worker 状态快照中满载仍可接流、GPU 检测关闭、
// GPU 数据缺失与显式零值区分、保护状态及两类独立采样时间戳的往返语义。
func TestStatusResponseRoundTrip(t *testing.T) {
	tests := []struct {
		name string
		in   *inferencev1.StatusResponse
	}{
		{
			name: "瞬时满载仍保持 accepting_requests 为 true（Mock 未开启 GPU 检测）",
			in: &inferencev1.StatusResponse{
				WorkerId:              "pod-uid-mock-1",
				MaxConcurrency:        4,
				ActiveRequests:        4,
				AcceptingRequests:     true,
				StatusSampledAtUnixMs: 1798358400123,
				GpuGuardEnabled:       false,
				GpuGuardState:         inferencev1.GpuGuardState_GPU_GUARD_STATE_DISABLED,
			},
		},
		{
			name: "开启 GPU 保护但尚未取得首个有效样本（状态新鲜而 GPU 样本缺失）",
			in: &inferencev1.StatusResponse{
				WorkerId:              "pod-uid-ollama-1",
				MaxConcurrency:        2,
				ActiveRequests:        0,
				AcceptingRequests:     false,
				StatusSampledAtUnixMs: 1798358405000,
				GpuGuardEnabled:       true,
				GpuGuardState:         inferencev1.GpuGuardState_GPU_GUARD_STATE_STALE,
			},
		},
		{
			name: "显式零值显存与零值时间戳保留存在性",
			in: &inferencev1.StatusResponse{
				WorkerId:              "pod-uid-ollama-2",
				MaxConcurrency:        2,
				ActiveRequests:        0,
				AcceptingRequests:     true,
				StatusSampledAtUnixMs: 1798358406000,
				GpuGuardEnabled:       true,
				GpuGuardState:         inferencev1.GpuGuardState_GPU_GUARD_STATE_OK,
				GpuMemoryUsedBytes:    proto.Uint64(0),
				GpuMemoryTotalBytes:   proto.Uint64(0),
				GpuSampledAtUnixMs:    proto.Int64(0),
			},
		},
		{
			name: "显存触发高水位保护且两类采样时间独立保留",
			in: &inferencev1.StatusResponse{
				WorkerId:              "pod-uid-ollama-3",
				MaxConcurrency:        2,
				ActiveRequests:        1,
				AcceptingRequests:     false,
				StatusSampledAtUnixMs: 1798358410500,
				GpuGuardEnabled:       true,
				GpuGuardState:         inferencev1.GpuGuardState_GPU_GUARD_STATE_PAUSED,
				GpuMemoryUsedBytes:    proto.Uint64(22548578304),
				GpuMemoryTotalBytes:   proto.Uint64(24696061952),
				GpuSampledAtUnixMs:    proto.Int64(1798358409800),
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := roundTrip(t, tc.in, &inferencev1.StatusResponse{})
			if !proto.Equal(tc.in, got) {
				t.Fatalf("StatusResponse mismatch:\ngot:  %v\nwant: %v", got, tc.in)
			}
			assertOptionalUint64(t, "gpu_memory_used_bytes", got.GpuMemoryUsedBytes, tc.in.GpuMemoryUsedBytes)
			assertOptionalUint64(t, "gpu_memory_total_bytes", got.GpuMemoryTotalBytes, tc.in.GpuMemoryTotalBytes)
			assertOptionalInt64(t, "gpu_sampled_at_unix_ms", got.GpuSampledAtUnixMs, tc.in.GpuSampledAtUnixMs)
		})
	}
}
