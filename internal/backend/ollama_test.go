package backend

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	inferencev1 "github.com/Li-PengSheng/InferGate/gen/inference/v1"
	"github.com/Li-PengSheng/InferGate/internal/worker"
	"google.golang.org/protobuf/proto"
)

func TestOllamaExecutorValidateRejectsUnsupportedCapabilities(t *testing.T) {
	exec, err := NewOllamaExecutor("http://127.0.0.1:11434")
	if err != nil {
		t.Fatalf("NewOllamaExecutor: %v", err)
	}
	defer exec.Close()

	tests := []struct {
		name string
		req  *inferencev1.GenerateRequest
	}{
		{
			name: "携带 tools 定义明确拒绝而非静默丢弃",
			req: &inferencev1.GenerateRequest{
				Model:     "qwen2.5:3b",
				MaxTokens: 64,
				Messages:  []*inferencev1.Message{{Role: "user", Content: proto.String("hi")}},
				Tools: []*inferencev1.Tool{{
					Type:     "function",
					Function: &inferencev1.FunctionDefinition{Name: "get_time"},
				}},
			},
		},
		{
			name: "携带 tool 角色消息明确拒绝",
			req: &inferencev1.GenerateRequest{
				Model:     "qwen2.5:3b",
				MaxTokens: 64,
				Messages: []*inferencev1.Message{
					{Role: "user", Content: proto.String("hi")},
					{Role: "tool", ToolCallId: "call_1", Content: proto.String("ok")},
				},
			},
		},
		{
			name: "assistant 携带 tool_calls 明确拒绝",
			req: &inferencev1.GenerateRequest{
				Model:     "qwen2.5:3b",
				MaxTokens: 64,
				Messages: []*inferencev1.Message{
					{Role: "user", Content: proto.String("hi")},
					{
						Role: "assistant",
						ToolCalls: []*inferencev1.ToolCall{{
							Id:       "call_1",
							Type:     "function",
							Function: &inferencev1.FunctionCall{Name: "fn", ArgumentsJson: "{}"},
						}},
					},
				},
			},
		},
		{
			name: "消息缺失 optional content 明确拒绝",
			req: &inferencev1.GenerateRequest{
				Model:     "qwen2.5:3b",
				MaxTokens: 64,
				Messages:  []*inferencev1.Message{{Role: "user", Content: nil}},
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := exec.Validate(tc.req)
			if !errors.Is(err, worker.ErrInvalidRequest) {
				t.Fatalf("Validate() err = %v, want worker.ErrInvalidRequest", err)
			}
		})
	}
}

func TestOllamaExecutorGenerateUnarySuccessAndUsageSemantics(t *testing.T) {
	var capturedReq ollamaChatRequest
	var capturedPath string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		capturedPath = r.URL.Path
		if err := json.NewDecoder(r.Body).Decode(&capturedReq); err != nil {
			t.Errorf("decode request: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch capturedReq.Model {
		case "model-utf8":
			_, _ = w.Write([]byte(`{"model":"model-utf8","message":{"role":"assistant","content":"你好，InferGate 🚀\n第二行"},"done":true,"done_reason":"stop","prompt_eval_count":12,"eval_count":5}`))
		case "model-missing-usage":
			_, _ = w.Write([]byte(`{"model":"model-missing-usage","message":{"role":"assistant","content":""},"done":true}`))
		case "model-zero-usage":
			_, _ = w.Write([]byte(`{"model":"model-zero-usage","message":{"role":"assistant","content":"ok"},"done":true,"done_reason":"length","prompt_eval_count":0,"eval_count":0}`))
		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"error":"model not found"}`))
		}
	}))
	defer srv.Close()

	exec, err := NewOllamaExecutor(srv.URL)
	if err != nil {
		t.Fatalf("NewOllamaExecutor: %v", err)
	}
	defer exec.Close()

	t.Run("正常中文 Emoji 换行与完整 usage", func(t *testing.T) {
		resp, err := exec.Generate(context.Background(), &inferencev1.GenerateRequest{
			Model:     "model-utf8",
			MaxTokens: 256,
			Messages: []*inferencev1.Message{
				{Role: "system", Content: proto.String("be concise")},
				{Role: "user", Content: proto.String("打个招呼")},
			},
		})
		if err != nil {
			t.Fatalf("Generate: %v", err)
		}
		if capturedPath != "/api/chat" || capturedReq.Stream || capturedReq.Options.NumPredict != 256 {
			t.Fatalf("captured request mismatch: path=%q req=%+v", capturedPath, capturedReq)
		}
		if resp.GetMessage().GetContent() != "你好，InferGate 🚀\n第二行" || resp.FinishReason != "stop" {
			t.Fatalf("resp = %+v", resp)
		}
		if resp.Usage == nil || resp.Usage.PromptTokens == nil || *resp.Usage.PromptTokens != 12 ||
			resp.Usage.CompletionTokens == nil || *resp.Usage.CompletionTokens != 5 ||
			resp.Usage.TotalTokens == nil || *resp.Usage.TotalTokens != 17 {
			t.Fatalf("usage = %+v, want 12/5/17", resp.Usage)
		}
	})

	t.Run("缺失 usage 保持 nil 且显式空串 content 保留", func(t *testing.T) {
		resp, err := exec.Generate(context.Background(), &inferencev1.GenerateRequest{
			Model:     "model-missing-usage",
			MaxTokens: 64,
			Messages:  []*inferencev1.Message{{Role: "user", Content: proto.String("")}},
		})
		if err != nil {
			t.Fatalf("Generate: %v", err)
		}
		if resp.Message.Content == nil || *resp.Message.Content != "" {
			t.Fatalf("content = %v, want non-nil empty string", resp.Message.Content)
		}
		if resp.FinishReason != "stop" {
			t.Fatalf("finish_reason = %q, want default stop", resp.FinishReason)
		}
		if resp.Usage != nil {
			t.Fatalf("usage = %+v, want nil when omitted", resp.Usage)
		}
	})

	t.Run("显式零值 usage 保留为 0 而非省略", func(t *testing.T) {
		resp, err := exec.Generate(context.Background(), &inferencev1.GenerateRequest{
			Model:     "model-zero-usage",
			MaxTokens: 64,
			Messages:  []*inferencev1.Message{{Role: "user", Content: proto.String("hi")}},
		})
		if err != nil {
			t.Fatalf("Generate: %v", err)
		}
		if resp.FinishReason != "length" {
			t.Fatalf("finish_reason = %q, want length", resp.FinishReason)
		}
		if resp.Usage == nil || resp.Usage.PromptTokens == nil || *resp.Usage.PromptTokens != 0 ||
			resp.Usage.CompletionTokens == nil || *resp.Usage.CompletionTokens != 0 ||
			resp.Usage.TotalTokens == nil || *resp.Usage.TotalTokens != 0 {
			t.Fatalf("usage = %+v, want explicit 0/0/0", resp.Usage)
		}
	})

	t.Run("Ollama 返回 404 映射为 ErrModelNotFound", func(t *testing.T) {
		_, err := exec.Generate(context.Background(), &inferencev1.GenerateRequest{
			Model:     "unknown-model",
			MaxTokens: 64,
			Messages:  []*inferencev1.Message{{Role: "user", Content: proto.String("hi")}},
		})
		if !errors.Is(err, worker.ErrModelNotFound) {
			t.Fatalf("err = %v, want worker.ErrModelNotFound", err)
		}
	})
}

func TestOllamaExecutorGenerateStreamNDJSONAndProtocolErrors(t *testing.T) {
	t.Run("正常 NDJSON 增量、UTF-8 多字节、终帧与 usage", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/x-ndjson")
			flusher := w.(http.Flusher)
			lines := []string{
				`{"model":"qwen","message":{"role":"assistant","content":"你好，"},"done":false}`,
				"",
				`{"model":"qwen","message":{"role":"assistant","content":"世界 🚀\n完成"},"done":false}`,
				`{"model":"qwen","message":{"role":"assistant","content":""},"done":true,"done_reason":"stop","prompt_eval_count":9,"eval_count":4}`,
			}
			for _, l := range lines {
				_, _ = fmt.Fprintln(w, l)
				flusher.Flush()
			}
		}))
		defer srv.Close()

		exec, err := NewOllamaExecutor(srv.URL)
		if err != nil {
			t.Fatalf("NewOllamaExecutor: %v", err)
		}
		defer exec.Close()

		var text strings.Builder
		var finals []*inferencev1.FinalChunk
		var roles []string
		err = exec.GenerateStream(context.Background(), &inferencev1.GenerateRequest{
			Model:     "qwen",
			MaxTokens: 128,
			Messages:  []*inferencev1.Message{{Role: "user", Content: proto.String("hi")}},
		}, func(chunk *inferencev1.GenerateChunk) error {
			switch p := chunk.Payload.(type) {
			case *inferencev1.GenerateChunk_Delta:
				if p.Delta.Role != nil {
					roles = append(roles, *p.Delta.Role)
				}
				if p.Delta.Content != nil {
					text.WriteString(*p.Delta.Content)
				}
			case *inferencev1.GenerateChunk_Final:
				finals = append(finals, p.Final)
			}
			return nil
		})
		if err != nil {
			t.Fatalf("GenerateStream: %v", err)
		}
		if text.String() != "你好，世界 🚀\n完成" {
			t.Fatalf("text = %q, want 你好，世界 🚀\\n完成", text.String())
		}
		if len(roles) != 1 || roles[0] != "assistant" {
			t.Fatalf("roles = %v, want [assistant]", roles)
		}
		if len(finals) != 1 || finals[0].FinishReason != "stop" ||
			finals[0].Usage == nil || *finals[0].Usage.TotalTokens != 13 {
			t.Fatalf("finals = %+v", finals)
		}
	})

	errCases := []struct {
		name     string
		handler  http.HandlerFunc
		wantErr  error
		maxEvent int
	}{
		{
			name: "中途返回 Ollama error 对象",
			handler: func(w http.ResponseWriter, r *http.Request) {
				_, _ = fmt.Fprintln(w, `{"model":"qwen","message":{"role":"assistant","content":"hi"},"done":false}`)
				_, _ = fmt.Fprintln(w, `{"error":"runner crashed"}`)
			},
			wantErr: worker.ErrUpstreamProtocol,
		},
		{
			name: "未收到 done=true 即 EOF",
			handler: func(w http.ResponseWriter, r *http.Request) {
				_, _ = fmt.Fprintln(w, `{"model":"qwen","message":{"role":"assistant","content":"hi"},"done":false}`)
			},
			wantErr: worker.ErrUpstreamProtocol,
		},
		{
			name: "done=true 后出现多余非空行",
			handler: func(w http.ResponseWriter, r *http.Request) {
				_, _ = fmt.Fprintln(w, `{"model":"qwen","message":{"role":"assistant","content":"hi"},"done":true}`)
				_, _ = fmt.Fprintln(w, `{"model":"qwen","message":{"role":"assistant","content":"extra"},"done":false}`)
			},
			wantErr: worker.ErrUpstreamProtocol,
		},
		{
			name: "畸形 JSON 行",
			handler: func(w http.ResponseWriter, r *http.Request) {
				_, _ = fmt.Fprintln(w, `{not-json`)
			},
			wantErr: worker.ErrUpstreamProtocol,
		},
		{
			name: "非法原始 UTF-8 字节",
			handler: func(w http.ResponseWriter, r *http.Request) {
				_, _ = w.Write([]byte("{\"model\":\"qwen\",\"message\":{\"role\":\"assistant\",\"content\":\"\xff\xfe\"},\"done\":true}\n"))
			},
			wantErr: worker.ErrUpstreamProtocol,
		},
		{
			name: "单行超出最大事件字节限制",
			handler: func(w http.ResponseWriter, r *http.Request) {
				_, _ = fmt.Fprintf(w, "{\"model\":\"qwen\",\"message\":{\"role\":\"assistant\",\"content\":\"%s\"},\"done\":true}\n", strings.Repeat("a", 256))
			},
			wantErr:  worker.ErrUpstreamProtocol,
			maxEvent: 64,
		},
		{
			name: "禁止跟随 302 重定向",
			handler: func(w http.ResponseWriter, r *http.Request) {
				http.Redirect(w, r, "http://127.0.0.1:1/evil", http.StatusFound)
			},
			wantErr: worker.ErrUpstreamProtocol,
		},
		{
			name: "上游返回 503 映射为不可用",
			handler: func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(http.StatusServiceUnavailable)
			},
			wantErr: worker.ErrUpstreamUnavailable,
		},
	}

	for _, tc := range errCases {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(tc.handler)
			defer srv.Close()

			var opts []OllamaOption
			if tc.maxEvent > 0 {
				opts = append(opts, WithOllamaMaxEventBytes(tc.maxEvent))
			}
			exec, err := NewOllamaExecutor(srv.URL, opts...)
			if err != nil {
				t.Fatalf("NewOllamaExecutor: %v", err)
			}
			defer exec.Close()

			var sawFinal atomic.Bool
			err = exec.GenerateStream(context.Background(), &inferencev1.GenerateRequest{
				Model:     "qwen",
				MaxTokens: 64,
				Messages:  []*inferencev1.Message{{Role: "user", Content: proto.String("hi")}},
			}, func(chunk *inferencev1.GenerateChunk) error {
				if _, ok := chunk.Payload.(*inferencev1.GenerateChunk_Final); ok {
					sawFinal.Store(true)
				}
				return nil
			})
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("GenerateStream err = %v, want %v", err, tc.wantErr)
			}
			if sawFinal.Load() {
				t.Fatal("must not emit final chunk on protocol/upstream error")
			}
		})
	}
}

func TestOllamaExecutorContextCancellationAbortsUpstreamHTTP(t *testing.T) {
	// 触发条件：Ollama 流式输出首片后阻塞，调用方取消 ctx。
	// 可观察结果：GenerateStream 立即返回 context.Canceled，服务端观察到请求上下文取消。
	serverCanceled := make(chan struct{})
	firstSent := make(chan struct{})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/x-ndjson")
		flusher := w.(http.Flusher)
		_, _ = fmt.Fprintln(w, `{"model":"qwen","message":{"role":"assistant","content":"chunk1"},"done":false}`)
		flusher.Flush()
		close(firstSent)
		<-r.Context().Done()
		close(serverCanceled)
	}))
	defer srv.Close()

	exec, err := NewOllamaExecutor(srv.URL)
	if err != nil {
		t.Fatalf("NewOllamaExecutor: %v", err)
	}
	defer exec.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	errCh := make(chan error, 1)
	go func() {
		errCh <- exec.GenerateStream(ctx, &inferencev1.GenerateRequest{
			Model:     "qwen",
			MaxTokens: 64,
			Messages:  []*inferencev1.Message{{Role: "user", Content: proto.String("hi")}},
		}, func(chunk *inferencev1.GenerateChunk) error {
			return nil
		})
	}()

	select {
	case <-firstSent:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for first chunk")
	}
	cancel()

	select {
	case err := <-errCh:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("GenerateStream err = %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("GenerateStream did not exit after cancel")
	}

	select {
	case <-serverCanceled:
	case <-time.After(2 * time.Second):
		t.Fatal("upstream ollama HTTP handler did not observe cancellation")
	}
}

func TestOllamaExecutorStrictStreamValidationAndUsageOverflow(t *testing.T) {
	// P1-02 回归：严禁把 {}、{"done":false}、{"done":true} 或缺失 message/done/role/content 的非法事件
	// 自动补全为合法的 assistant 角色帧；首帧前非法事件必须 0 帧输出并返回 ErrUpstreamProtocol。
	invalidPreFirstFrame := []struct {
		name  string
		lines []string
	}{
		{name: "空 JSON 对象 {}", lines: []string{`{}`}},
		{name: "仅 done=false 无 message", lines: []string{`{"done":false}`}},
		{name: "仅 done=true 无 message", lines: []string{`{"done":true}`}},
		{name: "空对象后接 done=true 不得伪造成功流", lines: []string{`{}`, `{"done":true}`}},
		{name: "缺失 done 字段", lines: []string{`{"model":"qwen","message":{"role":"assistant","content":"hi"}}`}},
		{name: "非终态缺失 message.role", lines: []string{`{"model":"qwen","message":{"content":"hi"},"done":false}`}},
		{name: "非终态缺失 message.content", lines: []string{`{"model":"qwen","message":{"role":"assistant"},"done":false}`}},
		{name: "非终态非法角色 user", lines: []string{`{"model":"qwen","message":{"role":"user","content":"hi"},"done":false}`}},
	}

	for _, tc := range invalidPreFirstFrame {
		t.Run("首帧前非法事件零帧拒绝/"+tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/x-ndjson")
				for _, l := range tc.lines {
					_, _ = fmt.Fprintln(w, l)
				}
			}))
			defer srv.Close()

			exec, err := NewOllamaExecutor(srv.URL)
			if err != nil {
				t.Fatalf("NewOllamaExecutor: %v", err)
			}
			defer exec.Close()

			var emitted int
			err = exec.GenerateStream(context.Background(), &inferencev1.GenerateRequest{
				Model:     "qwen",
				MaxTokens: 64,
				Messages:  []*inferencev1.Message{{Role: "user", Content: proto.String("hi")}},
			}, func(chunk *inferencev1.GenerateChunk) error {
				emitted++
				return nil
			})
			if !errors.Is(err, worker.ErrUpstreamProtocol) {
				t.Fatalf("GenerateStream err = %v, want worker.ErrUpstreamProtocol", err)
			}
			if emitted != 0 {
				t.Fatalf("emitted = %d frames on invalid pre-first-frame payload, want 0", emitted)
			}
		})
	}

	t.Run("合法空内容非终态增量与终帧兼容保留", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/x-ndjson")
			_, _ = fmt.Fprintln(w, `{"model":"qwen","message":{"role":"assistant","content":""},"done":false}`)
			_, _ = fmt.Fprintln(w, `{"model":"qwen","message":{"role":"assistant","content":"你好"},"done":false}`)
			_, _ = fmt.Fprintln(w, `{"model":"qwen","message":{"role":"assistant","content":""},"done":true,"done_reason":"stop"}`)
		}))
		defer srv.Close()

		exec, err := NewOllamaExecutor(srv.URL)
		if err != nil {
			t.Fatalf("NewOllamaExecutor: %v", err)
		}
		defer exec.Close()

		var text strings.Builder
		var finalCount int
		err = exec.GenerateStream(context.Background(), &inferencev1.GenerateRequest{
			Model:     "qwen",
			MaxTokens: 64,
			Messages:  []*inferencev1.Message{{Role: "user", Content: proto.String("hi")}},
		}, func(chunk *inferencev1.GenerateChunk) error {
			switch p := chunk.Payload.(type) {
			case *inferencev1.GenerateChunk_Delta:
				if p.Delta.Content != nil {
					text.WriteString(*p.Delta.Content)
				}
			case *inferencev1.GenerateChunk_Final:
				finalCount++
			}
			return nil
		})
		if err != nil {
			t.Fatalf("GenerateStream unexpected err: %v", err)
		}
		if text.String() != "你好" || finalCount != 1 {
			t.Fatalf("text=%q finalCount=%d, want 你好 / 1", text.String(), finalCount)
		}
	})

	t.Run("已输出合法增量后遇到非法事件即使后续有 done=true 仍返回协议错且不发 final", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/x-ndjson")
			_, _ = fmt.Fprintln(w, `{"model":"qwen","message":{"role":"assistant","content":"前半"},"done":false}`)
			_, _ = fmt.Fprintln(w, `{}`)
			_, _ = fmt.Fprintln(w, `{"model":"qwen","message":{"role":"assistant","content":""},"done":true}`)
		}))
		defer srv.Close()

		exec, err := NewOllamaExecutor(srv.URL)
		if err != nil {
			t.Fatalf("NewOllamaExecutor: %v", err)
		}
		defer exec.Close()

		var deltas, finals int
		err = exec.GenerateStream(context.Background(), &inferencev1.GenerateRequest{
			Model:     "qwen",
			MaxTokens: 64,
			Messages:  []*inferencev1.Message{{Role: "user", Content: proto.String("hi")}},
		}, func(chunk *inferencev1.GenerateChunk) error {
			switch chunk.Payload.(type) {
			case *inferencev1.GenerateChunk_Delta:
				deltas++
			case *inferencev1.GenerateChunk_Final:
				finals++
			}
			return nil
		})
		if !errors.Is(err, worker.ErrUpstreamProtocol) {
			t.Fatalf("err = %v, want worker.ErrUpstreamProtocol", err)
		}
		if deltas != 1 || finals != 0 {
			t.Fatalf("deltas=%d finals=%d, want 1 / 0", deltas, finals)
		}
	})

	t.Run("P2-02 usage int64 求和溢出返回协议错而非负数", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w, `{"model":"qwen","message":{"role":"assistant","content":"ok"},"done":true,"done_reason":"stop","prompt_eval_count":%d,"eval_count":1}`, int64(math.MaxInt64))
		}))
		defer srv.Close()

		exec, err := NewOllamaExecutor(srv.URL)
		if err != nil {
			t.Fatalf("NewOllamaExecutor: %v", err)
		}
		defer exec.Close()

		_, err = exec.Generate(context.Background(), &inferencev1.GenerateRequest{
			Model:     "qwen",
			MaxTokens: 64,
			Messages:  []*inferencev1.Message{{Role: "user", Content: proto.String("hi")}},
		})
		if !errors.Is(err, worker.ErrUpstreamProtocol) {
			t.Fatalf("Generate overflow err = %v, want worker.ErrUpstreamProtocol", err)
		}
	})
}

func TestOllamaExecutorStreamFinalValidatesUsageBeforeEmittingDelta(t *testing.T) {
	// P1-01 (B2-07) 回归：Ollama done=true 终帧同时携带合法 assistant 文本与非法 usage（负数或 int64 溢出）时，
	// 必须先完成角色/内容/usage 全部校验再 emit delta：
	//   - 首帧前失败：emit 次数必须为 0（确保 Gateway 返回 HTTP 502 JSON 而非首帧后 SSE error）；
	//   - 首帧后失败：不得发射非法终帧中的尾文本或 FinalChunk；
	//   - 同时验证全部合法终帧场景（单帧文本、单帧显式空串、已有增量+尾文本、usage 缺失、MaxInt64+0）不回退。
	t.Run("首帧前非法终帧零次 emit 返回 ErrUpstreamProtocol", func(t *testing.T) {
		badSingleFrame := []struct {
			name string
			line string
		}{
			{
				name: "单帧 done=true + 非空 content + 负数 prompt_eval_count",
				line: `{"model":"qwen","message":{"role":"assistant","content":"不应提前发出的文本"},"done":true,"done_reason":"stop","prompt_eval_count":-1,"eval_count":3}`,
			},
			{
				name: "单帧 done=true + 非空 content + 负数 eval_count",
				line: `{"model":"qwen","message":{"role":"assistant","content":"不应提前发出的文本"},"done":true,"done_reason":"stop","prompt_eval_count":5,"eval_count":-2}`,
			},
			{
				name: "单帧 done=true + 非空 content + MaxInt64+1 溢出",
				line: fmt.Sprintf(`{"model":"qwen","message":{"role":"assistant","content":"不应提前发出的文本"},"done":true,"done_reason":"stop","prompt_eval_count":%d,"eval_count":1}`, int64(math.MaxInt64)),
			},
		}

		for _, tc := range badSingleFrame {
			t.Run(tc.name, func(t *testing.T) {
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					w.Header().Set("Content-Type", "application/x-ndjson")
					_, _ = fmt.Fprintln(w, tc.line)
				}))
				defer srv.Close()

				exec, err := NewOllamaExecutor(srv.URL)
				if err != nil {
					t.Fatalf("NewOllamaExecutor: %v", err)
				}
				defer exec.Close()

				var emitted int
				err = exec.GenerateStream(context.Background(), &inferencev1.GenerateRequest{
					Model:     "qwen",
					MaxTokens: 64,
					Messages:  []*inferencev1.Message{{Role: "user", Content: proto.String("hi")}},
				}, func(chunk *inferencev1.GenerateChunk) error {
					emitted++
					return nil
				})
				if !errors.Is(err, worker.ErrUpstreamProtocol) {
					t.Fatalf("GenerateStream err = %v, want worker.ErrUpstreamProtocol", err)
				}
				if emitted != 0 {
					t.Fatalf("emitted = %d frames before rejecting invalid final chunk, want 0", emitted)
				}
			})
		}
	})

	t.Run("首帧后终帧含尾文本与非法 usage -> 不发送尾文本也不发 FinalChunk", func(t *testing.T) {
		badAfterFirst := []struct {
			name      string
			finalLine string
		}{
			{
				name:      "尾文本 + 负数 token",
				finalLine: `{"model":"qwen","message":{"role":"assistant","content":"非法尾文本"},"done":true,"done_reason":"stop","prompt_eval_count":10,"eval_count":-1}`,
			},
			{
				name:      "尾文本 + MaxInt64+1 溢出",
				finalLine: fmt.Sprintf(`{"model":"qwen","message":{"role":"assistant","content":"非法尾文本"},"done":true,"done_reason":"stop","prompt_eval_count":%d,"eval_count":1}`, int64(math.MaxInt64)),
			},
		}

		for _, tc := range badAfterFirst {
			t.Run(tc.name, func(t *testing.T) {
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					w.Header().Set("Content-Type", "application/x-ndjson")
					_, _ = fmt.Fprintln(w, `{"model":"qwen","message":{"role":"assistant","content":"合法首片"},"done":false}`)
					_, _ = fmt.Fprintln(w, tc.finalLine)
				}))
				defer srv.Close()

				exec, err := NewOllamaExecutor(srv.URL)
				if err != nil {
					t.Fatalf("NewOllamaExecutor: %v", err)
				}
				defer exec.Close()

				var text strings.Builder
				var deltas, finals int
				err = exec.GenerateStream(context.Background(), &inferencev1.GenerateRequest{
					Model:     "qwen",
					MaxTokens: 64,
					Messages:  []*inferencev1.Message{{Role: "user", Content: proto.String("hi")}},
				}, func(chunk *inferencev1.GenerateChunk) error {
					switch p := chunk.Payload.(type) {
					case *inferencev1.GenerateChunk_Delta:
						deltas++
						if p.Delta.Content != nil {
							text.WriteString(*p.Delta.Content)
						}
					case *inferencev1.GenerateChunk_Final:
						finals++
					}
					return nil
				})
				if !errors.Is(err, worker.ErrUpstreamProtocol) {
					t.Fatalf("GenerateStream err = %v, want worker.ErrUpstreamProtocol", err)
				}
				if deltas != 1 || text.String() != "合法首片" || finals != 0 {
					t.Fatalf("deltas=%d text=%q finals=%d, want 1 / 合法首片 / 0", deltas, text.String(), finals)
				}
			})
		}
	})

	t.Run("合法终帧边界全部保留（单帧文本、单帧空串、尾文本、usage缺失、MaxInt64+0）", func(t *testing.T) {
		validCases := []struct {
			name      string
			lines     []string
			wantText  string
			wantTotal *int64
		}{
			{
				name:     "单帧正常文本且 usage 缺失",
				lines:    []string{`{"model":"qwen","message":{"role":"assistant","content":"单帧完成"},"done":true,"done_reason":"stop"}`},
				wantText: "单帧完成",
			},
			{
				name:     "单帧显式空字符串 content",
				lines:    []string{`{"model":"qwen","message":{"role":"assistant","content":""},"done":true,"done_reason":"stop"}`},
				wantText: "",
			},
			{
				name: "已有增量后终帧携带合法尾文本与 MaxInt64+0",
				lines: []string{
					`{"model":"qwen","message":{"role":"assistant","content":"前半"},"done":false}`,
					fmt.Sprintf(`{"model":"qwen","message":{"role":"assistant","content":"尾文本"},"done":true,"done_reason":"stop","prompt_eval_count":%d,"eval_count":0}`, int64(math.MaxInt64)),
				},
				wantText:  "前半尾文本",
				wantTotal: proto.Int64(math.MaxInt64),
			},
		}

		for _, tc := range validCases {
			t.Run(tc.name, func(t *testing.T) {
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					w.Header().Set("Content-Type", "application/x-ndjson")
					for _, l := range tc.lines {
						_, _ = fmt.Fprintln(w, l)
					}
				}))
				defer srv.Close()

				exec, err := NewOllamaExecutor(srv.URL)
				if err != nil {
					t.Fatalf("NewOllamaExecutor: %v", err)
				}
				defer exec.Close()

				var text strings.Builder
				var sawContent bool
				var final *inferencev1.FinalChunk
				err = exec.GenerateStream(context.Background(), &inferencev1.GenerateRequest{
					Model:     "qwen",
					MaxTokens: 64,
					Messages:  []*inferencev1.Message{{Role: "user", Content: proto.String("hi")}},
				}, func(chunk *inferencev1.GenerateChunk) error {
					switch p := chunk.Payload.(type) {
					case *inferencev1.GenerateChunk_Delta:
						if p.Delta.Content != nil {
							sawContent = true
							text.WriteString(*p.Delta.Content)
						}
					case *inferencev1.GenerateChunk_Final:
						final = p.Final
					}
					return nil
				})
				if err != nil {
					t.Fatalf("GenerateStream unexpected err: %v", err)
				}
				if !sawContent || text.String() != tc.wantText {
					t.Fatalf("sawContent=%v text=%q, want true / %q", sawContent, text.String(), tc.wantText)
				}
				if final == nil || final.FinishReason != "stop" {
					t.Fatalf("final = %+v", final)
				}
				if tc.wantTotal == nil {
					if final.Usage != nil {
						t.Fatalf("usage = %+v, want nil", final.Usage)
					}
				} else {
					if final.Usage == nil || final.Usage.TotalTokens == nil || *final.Usage.TotalTokens != *tc.wantTotal {
						t.Fatalf("usage = %+v, want total=%d", final.Usage, *tc.wantTotal)
					}
				}
			})
		}
	})
}

func TestOllamaExecutorNumThreadOptionAndJSONPresence(t *testing.T) {
	// B2-08 回归：验证 options.num_thread 的可选存在性语义：
	//   1. 未配置 num_thread 时，Unary 与 Stream 请求的 JSON options 中绝不得出现 num_thread 键；
	//   2. 显式配置 num_thread=8 时，Unary 与 Stream 请求均同时准确携带 num_predict 与 num_thread；
	//   3. 非法负数 num_thread 在构造阶段直接返回错误。
	t.Run("非法负数 num_thread 构造失败", func(t *testing.T) {
		if _, err := NewOllamaExecutor("http://127.0.0.1:11434", WithOllamaNumThread(-1)); err == nil {
			t.Fatal("NewOllamaExecutor expected error for negative num_thread, got nil")
		}
	})

	runCheck := func(t *testing.T, numThread int, wantPresent bool) {
		t.Helper()
		// 使用缓冲 channel 在 httptest 服务端协程与测试主协程间显式传递每次请求观测到的 options，
		// 避免隐式依赖串行执行消除潜在共享变量读写歧义。
		optionsCh := make(chan map[string]any, 2)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var raw map[string]any
			if err := json.NewDecoder(r.Body).Decode(&raw); err != nil {
				t.Errorf("decode body: %v", err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			opts, _ := raw["options"].(map[string]any)
			optionsCh <- opts
			isStream, _ := raw["stream"].(bool)
			if !isStream {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"model":"qwen","message":{"role":"assistant","content":"ok"},"done":true,"done_reason":"stop"}`))
				return
			}
			w.Header().Set("Content-Type", "application/x-ndjson")
			_, _ = fmt.Fprintln(w, `{"model":"qwen","message":{"role":"assistant","content":"ok"},"done":true,"done_reason":"stop"}`)
		}))
		defer srv.Close()

		var opts []OllamaOption
		if numThread > 0 {
			opts = append(opts, WithOllamaNumThread(numThread))
		}
		exec, err := NewOllamaExecutor(srv.URL, opts...)
		if err != nil {
			t.Fatalf("NewOllamaExecutor: %v", err)
		}
		defer exec.Close()

		assertOpts := func(mode string) {
			t.Helper()
			var gotOptions map[string]any
			select {
			case gotOptions = <-optionsCh:
			case <-time.After(2 * time.Second):
				t.Fatalf("%s timed out waiting for captured options", mode)
			}
			if gotPredict, ok := gotOptions["num_predict"].(float64); !ok || int32(gotPredict) != 128 {
				t.Fatalf("%s options.num_predict = %v, want 128 (options=%v)", mode, gotOptions["num_predict"], gotOptions)
			}
			val, exists := gotOptions["num_thread"]
			if wantPresent {
				if !exists {
					t.Fatalf("%s options missing num_thread (options=%v)", mode, gotOptions)
				}
				if gotThread, ok := val.(float64); !ok || int(gotThread) != numThread {
					t.Fatalf("%s options.num_thread = %v, want %d", mode, val, numThread)
				}
			} else if exists {
				t.Fatalf("%s options unexpectedly included num_thread=%v when unset", mode, val)
			}
		}

		req := &inferencev1.GenerateRequest{
			Model:     "qwen",
			MaxTokens: 128,
			Messages:  []*inferencev1.Message{{Role: "user", Content: proto.String("hi")}},
		}
		if _, err := exec.Generate(context.Background(), req); err != nil {
			t.Fatalf("Generate: %v", err)
		}
		assertOpts("unary")

		if err := exec.GenerateStream(context.Background(), req, func(*inferencev1.GenerateChunk) error { return nil }); err != nil {
			t.Fatalf("GenerateStream: %v", err)
		}
		assertOpts("stream")
	}

	t.Run("未设置 num_thread 时 Unary 与 Stream JSON 字段真正缺失", func(t *testing.T) {
		runCheck(t, 0, false)
	})
	t.Run("设置 num_thread=8 时 Unary 与 Stream 均携带 num_predict 与 num_thread", func(t *testing.T) {
		runCheck(t, 8, true)
	})
}
