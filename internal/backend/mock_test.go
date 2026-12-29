package backend

import (
	"context"
	"errors"
	"testing"
	"time"
	"unicode/utf8"

	inferencev1 "github.com/Li-PengSheng/InferGate/gen/inference/v1"
	"github.com/Li-PengSheng/InferGate/internal/worker"
	"google.golang.org/protobuf/proto"
)

func TestNewMockExecutorRejectsNegativeDelay(t *testing.T) {
	if _, err := NewMockExecutor(-time.Millisecond); err == nil {
		t.Fatal("NewMockExecutor(-1ms) expected error, got nil")
	}
}

func TestMockExecutorEchoesLastUserMessageVerbatim(t *testing.T) {
	// 触发条件：向 0s 时延 Mock 执行器传入多轮对话，末尾 user 消息含中文、换行、前后空格、Emoji 或显式空串。
	// 可观察结果：原样回显最后一条 user 文本、保留 model、finish_reason 为 "stop"、usage 保持 nil。
	exec, err := NewMockExecutor(0)
	if err != nil {
		t.Fatalf("NewMockExecutor(0): %v", err)
	}

	cases := []struct {
		name string
		text string
	}{
		{name: "中文与换行及前后空格", text: "  第一行中文\n第二行 🚀\t  "},
		{name: "显式空字符串", text: ""},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := &inferencev1.GenerateRequest{
				RequestId: "req-mock-1",
				Model:     "mock-echo-v1",
				MaxTokens: 128,
				Messages: []*inferencev1.Message{
					{Role: "system", Content: proto.String("system prompt")},
					{Role: "user", Content: proto.String("earlier user message")},
					{Role: "assistant", Content: proto.String("earlier assistant reply")},
					{Role: "user", Content: proto.String(tc.text)},
				},
			}

			resp, err := exec.Generate(context.Background(), req)
			if err != nil {
				t.Fatalf("Generate() unexpected error: %v", err)
			}
			if resp.Model != "mock-echo-v1" {
				t.Fatalf("resp.Model = %q, want mock-echo-v1", resp.Model)
			}
			if resp.FinishReason != "stop" {
				t.Fatalf("resp.FinishReason = %q, want stop", resp.FinishReason)
			}
			if resp.Usage != nil {
				t.Fatalf("resp.Usage = %+v, want nil (mock must not fabricate usage)", resp.Usage)
			}
			if resp.Message == nil || resp.Message.Role != "assistant" {
				t.Fatalf("resp.Message = %+v, want assistant message", resp.Message)
			}
			if resp.Message.Content == nil || *resp.Message.Content != tc.text {
				t.Fatalf("resp.Message.Content = %v, want %q", resp.Message.Content, tc.text)
			}
		})
	}
}

func TestMockExecutorInvalidMessagesDoNotPanic(t *testing.T) {
	// 触发条件：nil 请求、空消息列表、无 user 消息、或末尾 user 消息缺失 optional content。
	// 可观察结果：返回包装 worker.ErrInvalidRequest 的清晰错误，不发生 panic。
	exec, err := NewMockExecutor(0)
	if err != nil {
		t.Fatalf("NewMockExecutor(0): %v", err)
	}

	cases := []struct {
		name string
		req  *inferencev1.GenerateRequest
	}{
		{name: "nil 请求", req: nil},
		{name: "空消息列表", req: &inferencev1.GenerateRequest{Model: "m", MaxTokens: 16}},
		{
			name: "不包含 user 角色消息",
			req: &inferencev1.GenerateRequest{
				Model:     "m",
				MaxTokens: 16,
				Messages: []*inferencev1.Message{
					{Role: "system", Content: proto.String("only system")},
				},
			},
		},
		{
			name: "末尾 user 消息缺失 optional content",
			req: &inferencev1.GenerateRequest{
				Model:     "m",
				MaxTokens: 16,
				Messages: []*inferencev1.Message{
					{Role: "user", Content: proto.String("earlier ok")},
					{Role: "user", Content: nil},
				},
			},
		},
		{
			name: "消息列表中含 nil 元素且无有效 user 消息",
			req: &inferencev1.GenerateRequest{
				Model:     "m",
				MaxTokens: 16,
				Messages:  []*inferencev1.Message{nil},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resp, err := exec.Generate(context.Background(), tc.req)
			if !errors.Is(err, worker.ErrInvalidRequest) {
				t.Fatalf("Generate() = (%v, %v), want ErrInvalidRequest", resp, err)
			}
		})
	}
}

func TestMockExecutorRespectsContextCancellationAndDeadline(t *testing.T) {
	// 触发条件：
	//   1. 传入已取消 Context 时即使配置 10s 时延也应立即返回 context.Canceled；
	//   2. 在 10s 时延执行中途取消 Context，应立即返回 context.Canceled；
	//   3. 传入 20ms deadline Context，应在远小于 10s 时返回 context.DeadlineExceeded。
	exec, err := NewMockExecutor(10 * time.Second)
	if err != nil {
		t.Fatalf("NewMockExecutor(10s): %v", err)
	}

	req := &inferencev1.GenerateRequest{
		RequestId: "req-cancel",
		Model:     "mock-model",
		MaxTokens: 32,
		Messages: []*inferencev1.Message{
			{Role: "user", Content: proto.String("hello")},
		},
	}

	t.Run("已取消上下文立即返回", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		start := time.Now()
		_, err := exec.Generate(ctx, req)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Generate() err = %v, want context.Canceled", err)
		}
		if elapsed := time.Since(start); elapsed > time.Second {
			t.Fatalf("canceled Generate took %v, expected immediate return", elapsed)
		}
	})

	t.Run("执行中途取消立即中止计时器", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() {
			_, err := exec.Generate(ctx, req)
			done <- err
		}()

		cancel()

		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("Generate() err = %v, want context.Canceled", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("MockExecutor did not abort promptly on context cancellation")
		}
	})

	t.Run("deadline 到期返回 DeadlineExceeded", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()

		_, err := exec.Generate(ctx, req)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Generate() err = %v, want context.DeadlineExceeded", err)
		}
	})
}

func TestMockExecutorNonZeroDelayCompletes(t *testing.T) {
	// 触发条件：10ms 时延且上下文充足。
	// 可观察结果：正常完成并回显文本。
	exec, err := NewMockExecutor(10 * time.Millisecond)
	if err != nil {
		t.Fatalf("NewMockExecutor(10ms): %v", err)
	}
	req := &inferencev1.GenerateRequest{
		Model:     "mock-fast",
		MaxTokens: 16,
		Messages:  []*inferencev1.Message{{Role: "user", Content: proto.String("ok")}},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	resp, err := exec.Generate(ctx, req)
	if err != nil {
		t.Fatalf("Generate() unexpected error: %v", err)
	}
	if resp.Message == nil || resp.Message.Content == nil || *resp.Message.Content != "ok" {
		t.Fatalf("unexpected response: %+v", resp)
	}
}

func TestMockExecutorGenerateStreamMultiFrameAndUTF8(t *testing.T) {
	// 触发条件：向 MockExecutor.GenerateStream 传入含中文、多字节 Emoji、LF/CRLF、空格与显式空串的请求。
	// 可观察结果：
	//   - 首帧为纯角色增量（role="assistant", content=nil）；
	//   - 每个文本分片均为合法 UTF-8（绝不在多字节字符中间截断），拼接后逐字节等于原文本；
	//   - 显式空串保留非 nil 空串 content 增量；
	//   - 尾帧为唯一 FinalChunk（finish_reason="stop", usage=nil）。
	exec, err := NewMockExecutor(0)
	if err != nil {
		t.Fatalf("NewMockExecutor(0): %v", err)
	}

	cases := []struct {
		name      string
		text      string
		minChunks int
	}{
		{name: "中文与Emoji和换行多片切分", text: "  第一行中文\n第二行 🚀🔥👨‍💻\r\n\t\"引号\"\\  ", minChunks: 2},
		{name: "显式空字符串保留存在性", text: "", minChunks: 1},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := &inferencev1.GenerateRequest{
				RequestId: "req-stream-1",
				Model:     "mock",
				MaxTokens: 128,
				Messages: []*inferencev1.Message{
					{Role: "system", Content: proto.String("sys")},
					{Role: "user", Content: proto.String(tc.text)},
				},
			}

			var chunks []*inferencev1.GenerateChunk
			err := exec.GenerateStream(context.Background(), req, func(chunk *inferencev1.GenerateChunk) error {
				chunks = append(chunks, chunk)
				return nil
			})
			if err != nil {
				t.Fatalf("GenerateStream() unexpected error: %v", err)
			}
			if len(chunks) < 2+tc.minChunks {
				t.Fatalf("len(chunks) = %d, want at least %d", len(chunks), 2+tc.minChunks)
			}

			firstDelta, ok := chunks[0].Payload.(*inferencev1.GenerateChunk_Delta)
			if !ok || firstDelta.Delta == nil || firstDelta.Delta.Role == nil || *firstDelta.Delta.Role != "assistant" || firstDelta.Delta.Content != nil {
				t.Fatalf("first chunk = %+v, want role-only assistant delta", chunks[0])
			}

			var joined string
			contentFrames := 0
			finalCount := 0
			for i := 1; i < len(chunks); i++ {
				switch p := chunks[i].Payload.(type) {
				case *inferencev1.GenerateChunk_Delta:
					if finalCount > 0 {
						t.Fatalf("delta emitted after final at index %d", i)
					}
					if p.Delta == nil || p.Delta.Content == nil {
						t.Fatalf("content delta #%d missing content: %+v", i, p.Delta)
					}
					part := *p.Delta.Content
					if !utf8.ValidString(part) {
						t.Fatalf("chunk #%d produced invalid UTF-8 bytes: %x", i, []byte(part))
					}
					joined += part
					contentFrames++
				case *inferencev1.GenerateChunk_Final:
					finalCount++
					if p.Final == nil || p.Final.FinishReason != "stop" || p.Final.Usage != nil {
						t.Fatalf("unexpected final chunk: %+v", p.Final)
					}
				default:
					t.Fatalf("unexpected chunk payload at %d: %+v", i, chunks[i])
				}
			}

			if contentFrames < tc.minChunks {
				t.Fatalf("contentFrames = %d, want >= %d", contentFrames, tc.minChunks)
			}
			if finalCount != 1 {
				t.Fatalf("finalCount = %d, want 1", finalCount)
			}
			if joined != tc.text {
				t.Fatalf("joined content = %q, want %q", joined, tc.text)
			}
		})
	}
}

func TestMockExecutorGenerateStreamCancellationAndEmitError(t *testing.T) {
	req := &inferencev1.GenerateRequest{
		RequestId: "req-stream-cancel",
		Model:     "mock",
		MaxTokens: 32,
		Messages: []*inferencev1.Message{
			{Role: "user", Content: proto.String("第一段第二段第三段第四段")},
		},
	}

	t.Run("emit 失败立即停止生成不再推送后续帧", func(t *testing.T) {
		exec, err := NewMockExecutor(0)
		if err != nil {
			t.Fatalf("NewMockExecutor: %v", err)
		}
		wantErr := errors.New("broken stream send")
		calls := 0
		err = exec.GenerateStream(context.Background(), req, func(chunk *inferencev1.GenerateChunk) error {
			calls++
			if calls == 2 {
				return wantErr
			}
			return nil
		})
		if !errors.Is(err, wantErr) {
			t.Fatalf("GenerateStream() err = %v, want %v", err, wantErr)
		}
		if calls != 2 {
			t.Fatalf("emit calls = %d, want 2 (must stop immediately on emit error)", calls)
		}
	})

	t.Run("执行中途取消立即退出", func(t *testing.T) {
		exec, err := NewMockExecutor(5 * time.Second)
		if err != nil {
			t.Fatalf("NewMockExecutor: %v", err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() {
			done <- exec.GenerateStream(ctx, req, func(chunk *inferencev1.GenerateChunk) error {
				return nil
			})
		}()

		cancel()
		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("GenerateStream() err = %v, want context.Canceled", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("MockExecutor.GenerateStream did not abort promptly on cancel")
		}
	})

	t.Run("非法请求返回 ErrInvalidRequest 且不调用 emit", func(t *testing.T) {
		exec, err := NewMockExecutor(0)
		if err != nil {
			t.Fatalf("NewMockExecutor: %v", err)
		}
		calls := 0
		err = exec.GenerateStream(context.Background(), &inferencev1.GenerateRequest{
			Model:     "mock",
			MaxTokens: 16,
			Messages:  []*inferencev1.Message{{Role: "system", Content: proto.String("sys")}},
		}, func(*inferencev1.GenerateChunk) error {
			calls++
			return nil
		})
		if !errors.Is(err, worker.ErrInvalidRequest) {
			t.Fatalf("err = %v, want ErrInvalidRequest", err)
		}
		if calls != 0 {
			t.Fatalf("emit calls = %d, want 0", calls)
		}
	})
}
