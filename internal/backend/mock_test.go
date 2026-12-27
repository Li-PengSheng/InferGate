package backend

import (
	"context"
	"errors"
	"testing"
	"time"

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
