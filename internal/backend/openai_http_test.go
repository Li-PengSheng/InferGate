package backend

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	inferencev1 "github.com/Li-PengSheng/InferGate/gen/inference/v1"
	"google.golang.org/protobuf/proto"
)

func TestOpenAICompatClientGenerateUnaryToolCallsNullAndUsage(t *testing.T) {
	const upstreamKey = "synthetic-upstream-secret-key"
	var capturedAuth string
	var capturedRawBody []byte

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		capturedAuth = r.Header.Get("Authorization")
		capturedRawBody, _ = io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/json")

		var req struct {
			Model string `json:"model"`
		}
		_ = json.Unmarshal(capturedRawBody, &req)

		switch req.Model {
		case "upstream-tool-model":
			_, _ = w.Write([]byte(`{
				"id":"chatcmpl-remote-1",
				"object":"chat.completion",
				"model":"upstream-tool-model",
				"choices":[{
					"index":0,
					"message":{
						"role":"assistant",
						"content":null,
						"tool_calls":[{
							"id":"call_42",
							"type":"function",
							"function":{"name":"get_status","arguments":"{\"service\":\"api\"}"}
						}]
					},
					"finish_reason":"tool_calls"
				}],
				"usage":{"prompt_tokens":0,"completion_tokens":7,"total_tokens":7}
			}`))
		case "upstream-empty-content":
			_, _ = w.Write([]byte(`{
				"id":"chatcmpl-remote-2",
				"model":"upstream-empty-content",
				"choices":[{
					"index":0,
					"message":{"role":"assistant","content":""},
					"finish_reason":"stop"
				}]
			}`))
		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"error":{"message":"secret upstream model error"}}`))
		}
	}))
	defer srv.Close()

	client, err := NewOpenAICompatClient(srv.URL+"/v1", upstreamKey)
	if err != nil {
		t.Fatalf("NewOpenAICompatClient: %v", err)
	}
	defer client.Close()

	t.Run("合成 tool_calls、tool 消息回填、null content、显式零 usage 与上游独立凭据", func(t *testing.T) {
		req := &inferencev1.GenerateRequest{
			RequestId: "req-1",
			Model:     "upstream-tool-model",
			MaxTokens: 512,
			Messages: []*inferencev1.Message{
				{Role: "user", Content: proto.String("检查服务")},
				{
					Role:    "assistant",
					Content: nil, // 必须编码为 JSON null
					ToolCalls: []*inferencev1.ToolCall{{
						Id:       "call_7",
						Type:     "function",
						Function: &inferencev1.FunctionCall{Name: "get_status", ArgumentsJson: `{"service":"api"}`},
					}},
				},
				{Role: "tool", ToolCallId: "call_7", Content: proto.String("healthy")},
			},
			Tools: []*inferencev1.Tool{{
				Type: "function",
				Function: &inferencev1.FunctionDefinition{
					Name:           "get_status",
					Description:    "check status",
					ParametersJson: `{"type":"object","properties":{"service":{"type":"string"}}}`,
				},
			}},
		}

		resp, err := client.Generate(context.Background(), req)
		if err != nil {
			t.Fatalf("Generate: %v", err)
		}
		if capturedAuth != "Bearer "+upstreamKey {
			t.Fatalf("Authorization = %q, want Bearer <upstreamKey>", capturedAuth)
		}
		// 核对出站 JSON 保留 assistant content:null、tool_call_id 与原始 parameters schema 对象。
		if !strings.Contains(string(capturedRawBody), `"content":null`) {
			t.Fatalf("expected outbound assistant content:null, got %s", string(capturedRawBody))
		}
		if !strings.Contains(string(capturedRawBody), `"tool_call_id":"call_7"`) {
			t.Fatalf("expected outbound tool_call_id, got %s", string(capturedRawBody))
		}
		if resp.Message.Content != nil {
			t.Fatalf("resp.Message.Content = %v, want nil (null semantics)", resp.Message.Content)
		}
		if len(resp.Message.ToolCalls) != 1 || resp.Message.ToolCalls[0].Id != "call_42" ||
			resp.Message.ToolCalls[0].Function.ArgumentsJson != `{"service":"api"}` {
			t.Fatalf("tool_calls = %+v", resp.Message.ToolCalls)
		}
		if resp.Usage == nil || resp.Usage.PromptTokens == nil || *resp.Usage.PromptTokens != 0 ||
			resp.Usage.CompletionTokens == nil || *resp.Usage.CompletionTokens != 7 {
			t.Fatalf("usage = %+v, want prompt=0 completion=7", resp.Usage)
		}
	})

	t.Run("显式空字符串 content 与缺失 usage 语义保真", func(t *testing.T) {
		resp, err := client.Generate(context.Background(), &inferencev1.GenerateRequest{
			Model:     "upstream-empty-content",
			MaxTokens: 64,
			Messages:  []*inferencev1.Message{{Role: "user", Content: proto.String("hi")}},
		})
		if err != nil {
			t.Fatalf("Generate: %v", err)
		}
		if resp.Message.Content == nil || *resp.Message.Content != "" {
			t.Fatalf("content = %v, want non-nil empty string", resp.Message.Content)
		}
		if resp.Usage != nil {
			t.Fatalf("usage = %+v, want nil", resp.Usage)
		}
	})
}

func TestOpenAICompatClientStatusAndSecurityErrors(t *testing.T) {
	cases := []struct {
		name       string
		statusCode int
		body       string
		redirect   bool
		maxResp    int64
		wantKind   UpstreamErrorKind
	}{
		{name: "400 参数错", statusCode: http.StatusBadRequest, body: `{"error":"bad"}`, wantKind: UpstreamErrInvalidRequest},
		{name: "401 凭据错映射为 UpstreamErrAuth", statusCode: http.StatusUnauthorized, body: `{"error":"invalid upstream key"}`, wantKind: UpstreamErrAuth},
		{name: "403 禁止映射为 UpstreamErrAuth", statusCode: http.StatusForbidden, body: `{"error":"forbidden"}`, wantKind: UpstreamErrAuth},
		{name: "404 模型不存在", statusCode: http.StatusNotFound, body: `{"error":"not found"}`, wantKind: UpstreamErrModelNotFound},
		{name: "429 上游限流", statusCode: http.StatusTooManyRequests, body: `{"error":"rate limited"}`, wantKind: UpstreamErrRateLimited},
		{name: "503 上游不可用", statusCode: http.StatusServiceUnavailable, body: `{"error":"unavailable"}`, wantKind: UpstreamErrUnavailable},
		{name: "504 上游超时", statusCode: http.StatusGatewayTimeout, body: `{"error":"timeout"}`, wantKind: UpstreamErrTimeout},
		{name: "500 上游内部错映射为 Protocol", statusCode: http.StatusInternalServerError, body: `{"error":"boom"}`, wantKind: UpstreamErrProtocol},
		{name: "302 重定向被阻断防凭据泄露", redirect: true, wantKind: UpstreamErrProtocol},
		{name: "200 但畸形 JSON", statusCode: http.StatusOK, body: `{bad-json`, wantKind: UpstreamErrProtocol},
		{name: "200 但包含非法 UTF-8", statusCode: http.StatusOK, body: "{\"choices\":[{\"index\":0,\"message\":{\"role\":\"assistant\",\"content\":\"\xff\xfe\"},\"finish_reason\":\"stop\"}]}", wantKind: UpstreamErrProtocol},
		{name: "200 但包含孤立 JSON 代理项", statusCode: http.StatusOK, body: `{"choices":[{"index":0,"message":{"role":"assistant","content":"\uD800"},"finish_reason":"stop"}]}`, wantKind: UpstreamErrProtocol},
		{name: "200 但超过响应大小上限", statusCode: http.StatusOK, body: fmt.Sprintf(`{"choices":[{"index":0,"message":{"role":"assistant","content":"%s"},"finish_reason":"stop"}]}`, strings.Repeat("x", 256)), maxResp: 64, wantKind: UpstreamErrProtocol},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			redirectTargetHit := false
			targetSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				redirectTargetHit = true
				w.WriteHeader(http.StatusOK)
			}))
			defer targetSrv.Close()

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tc.redirect {
					http.Redirect(w, r, targetSrv.URL, http.StatusFound)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.statusCode)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer srv.Close()

			var opts []OpenAICompatOption
			if tc.maxResp > 0 {
				opts = append(opts, WithOpenAIMaxResponseBytes(tc.maxResp))
			}
			client, err := NewOpenAICompatClient(srv.URL+"/v1", "synthetic-secret-xyz", opts...)
			if err != nil {
				t.Fatalf("NewOpenAICompatClient: %v", err)
			}
			defer client.Close()

			_, err = client.Generate(context.Background(), &inferencev1.GenerateRequest{
				Model:     "m",
				MaxTokens: 32,
				Messages:  []*inferencev1.Message{{Role: "user", Content: proto.String("hi")}},
			})
			var ue *UpstreamError
			if !errors.As(err, &ue) {
				t.Fatalf("err = %v (%T), want *UpstreamError", err, err)
			}
			if ue.Kind != tc.wantKind {
				t.Fatalf("Kind = %v, want %v (err=%v)", ue.Kind, tc.wantKind, err)
			}
			if strings.Contains(err.Error(), "synthetic-secret-xyz") || strings.Contains(err.Error(), "invalid upstream key") {
				t.Fatalf("error leaked secret or raw upstream message: %v", err)
			}
			if redirectTargetHit {
				t.Fatal("redirect target was hit; CheckRedirect failed to block redirect")
			}
		})
	}
}

func TestOpenAICompatClientGenerateStreamSSEToolChunksUsageAndErrors(t *testing.T) {
	t.Run("正常 SSE 工具调用参数跨帧分片、注释心跳、尾 usage 与 [DONE]", func(t *testing.T) {
		var receivedIncludeUsage bool
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var req openAIChatRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			receivedIncludeUsage = req.StreamOptions != nil && req.StreamOptions.IncludeUsage

			w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
			flusher := w.(http.Flusher)
			events := []string{
				": keep-alive\n\n",
				`data: {"choices":[{"index":0,"delta":{"role":"assistant","content":null,"tool_calls":[{"index":0,"id":"call_9","type":"function","function":{"name":"lookup","arguments":""}}]},"finish_reason":null}]}` + "\n\n",
				`data: {"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"{\"k\":"}}]},"finish_reason":null}]}` + "\n\n",
				`data: {"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"\"你好\"}"}}]},"finish_reason":null}]}` + "\n\n",
				`data: {"choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}` + "\n\n",
				`data: {"choices":[],"usage":{"prompt_tokens":15,"completion_tokens":0,"total_tokens":15}}` + "\n\n",
				"data: [DONE]\n\n",
			}
			for _, ev := range events {
				_, _ = w.Write([]byte(ev))
				flusher.Flush()
			}
		}))
		defer srv.Close()

		client, err := NewOpenAICompatClient(srv.URL+"/v1", "synthetic-remote-key")
		if err != nil {
			t.Fatalf("NewOpenAICompatClient: %v", err)
		}
		defer client.Close()

		st, err := client.GenerateStream(context.Background(), &inferencev1.GenerateRequest{
			Model:     "remote-model",
			MaxTokens: 128,
			Messages:  []*inferencev1.Message{{Role: "user", Content: proto.String("hi")}},
		}, true)
		if err != nil {
			t.Fatalf("GenerateStream: %v", err)
		}
		defer st.Close()

		if !receivedIncludeUsage {
			t.Fatal("expected stream_options.include_usage=true forwarded to remote upstream")
		}

		var argsBuf strings.Builder
		var final *inferencev1.FinalChunk
		for {
			chunk, err := st.Recv()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				t.Fatalf("Recv: %v", err)
			}
			switch p := chunk.Payload.(type) {
			case *inferencev1.GenerateChunk_Delta:
				if p.Delta.Content != nil {
					t.Fatalf("expected nil content for null tool delta, got %q", *p.Delta.Content)
				}
				for _, tc := range p.Delta.ToolCalls {
					argsBuf.WriteString(tc.ArgumentsDelta)
				}
			case *inferencev1.GenerateChunk_Final:
				if final != nil {
					t.Fatal("received duplicate final chunk")
				}
				final = p.Final
			}
		}

		if argsBuf.String() != `{"k":"你好"}` {
			t.Fatalf("reassembled args = %q, want {\"k\":\"你好\"}", argsBuf.String())
		}
		if final == nil || final.FinishReason != "tool_calls" ||
			final.Usage == nil || final.Usage.CompletionTokens == nil || *final.Usage.CompletionTokens != 0 {
			t.Fatalf("final = %+v", final)
		}
	})

	t.Run("SSE 异常：缺失 DONE、缺失 finish_reason、流内 error 与单事件超限", func(t *testing.T) {
		badStreams := []struct {
			name     string
			body     string
			maxEvent int
		}{
			{
				name: "未收到 [DONE] 即意外 EOF",
				body: "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hi\"},\"finish_reason\":\"stop\"}]}\n\n",
			},
			{
				name: "缺失 finish_reason 直接发 [DONE]",
				body: "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hi\"},\"finish_reason\":null}]}\n\ndata: [DONE]\n\n",
			},
			{
				name: "流内返回 error 对象",
				body: "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hi\"},\"finish_reason\":null}]}\n\ndata: {\"error\":{\"message\":\"upstream crash\"}}\n\n",
			},
			{
				name:     "单条 SSE 事件超过上限",
				body:     fmt.Sprintf("data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"%s\"},\"finish_reason\":null}]}\n\ndata: [DONE]\n\n", strings.Repeat("a", 256)),
				maxEvent: 64,
			},
		}

		for _, tc := range badStreams {
			t.Run(tc.name, func(t *testing.T) {
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					w.Header().Set("Content-Type", "text/event-stream")
					_, _ = w.Write([]byte(tc.body))
				}))
				defer srv.Close()

				var opts []OpenAICompatOption
				if tc.maxEvent > 0 {
					opts = append(opts, WithOpenAIMaxEventBytes(tc.maxEvent))
				}
				client, err := NewOpenAICompatClient(srv.URL+"/v1", "synthetic-remote-key", opts...)
				if err != nil {
					t.Fatalf("NewOpenAICompatClient: %v", err)
				}
				defer client.Close()

				st, err := client.GenerateStream(context.Background(), &inferencev1.GenerateRequest{
					Model:     "m",
					MaxTokens: 32,
					Messages:  []*inferencev1.Message{{Role: "user", Content: proto.String("hi")}},
				}, false)
				if err != nil {
					t.Fatalf("GenerateStream: %v", err)
				}
				defer st.Close()

				var gotErr error
				for {
					chunk, err := st.Recv()
					if err != nil {
						gotErr = err
						break
					}
					if _, isFinal := chunk.Payload.(*inferencev1.GenerateChunk_Final); isFinal {
						t.Fatal("must not emit final chunk on invalid SSE stream")
					}
				}
				var ue *UpstreamError
				if !errors.As(gotErr, &ue) || ue.Kind != UpstreamErrProtocol {
					t.Fatalf("gotErr = %v, want *UpstreamError(Protocol)", gotErr)
				}
			})
		}
	})

	t.Run("取消流上下文立即中止远程 HTTP 读取", func(t *testing.T) {
		firstSent := make(chan struct{})
		serverCanceled := make(chan struct{})
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			flusher := w.(http.Flusher)
			_, _ = w.Write([]byte("data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"c1\"},\"finish_reason\":null}]}\n\n"))
			flusher.Flush()
			close(firstSent)
			<-r.Context().Done()
			close(serverCanceled)
		}))
		defer srv.Close()

		client, err := NewOpenAICompatClient(srv.URL+"/v1", "synthetic-remote-key")
		if err != nil {
			t.Fatalf("NewOpenAICompatClient: %v", err)
		}
		defer client.Close()

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		st, err := client.GenerateStream(ctx, &inferencev1.GenerateRequest{
			Model:     "m",
			MaxTokens: 32,
			Messages:  []*inferencev1.Message{{Role: "user", Content: proto.String("hi")}},
		}, false)
		if err != nil {
			t.Fatalf("GenerateStream: %v", err)
		}
		defer st.Close()

		if _, err := st.Recv(); err != nil {
			t.Fatalf("first Recv: %v", err)
		}
		<-firstSent
		cancel()

		errCh := make(chan error, 1)
		go func() {
			_, err := st.Recv()
			errCh <- err
		}()
		select {
		case err := <-errCh:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("second Recv err = %v, want context.Canceled", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Recv did not exit on cancel")
		}
		select {
		case <-serverCanceled:
		case <-time.After(2 * time.Second):
			t.Fatal("remote upstream handler did not observe cancellation")
		}
	})
}

func TestOpenAICompatStrictSSEBoundariesIndexesAndMIME(t *testing.T) {
	t.Run("P1-03 未由空行结束的 SSE 事件与 EOF 边界绝不伪造成功", func(t *testing.T) {
		badEOFStreams := []struct {
			name string
			body string
		}{
			{
				name: "finish_reason 后 data:[DONE] 无尾空行直接 EOF",
				body: "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hi\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]",
			},
			{
				name: "finish_reason 后 data:[DONE] 仅单换行无空行即 EOF",
				body: "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hi\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n",
			},
			{
				name: "不完整 data 事件后直接 EOF",
				body: "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hi\"},\"finish_reason\":null}]}\n\ndata: {\"choices\":[{\"index\":0",
			},
			{
				name: "event:error 在 EOF 分支无空行不得绕过错误判定",
				body: "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hi\"},\"finish_reason\":\"stop\"}]}\n\nevent: error\ndata: [DONE]",
			},
		}

		for _, tc := range badEOFStreams {
			t.Run(tc.name, func(t *testing.T) {
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
					_, _ = w.Write([]byte(tc.body))
				}))
				defer srv.Close()

				client, err := NewOpenAICompatClient(srv.URL+"/v1", "synthetic-key")
				if err != nil {
					t.Fatalf("NewOpenAICompatClient: %v", err)
				}
				defer client.Close()

				st, err := client.GenerateStream(context.Background(), &inferencev1.GenerateRequest{
					Model:     "m",
					MaxTokens: 32,
					Messages:  []*inferencev1.Message{{Role: "user", Content: proto.String("hi")}},
				}, false)
				if err != nil {
					t.Fatalf("GenerateStream: %v", err)
				}
				defer st.Close()

				var gotErr error
				for {
					ch, err := st.Recv()
					if err != nil {
						gotErr = err
						break
					}
					if _, isFinal := ch.Payload.(*inferencev1.GenerateChunk_Final); isFinal {
						t.Fatal("must not emit FinalChunk when SSE event lacked terminating blank line")
					}
				}
				var ue *UpstreamError
				if !errors.As(gotErr, &ue) || ue.Kind != UpstreamErrProtocol {
					t.Fatalf("gotErr = %v, want *UpstreamError(Protocol)", gotErr)
				}
			})
		}

		t.Run("正常 CRLF 分隔的 SSE 流与 [DONE] 成功完成", func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
				_, _ = w.Write([]byte(
					"data: {\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"crlf\"},\"finish_reason\":null}]}\r\n\r\n" +
						"data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\r\n\r\n" +
						"data: [DONE]\r\n\r\n",
				))
			}))
			defer srv.Close()

			client, err := NewOpenAICompatClient(srv.URL+"/v1", "synthetic-key")
			if err != nil {
				t.Fatalf("NewOpenAICompatClient: %v", err)
			}
			defer client.Close()

			st, err := client.GenerateStream(context.Background(), &inferencev1.GenerateRequest{
				Model:     "m",
				MaxTokens: 32,
				Messages:  []*inferencev1.Message{{Role: "user", Content: proto.String("hi")}},
			}, false)
			if err != nil {
				t.Fatalf("GenerateStream: %v", err)
			}
			defer st.Close()

			var sawFinal bool
			for {
				ch, err := st.Recv()
				if errors.Is(err, io.EOF) {
					break
				}
				if err != nil {
					t.Fatalf("Recv: %v", err)
				}
				if _, ok := ch.Payload.(*inferencev1.GenerateChunk_Final); ok {
					sawFinal = true
				}
			}
			if !sawFinal {
				t.Fatal("expected FinalChunk for valid CRLF stream")
			}
		})
	})

	t.Run("P1-04 ToolCallDelta 禁止盲猜缺失 index 并支持多工具交错与空参数兼容", func(t *testing.T) {
		t.Run("两个工具调用交错分片与仅剩 index=1 参数分片精确归位", func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = w.Write([]byte(
					`data: {"choices":[{"index":0,"delta":{"role":"assistant","tool_calls":[{"index":0,"id":"c0","type":"function","function":{"name":"f0","arguments":""}},{"index":1,"id":"c1","type":"function","function":{"name":"f1","arguments":""}}]},"finish_reason":null}]}` + "\n\n" +
						`data: {"choices":[{"index":0,"delta":{"tool_calls":[{"index":1,"function":{"arguments":"{\"b\":"}}]},"finish_reason":null}]}` + "\n\n" +
						`data: {"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"{\"a\":1}"}}]},"finish_reason":null}]}` + "\n\n" +
						`data: {"choices":[{"index":0,"delta":{"tool_calls":[{"index":1,"function":{"arguments":""}}]},"finish_reason":null}]}` + "\n\n" +
						`data: {"choices":[{"index":0,"delta":{"tool_calls":[{"index":1,"function":{"arguments":"2}"}}]},"finish_reason":null}]}` + "\n\n" +
						`data: {"choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}` + "\n\n" +
						"data: [DONE]\n\n",
				))
			}))
			defer srv.Close()

			client, err := NewOpenAICompatClient(srv.URL+"/v1", "synthetic-key")
			if err != nil {
				t.Fatalf("NewOpenAICompatClient: %v", err)
			}
			defer client.Close()

			st, err := client.GenerateStream(context.Background(), &inferencev1.GenerateRequest{
				Model:     "m",
				MaxTokens: 32,
				Messages:  []*inferencev1.Message{{Role: "user", Content: proto.String("hi")}},
			}, false)
			if err != nil {
				t.Fatalf("GenerateStream: %v", err)
			}
			defer st.Close()

			argsByIdx := map[int32]string{}
			for {
				ch, err := st.Recv()
				if errors.Is(err, io.EOF) {
					break
				}
				if err != nil {
					t.Fatalf("Recv: %v", err)
				}
				if d, ok := ch.Payload.(*inferencev1.GenerateChunk_Delta); ok {
					for _, tc := range d.Delta.ToolCalls {
						argsByIdx[tc.Index] += tc.ArgumentsDelta
					}
				}
			}
			if argsByIdx[0] != `{"a":1}` || argsByIdx[1] != `{"b":2}` {
				t.Fatalf("argsByIdx = %+v, want 0:{\"a\":1} 1:{\"b\":2}", argsByIdx)
			}
		})

		t.Run("缺失 index 或负数 index 必须拒绝而非推断数组下标", func(t *testing.T) {
			cases := []struct {
				name string
				body string
			}{
				{
					name: "缺失 index",
					body: `data: {"choices":[{"index":0,"delta":{"tool_calls":[{"function":{"arguments":"{\"x\":1}"}}]},"finish_reason":null}]}` + "\n\n" +
						`data: {"choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}` + "\n\ndata: [DONE]\n\n",
				},
				{
					name: "负数 index",
					body: `data: {"choices":[{"index":0,"delta":{"tool_calls":[{"index":-1,"function":{"arguments":"{}"}}]},"finish_reason":null}]}` + "\n\n" +
						`data: {"choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}` + "\n\ndata: [DONE]\n\n",
				},
			}
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						w.Header().Set("Content-Type", "text/event-stream")
						_, _ = w.Write([]byte(tc.body))
					}))
					defer srv.Close()

					client, err := NewOpenAICompatClient(srv.URL+"/v1", "synthetic-key")
					if err != nil {
						t.Fatalf("NewOpenAICompatClient: %v", err)
					}
					defer client.Close()

					st, err := client.GenerateStream(context.Background(), &inferencev1.GenerateRequest{
						Model:     "m",
						MaxTokens: 32,
						Messages:  []*inferencev1.Message{{Role: "user", Content: proto.String("hi")}},
					}, false)
					if err != nil {
						t.Fatalf("GenerateStream: %v", err)
					}
					defer st.Close()

					_, err = st.Recv()
					var ue *UpstreamError
					if !errors.As(err, &ue) || ue.Kind != UpstreamErrProtocol {
						t.Fatalf("Recv err = %v, want *UpstreamError(Protocol)", err)
					}
				})
			}
		})
	})

	t.Run("P1-05 单候选 choice.index 非零拒绝与流式跨候选混合拒绝", func(t *testing.T) {
		t.Run("Unary 显式非零 choice.index 被拒绝", func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"choices":[{"index":1,"message":{"role":"assistant","content":"hi"},"finish_reason":"stop"}]}`))
			}))
			defer srv.Close()

			client, err := NewOpenAICompatClient(srv.URL+"/v1", "synthetic-key")
			if err != nil {
				t.Fatalf("NewOpenAICompatClient: %v", err)
			}
			defer client.Close()

			_, err = client.Generate(context.Background(), &inferencev1.GenerateRequest{
				Model:     "m",
				MaxTokens: 32,
				Messages:  []*inferencev1.Message{{Role: "user", Content: proto.String("hi")}},
			})
			var ue *UpstreamError
			if !errors.As(err, &ue) || ue.Kind != UpstreamErrProtocol {
				t.Fatalf("Generate err = %v, want *UpstreamError(Protocol)", err)
			}
		})

		t.Run("Streaming 混入 index=1 候选被拒绝", func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = w.Write([]byte(
					`data: {"choices":[{"index":0,"delta":{"content":"a"},"finish_reason":null}]}` + "\n\n" +
						`data: {"choices":[{"index":1,"delta":{"content":"b"},"finish_reason":"stop"}]}` + "\n\n" +
						"data: [DONE]\n\n",
				))
			}))
			defer srv.Close()

			client, err := NewOpenAICompatClient(srv.URL+"/v1", "synthetic-key")
			if err != nil {
				t.Fatalf("NewOpenAICompatClient: %v", err)
			}
			defer client.Close()

			st, err := client.GenerateStream(context.Background(), &inferencev1.GenerateRequest{
				Model:     "m",
				MaxTokens: 32,
				Messages:  []*inferencev1.Message{{Role: "user", Content: proto.String("hi")}},
			}, false)
			if err != nil {
				t.Fatalf("GenerateStream: %v", err)
			}
			defer st.Close()

			if _, err := st.Recv(); err != nil {
				t.Fatalf("first Recv: %v", err)
			}
			_, err = st.Recv()
			var ue *UpstreamError
			if !errors.As(err, &ue) || ue.Kind != UpstreamErrProtocol {
				t.Fatalf("second Recv err = %v, want *UpstreamError(Protocol)", err)
			}
		})
	})

	t.Run("P2-01 P2-04 P2-05 MIME精确解析、大量短data行有界防护与非法空choice拒绝", func(t *testing.T) {
		t.Run("P2-01 非法媒体类型 text/event-stream-evil 建流前拒绝", func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream-evil")
				_, _ = w.Write([]byte("data: [DONE]\n\n"))
			}))
			defer srv.Close()

			client, err := NewOpenAICompatClient(srv.URL+"/v1", "synthetic-key")
			if err != nil {
				t.Fatalf("NewOpenAICompatClient: %v", err)
			}
			defer client.Close()

			_, err = client.GenerateStream(context.Background(), &inferencev1.GenerateRequest{
				Model:     "m",
				MaxTokens: 32,
				Messages:  []*inferencev1.Message{{Role: "user", Content: proto.String("hi")}},
			}, false)
			var ue *UpstreamError
			if !errors.As(err, &ue) || ue.Kind != UpstreamErrProtocol {
				t.Fatalf("GenerateStream err = %v, want *UpstreamError(Protocol)", err)
			}
		})

		t.Run("P2-04 大量极短 data: 空行前置合法 JSON 仍按原始字节上限有界拒绝", func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				// 30 条 "data:\n"（180 字节）后紧跟合法 JSON 行（约 70 字节）：
				// 拼接后的有效载荷仅含 30 个 '\n' + JSON（< 128 字节），若仅按载荷计数会放行并合法解析，
				// 按原始行字节数计数（250 > 128）则必须立即触发有界拒绝。
				_, _ = w.Write([]byte(
					strings.Repeat("data:\n", 30) +
						`data: {"choices":[{"index":0,"delta":{"content":"x"},"finish_reason":"stop"}]}` + "\n\n" +
						"data: [DONE]\n\n",
				))
			}))
			defer srv.Close()

			client, err := NewOpenAICompatClient(srv.URL+"/v1", "synthetic-key", WithOpenAIMaxEventBytes(128))
			if err != nil {
				t.Fatalf("NewOpenAICompatClient: %v", err)
			}
			defer client.Close()

			st, err := client.GenerateStream(context.Background(), &inferencev1.GenerateRequest{
				Model:     "m",
				MaxTokens: 32,
				Messages:  []*inferencev1.Message{{Role: "user", Content: proto.String("hi")}},
			}, false)
			if err != nil {
				t.Fatalf("GenerateStream: %v", err)
			}
			defer st.Close()

			_, err = st.Recv()
			var ue *UpstreamError
			if !errors.As(err, &ue) || ue.Kind != UpstreamErrProtocol {
				t.Fatalf("Recv err = %v, want *UpstreamError(Protocol)", err)
			}
		})

		t.Run("P2-05 choice 缺失 delta/finish_reason/usage 时拒绝而非静默跳过", func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = w.Write([]byte(
					`data: {"choices":[{"index":0}]}` + "\n\n" +
						`data: {"choices":[{"index":0,"delta":{"content":"ok"},"finish_reason":"stop"}]}` + "\n\n" +
						"data: [DONE]\n\n",
				))
			}))
			defer srv.Close()

			client, err := NewOpenAICompatClient(srv.URL+"/v1", "synthetic-key")
			if err != nil {
				t.Fatalf("NewOpenAICompatClient: %v", err)
			}
			defer client.Close()

			st, err := client.GenerateStream(context.Background(), &inferencev1.GenerateRequest{
				Model:     "m",
				MaxTokens: 32,
				Messages:  []*inferencev1.Message{{Role: "user", Content: proto.String("hi")}},
			}, false)
			if err != nil {
				t.Fatalf("GenerateStream: %v", err)
			}
			defer st.Close()

			_, err = st.Recv()
			var ue *UpstreamError
			if !errors.As(err, &ue) || ue.Kind != UpstreamErrProtocol {
				t.Fatalf("Recv err = %v, want *UpstreamError(Protocol)", err)
			}
		})
	})

	t.Run("P2-01 远程无操作空 delta 兼容边界：合法流容忍跳过，单独出现仍零帧拒绝", func(t *testing.T) {
		t.Run("合法流中夹带无操作 delta:{} 与显式空串及 finish_reason 均正常完成", func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
				_, _ = w.Write([]byte(
					`data: {"choices":[{"index":0,"delta":{},"finish_reason":null}]}` + "\n\n" +
						`data: {"choices":[{"index":0,"delta":{"role":"assistant","content":""},"finish_reason":null}]}` + "\n\n" +
						`data: {"choices":[{"index":0,"delta":{"content":"ok"},"finish_reason":null}]}` + "\n\n" +
						`data: {"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}` + "\n\n" +
						"data: [DONE]\n\n",
				))
			}))
			defer srv.Close()

			client, err := NewOpenAICompatClient(srv.URL+"/v1", "synthetic-key")
			if err != nil {
				t.Fatalf("NewOpenAICompatClient: %v", err)
			}
			defer client.Close()

			st, err := client.GenerateStream(context.Background(), &inferencev1.GenerateRequest{
				Model:     "m",
				MaxTokens: 32,
				Messages:  []*inferencev1.Message{{Role: "user", Content: proto.String("hi")}},
			}, false)
			if err != nil {
				t.Fatalf("GenerateStream: %v", err)
			}
			defer st.Close()

			var deltas []*inferencev1.DeltaChunk
			var final *inferencev1.FinalChunk
			for {
				ch, err := st.Recv()
				if errors.Is(err, io.EOF) {
					break
				}
				if err != nil {
					t.Fatalf("Recv: %v", err)
				}
				switch p := ch.Payload.(type) {
				case *inferencev1.GenerateChunk_Delta:
					deltas = append(deltas, p.Delta)
				case *inferencev1.GenerateChunk_Final:
					final = p.Final
				}
			}
			// 仅 2 条有效 delta（显式空串 + "ok"），无操作 delta:{} 不产生虚假帧。
			if len(deltas) != 2 || deltas[0].Content == nil || *deltas[0].Content != "" || deltas[1].GetContent() != "ok" {
				t.Fatalf("deltas = %+v, want [\"\", \"ok\"]", deltas)
			}
			if final == nil || final.FinishReason != "stop" {
				t.Fatalf("final = %+v", final)
			}
		})

		t.Run("仅含无操作 delta:{} 后直接 [DONE] 或 EOF -> 零帧拒绝", func(t *testing.T) {
			for _, tc := range []struct {
				name string
				body string
			}{
				{
					name: "空 delta 后直接 [DONE]",
					body: `data: {"choices":[{"index":0,"delta":{}}]}` + "\n\ndata: [DONE]\n\n",
				},
				{
					name: "空 delta 后直接 EOF",
					body: `data: {"choices":[{"index":0,"delta":{}}]}` + "\n\n",
				},
			} {
				t.Run(tc.name, func(t *testing.T) {
					srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
						_, _ = w.Write([]byte(tc.body))
					}))
					defer srv.Close()

					client, err := NewOpenAICompatClient(srv.URL+"/v1", "synthetic-key")
					if err != nil {
						t.Fatalf("NewOpenAICompatClient: %v", err)
					}
					defer client.Close()

					st, err := client.GenerateStream(context.Background(), &inferencev1.GenerateRequest{
						Model:     "m",
						MaxTokens: 32,
						Messages:  []*inferencev1.Message{{Role: "user", Content: proto.String("hi")}},
					}, false)
					if err != nil {
						t.Fatalf("GenerateStream: %v", err)
					}
					defer st.Close()

					ch, err := st.Recv()
					var ue *UpstreamError
					if ch != nil || !errors.As(err, &ue) || ue.Kind != UpstreamErrProtocol {
						t.Fatalf("Recv = (%+v, %v), want (nil, *UpstreamError(Protocol))", ch, err)
					}
				})
			}
		})
	})
}
