package integration

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	inferencev1 "github.com/Li-PengSheng/InferGate/gen/inference/v1"
	"github.com/Li-PengSheng/InferGate/internal/config"
)

func TestGatewayWorkerOllamaAndRemoteBackendsEndToEnd(t *testing.T) {
	// 真实双进程 + 受控回环 HTTP 上游端到端验收：
	//   1. Gateway -> gRPC Worker(backend=ollama) -> Ollama /api/chat Unary 与流式 NDJSON -> SSE；
	//   2. Ollama 不支持的 tools 字段在准入前即返回 400 且不触达 Ollama；
	//   3. Gateway -> 远程 OpenAI 兼容 /v1/chat/completions Unary 与流式 SSE（含合成 tool_calls / null / 分片参数 / 独立上游凭据）；
	//   4. 本地池与远程池并发严格隔离（各自满载互不阻塞）；
	//   5. 客户端中途断开 Ollama 流式请求后，取消传播直达 Ollama HTTP 且 Worker active_requests 归零；
	//   6. 真实停止 Worker 进程后，本地池返回 503，远程池 Unary 与 Streaming 仍正常返回 200。
	const (
		remoteSecretKey = "synthetic-b2-remote-upstream-key"
		localAlias      = "local-ollama"
		localUpstream   = "qwen2.5:3b"
		remoteAlias     = "remote-chat"
		remoteUpstream  = "remote-gpt-v1"
	)

	var (
		ollamaHits      atomic.Int32
		ollamaBlockMu   sync.Mutex
		ollamaBlockCh   chan struct{}
		ollamaEnteredCh chan struct{}
		ollamaCancelCh  = make(chan struct{}, 2)

		remoteBlockMu   sync.Mutex
		remoteBlockCh   chan struct{}
		remoteEnteredCh chan struct{}
		remoteLastAuth  atomic.Value
	)

	ollamaSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ollamaHits.Add(1)
		if r.URL.Path != "/api/chat" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		var req struct {
			Model    string `json:"model"`
			Stream   bool   `json:"stream"`
			Messages []struct {
				Role    string `json:"role"`
				Content string `json:"content"`
			} `json:"messages"`
			Options struct {
				NumPredict int32 `json:"num_predict"`
			} `json:"options"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if req.Model != localUpstream {
			w.WriteHeader(http.StatusNotFound)
			return
		}

		// 若测试开启了阻塞门闩，先通知已进入再等待释放或取消。
		ollamaBlockMu.Lock()
		blockCh := ollamaBlockCh
		enteredCh := ollamaEnteredCh
		ollamaBlockMu.Unlock()
		if blockCh != nil {
			if enteredCh != nil {
				select {
				case enteredCh <- struct{}{}:
				default:
				}
			}
			if req.Stream {
				w.Header().Set("Content-Type", "application/x-ndjson")
				flusher := w.(http.Flusher)
				_, _ = fmt.Fprintln(w, `{"model":"qwen2.5:3b","message":{"role":"assistant","content":"第一片"},"done":false}`)
				flusher.Flush()
			}
			select {
			case <-blockCh:
			case <-r.Context().Done():
				select {
				case ollamaCancelCh <- struct{}{}:
				default:
				}
				return
			}
		}

		if !req.Stream {
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(
				w,
				`{"model":"%s","message":{"role":"assistant","content":"本地回复：你好 🚀\nnum_predict=%d"},"done":true,"done_reason":"stop","prompt_eval_count":11,"eval_count":6}`,
				req.Model, req.Options.NumPredict,
			)
			return
		}

		w.Header().Set("Content-Type", "application/x-ndjson")
		flusher := w.(http.Flusher)
		_, _ = fmt.Fprintln(w, `{"model":"qwen2.5:3b","message":{"role":"assistant","content":"本地流："},"done":false}`)
		flusher.Flush()
		time.Sleep(40 * time.Millisecond)
		_, _ = fmt.Fprintln(w, `{"model":"qwen2.5:3b","message":{"role":"assistant","content":"你好世界 🌍\n结束"},"done":false}`)
		flusher.Flush()
		_, _ = fmt.Fprintln(w, `{"model":"qwen2.5:3b","message":{"role":"assistant","content":""},"done":true,"done_reason":"stop","prompt_eval_count":7,"eval_count":5}`)
		flusher.Flush()
	}))
	defer ollamaSrv.Close()

	remoteSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/chat/completions" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		remoteLastAuth.Store(r.Header.Get("Authorization"))
		var req struct {
			Model  string `json:"model"`
			Stream bool   `json:"stream"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if req.Model != remoteUpstream {
			w.WriteHeader(http.StatusNotFound)
			return
		}

		remoteBlockMu.Lock()
		blockCh := remoteBlockCh
		enteredCh := remoteEnteredCh
		remoteBlockMu.Unlock()
		if blockCh != nil {
			if enteredCh != nil {
				select {
				case enteredCh <- struct{}{}:
				default:
				}
			}
			select {
			case <-blockCh:
			case <-r.Context().Done():
				return
			}
		}

		if !req.Stream {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{
				"id":"up-remote-1",
				"model":"remote-gpt-v1",
				"choices":[{
					"index":0,
					"message":{
						"role":"assistant",
						"content":null,
						"tool_calls":[{
							"id":"call_b2_1",
							"type":"function",
							"function":{"name":"query_metric","arguments":"{\"target\":\"gpu\"}"}
						}]
					},
					"finish_reason":"tool_calls"
				}],
				"usage":{"prompt_tokens":14,"completion_tokens":0,"total_tokens":14}
			}`))
			return
		}

		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		flusher := w.(http.Flusher)
		events := []string{
			`data: {"choices":[{"index":0,"delta":{"role":"assistant","content":null,"tool_calls":[{"index":0,"id":"call_s1","type":"function","function":{"name":"query_metric","arguments":""}}]},"finish_reason":null}]}` + "\n\n",
			`data: {"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"{\"target\":"}}]},"finish_reason":null}]}` + "\n\n",
			`data: {"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"\"worker\"}"}}]},"finish_reason":null}]}` + "\n\n",
			`data: {"choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}` + "\n\n",
			`data: {"choices":[],"usage":{"prompt_tokens":9,"completion_tokens":4,"total_tokens":13}}` + "\n\n",
			"data: [DONE]\n\n",
		}
		for _, ev := range events {
			_, _ = w.Write([]byte(ev))
			flusher.Flush()
		}
	}))
	defer remoteSrv.Close()

	c := startDualProcessCluster(
		t,
		map[string]string{
			config.EnvGatewayModelAlias:             localAlias,
			config.EnvGatewayUpstreamModel:          localUpstream,
			config.EnvGatewayDefaultMaxTokens:       "256",
			config.EnvGatewayMaxOutputTokens:        "1024",
			config.EnvGatewayRequestTimeout:         "10s",
			config.EnvGatewayRemoteBaseURL:          remoteSrv.URL + "/v1",
			config.EnvGatewayRemoteAPIKey:           remoteSecretKey,
			config.EnvGatewayRemoteModelAlias:       remoteAlias,
			config.EnvGatewayRemoteUpstreamModel:    remoteUpstream,
			config.EnvGatewayRemoteMaxConcurrency:   "1",
			config.EnvGatewayRemoteQueueCapacity:    "0",
			config.EnvGatewayRemoteDefaultMaxTokens: "512",
			config.EnvGatewayRemoteMaxOutputTokens:  "2048",
			config.EnvGatewayRemoteRequestTimeout:   "10s",
		},
		map[string]string{
			config.EnvWorkerBackend:        config.WorkerBackendOllama,
			config.EnvWorkerOllamaBaseURL:  ollamaSrv.URL,
			config.EnvWorkerMaxConcurrency: "1",
		},
	)

	doChat := func(t *testing.T, payload string) (int, string) {
		t.Helper()
		statusCode, _, raw, err := doChatRequest(
			t,
			context.Background(),
			c.httpClient,
			c.gwAddr,
			"Bearer "+testGatewayAPIKey,
			strings.NewReader(payload),
			false,
		)
		if err != nil {
			t.Fatalf("doChatRequest failed: %v", err)
		}
		return statusCode, string(raw)
	}

	t.Run("1. Ollama Unary 经 gRPC Worker 保留中文Emoji换行别名与 usage", func(t *testing.T) {
		statusCode, body := doChat(t, `{"model":"local-ollama","messages":[{"role":"user","content":"你好"}],"max_tokens":128}`)
		if statusCode != http.StatusOK {
			t.Fatalf("status = %d, want 200 (body=%s)", statusCode, body)
		}
		if !strings.Contains(body, `"model":"local-ollama"`) || strings.Contains(body, localUpstream) {
			t.Fatalf("model alias leak: %s", body)
		}
		if !strings.Contains(body, "本地回复：你好 🚀\\nnum_predict=128") || !strings.Contains(body, `"total_tokens":17`) {
			t.Fatalf("unexpected body: %s", body)
		}
	})

	t.Run("2. Ollama 流式 NDJSON 转 SSE 逐事件输出与唯一 DONE", func(t *testing.T) {
		resp, err := doOpenStreamRequest(t, context.Background(), c.httpClient, c.gwAddr,
			`{"model":"local-ollama","messages":[{"role":"user","content":"流式"}],"stream":true,"stream_options":{"include_usage":true}}`)
		if err != nil {
			t.Fatalf("open stream: %v", err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			raw, _ := io.ReadAll(resp.Body)
			t.Fatalf("status = %d, want 200 (body=%s)", resp.StatusCode, string(raw))
		}
		reader := bufio.NewReader(resp.Body)
		var events []string
		for {
			ev, err := readNextSSEEvent(reader)
			if err == io.EOF {
				break
			}
			if err != nil {
				t.Fatalf("readNextSSEEvent: %v", err)
			}
			events = append(events, ev)
		}
		joined := strings.Join(events, "\n")
		if len(events) < 4 || events[len(events)-1] != "[DONE]" {
			t.Fatalf("events = %v", events)
		}
		if !strings.Contains(joined, "本地流：") || !strings.Contains(joined, "你好世界 🌍\\n结束") || !strings.Contains(joined, `"total_tokens":12`) {
			t.Fatalf("unexpected SSE events: %s", joined)
		}
	})

	t.Run("3. Ollama 不支持的 tools 字段准入前拒绝 400 且不发往 Ollama", func(t *testing.T) {
		beforeHits := ollamaHits.Load()
		statusCode, body := doChat(t, `{
			"model":"local-ollama",
			"messages":[{"role":"user","content":"hi"}],
			"tools":[{"type":"function","function":{"name":"f","parameters":{"type":"object"}}}]
		}`)
		if statusCode != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400 (body=%s)", statusCode, body)
		}
		if ollamaHits.Load() != beforeHits {
			t.Fatalf("ollamaHits increased from %d to %d on unsupported tools request", beforeHits, ollamaHits.Load())
		}
	})

	t.Run("4. 远程池 Unary 与 Streaming 合成工具调用、分片参数、null 语义与凭据隔离", func(t *testing.T) {
		statusCode, body := doChat(t, `{
			"model":"remote-chat",
			"messages":[
				{"role":"user","content":"查指标"},
				{"role":"assistant","content":null,"tool_calls":[{"id":"call_0","type":"function","function":{"name":"query_metric","arguments":"{\"target\":\"cpu\"}"}}]},
				{"role":"tool","tool_call_id":"call_0","content":"42%"}
			]
		}`)
		if statusCode != http.StatusOK {
			t.Fatalf("remote unary status = %d, want 200 (body=%s)", statusCode, body)
		}
		if gotAuth, _ := remoteLastAuth.Load().(string); gotAuth != "Bearer "+remoteSecretKey {
			t.Fatalf("remote upstream auth = %q, want Bearer <remoteSecretKey>", gotAuth)
		}
		if !strings.Contains(body, `"model":"remote-chat"`) || strings.Contains(body, remoteUpstream) {
			t.Fatalf("remote unary leaked upstream model: %s", body)
		}
		if !strings.Contains(body, `"content":null`) || !strings.Contains(body, `"completion_tokens":0`) || !strings.Contains(body, `"id":"call_b2_1"`) {
			t.Fatalf("remote unary missing tool/null/zero-usage fields: %s", body)
		}

		// 流式工具参数分片。
		sResp, err := doOpenStreamRequest(t, context.Background(), c.httpClient, c.gwAddr,
			`{"model":"remote-chat","messages":[{"role":"user","content":"流式工具"}],"stream":true,"stream_options":{"include_usage":true}}`)
		if err != nil {
			t.Fatalf("open remote stream: %v", err)
		}
		defer sResp.Body.Close()
		if sResp.StatusCode != http.StatusOK {
			raw, _ := io.ReadAll(sResp.Body)
			t.Fatalf("remote stream status = %d, want 200 (body=%s)", sResp.StatusCode, string(raw))
		}
		reader := bufio.NewReader(sResp.Body)
		var events []string
		for {
			ev, err := readNextSSEEvent(reader)
			if err == io.EOF {
				break
			}
			if err != nil {
				t.Fatalf("readNextSSEEvent: %v", err)
			}
			events = append(events, ev)
		}
		joined := strings.Join(events, "\n")
		if len(events) < 5 || events[len(events)-1] != "[DONE]" {
			t.Fatalf("remote SSE events = %v", events)
		}
		if !strings.Contains(joined, `"id":"call_s1"`) || !strings.Contains(joined, `"finish_reason":"tool_calls"`) || !strings.Contains(joined, `"total_tokens":13`) {
			t.Fatalf("remote SSE missing tool_calls/usage: %s", joined)
		}
	})

	t.Run("5. 本地池满载不阻断远程池，远程池满载不阻断本地池", func(t *testing.T) {
		// 5a: 占满本地 Worker（MaxConcurrency=1）。
		oBlock := make(chan struct{})
		oEntered := make(chan struct{}, 1)
		ollamaBlockMu.Lock()
		ollamaBlockCh = oBlock
		ollamaEnteredCh = oEntered
		ollamaBlockMu.Unlock()

		local1Done := make(chan int, 1)
		go func() {
			code, _ := doChat(t, `{"model":"local-ollama","messages":[{"role":"user","content":"hold"}]}`)
			local1Done <- code
		}()
		<-oEntered

		codeLocal2, bodyLocal2 := doChat(t, `{"model":"local-ollama","messages":[{"role":"user","content":"second"}]}`)
		if codeLocal2 != http.StatusTooManyRequests || !strings.Contains(bodyLocal2, `"code":"capacity_full"`) {
			t.Fatalf("second local while saturated = (%d, %s), want 429 capacity_full", codeLocal2, bodyLocal2)
		}
		codeRemoteOK, bodyRemoteOK := doChat(t, `{"model":"remote-chat","messages":[{"role":"user","content":"concurrent"}]}`)
		if codeRemoteOK != http.StatusOK {
			t.Fatalf("remote while local full = (%d, %s), want 200", codeRemoteOK, bodyRemoteOK)
		}

		ollamaBlockMu.Lock()
		ollamaBlockCh = nil
		ollamaEnteredCh = nil
		ollamaBlockMu.Unlock()
		close(oBlock)
		if code := <-local1Done; code != http.StatusOK {
			t.Fatalf("local1 status = %d, want 200", code)
		}

		// 5b: 占满远程池（RemoteMaxConcurrency=1）。
		rBlock := make(chan struct{})
		rEntered := make(chan struct{}, 1)
		remoteBlockMu.Lock()
		remoteBlockCh = rBlock
		remoteEnteredCh = rEntered
		remoteBlockMu.Unlock()

		remote1Done := make(chan int, 1)
		go func() {
			code, _ := doChat(t, `{"model":"remote-chat","messages":[{"role":"user","content":"hold-remote"}]}`)
			remote1Done <- code
		}()
		<-rEntered

		codeRemote2, bodyRemote2 := doChat(t, `{"model":"remote-chat","messages":[{"role":"user","content":"second-remote"}]}`)
		if codeRemote2 != http.StatusTooManyRequests || !strings.Contains(bodyRemote2, `"code":"remote_capacity_full"`) {
			t.Fatalf("second remote while full = (%d, %s), want 429 remote_capacity_full", codeRemote2, bodyRemote2)
		}
		codeLocalOK, bodyLocalOK := doChat(t, `{"model":"local-ollama","messages":[{"role":"user","content":"local-ok"}]}`)
		if codeLocalOK != http.StatusOK {
			t.Fatalf("local while remote full = (%d, %s), want 200", codeLocalOK, bodyLocalOK)
		}

		remoteBlockMu.Lock()
		remoteBlockCh = nil
		remoteEnteredCh = nil
		remoteBlockMu.Unlock()
		close(rBlock)
		if code := <-remote1Done; code != http.StatusOK {
			t.Fatalf("remote1 status = %d, want 200", code)
		}
	})

	t.Run("6. 客户端中途断开 Ollama 流式请求传播取消至上游并释放 Worker 名额", func(t *testing.T) {
		oBlock := make(chan struct{})
		oEntered := make(chan struct{}, 1)
		ollamaBlockMu.Lock()
		ollamaBlockCh = oBlock
		ollamaEnteredCh = oEntered
		ollamaBlockMu.Unlock()
		defer func() {
			ollamaBlockMu.Lock()
			ollamaBlockCh = nil
			ollamaEnteredCh = nil
			ollamaBlockMu.Unlock()
			select {
			case <-oBlock:
			default:
				close(oBlock)
			}
		}()

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		resp, err := doOpenStreamRequest(t, ctx, c.httpClient, c.gwAddr,
			`{"model":"local-ollama","messages":[{"role":"user","content":"cancel-me"}],"stream":true}`)
		if err != nil {
			t.Fatalf("open stream: %v", err)
		}
		reader := bufio.NewReader(resp.Body)
		if _, err := readNextSSEEvent(reader); err != nil {
			_ = resp.Body.Close()
			t.Fatalf("read first SSE event: %v", err)
		}
		cancel()
		_ = resp.Body.Close()

		select {
		case <-ollamaCancelCh:
		case <-time.After(3 * time.Second):
			t.Fatal("ollama upstream did not observe cancellation after client disconnect")
		}

		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			st, err := c.workerRPC.GetStatus(context.Background(), &inferencev1.StatusRequest{})
			if err == nil && st.ActiveRequests == 0 {
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
		t.Fatal("worker active_requests did not drain to 0 after Ollama stream cancel")
	})

	t.Run("7. 停止真实 Worker 进程后本地池返回 503，远程池 Unary 与 Streaming 仍可用", func(t *testing.T) {
		c.wkProc.signalTerminate(t)
		if err := c.wkProc.waitExit(t, 5*time.Second); err != nil {
			t.Fatalf("worker graceful stop failed: %v", err)
		}

		codeLocal, _ := doChat(t, `{"model":"local-ollama","messages":[{"role":"user","content":"hi"}]}`)
		if codeLocal != http.StatusServiceUnavailable {
			t.Fatalf("local pool after worker stopped = %d, want 503", codeLocal)
		}

		codeRemote, bodyRemote := doChat(t, `{"model":"remote-chat","messages":[{"role":"user","content":"still-alive"}]}`)
		if codeRemote != http.StatusOK || !strings.Contains(bodyRemote, `"model":"remote-chat"`) {
			t.Fatalf("remote unary while worker offline = (%d, %s), want 200", codeRemote, bodyRemote)
		}

		sResp, err := doOpenStreamRequest(t, context.Background(), c.httpClient, c.gwAddr,
			`{"model":"remote-chat","messages":[{"role":"user","content":"still-streaming"}],"stream":true}`)
		if err != nil {
			t.Fatalf("remote stream while worker offline: %v", err)
		}
		defer sResp.Body.Close()
		if sResp.StatusCode != http.StatusOK {
			raw, _ := io.ReadAll(sResp.Body)
			t.Fatalf("remote stream status = %d, want 200 (body=%s)", sResp.StatusCode, string(raw))
		}
		raw, err := io.ReadAll(sResp.Body)
		if err != nil || !strings.Contains(string(raw), "data: [DONE]") {
			t.Fatalf("remote stream body = (%q, %v), want [DONE]", string(raw), err)
		}
	})
}

func TestGatewayWorkerOllamaStreamInvalidFinalUsageBoundaries(t *testing.T) {
	// P1-01 (B2-07) 真实双进程 TCP 端到端回归（Gateway -> gRPC Worker -> 受控 Ollama HTTP）：
	//   1. 首帧前：Ollama 单帧 done=true 同时携带合法文本与非法 usage（负数 / MaxInt64+1 溢出），
	//      Worker 在 emit 前即拒绝，Gateway 必须返回 HTTP 502 JSON（绝不提交空或部分 HTTP 200）；
	//   2. 首帧后：Ollama 先发合法增量，再在 done=true 携带尾文本与非法 usage，
	//      Gateway 仅输出首帧与 SSE error，绝不输出非法终帧的尾文本，绝不补发 [DONE]；
	//   3. 失败后两端容量立即归零，后续正常流式请求返回 200 并正常 [DONE]。
	ollamaSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Messages []struct {
				Role    string `json:"role"`
				Content string `json:"content"`
			} `json:"messages"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || len(req.Messages) == 0 {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		prompt := req.Messages[len(req.Messages)-1].Content
		w.Header().Set("Content-Type", "application/x-ndjson")
		flusher := w.(http.Flusher)

		switch prompt {
		case "pre-neg":
			_, _ = fmt.Fprintln(w, `{"model":"qwen2.5:3b","message":{"role":"assistant","content":"不应提前发出"},"done":true,"done_reason":"stop","prompt_eval_count":-1,"eval_count":2}`)
		case "pre-overflow":
			_, _ = fmt.Fprintf(w, "{\"model\":\"qwen2.5:3b\",\"message\":{\"role\":\"assistant\",\"content\":\"不应提前发出\"},\"done\":true,\"done_reason\":\"stop\",\"prompt_eval_count\":%d,\"eval_count\":1}\n", int64(math.MaxInt64))
		case "post-neg":
			_, _ = fmt.Fprintln(w, `{"model":"qwen2.5:3b","message":{"role":"assistant","content":"合法首片"},"done":false}`)
			flusher.Flush()
			_, _ = fmt.Fprintln(w, `{"model":"qwen2.5:3b","message":{"role":"assistant","content":"非法尾文本"},"done":true,"done_reason":"stop","prompt_eval_count":4,"eval_count":-1}`)
		case "post-overflow":
			_, _ = fmt.Fprintln(w, `{"model":"qwen2.5:3b","message":{"role":"assistant","content":"合法首片"},"done":false}`)
			flusher.Flush()
			_, _ = fmt.Fprintf(w, "{\"model\":\"qwen2.5:3b\",\"message\":{\"role\":\"assistant\",\"content\":\"非法尾文本\"},\"done\":true,\"done_reason\":\"stop\",\"prompt_eval_count\":%d,\"eval_count\":1}\n", int64(math.MaxInt64))
		default:
			_, _ = fmt.Fprintln(w, `{"model":"qwen2.5:3b","message":{"role":"assistant","content":"恢复正常"},"done":true,"done_reason":"stop","prompt_eval_count":3,"eval_count":2}`)
		}
		flusher.Flush()
	}))
	defer ollamaSrv.Close()

	c := startDualProcessCluster(
		t,
		map[string]string{
			config.EnvGatewayModelAlias:       "local-ollama",
			config.EnvGatewayUpstreamModel:    "qwen2.5:3b",
			config.EnvGatewayDefaultMaxTokens: "128",
			config.EnvGatewayMaxOutputTokens:  "512",
			config.EnvGatewayRequestTimeout:   "10s",
			config.EnvGatewayMaxHandlers:      "2",
		},
		map[string]string{
			config.EnvWorkerBackend:        config.WorkerBackendOllama,
			config.EnvWorkerOllamaBaseURL:  ollamaSrv.URL,
			config.EnvWorkerMaxConcurrency: "1",
		},
	)

	waitWorkerActiveZero := func(t *testing.T) {
		t.Helper()
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			st, err := c.workerRPC.GetStatus(context.Background(), &inferencev1.StatusRequest{})
			if err == nil && st.ActiveRequests == 0 {
				return
			}
			time.Sleep(15 * time.Millisecond)
		}
		t.Fatal("worker active_requests did not return to 0")
	}

	for _, prompt := range []string{"pre-neg", "pre-overflow"} {
		t.Run("首帧前非法终帧返回 502 JSON/"+prompt, func(t *testing.T) {
			resp, err := doOpenStreamRequest(t, context.Background(), c.httpClient, c.gwAddr,
				fmt.Sprintf(`{"model":"local-ollama","messages":[{"role":"user","content":%q}],"stream":true}`, prompt))
			if err != nil {
				t.Fatalf("open stream: %v", err)
			}
			defer resp.Body.Close()
			raw, _ := io.ReadAll(resp.Body)

			if resp.StatusCode != http.StatusBadGateway {
				t.Fatalf("status = %d, want 502 JSON (body=%s)", resp.StatusCode, string(raw))
			}
			if !strings.HasPrefix(resp.Header.Get("Content-Type"), "application/json") {
				t.Fatalf("Content-Type = %q, want application/json", resp.Header.Get("Content-Type"))
			}
			if strings.Contains(string(raw), "不应提前发出") || strings.Contains(string(raw), "[DONE]") {
				t.Fatalf("pre-first-frame 502 response leaked delta or DONE: %s", string(raw))
			}
			assertErrorEnvelope(t, raw, "upstream_data_loss")
			waitWorkerActiveZero(t)
		})
	}

	for _, prompt := range []string{"post-neg", "post-overflow"} {
		t.Run("首帧后非法终帧返回 SSE error 且无尾文本无 DONE/"+prompt, func(t *testing.T) {
			resp, err := doOpenStreamRequest(t, context.Background(), c.httpClient, c.gwAddr,
				fmt.Sprintf(`{"model":"local-ollama","messages":[{"role":"user","content":%q}],"stream":true}`, prompt))
			if err != nil {
				t.Fatalf("open stream: %v", err)
			}
			defer resp.Body.Close()

			if resp.StatusCode != http.StatusOK {
				raw, _ := io.ReadAll(resp.Body)
				t.Fatalf("status = %d, want 200 after first delta committed (body=%s)", resp.StatusCode, string(raw))
			}
			reader := bufio.NewReader(resp.Body)
			var events []string
			for {
				ev, err := readNextSSEEvent(reader)
				if err == io.EOF {
					break
				}
				if err != nil {
					t.Fatalf("readNextSSEEvent: %v", err)
				}
				events = append(events, ev)
			}
			joined := strings.Join(events, "\n")
			if len(events) != 2 {
				t.Fatalf("events = %v, want [first_delta, sse_error]", events)
			}
			if !strings.Contains(events[0], "合法首片") {
				t.Fatalf("first event = %s, want 合法首片", events[0])
			}
			if strings.Contains(joined, "非法尾文本") || strings.Contains(joined, "[DONE]") {
				t.Fatalf("post-first-frame stream leaked tail text or [DONE]: %s", joined)
			}
			assertErrorEnvelope(t, []byte(events[1]), "upstream_data_loss")
			waitWorkerActiveZero(t)
		})
	}

	t.Run("连续非法终帧失败后容量完全回收，后续正常流成功完成", func(t *testing.T) {
		resp, err := doOpenStreamRequest(t, context.Background(), c.httpClient, c.gwAddr,
			`{"model":"local-ollama","messages":[{"role":"user","content":"ok"}],"stream":true,"stream_options":{"include_usage":true}}`)
		if err != nil {
			t.Fatalf("open stream: %v", err)
		}
		defer resp.Body.Close()
		raw, err := io.ReadAll(resp.Body)
		if err != nil || resp.StatusCode != http.StatusOK || !strings.Contains(string(raw), "恢复正常") || !strings.Contains(string(raw), "data: [DONE]") {
			t.Fatalf("recovery stream = (%d, %q, %v), want 200 with 恢复正常 and [DONE]", resp.StatusCode, string(raw), err)
		}
		waitWorkerActiveZero(t)
	})
}

func TestGatewayWorkerOllamaNumThreadPropagation(t *testing.T) {
	// B2-08 真实双进程 TCP 验证：
	//   1. Worker 配置 INFERGATE_WORKER_OLLAMA_NUM_THREAD=8 时，Unary 与 Stream 发往受控 Ollama 的
	//      JSON options 均同时携带 num_predict 与 num_thread=8；
	//   2. 外部 OpenAI 请求尝试直接传入 num_thread 字段被 Gateway 严格拒绝（400）；
	//   3. 未配置 INFERGATE_WORKER_OLLAMA_NUM_THREAD 时，Ollama 收到的 options 不包含 num_thread 键。
	runWithEnv := func(t *testing.T, numThreadEnv string, wantThread int) {
		t.Helper()
		var mu sync.Mutex
		var seen []map[string]any

		ollamaSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var raw map[string]any
			if err := json.NewDecoder(r.Body).Decode(&raw); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			opts, _ := raw["options"].(map[string]any)
			mu.Lock()
			seen = append(seen, opts)
			mu.Unlock()

			isStream, _ := raw["stream"].(bool)
			if !isStream {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"model":"qwen2.5:0.5b","message":{"role":"assistant","content":"ok"},"done":true,"done_reason":"stop"}`))
				return
			}
			w.Header().Set("Content-Type", "application/x-ndjson")
			_, _ = fmt.Fprintln(w, `{"model":"qwen2.5:0.5b","message":{"role":"assistant","content":"ok"},"done":true,"done_reason":"stop"}`)
		}))
		defer ollamaSrv.Close()

		wkOverrides := map[string]string{
			config.EnvWorkerBackend:       config.WorkerBackendOllama,
			config.EnvWorkerOllamaBaseURL: ollamaSrv.URL,
		}
		if numThreadEnv != "" {
			wkOverrides[config.EnvWorkerOllamaNumThread] = numThreadEnv
		}

		c := startDualProcessCluster(
			t,
			map[string]string{
				config.EnvGatewayModelAlias:       "local-chat",
				config.EnvGatewayUpstreamModel:    "qwen2.5:0.5b",
				config.EnvGatewayDefaultMaxTokens: "64",
				config.EnvGatewayMaxOutputTokens:  "256",
			},
			wkOverrides,
		)

		// 1. 外部请求不得注入 num_thread。
		statusCode, _, body, err := doChatRequest(
			t,
			context.Background(),
			c.httpClient,
			c.gwAddr,
			"Bearer "+testGatewayAPIKey,
			strings.NewReader(`{"model":"local-chat","messages":[{"role":"user","content":"hi"}],"num_thread":14}`),
			false,
		)
		if err != nil {
			t.Fatalf("doChatRequest unknown field: %v", err)
		}
		if statusCode != http.StatusBadRequest {
			t.Fatalf("external num_thread status = %d, want 400 (body=%s)", statusCode, string(body))
		}

		// 2. Unary 请求。
		statusCode, _, body, err = doChatRequest(
			t,
			context.Background(),
			c.httpClient,
			c.gwAddr,
			"Bearer "+testGatewayAPIKey,
			strings.NewReader(`{"model":"local-chat","messages":[{"role":"user","content":"hi"}],"max_tokens":32}`),
			false,
		)
		if err != nil || statusCode != http.StatusOK {
			t.Fatalf("unary = (%d, %s, %v), want 200", statusCode, string(body), err)
		}

		// 3. Stream 请求。
		sResp, err := doOpenStreamRequest(t, context.Background(), c.httpClient, c.gwAddr,
			`{"model":"local-chat","messages":[{"role":"user","content":"hi"}],"max_tokens":32,"stream":true}`)
		if err != nil {
			t.Fatalf("stream: %v", err)
		}
		defer sResp.Body.Close()
		sRaw, _ := io.ReadAll(sResp.Body)
		if sResp.StatusCode != http.StatusOK || !strings.Contains(string(sRaw), "data: [DONE]") {
			t.Fatalf("stream = (%d, %s), want 200 + [DONE]", sResp.StatusCode, string(sRaw))
		}

		mu.Lock()
		defer mu.Unlock()
		if len(seen) != 2 {
			t.Fatalf("seen requests = %d, want 2 (unary + stream)", len(seen))
		}
		for i, opts := range seen {
			if gotPred, ok := opts["num_predict"].(float64); !ok || int(gotPred) != 32 {
				t.Fatalf("req[%d] num_predict = %v, want 32", i, opts["num_predict"])
			}
			val, exists := opts["num_thread"]
			if wantThread > 0 {
				if !exists {
					t.Fatalf("req[%d] missing num_thread, want %d (opts=%v)", i, wantThread, opts)
				}
				if got, ok := val.(float64); !ok || int(got) != wantThread {
					t.Fatalf("req[%d] num_thread = %v, want %d", i, val, wantThread)
				}
			} else if exists {
				t.Fatalf("req[%d] unexpectedly had num_thread=%v when unset", i, val)
			}
		}
	}

	t.Run("显式配置 INFERGATE_WORKER_OLLAMA_NUM_THREAD=8 透传至 Unary 与 Stream", func(t *testing.T) {
		runWithEnv(t, "8", 8)
	})
	t.Run("未配置 INFERGATE_WORKER_OLLAMA_NUM_THREAD 时缺失该字段", func(t *testing.T) {
		runWithEnv(t, "", 0)
	})
}
