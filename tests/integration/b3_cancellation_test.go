package integration

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Li-PengSheng/InferGate/internal/config"
	"github.com/Li-PengSheng/InferGate/internal/gateway"
)

type upstreamBlockMode int

const (
	modeNormal upstreamBlockMode = iota
	modeBlockBeforeHeader
	modeBlockAfterHeader
	modeBlockAfterFirstChunk
)

// upstreamHook 描述单次受控上游请求的阻塞阶段与可观测同步通道。
// 所有测试均在 t.Cleanup 中自动关闭 release，保证异常退出时 httptest.Server.Close 绝不挂死。
type upstreamHook struct {
	mode     upstreamBlockMode
	entered  chan struct{}
	canceled chan struct{}
	exited   chan struct{}
	release  chan struct{}

	enterOnce   sync.Once
	cancelOnce  sync.Once
	exitOnce    sync.Once
	releaseOnce sync.Once
}

func newUpstreamHook(t *testing.T, mode upstreamBlockMode) *upstreamHook {
	t.Helper()
	h := &upstreamHook{
		mode:     mode,
		entered:  make(chan struct{}),
		canceled: make(chan struct{}),
		exited:   make(chan struct{}),
		release:  make(chan struct{}),
	}
	t.Cleanup(h.unblock)
	return h
}

func (h *upstreamHook) markEntered()  { h.enterOnce.Do(func() { close(h.entered) }) }
func (h *upstreamHook) markCanceled() { h.cancelOnce.Do(func() { close(h.canceled) }) }
func (h *upstreamHook) markExited()   { h.exitOnce.Do(func() { close(h.exited) }) }
func (h *upstreamHook) unblock()      { h.releaseOnce.Do(func() { close(h.release) }) }

func (h *upstreamHook) waitEntered(t *testing.T, timeout time.Duration) {
	t.Helper()
	select {
	case <-h.entered:
	case <-time.After(timeout):
		t.Fatal("timed out waiting for controlled upstream to receive request")
	}
}

func (h *upstreamHook) waitCanceledAndExited(t *testing.T, timeout time.Duration) {
	t.Helper()
	select {
	case <-h.canceled:
	case <-time.After(timeout):
		t.Fatal("controlled upstream did not observe r.Context().Done() cancellation")
	}
	select {
	case <-h.exited:
	case <-time.After(timeout):
		t.Fatal("controlled upstream handler did not exit cleanly")
	}
}

// controlledHookRegistry 按请求内容关键字路由至对应 upstreamHook，支持并发兄弟请求独立控制。
type controlledHookRegistry struct {
	mu    sync.Mutex
	hooks map[string]*upstreamHook
}

func newControlledHookRegistry() *controlledHookRegistry {
	return &controlledHookRegistry{hooks: make(map[string]*upstreamHook)}
}

func (r *controlledHookRegistry) register(t *testing.T, token string, mode upstreamBlockMode) *upstreamHook {
	t.Helper()
	h := newUpstreamHook(t, mode)
	r.mu.Lock()
	r.hooks[token] = h
	r.mu.Unlock()
	t.Cleanup(func() {
		r.mu.Lock()
		delete(r.hooks, token)
		r.mu.Unlock()
	})
	return h
}

func (r *controlledHookRegistry) match(body string) *upstreamHook {
	r.mu.Lock()
	defer r.mu.Unlock()
	for token, h := range r.hooks {
		if strings.Contains(body, token) {
			return h
		}
	}
	return nil
}

// unblockAll 放行当前注册表内全部阻塞门闩，在 httptest.Server.Close 之前调用，
// 防止因 t.Cleanup 逆序执行或测试提前失败导致 srv.Close 无限等待未退出 Handler。
func (r *controlledHookRegistry) unblockAll() {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, h := range r.hooks {
		h.unblock()
	}
}

func waitIntChan[T any](t *testing.T, label string, ch <-chan T, timeout time.Duration) T {
	t.Helper()
	var zero T
	select {
	case v := <-ch:
		return v
	case <-time.After(timeout):
		t.Fatalf("%s: timed out after %v", label, timeout)
		return zero
	}
}

func waitHookEnteredOrResult[T any](t *testing.T, label string, h *upstreamHook, resCh <-chan T, timeout time.Duration) {
	t.Helper()
	select {
	case <-h.entered:
		return
	case r := <-resCh:
		t.Fatalf("%s: request exited before upstream entry: %+v", label, r)
	case <-time.After(timeout):
		t.Fatalf("%s: timed out after %v waiting for controlled upstream entry", label, timeout)
	}
}

func newControlledOllamaServer(t *testing.T, upstreamModel string, reg *controlledHookRegistry) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/chat" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		rawBody, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		var req struct {
			Model  string `json:"model"`
			Stream bool   `json:"stream"`
		}
		if err := json.Unmarshal(rawBody, &req); err != nil || req.Model != upstreamModel {
			w.WriteHeader(http.StatusBadRequest)
			return
		}

		hook := reg.match(string(rawBody))
		if hook != nil {
			defer hook.markExited()
			switch hook.mode {
			case modeBlockBeforeHeader:
				hook.markEntered()
				select {
				case <-r.Context().Done():
					hook.markCanceled()
					return
				case <-hook.release:
				}
			case modeBlockAfterHeader:
				if req.Stream {
					w.Header().Set("Content-Type", "application/x-ndjson")
				} else {
					w.Header().Set("Content-Type", "application/json")
				}
				w.WriteHeader(http.StatusOK)
				w.(http.Flusher).Flush()
				hook.markEntered()
				select {
				case <-r.Context().Done():
					hook.markCanceled()
					return
				case <-hook.release:
				}
			case modeBlockAfterFirstChunk:
				w.Header().Set("Content-Type", "application/x-ndjson")
				w.WriteHeader(http.StatusOK)
				_, _ = fmt.Fprintf(w, `{"model":%q,"message":{"role":"assistant","content":"首片本地"},"done":false}`+"\n", upstreamModel)
				w.(http.Flusher).Flush()
				hook.markEntered()
				select {
				case <-r.Context().Done():
					hook.markCanceled()
					return
				case <-hook.release:
				}
				_, _ = fmt.Fprintf(w, `{"model":%q,"message":{"role":"assistant","content":"尾片🚀"},"done":true,"done_reason":"stop","prompt_eval_count":5,"eval_count":4}`+"\n", upstreamModel)
				w.(http.Flusher).Flush()
				return
			}
		}

		if !req.Stream {
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w, `{"model":%q,"message":{"role":"assistant","content":"本地恢复成功🚀"},"done":true,"done_reason":"stop","prompt_eval_count":6,"eval_count":3}`, upstreamModel)
			return
		}
		w.Header().Set("Content-Type", "application/x-ndjson")
		flusher := w.(http.Flusher)
		_, _ = fmt.Fprintf(w, `{"model":%q,"message":{"role":"assistant","content":"本地流恢复"},"done":false}`+"\n", upstreamModel)
		flusher.Flush()
		_, _ = fmt.Fprintf(w, `{"model":%q,"message":{"role":"assistant","content":"成功🚀"},"done":true,"done_reason":"stop","prompt_eval_count":6,"eval_count":4}`+"\n", upstreamModel)
		flusher.Flush()
	}))
	t.Cleanup(func() {
		reg.unblockAll()
		srv.Close()
	})
	return srv
}

func newControlledRemoteServer(t *testing.T, upstreamModel, expectedKey string, reg *controlledHookRegistry) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/chat/completions" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if r.Header.Get("Authorization") != "Bearer "+expectedKey {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		rawBody, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		var req struct {
			Model  string `json:"model"`
			Stream bool   `json:"stream"`
		}
		if err := json.Unmarshal(rawBody, &req); err != nil || req.Model != upstreamModel {
			w.WriteHeader(http.StatusBadRequest)
			return
		}

		hook := reg.match(string(rawBody))
		if hook != nil {
			defer hook.markExited()
			switch hook.mode {
			case modeBlockBeforeHeader:
				hook.markEntered()
				select {
				case <-r.Context().Done():
					hook.markCanceled()
					return
				case <-hook.release:
				}
			case modeBlockAfterHeader:
				if req.Stream {
					w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
				} else {
					w.Header().Set("Content-Type", "application/json")
				}
				w.WriteHeader(http.StatusOK)
				w.(http.Flusher).Flush()
				hook.markEntered()
				select {
				case <-r.Context().Done():
					hook.markCanceled()
					return
				case <-hook.release:
				}
			case modeBlockAfterFirstChunk:
				w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, `data: {"choices":[{"index":0,"delta":{"role":"assistant","content":"首片远程"},"finish_reason":null}]}`+"\n\n")
				w.(http.Flusher).Flush()
				hook.markEntered()
				select {
				case <-r.Context().Done():
					hook.markCanceled()
					return
				case <-hook.release:
				}
				_, _ = io.WriteString(w, `data: {"choices":[{"index":0,"delta":{"content":"尾片"},"finish_reason":"stop"}]}`+"\n\ndata: [DONE]\n\n")
				w.(http.Flusher).Flush()
				return
			}
		}

		if !req.Stream {
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w, `{"id":"rem-ok","model":%q,"choices":[{"index":0,"message":{"role":"assistant","content":"远程恢复成功"},"finish_reason":"stop"}],"usage":{"prompt_tokens":5,"completion_tokens":3,"total_tokens":8}}`, upstreamModel)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		flusher := w.(http.Flusher)
		_, _ = io.WriteString(w, `data: {"choices":[{"index":0,"delta":{"role":"assistant","content":"远程流恢复成功"},"finish_reason":null}]}`+"\n\n")
		flusher.Flush()
		_, _ = io.WriteString(w, `data: {"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}`+"\n\ndata: [DONE]\n\n")
		flusher.Flush()
	}))
	t.Cleanup(func() {
		reg.unblockAll()
		srv.Close()
	})
	return srv
}

func TestB3DualProcessLocalOllamaCancelAndDeadline(t *testing.T) {
	// 真实双进程端到端验证（Gateway 二进制 -> TCP gRPC -> Worker 二进制(ollama) -> 受控 Ollama HTTP）：
	//   - B3-T01 本地 Unary 客户端取消（响应头前 & 响应头后正文阻塞）
	//   - B3-T02 本地 Stream 首帧前客户端取消（响应头前 & 响应头后无增量）
	//   - B3-T03 本地 Stream 首帧后客户端取消
	//   - B3-T04 本地 Unary 请求总超时（504 JSON）
	//   - B3-T05 本地 Stream 首帧前总超时（504 JSON，不提交 200）
	//   - B3-T06 本地 Stream 首帧后总超时（200 + 首增量 + SSE request_timeout error，无 [DONE]）
	const (
		localAlias    = "local-b3"
		localUpstream = "qwen2.5:b3"
	)
	auth := "Bearer " + testGatewayAPIKey

	t.Run("B3-T01_T02_T03 本地 Ollama 客户端主动取消与跨层回收", func(t *testing.T) {
		reg := newControlledHookRegistry()
		ollamaSrv := newControlledOllamaServer(t, localUpstream, reg)
		c := startDualProcessCluster(
			t,
			map[string]string{
				config.EnvGatewayModelAlias:     localAlias,
				config.EnvGatewayUpstreamModel:  localUpstream,
				config.EnvGatewayMaxHandlers:    "1",
				config.EnvGatewayRequestTimeout: "10s",
			},
			map[string]string{
				config.EnvWorkerBackend:        config.WorkerBackendOllama,
				config.EnvWorkerOllamaBaseURL:  ollamaSrv.URL,
				config.EnvWorkerMaxConcurrency: "1",
			},
		)

		cases := []struct {
			name   string
			token  string
			stream bool
			mode   upstreamBlockMode
		}{
			{name: "B3-T01_Unary_响应头前阻塞取消", token: "b3-t01-hdr", stream: false, mode: modeBlockBeforeHeader},
			{name: "B3-T01_Unary_响应头后正文阻塞取消", token: "b3-t01-body", stream: false, mode: modeBlockAfterHeader},
			{name: "B3-T02_Stream_响应头前阻塞取消", token: "b3-t02-hdr", stream: true, mode: modeBlockBeforeHeader},
			{name: "B3-T02_Stream_响应头后首帧前取消", token: "b3-t02-pre", stream: true, mode: modeBlockAfterHeader},
			{name: "B3-T03_Stream_首帧已吐出后取消", token: "b3-t03-post", stream: true, mode: modeBlockAfterFirstChunk},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				hook := reg.register(t, tc.token, tc.mode)
				reqCtx, cancelReq := context.WithTimeout(context.Background(), 8*time.Second)
				defer cancelReq()

				payload := fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":%q}],"stream":%t}`, localAlias, tc.token, tc.stream)
				if tc.mode == modeBlockAfterFirstChunk {
					resp, err := doOpenStreamRequest(t, reqCtx, c.httpClient, c.gwAddr, payload)
					if err != nil {
						t.Fatalf("open stream: %v", err)
					}
					defer resp.Body.Close()
					if resp.StatusCode != http.StatusOK {
						t.Fatalf("status = %d, want 200", resp.StatusCode)
					}
					br := bufio.NewReader(resp.Body)
					ev, err := readNextSSEEvent(br)
					if err != nil || !strings.Contains(ev, "首片本地") {
						t.Fatalf("first SSE event = (%q, %v), want 首片本地", ev, err)
					}
					hook.waitEntered(t, 3*time.Second)
					waitForActiveRequests(t, c.workerRPC, 1, 2*time.Second)

					cancelReq()
					_ = resp.Body.Close()
				} else {
					errCh := make(chan error, 1)
					go func() {
						_, _, _, err := doChatRequest(t, reqCtx, c.httpClient, c.gwAddr, auth, strings.NewReader(payload), false)
						errCh <- err
					}()
					waitHookEnteredOrResult(t, tc.name+"-entered", hook, errCh, 3*time.Second)
					waitForActiveRequests(t, c.workerRPC, 1, 2*time.Second)

					cancelReq()
					if err := waitIntChan(t, tc.name+"-exit", errCh, 3*time.Second); !errors.Is(err, context.Canceled) {
						t.Fatalf("canceled request err = %v, want context.Canceled", err)
					}
				}

				// 逐层核对：受控 Ollama HTTP 观察到取消且 Handler 退出；Worker active_requests 归零。
				hook.waitCanceledAndExited(t, 3*time.Second)
				waitForActiveRequests(t, c.workerRPC, 0, 3*time.Second)

				// 用容量 1 下的正常请求证明 Gateway 入口名额与 Worker 名额均真实可用。
				code, _, body, err := doChatRequest(t, context.Background(), c.httpClient, c.gwAddr, auth,
					strings.NewReader(fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":"probe-ok"}],"stream":false}`, localAlias)), false)
				if err != nil || code != http.StatusOK || !strings.Contains(string(body), "本地恢复成功🚀") {
					t.Fatalf("post-cancel recovery failed: code=%d err=%v body=%s", code, err, string(body))
				}
				waitForActiveRequests(t, c.workerRPC, 0, 3*time.Second)
			})
		}
	})

	t.Run("B3-T04_T05_T06 本地 Ollama 请求总超时传播与跨层回收", func(t *testing.T) {
		reg := newControlledHookRegistry()
		ollamaSrv := newControlledOllamaServer(t, localUpstream, reg)
		c := startDualProcessCluster(
			t,
			map[string]string{
				config.EnvGatewayModelAlias:     localAlias,
				config.EnvGatewayUpstreamModel:  localUpstream,
				config.EnvGatewayMaxHandlers:    "1",
				config.EnvGatewayRequestTimeout: "300ms",
			},
			map[string]string{
				config.EnvWorkerBackend:        config.WorkerBackendOllama,
				config.EnvWorkerOllamaBaseURL:  ollamaSrv.URL,
				config.EnvWorkerMaxConcurrency: "1",
			},
		)

		cases := []struct {
			name   string
			token  string
			stream bool
			mode   upstreamBlockMode
		}{
			{name: "B3-T04_Unary_总超时返回504JSON", token: "b3-t04-u", stream: false, mode: modeBlockBeforeHeader},
			{name: "B3-T05_Stream_响应头前总超时返回504JSON", token: "b3-t05-hdr", stream: true, mode: modeBlockBeforeHeader},
			{name: "B3-T05_Stream_响应头后首帧前总超时返回504JSON", token: "b3-t05-pre", stream: true, mode: modeBlockAfterHeader},
			{name: "B3-T06_Stream_首帧后总超时输出SSE_error无DONE", token: "b3-t06-post", stream: true, mode: modeBlockAfterFirstChunk},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				hook := reg.register(t, tc.token, tc.mode)
				payload := fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":%q}],"stream":%t}`, localAlias, tc.token, tc.stream)

				code, hdr, raw, err := doChatRequest(t, context.Background(), c.httpClient, c.gwAddr, auth, strings.NewReader(payload), false)
				if err != nil {
					t.Fatalf("timeout request transport error: %v", err)
				}
				if hdr.Get(gateway.HeaderRequestID) == "" {
					t.Fatal("timeout response missing X-Request-ID")
				}

				if tc.mode != modeBlockAfterFirstChunk {
					if code != http.StatusGatewayTimeout {
						t.Fatalf("status = %d, want 504 (body=%s)", code, string(raw))
					}
					assertErrorEnvelope(t, raw, "request_timeout")
				} else {
					if code != http.StatusOK {
						t.Fatalf("status = %d, want 200 after first SSE delta committed (body=%s)", code, string(raw))
					}
					if strings.Contains(string(raw), "[DONE]") {
						t.Fatalf("timed-out stream must not emit [DONE]: %s", string(raw))
					}
					if !strings.Contains(string(raw), "首片本地") || !strings.Contains(string(raw), `"code":"request_timeout"`) {
						t.Fatalf("expected first delta + SSE request_timeout error, got: %s", string(raw))
					}
				}

				hook.waitCanceledAndExited(t, 3*time.Second)
				waitForActiveRequests(t, c.workerRPC, 0, 3*time.Second)

				// 恢复正常请求。
				recCode, _, recBody, recErr := doChatRequest(t, context.Background(), c.httpClient, c.gwAddr, auth,
					strings.NewReader(fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":"ok-after-timeout"}],"stream":false}`, localAlias)), false)
				if recErr != nil || recCode != http.StatusOK || !strings.Contains(string(recBody), "本地恢复成功🚀") {
					t.Fatalf("post-timeout recovery failed: code=%d err=%v body=%s", recCode, recErr, string(recBody))
				}
				waitForActiveRequests(t, c.workerRPC, 0, 3*time.Second)
			})
		}
	})
}

func TestB3DualProcessRemoteCancelTimeoutAndWorkerOfflineIndependence(t *testing.T) {
	// 真实 Gateway 进程 -> 受控远程 OpenAI 兼容 HTTP 上游端到端验证：
	//   - B3-T07 远程 Unary 客户端取消（响应头前 & 响应头后）
	//   - B3-T08 远程 Stream 客户端取消（首帧前 & 首帧后）
	//   - B3-T09 远程 Unary 总超时（504 JSON）
	//   - B3-T10 远程 Stream 首帧前（504 JSON）与首帧后总超时（SSE request_timeout error 无 [DONE]）
	//   - 验证 Worker 进程停止后远程取消与超时路径完全独立，不依赖 Worker。
	const (
		remoteAlias     = "remote-b3"
		remoteUpstream  = "remote-gpt-b3"
		remoteSecretKey = "synthetic-b3-remote-key"
	)
	auth := "Bearer " + testGatewayAPIKey

	t.Run("B3-T07_T08 远程客户端主动取消与远程池名额回收", func(t *testing.T) {
		reg := newControlledHookRegistry()
		remoteSrv := newControlledRemoteServer(t, remoteUpstream, remoteSecretKey, reg)
		c := startDualProcessCluster(
			t,
			map[string]string{
				config.EnvGatewayMaxHandlers:          "1",
				config.EnvGatewayRequestTimeout:       "10s",
				config.EnvGatewayRemoteBaseURL:        remoteSrv.URL + "/v1",
				config.EnvGatewayRemoteAPIKey:         remoteSecretKey,
				config.EnvGatewayRemoteModelAlias:     remoteAlias,
				config.EnvGatewayRemoteUpstreamModel:  remoteUpstream,
				config.EnvGatewayRemoteMaxConcurrency: "1",
				config.EnvGatewayRemoteRequestTimeout: "10s",
			},
			map[string]string{
				config.EnvWorkerMaxConcurrency: "1",
			},
		)

		// 主动关闭 Worker 进程，证明整个远程取消链路完全不依赖 Worker。
		c.wkProc.signalTerminate(t)
		if err := c.wkProc.waitExit(t, 5*time.Second); err != nil {
			t.Fatalf("worker SIGTERM exit error: %v", err)
		}

		cases := []struct {
			name   string
			token  string
			stream bool
			mode   upstreamBlockMode
		}{
			{name: "B3-T07_RemoteUnary_响应头前取消", token: "b3-t07-hdr", stream: false, mode: modeBlockBeforeHeader},
			{name: "B3-T07_RemoteUnary_正文阻塞取消", token: "b3-t07-body", stream: false, mode: modeBlockAfterHeader},
			{name: "B3-T08_RemoteStream_首帧前取消", token: "b3-t08-pre", stream: true, mode: modeBlockAfterHeader},
			{name: "B3-T08_RemoteStream_首帧后取消", token: "b3-t08-post", stream: true, mode: modeBlockAfterFirstChunk},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				hook := reg.register(t, tc.token, tc.mode)
				reqCtx, cancelReq := context.WithTimeout(context.Background(), 8*time.Second)
				defer cancelReq()

				payload := fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":%q}],"stream":%t}`, remoteAlias, tc.token, tc.stream)
				if tc.mode == modeBlockAfterFirstChunk {
					resp, err := doOpenStreamRequest(t, reqCtx, c.httpClient, c.gwAddr, payload)
					if err != nil {
						t.Fatalf("open remote stream: %v", err)
					}
					defer resp.Body.Close()
					br := bufio.NewReader(resp.Body)
					ev, err := readNextSSEEvent(br)
					if err != nil || !strings.Contains(ev, "首片远程") {
						t.Fatalf("first remote SSE event = (%q, %v), want 首片远程", ev, err)
					}
					hook.waitEntered(t, 3*time.Second)
					cancelReq()
					_ = resp.Body.Close()
				} else {
					errCh := make(chan error, 1)
					go func() {
						_, _, _, err := doChatRequest(t, reqCtx, c.httpClient, c.gwAddr, auth, strings.NewReader(payload), false)
						errCh <- err
					}()
					waitHookEnteredOrResult(t, tc.name+"-entered", hook, errCh, 3*time.Second)
					cancelReq()
					if err := waitIntChan(t, tc.name+"-exit", errCh, 3*time.Second); !errors.Is(err, context.Canceled) {
						t.Fatalf("canceled remote request err = %v, want context.Canceled", err)
					}
				}

				hook.waitCanceledAndExited(t, 3*time.Second)

				// 容量 1 恢复验证（用有界重试吸收 Gateway 极短的异步清理窗口，确保无泄漏）。
				waitRemoteRecoveryOK(t, c.httpClient, c.gwAddr, auth, remoteAlias)
			})
		}
	})

	t.Run("B3-T09_T10 远程请求总超时传播与名额回收", func(t *testing.T) {
		reg := newControlledHookRegistry()
		remoteSrv := newControlledRemoteServer(t, remoteUpstream, remoteSecretKey, reg)
		c := startDualProcessCluster(
			t,
			map[string]string{
				config.EnvGatewayMaxHandlers:          "1",
				config.EnvGatewayRequestTimeout:       "10s",
				config.EnvGatewayRemoteBaseURL:        remoteSrv.URL + "/v1",
				config.EnvGatewayRemoteAPIKey:         remoteSecretKey,
				config.EnvGatewayRemoteModelAlias:     remoteAlias,
				config.EnvGatewayRemoteUpstreamModel:  remoteUpstream,
				config.EnvGatewayRemoteMaxConcurrency: "1",
				config.EnvGatewayRemoteRequestTimeout: "300ms",
			},
			map[string]string{
				config.EnvWorkerMaxConcurrency: "1",
			},
		)

		cases := []struct {
			name   string
			token  string
			stream bool
			mode   upstreamBlockMode
		}{
			{name: "B3-T09_RemoteUnary_总超时返回504JSON", token: "b3-t09-u", stream: false, mode: modeBlockBeforeHeader},
			{name: "B3-T10_RemoteStream_响应头前总超时返回504JSON", token: "b3-t10-hdr", stream: true, mode: modeBlockBeforeHeader},
			{name: "B3-T10_RemoteStream_响应头后首帧前总超时返回504JSON", token: "b3-t10-pre", stream: true, mode: modeBlockAfterHeader},
			{name: "B3-T10_RemoteStream_首帧后总超时返回SSE_error无DONE", token: "b3-t10-post", stream: true, mode: modeBlockAfterFirstChunk},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				hook := reg.register(t, tc.token, tc.mode)
				payload := fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":%q}],"stream":%t}`, remoteAlias, tc.token, tc.stream)

				code, hdr, raw, err := doChatRequest(t, context.Background(), c.httpClient, c.gwAddr, auth, strings.NewReader(payload), false)
				if err != nil {
					t.Fatalf("remote timeout request transport error: %v", err)
				}
				if hdr.Get(gateway.HeaderRequestID) == "" {
					t.Fatal("remote timeout response missing X-Request-ID")
				}

				if tc.mode != modeBlockAfterFirstChunk {
					if code != http.StatusGatewayTimeout {
						t.Fatalf("status = %d, want 504 (body=%s)", code, string(raw))
					}
					assertErrorEnvelope(t, raw, "request_timeout")
				} else {
					if code != http.StatusOK {
						t.Fatalf("status = %d, want 200 (body=%s)", code, string(raw))
					}
					if strings.Contains(string(raw), "[DONE]") {
						t.Fatalf("timed-out remote stream must not emit [DONE]: %s", string(raw))
					}
					if !strings.Contains(string(raw), "首片远程") || !strings.Contains(string(raw), `"code":"request_timeout"`) {
						t.Fatalf("expected first delta + SSE request_timeout error, got: %s", string(raw))
					}
				}

				hook.waitCanceledAndExited(t, 3*time.Second)
				waitRemoteRecoveryOK(t, c.httpClient, c.gwAddr, auth, remoteAlias)
			})
		}
	})
}

func TestB3DualProcessRepeatedCancelRecoveryAndSiblingIsolation(t *testing.T) {
	// 覆盖 B3-T12（场景 C：真实双进程连续取消与恢复）与场景 D（真实双进程共享连接隔离）：
	//   1. 场景 D：本地 gRPC 与远程 HTTP 各自在共享连接上并发运行 A/B，取消 A 不影响兄弟请求 B；
	//   2. 场景 C：连续 6 轮交替取消本地 Ollama 与远程 HTTP 请求，每轮确认上游取消且 Worker 归零，
	//      最终正常本地/远程 Unary 与 Stream 全部成功。
	const (
		localAlias      = "local-iso"
		localUpstream   = "qwen2.5:iso"
		remoteAlias     = "remote-iso"
		remoteUpstream  = "remote-gpt-iso"
		remoteSecretKey = "synthetic-b3-iso-key"
	)
	auth := "Bearer " + testGatewayAPIKey

	ollamaReg := newControlledHookRegistry()
	remoteReg := newControlledHookRegistry()
	ollamaSrv := newControlledOllamaServer(t, localUpstream, ollamaReg)
	remoteSrv := newControlledRemoteServer(t, remoteUpstream, remoteSecretKey, remoteReg)

	c := startDualProcessCluster(
		t,
		map[string]string{
			config.EnvGatewayModelAlias:           localAlias,
			config.EnvGatewayUpstreamModel:        localUpstream,
			config.EnvGatewayMaxHandlers:          "4",
			config.EnvGatewayRequestTimeout:       "10s",
			config.EnvGatewayRemoteBaseURL:        remoteSrv.URL + "/v1",
			config.EnvGatewayRemoteAPIKey:         remoteSecretKey,
			config.EnvGatewayRemoteModelAlias:     remoteAlias,
			config.EnvGatewayRemoteUpstreamModel:  remoteUpstream,
			config.EnvGatewayRemoteMaxConcurrency: "2",
			config.EnvGatewayRemoteRequestTimeout: "10s",
		},
		map[string]string{
			config.EnvWorkerBackend:        config.WorkerBackendOllama,
			config.EnvWorkerOllamaBaseURL:  ollamaSrv.URL,
			config.EnvWorkerMaxConcurrency: "2",
		},
	)

	t.Run("场景 D：真实双进程共享 gRPC ClientConn 下取消本地请求 A 不影响兄弟请求 B", func(t *testing.T) {
		hookA := ollamaReg.register(t, "local-sib-a", modeBlockBeforeHeader)
		hookB := ollamaReg.register(t, "local-sib-b", modeBlockBeforeHeader)

		ctxA, cancelA := context.WithTimeout(context.Background(), 8*time.Second)
		defer cancelA()
		errACh := make(chan error, 1)
		go func() {
			_, _, _, err := doChatRequest(t, ctxA, c.httpClient, c.gwAddr, auth,
				strings.NewReader(fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":"local-sib-a"}]}`, localAlias)), false)
			errACh <- err
		}()

		type resB struct {
			code int
			body string
			err  error
		}
		ctxB, cancelB := context.WithTimeout(context.Background(), 8*time.Second)
		defer cancelB()
		resBCh := make(chan resB, 1)
		go func() {
			code, _, raw, err := doChatRequest(t, ctxB, c.httpClient, c.gwAddr, auth,
				strings.NewReader(fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":"local-sib-b"}]}`, localAlias)), false)
			resBCh <- resB{code: code, body: string(raw), err: err}
		}()

		waitHookEnteredOrResult(t, "local-sib-a-entered", hookA, errACh, 3*time.Second)
		waitHookEnteredOrResult(t, "local-sib-b-entered", hookB, resBCh, 3*time.Second)
		waitForActiveRequests(t, c.workerRPC, 2, 2*time.Second)

		cancelA()
		if err := waitIntChan(t, "local-sib-a-exit", errACh, 3*time.Second); !errors.Is(err, context.Canceled) {
			t.Fatalf("local-sib-a err = %v, want context.Canceled", err)
		}
		hookA.waitCanceledAndExited(t, 3*time.Second)
		waitForActiveRequests(t, c.workerRPC, 1, 3*time.Second)

		// 放行兄弟请求 B，验证同一共享 gRPC ClientConn 未受影响。
		hookB.unblock()
		rB := waitIntChan(t, "local-sib-b-result", resBCh, 5*time.Second)
		if rB.err != nil || rB.code != http.StatusOK || !strings.Contains(rB.body, "本地恢复成功🚀") {
			t.Fatalf("local-sib-b result = %+v, want 200", rB)
		}
		waitForActiveRequests(t, c.workerRPC, 0, 3*time.Second)
	})

	t.Run("B3-T12：连续多轮取消本地与远程请求后全部恢复正常", func(t *testing.T) {
		for round := 0; round < 6; round++ {
			func() {
				isRemote := round%2 == 1
				isStream := (round/2)%2 == 1
				token := fmt.Sprintf("b3-t12-r%d", round)

				var (
					alias string
					hook  *upstreamHook
				)
				mode := modeBlockBeforeHeader
				if isStream {
					mode = modeBlockAfterFirstChunk
				}
				if isRemote {
					alias = remoteAlias
					hook = remoteReg.register(t, token, mode)
				} else {
					alias = localAlias
					hook = ollamaReg.register(t, token, mode)
				}

				reqCtx, cancelReq := context.WithTimeout(context.Background(), 8*time.Second)
				defer cancelReq()
				payload := fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":%q}],"stream":%t}`, alias, token, isStream)

				if isStream {
					resp, err := doOpenStreamRequest(t, reqCtx, c.httpClient, c.gwAddr, payload)
					if err != nil {
						t.Fatalf("round %d open stream: %v", round, err)
					}
					defer resp.Body.Close()
					br := bufio.NewReader(resp.Body)
					if _, err := readNextSSEEvent(br); err != nil {
						t.Fatalf("round %d read first event: %v", round, err)
					}
					hook.waitEntered(t, 3*time.Second)
					cancelReq()
					_ = resp.Body.Close()
				} else {
					errCh := make(chan error, 1)
					go func() {
						_, _, _, err := doChatRequest(t, reqCtx, c.httpClient, c.gwAddr, auth, strings.NewReader(payload), false)
						errCh <- err
					}()
					waitHookEnteredOrResult(t, fmt.Sprintf("b3-t12-r%d-entered", round), hook, errCh, 3*time.Second)
					cancelReq()
					if err := waitIntChan(t, fmt.Sprintf("b3-t12-r%d-exit", round), errCh, 3*time.Second); !errors.Is(err, context.Canceled) {
						t.Fatalf("round %d canceled err = %v, want context.Canceled", round, err)
					}
				}

				hook.waitCanceledAndExited(t, 3*time.Second)
				if !isRemote {
					waitForActiveRequests(t, c.workerRPC, 0, 3*time.Second)
				}
			}()
		}

		// 最终发起本地与远程正常 Unary 与 Stream 请求，均必须 200 成功且流包含唯一 [DONE]。
		for _, tc := range []struct {
			alias   string
			stream  bool
			wantSub string
		}{
			{alias: localAlias, stream: false, wantSub: "本地恢复成功🚀"},
			{alias: localAlias, stream: true, wantSub: "成功🚀"},
			{alias: remoteAlias, stream: false, wantSub: "远程恢复成功"},
			{alias: remoteAlias, stream: true, wantSub: "远程流恢复成功"},
		} {
			payload := fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":"final-ok"}],"stream":%t}`, tc.alias, tc.stream)
			code, _, raw, err := doChatRequest(t, context.Background(), c.httpClient, c.gwAddr, auth, strings.NewReader(payload), false)
			if err != nil || code != http.StatusOK || !strings.Contains(string(raw), tc.wantSub) {
				t.Fatalf("final recovery (%s stream=%t) = (%d, %v, %s)", tc.alias, tc.stream, code, err, string(raw))
			}
			if tc.stream && strings.Count(string(raw), "data: [DONE]") != 1 {
				t.Fatalf("final recovery stream (%s) [DONE] count != 1: %s", tc.alias, string(raw))
			}
		}
		waitForActiveRequests(t, c.workerRPC, 0, 3*time.Second)
	})
}

func waitRemoteRecoveryOK(t *testing.T, client *http.Client, gwAddr, auth, remoteAlias string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	payload := fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":"remote-probe-ok"}],"stream":false}`, remoteAlias)
	for {
		code, _, raw, err := doChatRequest(t, context.Background(), client, gwAddr, auth, strings.NewReader(payload), false)
		if err == nil && code == http.StatusOK && strings.Contains(string(raw), "远程恢复成功") {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("remote pool did not recover to 200 within deadline: last=(%d, %v, %s)", code, err, string(raw))
		}
		time.Sleep(20 * time.Millisecond)
	}
}
