package gateway

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	inferencev1 "github.com/Li-PengSheng/InferGate/gen/inference/v1"
	"github.com/Li-PengSheng/InferGate/internal/backend"
	"github.com/Li-PengSheng/InferGate/internal/httpserver"
	"github.com/Li-PengSheng/InferGate/internal/scheduler"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// capturingSlogHandler 在测试中捕获 Gateway 结构化日志里的 outcome 字段，
// 用于直接验证服务端终态记录（如 cancelled 与 failed 不会同时出现），不新增任何生产调试接口。
type capturingSlogHandler struct {
	mu       sync.Mutex
	outcomes []string
}

func (h *capturingSlogHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h *capturingSlogHandler) Handle(_ context.Context, r slog.Record) error {
	r.Attrs(func(a slog.Attr) bool {
		if a.Key == "outcome" {
			h.mu.Lock()
			h.outcomes = append(h.outcomes, a.Value.String())
			h.mu.Unlock()
		}
		return true
	})
	return nil
}
func (h *capturingSlogHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *capturingSlogHandler) WithGroup(string) slog.Handler      { return h }

func (h *capturingSlogHandler) reset() {
	h.mu.Lock()
	h.outcomes = nil
	h.mu.Unlock()
}

func (h *capturingSlogHandler) snapshot() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]string, len(h.outcomes))
	copy(out, h.outcomes)
	return out
}

// serverWriteCapture 区分服务端“已尝试写入 bufio”的字节与“经底层 FlushError()==nil 实际刷出”的字节，
// 用于在真实 TCP 取消竞争下精确区分：
//   - 服务端是否曾尝试写出重复 [DONE] 或同时写出 [DONE] 与 error；
//   - [DONE] 是否真正刷出成功（若 Write 进缓冲但 FlushError 因断连失败，Gateway 记为 cancelled 而非成功交付）。
type serverWriteCapture struct {
	mu           sync.Mutex
	attemptedBuf bytes.Buffer
	pendingBuf   bytes.Buffer
	flushedBuf   bytes.Buffer
	done         chan struct{}
}

func newServerWriteCapture() *serverWriteCapture {
	return &serverWriteCapture{done: make(chan struct{})}
}

func (c *serverWriteCapture) snapshot() (attempted string, flushed string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.attemptedBuf.String(), c.flushedBuf.String()
}

// observingResponseWriter 包装标准 net/http.ResponseWriter 并透传 Unwrap() 与 FlushError()，
// 保持 ResponseController.SetWriteDeadline 与底层 net/http.response.FlushError 行为与生产完全一致。
type observingResponseWriter struct {
	http.ResponseWriter
	cap *serverWriteCapture
}

func (w *observingResponseWriter) Write(p []byte) (int, error) {
	n, err := w.ResponseWriter.Write(p)
	if n > 0 {
		w.cap.mu.Lock()
		_, _ = w.cap.attemptedBuf.Write(p[:n])
		_, _ = w.cap.pendingBuf.Write(p[:n])
		w.cap.mu.Unlock()
	}
	return n, err
}

func (w *observingResponseWriter) FlushError() error {
	err := flushResponseWriter(w.ResponseWriter)
	w.cap.mu.Lock()
	if err == nil {
		_, _ = w.cap.flushedBuf.Write(w.cap.pendingBuf.Bytes())
		w.cap.pendingBuf.Reset()
	}
	w.cap.mu.Unlock()
	return err
}

func (w *observingResponseWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

func startRealTCPDualPoolGateway(
	t *testing.T,
	maxHandlers int,
	remoteMaxConcurrency int,
	localTimeout time.Duration,
	remoteTimeout time.Duration,
	workerStub *stubStreamWorkerClient,
	remoteClient RemotePoolClient,
) (addr string, entryLim *HandlerLimiter, sched *scheduler.Scheduler) {
	t.Helper()
	addr, entryLim, sched, _, _ = startObservedRealTCPDualPoolGateway(
		t, maxHandlers, remoteMaxConcurrency, localTimeout, remoteTimeout, workerStub, remoteClient,
	)
	return addr, entryLim, sched
}

func startObservedRealTCPDualPoolGateway(
	t *testing.T,
	maxHandlers int,
	remoteMaxConcurrency int,
	localTimeout time.Duration,
	remoteTimeout time.Duration,
	workerStub *stubStreamWorkerClient,
	remoteClient RemotePoolClient,
) (addr string, entryLim *HandlerLimiter, sched *scheduler.Scheduler, logCap *capturingSlogHandler, setCapture func(*serverWriteCapture)) {
	t.Helper()
	var err error
	entryLim, err = NewHandlerLimiter(maxHandlers)
	if err != nil {
		t.Fatalf("NewHandlerLimiter(entry): %v", err)
	}
	sched = newTestDualPoolScheduler(t, maxHandlers, remoteMaxConcurrency, 0)
	logCap = &capturingSlogHandler{}
	router, err := NewRouter(RouterConfig{
		ServiceName:        "gateway",
		APIKey:             testRouterAPIKey,
		Pool:               testPoolConfig(),
		RequestTimeout:     localTimeout,
		StreamWriteTimeout: 2 * time.Second,
		MaxSSEEventBytes:   DefaultMaxSSEEventBytes,
		Limiter:            entryLim,
		Scheduler:          sched,
		WorkerResolver:     fixedWorkerResolver(workerStub, workerStub),
		RemotePool: &StaticPoolConfig{
			ModelAlias:       "remote-chat",
			UpstreamModel:    "remote-model",
			DefaultMaxTokens: 256,
			MaxOutputTokens:  1024,
		},
		RemoteRequestTimeout: remoteTimeout,
		RemoteClient:         remoteClient,
		Logger:               slog.New(logCap),
	})
	if err != nil {
		t.Fatalf("NewRouter: %v", err)
	}

	var (
		capMu  sync.Mutex
		curCap *serverWriteCapture
	)
	setCapture = func(c *serverWriteCapture) {
		capMu.Lock()
		curCap = c
		capMu.Unlock()
	}

	wrapped := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		capMu.Lock()
		c := curCap
		capMu.Unlock()
		if c == nil {
			router.ServeHTTP(w, r)
			return
		}
		defer close(c.done)
		router.ServeHTTP(&observingResponseWriter{ResponseWriter: w, cap: c}, r)
	})

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen tcp: %v", err)
	}
	addr = ln.Addr().String()

	ctx, cancel := context.WithCancel(context.Background())
	serveErrCh := make(chan error, 1)
	go func() {
		serveErrCh <- httpserver.Serve(ctx, ln, wrapped, slog.New(slog.NewTextHandler(io.Discard, nil)), 2*time.Second)
	}()

	t.Cleanup(func() {
		cancel()
		select {
		case err := <-serveErrCh:
			if err != nil {
				t.Errorf("httpserver.Serve cleanup error: %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Errorf("httpserver.Serve did not exit during cleanup")
		}
	})
	return addr, entryLim, sched, logCap, setCapture
}

func offlineWorkerStub() *stubStreamWorkerClient {
	return &stubStreamWorkerClient{
		generateFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
			return nil, status.Error(codes.Unavailable, "worker offline")
		},
		streamFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (GenerateChunkStream, error) {
			return nil, status.Error(codes.Unavailable, "worker offline")
		},
	}
}

func waitGatewayChan[T any](t *testing.T, label string, ch <-chan T, timeout time.Duration) T {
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

func waitGatewaySignalOrResult[T any](t *testing.T, label string, sig <-chan struct{}, resCh <-chan T, timeout time.Duration) {
	t.Helper()
	select {
	case <-sig:
		return
	case r := <-resCh:
		t.Fatalf("%s: request exited before signal: %+v", label, r)
	case <-time.After(timeout):
		t.Fatalf("%s: timed out after %v waiting for signal", label, timeout)
	}
}

func TestB3GatewayRemoteCancelAndTimeoutBoundaries(t *testing.T) {
	// 覆盖 B3-T07（远程 Unary 取消）、B3-T08（远程 Stream 首帧前/后取消）、
	// B3-T09（远程 Unary 超时）、B3-T10（远程 Stream 首帧前/后超时）：
	// 全程使用真实 TCP Gateway + 真实 OpenAICompatClient + 受控 httptest 远程上游，
	// Worker 保持离线桩，直接核对入口 HandlerLimiter 与调度器远程池运行名额及 Lease 精确归零。
	t.Run("B3-T07_B3-T08 远程 Unary 与 Stream 各阻塞阶段客户端主动取消", func(t *testing.T) {
		cases := []struct {
			name           string
			stream         bool
			sendHeader     bool
			sendFirstDelta bool
		}{
			{name: "B3-T07_Unary_阻塞响应头前取消", stream: false, sendHeader: false},
			{name: "B3-T07_Unary_响应头已发正文阻塞取消", stream: false, sendHeader: true},
			{name: "B3-T08_Stream_阻塞响应头前取消", stream: true, sendHeader: false},
			{name: "B3-T08_Stream_响应头已发首帧前取消", stream: true, sendHeader: true, sendFirstDelta: false},
			{name: "B3-T08_Stream_首帧已发后取消", stream: true, sendHeader: true, sendFirstDelta: true},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				entered := make(chan struct{})
				canceled := make(chan struct{})
				exited := make(chan struct{})
				cleanupGate := make(chan struct{})
				var once sync.Once
				releaseCleanup := func() { once.Do(func() { close(cleanupGate) }) }

				remoteSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					defer close(exited)
					_, _ = io.ReadAll(r.Body)
					if tc.sendHeader {
						if tc.stream {
							w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
						} else {
							w.Header().Set("Content-Type", "application/json")
						}
						w.WriteHeader(http.StatusOK)
						if tc.sendFirstDelta {
							_, _ = io.WriteString(w, `data: {"choices":[{"index":0,"delta":{"role":"assistant","content":"first-remote"},"finish_reason":null}]}`+"\n\n")
						}
						w.(http.Flusher).Flush()
					}
					close(entered)
					select {
					case <-r.Context().Done():
						close(canceled)
					case <-cleanupGate:
					}
				}))
				// 先放行阻塞 Handler 再关闭 httptest.Server，杜绝失败路径挂死。
				defer func() {
					releaseCleanup()
					remoteSrv.Close()
				}()

				rc, err := backend.NewOpenAICompatClient(remoteSrv.URL+"/v1", "synthetic-remote-key")
				if err != nil {
					t.Fatalf("NewOpenAICompatClient: %v", err)
				}
				defer rc.Close()

				addr, entryLim, sched := startRealTCPDualPoolGateway(
					t, 1, 1, 10*time.Second, 10*time.Second,
					offlineWorkerStub(),
					gatewayRemoteClientAdapter{OpenAICompatClient: rc},
				)

				httpClient := &http.Client{}
				defer httpClient.CloseIdleConnections()

				// 使用带总超时上界的 Context，防止异常时 Do/ReadString 无限阻塞。
				reqCtx, cancelReq := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancelReq()

				payload := `{"model":"remote-chat","messages":[{"role":"user","content":"cancel"}],"stream":false}`
				if tc.stream {
					payload = `{"model":"remote-chat","messages":[{"role":"user","content":"cancel"}],"stream":true}`
				}
				req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, "http://"+addr+"/v1/chat/completions", strings.NewReader(payload))
				if err != nil {
					t.Fatalf("NewRequest: %v", err)
				}
				req.Header.Set("Authorization", "Bearer "+testRouterAPIKey)

				if tc.sendFirstDelta {
					resp, err := httpClient.Do(req)
					if err != nil {
						t.Fatalf("Do stream: %v", err)
					}
					defer resp.Body.Close()
					if resp.StatusCode != http.StatusOK {
						t.Fatalf("status = %d, want 200", resp.StatusCode)
					}
					br := bufio.NewReader(resp.Body)
					line, err := br.ReadString('\n')
					if err != nil || !strings.Contains(line, "first-remote") {
						t.Fatalf("first SSE line = (%q, %v), want first-remote", line, err)
					}
					waitGatewayChan(t, "remote-stream-post-entered", entered, 3*time.Second)
					snap, _ := sched.PoolSnapshot("remote-chat")
					if entryLim.Active() != 1 || snap.Running != 1 {
						t.Fatalf("capacity while streaming = (entry=%d, remote=%d), want (1, 1)", entryLim.Active(), snap.Running)
					}
					cancelReq()
					_ = resp.Body.Close()
				} else {
					errCh := make(chan error, 1)
					go func() {
						resp, doErr := httpClient.Do(req)
						if doErr != nil {
							errCh <- doErr
							return
						}
						_, _ = io.ReadAll(resp.Body)
						_ = resp.Body.Close()
						errCh <- nil
					}()

					waitGatewaySignalOrResult(t, "remote-blocked-entered", entered, errCh, 3*time.Second)
					snap, _ := sched.PoolSnapshot("remote-chat")
					if entryLim.Active() != 1 || snap.Running != 1 {
						t.Fatalf("capacity while blocked = (entry=%d, remote=%d), want (1, 1)", entryLim.Active(), snap.Running)
					}

					cancelReq()
					if err := waitGatewayChan(t, "remote-canceled-http-exit", errCh, 3*time.Second); !errors.Is(err, context.Canceled) {
						t.Fatalf("canceled request err = %v, want context.Canceled", err)
					}
				}

				waitGatewayChan(t, "remote-upstream-canceled", canceled, 3*time.Second)
				waitGatewayChan(t, "remote-upstream-exited", exited, 3*time.Second)
				waitForLimiterActive(t, entryLim, 0, 3*time.Second)
				waitPoolZero(t, sched, "remote-chat", 3*time.Second)
			})
		}
	})

	t.Run("B3-T09_B3-T10 远程 Unary 与 Stream 首帧前及首帧后请求总超时", func(t *testing.T) {
		cases := []struct {
			name           string
			stream         bool
			sendHeader     bool
			sendFirstDelta bool
		}{
			{name: "B3-T09_Unary_总超时返回504", stream: false, sendHeader: false},
			{name: "B3-T10_Stream_响应头前总超时返回504JSON", stream: true, sendHeader: false},
			{name: "B3-T10_Stream_响应头已发首帧前总超时返回504JSON", stream: true, sendHeader: true, sendFirstDelta: false},
			{name: "B3-T10_Stream_首帧后总超时返回SSE_error无DONE", stream: true, sendHeader: true, sendFirstDelta: true},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				canceled := make(chan struct{})
				exited := make(chan struct{})
				cleanupGate := make(chan struct{})
				var once sync.Once
				releaseCleanup := func() { once.Do(func() { close(cleanupGate) }) }

				remoteSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					defer close(exited)
					_, _ = io.ReadAll(r.Body)
					if tc.sendHeader {
						w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
						w.WriteHeader(http.StatusOK)
						if tc.sendFirstDelta {
							_, _ = io.WriteString(w, `data: {"choices":[{"index":0,"delta":{"role":"assistant","content":"before-deadline"},"finish_reason":null}]}`+"\n\n")
						}
						w.(http.Flusher).Flush()
					}
					select {
					case <-r.Context().Done():
						close(canceled)
					case <-cleanupGate:
					}
				}))
				defer func() {
					releaseCleanup()
					remoteSrv.Close()
				}()

				rc, err := backend.NewOpenAICompatClient(remoteSrv.URL+"/v1", "synthetic-remote-key")
				if err != nil {
					t.Fatalf("NewOpenAICompatClient: %v", err)
				}
				defer rc.Close()

				addr, entryLim, sched := startRealTCPDualPoolGateway(
					t, 1, 1, 10*time.Second, 200*time.Millisecond,
					offlineWorkerStub(),
					gatewayRemoteClientAdapter{OpenAICompatClient: rc},
				)

				httpClient := &http.Client{Timeout: 5 * time.Second}
				defer httpClient.CloseIdleConnections()

				payload := `{"model":"remote-chat","messages":[{"role":"user","content":"timeout"}],"stream":false}`
				if tc.stream {
					payload = `{"model":"remote-chat","messages":[{"role":"user","content":"timeout"}],"stream":true}`
				}
				req, err := http.NewRequest(http.MethodPost, "http://"+addr+"/v1/chat/completions", strings.NewReader(payload))
				if err != nil {
					t.Fatalf("NewRequest: %v", err)
				}
				req.Header.Set("Authorization", "Bearer "+testRouterAPIKey)

				resp, err := httpClient.Do(req)
				if err != nil {
					t.Fatalf("Do timeout request: %v", err)
				}
				raw, readErr := io.ReadAll(resp.Body)
				_ = resp.Body.Close()
				if readErr != nil {
					t.Fatalf("ReadAll: %v", readErr)
				}
				if resp.Header.Get(HeaderRequestID) == "" {
					t.Fatal("timeout response missing X-Request-ID")
				}

				if !tc.sendFirstDelta {
					if resp.StatusCode != http.StatusGatewayTimeout {
						t.Fatalf("status = %d, want 504 (body=%s)", resp.StatusCode, string(raw))
					}
					var env ErrorResponse
					if err := json.Unmarshal(raw, &env); err != nil || env.Error.Code != "request_timeout" {
						t.Fatalf("error envelope = (%+v, %v), raw=%s", env, err, string(raw))
					}
				} else {
					if resp.StatusCode != http.StatusOK {
						t.Fatalf("status = %d, want 200 after first delta committed", resp.StatusCode)
					}
					if strings.Contains(string(raw), "[DONE]") {
						t.Fatalf("timed-out remote stream must not emit [DONE]: %s", string(raw))
					}
					events := parseSSEDataEvents(t, string(raw))
					if len(events) != 2 {
						t.Fatalf("events = %v, want [delta, sse_error]", events)
					}
					var errEnv ErrorResponse
					if err := json.Unmarshal([]byte(events[1]), &errEnv); err != nil || errEnv.Error.Code != "request_timeout" {
						t.Fatalf("SSE error event = (%+v, %v), raw=%s", errEnv, err, events[1])
					}
				}

				waitGatewayChan(t, "remote-timeout-upstream-canceled", canceled, 3*time.Second)
				waitGatewayChan(t, "remote-timeout-upstream-exited", exited, 3*time.Second)
				waitForLimiterActive(t, entryLim, 0, 3*time.Second)
				waitPoolZero(t, sched, "remote-chat", 3*time.Second)
			})
		}
	})
}

func TestB3GatewayCancelVsNormalCompletionRace(t *testing.T) {
	// 并发场景 B（B3-T11，Gateway 真实 TCP 侧，含服务端响应字节与结构化日志终态观测）：
	// 通过 observingResponseWriter（保留 Unwrap）+ capturingSlogHandler 直接观测服务端实际写出的 SSE 帧与终态日志，
	// 对本地流（mock-chat）与远程流（remote-chat）分别覆盖三种顺序：
	//   1. 确定性正常完成先发生 -> 服务端恰好写出 1 次 data: [DONE]、0 条 error 帧、0 条 cancelled/failed 日志；
	//   2. 确定性取消先发生 -> 服务端 0 次 data: [DONE]、0 条 error 帧、记录 cancelled 日志（绝不伪造成功）；
	//   3. 同步屏障竞争（多轮）-> 服务端绝不写出重复 [DONE]、绝不同时写出 [DONE] 与 error、
	//      绝不同时记录 cancelled 与 failed 两个冲突终态；每轮入口 HandlerLimiter 与远程池运行名额严格归零。
	const raceRounds = 10

	var (
		mu          sync.Mutex
		entered     chan struct{}
		raceGate    chan struct{}
		canceledObs chan struct{}
	)

	workerStub := &stubStreamWorkerClient{
		streamFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (GenerateChunkStream, error) {
			return &scriptedChunkStream{
				ctx: ctx,
				steps: []streamStep{
					{chunk: &inferencev1.GenerateChunk{Payload: &inferencev1.GenerateChunk_Delta{Delta: &inferencev1.DeltaChunk{Role: proto.String("assistant"), Content: proto.String("d1")}}}},
					{
						hook: func(c context.Context) {
							mu.Lock()
							eCh := entered
							gate := raceGate
							cObs := canceledObs
							mu.Unlock()
							close(eCh)
							select {
							case <-gate:
							case <-c.Done():
								if cObs != nil {
									close(cObs)
								}
							}
						},
						chunk: &inferencev1.GenerateChunk{Payload: &inferencev1.GenerateChunk_Final{Final: &inferencev1.FinalChunk{FinishReason: "stop"}}},
					},
					{err: io.EOF},
				},
			}, nil
		},
	}

	remoteSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		flusher := w.(http.Flusher)
		_, _ = io.WriteString(w, `data: {"choices":[{"index":0,"delta":{"role":"assistant","content":"d1"},"finish_reason":null}]}`+"\n\n")
		flusher.Flush()

		mu.Lock()
		eCh := entered
		gate := raceGate
		cObs := canceledObs
		mu.Unlock()
		close(eCh)
		select {
		case <-gate:
			_, _ = io.WriteString(w, `data: {"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}`+"\n\ndata: [DONE]\n\n")
			flusher.Flush()
		case <-r.Context().Done():
			if cObs != nil {
				close(cObs)
			}
		}
	}))
	defer remoteSrv.Close()

	rc, err := backend.NewOpenAICompatClient(remoteSrv.URL+"/v1", "synthetic-remote-key")
	if err != nil {
		t.Fatalf("NewOpenAICompatClient: %v", err)
	}
	defer rc.Close()

	addr, entryLim, sched, logCap, setCapture := startObservedRealTCPDualPoolGateway(
		t, 1, 1, 5*time.Second, 5*time.Second,
		workerStub,
		gatewayRemoteClientAdapter{OpenAICompatClient: rc},
	)

	for _, model := range []string{"mock-chat", "remote-chat"} {
		t.Run(model, func(t *testing.T) {
			httpClient := &http.Client{}
			defer httpClient.CloseIdleConnections()

			runRound := func(t *testing.T, mode string) (clientBody, attemptedBody, flushedBody string, outcomes []string) {
				t.Helper()
				eCh := make(chan struct{})
				gate := make(chan struct{})
				var gateOnce sync.Once
				openGate := func() { gateOnce.Do(func() { close(gate) }) }
				defer openGate()

				var cObs chan struct{}
				if mode == "cancel-first" {
					cObs = make(chan struct{})
				}
				mu.Lock()
				entered = eCh
				raceGate = gate
				canceledObs = cObs
				mu.Unlock()

				logCap.reset()
				srvCap := newServerWriteCapture()
				setCapture(srvCap)
				defer setCapture(nil)

				reqCtx, cancelReq := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancelReq()

				payload := `{"model":"` + model + `","messages":[{"role":"user","content":"race"}],"stream":true}`
				req, _ := http.NewRequestWithContext(reqCtx, http.MethodPost, "http://"+addr+"/v1/chat/completions", strings.NewReader(payload))
				req.Header.Set("Authorization", "Bearer "+testRouterAPIKey)

				resp, err := httpClient.Do(req)
				if err != nil {
					t.Fatalf("%s Do: %v", mode, err)
				}
				defer resp.Body.Close()

				br := bufio.NewReader(resp.Body)
				firstLine, err := br.ReadString('\n')
				if err != nil {
					t.Fatalf("%s read first delta line: %v", mode, err)
				}

				bodyCh := make(chan string, 1)
				go func() {
					rest, _ := io.ReadAll(br)
					_ = resp.Body.Close()
					bodyCh <- firstLine + string(rest)
				}()

				waitGatewaySignalOrResult(t, model+"-"+mode+"-entered", eCh, bodyCh, 3*time.Second)

				switch mode {
				case "normal-first":
					openGate()
					clientBody = waitGatewayChan(t, model+"-normal-client", bodyCh, 3*time.Second)
					cancelReq()
				case "cancel-first":
					cancelReq()
					_ = resp.Body.Close()
					waitGatewayChan(t, model+"-cancel-observed", cObs, 3*time.Second)
					openGate()
					clientBody = waitGatewayChan(t, model+"-cancel-client", bodyCh, 3*time.Second)
				default: // barrier-race
					var wg sync.WaitGroup
					wg.Add(2)
					go func() { defer wg.Done(); openGate() }()
					go func() { defer wg.Done(); cancelReq() }()
					wg.Wait()
					clientBody = waitGatewayChan(t, model+"-race-client", bodyCh, 3*time.Second)
				}

				// 必须等待服务端 Handler 实际返回后再读取服务端写出字节与日志，消除观测竞态。
				waitGatewayChan(t, model+"-"+mode+"-server-done", srvCap.done, 3*time.Second)
				waitForLimiterActive(t, entryLim, 0, 3*time.Second)
				waitPoolZero(t, sched, model, 3*time.Second)
				attemptedBody, flushedBody = srvCap.snapshot()
				return clientBody, attemptedBody, flushedBody, logCap.snapshot()
			}

			// 1. 确定性正常完成先发生
			cBody, aBody, fBody, outcomes := runRound(t, "normal-first")
			if strings.Count(aBody, "data: [DONE]") != 1 || strings.Count(fBody, "data: [DONE]") != 1 || strings.Contains(aBody, `"error":`) {
				t.Fatalf("normal-first server body invalid: attempted=%q flushed=%q", aBody, fBody)
			}
			if strings.Count(cBody, "data: [DONE]") != 1 {
				t.Fatalf("normal-first client body missing single [DONE]: %q", cBody)
			}
			if len(outcomes) != 0 {
				t.Fatalf("normal-first unexpected failure/cancel outcome logs: %v", outcomes)
			}

			// 2. 确定性取消先发生
			_, aBody, fBody, outcomes = runRound(t, "cancel-first")
			if strings.Contains(aBody, "data: [DONE]") || strings.Contains(fBody, "data: [DONE]") || strings.Contains(aBody, `"error":`) {
				t.Fatalf("cancel-first server must not emit [DONE] or SSE error: attempted=%q flushed=%q", aBody, fBody)
			}
			hasCanceled, hasFailed := countOutcomes(outcomes)
			if hasCanceled != 1 || hasFailed != 0 {
				t.Fatalf("cancel-first server outcomes = %v, want 1 cancelled / 0 failed", outcomes)
			}

			// 3. 同步屏障竞争
			for i := 0; i < raceRounds; i++ {
				cBody, aBody, fBody, outcomes := runRound(t, "barrier-race")
				attemptedDone := strings.Count(aBody, "data: [DONE]")
				flushedDone := strings.Count(fBody, "data: [DONE]")
				srvHasErr := strings.Contains(aBody, `"error":`)
				cliDone := strings.Count(cBody, "data: [DONE]")
				hasCanceled, hasFailed := countOutcomes(outcomes)

				if attemptedDone > 1 || flushedDone > 1 || cliDone > 1 {
					t.Fatalf("round %d: duplicate [DONE] (attempted=%d flushed=%d client=%d)", i, attemptedDone, flushedDone, cliDone)
				}
				if attemptedDone == 1 && srvHasErr {
					t.Fatalf("round %d: server attempted both [DONE] and SSE error: %q", i, aBody)
				}
				if hasCanceled > 0 && hasFailed > 0 {
					t.Fatalf("round %d: server logged conflicting outcomes: %v", i, outcomes)
				}
				// 仅当 [DONE] 经底层 FlushError()==nil 真正刷出成功后，服务端才视为交付成功；
				// 若 Write 进入缓冲但 FlushError 因断连失败，Gateway 记为 cancelled（不误计为成功）。
				if flushedDone == 1 && (hasCanceled > 0 || hasFailed > 0) {
					t.Fatalf("round %d: server flushed [DONE] cleanly yet also logged %v", i, outcomes)
				}
			}
		})
	}
}

func countOutcomes(outcomes []string) (canceled int, failed int) {
	for _, o := range outcomes {
		switch o {
		case "cancelled":
			canceled++
		case "failed":
			failed++
		}
	}
	return canceled, failed
}

func TestB3GatewayRepeatedCancelAndSharedConnectionIsolation(t *testing.T) {
	// 并发场景 C（B3-T12 连续取消与容量恢复）与场景 D（共享连接隔离）：
	//   - 容量设为 MaxHandlers=2、RemoteMaxConcurrency=2（隔离阶段并发跑 A/B），
	//     先验证共享客户端下取消请求 A 不影响在途兄弟请求 B；
	//   - 再连续多轮取消本地与远程的 Unary 与 Stream 请求，每轮核对入口 HandlerLimiter 与远程池运行名额归零，
	//     最终正常本地与远程请求全部恢复成功。
	type blockEntry struct {
		entered  chan struct{}
		release  chan struct{}
		canceled chan struct{}
		relOnce  sync.Once
	}
	var (
		mu          sync.Mutex
		blockByText = map[string]*blockEntry{}
	)
	unblockAll := func() {
		mu.Lock()
		for _, e := range blockByText {
			e.relOnce.Do(func() { close(e.release) })
		}
		mu.Unlock()
	}
	registerBlock := func(t *testing.T, key string) *blockEntry {
		t.Helper()
		e := &blockEntry{
			entered:  make(chan struct{}),
			release:  make(chan struct{}),
			canceled: make(chan struct{}),
		}
		mu.Lock()
		blockByText[key] = e
		mu.Unlock()
		t.Cleanup(func() {
			e.relOnce.Do(func() { close(e.release) })
		})
		return e
	}
	lookupBlock := func(text string) (*blockEntry, bool) {
		mu.Lock()
		defer mu.Unlock()
		for k, v := range blockByText {
			if strings.Contains(text, k) {
				return v, true
			}
		}
		return nil, false
	}

	workerStub := &stubStreamWorkerClient{
		generateFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
			txt := req.Messages[len(req.Messages)-1].GetContent()
			if e, ok := lookupBlock(txt); ok {
				close(e.entered)
				select {
				case <-e.release:
				case <-ctx.Done():
					close(e.canceled)
					return nil, status.FromContextError(ctx.Err()).Err()
				}
			}
			return &inferencev1.GenerateResponse{
				Model:        req.Model,
				Message:      &inferencev1.Message{Role: "assistant", Content: proto.String("local-ok:" + txt)},
				FinishReason: "stop",
			}, nil
		},
		streamFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (GenerateChunkStream, error) {
			txt := req.Messages[len(req.Messages)-1].GetContent()
			if e, ok := lookupBlock(txt); ok {
				return &scriptedChunkStream{
					ctx: ctx,
					steps: []streamStep{
						{
							hook: func(c context.Context) {
								close(e.entered)
								select {
								case <-e.release:
								case <-c.Done():
									close(e.canceled)
								}
							},
							err: status.Error(codes.Canceled, "canceled"),
						},
					},
				}, nil
			}
			return &scriptedChunkStream{
				ctx: ctx,
				steps: []streamStep{
					{chunk: &inferencev1.GenerateChunk{Payload: &inferencev1.GenerateChunk_Delta{Delta: &inferencev1.DeltaChunk{Role: proto.String("assistant"), Content: proto.String("local-stream-ok")}}}},
					{chunk: &inferencev1.GenerateChunk{Payload: &inferencev1.GenerateChunk_Final{Final: &inferencev1.FinalChunk{FinishReason: "stop"}}}},
					{err: io.EOF},
				},
			}, nil
		},
	}

	remoteSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		bodyStr := string(raw)
		if e, ok := lookupBlock(bodyStr); ok {
			close(e.entered)
			select {
			case <-e.release:
			case <-r.Context().Done():
				close(e.canceled)
				return
			}
		}
		if strings.Contains(bodyStr, `"stream":true`) {
			w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
			_, _ = io.WriteString(w, `data: {"choices":[{"index":0,"delta":{"role":"assistant","content":"remote-stream-ok"},"finish_reason":"stop"}]}`+"\n\ndata: [DONE]\n\n")
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"model":"remote-model","choices":[{"index":0,"message":{"role":"assistant","content":"remote-ok"},"finish_reason":"stop"}]}`)
	}))
	// 确保任何失败路径先释放所有阻塞门闩，再关闭 httptest.Server。
	defer func() {
		unblockAll()
		remoteSrv.Close()
	}()

	rc, err := backend.NewOpenAICompatClient(remoteSrv.URL+"/v1", "synthetic-remote-key")
	if err != nil {
		t.Fatalf("NewOpenAICompatClient: %v", err)
	}
	defer rc.Close()

	addr, entryLim, sched := startRealTCPDualPoolGateway(
		t, 2, 2, 10*time.Second, 10*time.Second,
		workerStub,
		gatewayRemoteClientAdapter{OpenAICompatClient: rc},
	)

	httpClient := &http.Client{Timeout: 8 * time.Second}
	defer httpClient.CloseIdleConnections()

	// 场景 D：远程共享客户端上同时运行请求 A 与兄弟请求 B，取消 A 后 B 正常完成。
	t.Run("场景 D：共享远程连接取消请求 A 不影响兄弟请求 B", func(t *testing.T) {
		a := registerBlock(t, "iso-a")
		b := registerBlock(t, "iso-b")

		ctxA, cancelA := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancelA()
		errACh := make(chan error, 1)
		go func() {
			req, _ := http.NewRequestWithContext(ctxA, http.MethodPost, "http://"+addr+"/v1/chat/completions", strings.NewReader(`{"model":"remote-chat","messages":[{"role":"user","content":"iso-a"}]}`))
			req.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
			resp, err := httpClient.Do(req)
			if err != nil {
				errACh <- err
				return
			}
			_ = resp.Body.Close()
			errACh <- nil
		}()

		statusBCh := make(chan int, 1)
		go func() {
			req, _ := http.NewRequest(http.MethodPost, "http://"+addr+"/v1/chat/completions", strings.NewReader(`{"model":"remote-chat","messages":[{"role":"user","content":"iso-b"}]}`))
			req.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
			resp, err := httpClient.Do(req)
			if err != nil {
				statusBCh <- -1
				return
			}
			_, _ = io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			statusBCh <- resp.StatusCode
		}()

		waitGatewaySignalOrResult(t, "iso-a-entered", a.entered, errACh, 3*time.Second)
		waitGatewaySignalOrResult(t, "iso-b-entered", b.entered, statusBCh, 3*time.Second)
		snap, _ := sched.PoolSnapshot("remote-chat")
		if entryLim.Active() != 2 || snap.Running != 2 {
			t.Fatalf("active during sibling run = (entry=%d, remote=%d), want (2, 2)", entryLim.Active(), snap.Running)
		}

		cancelA()
		if err := waitGatewayChan(t, "iso-a-exit", errACh, 3*time.Second); !errors.Is(err, context.Canceled) {
			t.Fatalf("req A err = %v, want context.Canceled", err)
		}
		waitGatewayChan(t, "iso-a-upstream-canceled", a.canceled, 3*time.Second)
		waitForLimiterActive(t, entryLim, 1, 3*time.Second)
		waitPoolRunning(t, sched, "remote-chat", 1, 3*time.Second)

		b.relOnce.Do(func() { close(b.release) })
		if code := waitGatewayChan(t, "iso-b-status", statusBCh, 3*time.Second); code != http.StatusOK {
			t.Fatalf("sibling req B status = %d, want 200", code)
		}
		waitForLimiterActive(t, entryLim, 0, 3*time.Second)
		waitPoolZero(t, sched, "remote-chat", 3*time.Second)
	})

	// 场景 C（B3-T12）：连续 8 轮交替取消本地/远程 Unary 与 Stream，每轮归零后恢复正常请求。
	t.Run("场景 C：连续多轮取消后双 Limiter 归零且正常请求恢复", func(t *testing.T) {
		var seq atomic.Int32
		patterns := []struct {
			model  string
			stream bool
		}{
			{model: "mock-chat", stream: false},
			{model: "mock-chat", stream: true},
			{model: "remote-chat", stream: false},
			{model: "remote-chat", stream: true},
		}
		for round := 0; round < 8; round++ {
			func() {
				p := patterns[round%len(patterns)]
				key := "cancel-round-" + string(rune('a'+seq.Add(1)))
				e := registerBlock(t, key)

				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				streamStr := "false"
				if p.stream {
					streamStr = "true"
				}
				body := `{"model":"` + p.model + `","messages":[{"role":"user","content":"` + key + `"}],"stream":` + streamStr + `}`
				errCh := make(chan error, 1)
				go func() {
					req, _ := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+addr+"/v1/chat/completions", strings.NewReader(body))
					req.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
					resp, err := httpClient.Do(req)
					if err != nil {
						errCh <- err
						return
					}
					_, _ = io.ReadAll(resp.Body)
					_ = resp.Body.Close()
					errCh <- nil
				}()

				waitGatewaySignalOrResult(t, "repeated-round-entered", e.entered, errCh, 3*time.Second)
				cancel()
				if err := waitGatewayChan(t, "repeated-round-exit", errCh, 3*time.Second); !errors.Is(err, context.Canceled) {
					t.Fatalf("round %d err = %v, want context.Canceled", round, err)
				}
				waitGatewayChan(t, "repeated-round-upstream-canceled", e.canceled, 3*time.Second)
				e.relOnce.Do(func() { close(e.release) })

				waitForLimiterActive(t, entryLim, 0, 3*time.Second)
				waitPoolZero(t, sched, "mock-chat", 3*time.Second)
				waitPoolZero(t, sched, "remote-chat", 3*time.Second)
			}()
		}

		// 恢复验证：本地与远程的 Unary + Stream 全部正常返回 200。
		for _, body := range []string{
			`{"model":"mock-chat","messages":[{"role":"user","content":"recover-lu"}],"stream":false}`,
			`{"model":"mock-chat","messages":[{"role":"user","content":"recover-ls"}],"stream":true}`,
			`{"model":"remote-chat","messages":[{"role":"user","content":"recover-ru"}],"stream":false}`,
			`{"model":"remote-chat","messages":[{"role":"user","content":"recover-rs"}],"stream":true}`,
		} {
			req, _ := http.NewRequest(http.MethodPost, "http://"+addr+"/v1/chat/completions", strings.NewReader(body))
			req.Header.Set("Authorization", "Bearer "+testRouterAPIKey)
			resp, err := httpClient.Do(req)
			if err != nil {
				t.Fatalf("recovery request (%s) failed: %v", body, err)
			}
			raw, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("recovery request (%s) status=%d body=%s", body, resp.StatusCode, string(raw))
			}
			if strings.Contains(body, `"stream":true`) && !strings.Contains(string(raw), "data: [DONE]") {
				t.Fatalf("recovery stream missing [DONE]: %s", string(raw))
			}
		}
		waitForLimiterActive(t, entryLim, 0, 3*time.Second)
		waitPoolZero(t, sched, "mock-chat", 3*time.Second)
		waitPoolZero(t, sched, "remote-chat", 3*time.Second)
	})
}
