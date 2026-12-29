package gateway

import (
	"bufio"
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
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func startRealTCPDualPoolGateway(
	t *testing.T,
	maxHandlers int,
	remoteMaxConcurrency int,
	localTimeout time.Duration,
	remoteTimeout time.Duration,
	workerStub *stubStreamWorkerClient,
	remoteClient RemotePoolClient,
) (addr string, entryLim *HandlerLimiter, remoteLim *HandlerLimiter) {
	t.Helper()
	var err error
	entryLim, err = NewHandlerLimiter(maxHandlers)
	if err != nil {
		t.Fatalf("NewHandlerLimiter(entry): %v", err)
	}
	remoteLim, err = NewHandlerLimiter(remoteMaxConcurrency)
	if err != nil {
		t.Fatalf("NewHandlerLimiter(remote): %v", err)
	}
	router, err := NewRouter(RouterConfig{
		ServiceName:        "gateway",
		APIKey:             testRouterAPIKey,
		Pool:               testPoolConfig(),
		RequestTimeout:     localTimeout,
		StreamWriteTimeout: 2 * time.Second,
		MaxSSEEventBytes:   DefaultMaxSSEEventBytes,
		Limiter:            entryLim,
		WorkerClient:       workerStub,
		StreamClient:       workerStub,
		RemotePool: &StaticPoolConfig{
			ModelAlias:       "remote-chat",
			UpstreamModel:    "remote-model",
			DefaultMaxTokens: 256,
			MaxOutputTokens:  1024,
		},
		RemoteRequestTimeout: remoteTimeout,
		RemoteClient:         remoteClient,
		RemoteLimiter:        remoteLim,
		Logger:               slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("NewRouter: %v", err)
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen tcp: %v", err)
	}
	addr = ln.Addr().String()

	ctx, cancel := context.WithCancel(context.Background())
	serveErrCh := make(chan error, 1)
	go func() {
		serveErrCh <- httpserver.Serve(ctx, ln, router, slog.New(slog.NewTextHandler(io.Discard, nil)), 2*time.Second)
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
	return addr, entryLim, remoteLim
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

func TestB3GatewayRemoteCancelAndTimeoutBoundaries(t *testing.T) {
	// 覆盖 B3-T07（远程 Unary 取消）、B3-T08（远程 Stream 首帧前/后取消）、
	// B3-T09（远程 Unary 超时）、B3-T10（远程 Stream 首帧前/后超时）：
	// 全程使用真实 TCP Gateway + 真实 OpenAICompatClient + 受控 httptest 远程上游，
	// Worker 保持离线桩，直接核对 HandlerLimiter 与 RemoteLimiter 双端名额精确归零。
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
				defer releaseCleanup()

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
				defer func() {
					releaseCleanup()
					remoteSrv.Close()
				}()

				rc, err := backend.NewOpenAICompatClient(remoteSrv.URL+"/v1", "synthetic-remote-key")
				if err != nil {
					t.Fatalf("NewOpenAICompatClient: %v", err)
				}
				defer rc.Close()

				addr, entryLim, remoteLim := startRealTCPDualPoolGateway(
					t, 1, 1, 10*time.Second, 10*time.Second,
					offlineWorkerStub(),
					gatewayRemoteClientAdapter{OpenAICompatClient: rc},
				)

				httpClient := &http.Client{}
				defer httpClient.CloseIdleConnections()

				reqCtx, cancelReq := context.WithCancel(context.Background())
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
					if resp.StatusCode != http.StatusOK {
						t.Fatalf("status = %d, want 200", resp.StatusCode)
					}
					br := bufio.NewReader(resp.Body)
					line, err := br.ReadString('\n')
					if err != nil || !strings.Contains(line, "first-remote") {
						_ = resp.Body.Close()
						t.Fatalf("first SSE line = (%q, %v), want first-remote", line, err)
					}
					<-entered
					if entryLim.Active() != 1 || remoteLim.Active() != 1 {
						_ = resp.Body.Close()
						t.Fatalf("limiters while streaming = (entry=%d, remote=%d), want (1, 1)", entryLim.Active(), remoteLim.Active())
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

					select {
					case <-entered:
					case err := <-errCh:
						t.Fatalf("request exited before entering remote upstream: %v", err)
					case <-time.After(3 * time.Second):
						t.Fatal("timed out waiting for remote upstream entry")
					}
					if entryLim.Active() != 1 || remoteLim.Active() != 1 {
						cancelReq()
						t.Fatalf("limiters while blocked = (entry=%d, remote=%d), want (1, 1)", entryLim.Active(), remoteLim.Active())
					}

					cancelReq()
					select {
					case err := <-errCh:
						if !errors.Is(err, context.Canceled) {
							t.Fatalf("canceled request err = %v, want context.Canceled", err)
						}
					case <-time.After(3 * time.Second):
						t.Fatal("canceled HTTP request did not exit promptly")
					}
				}

				select {
				case <-canceled:
				case <-time.After(3 * time.Second):
					t.Fatal("remote upstream did not observe cancellation")
				}
				select {
				case <-exited:
				case <-time.After(3 * time.Second):
					t.Fatal("remote upstream handler did not exit")
				}
				waitForLimiterActive(t, entryLim, 0, 3*time.Second)
				waitForLimiterActive(t, remoteLim, 0, 3*time.Second)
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
				defer releaseCleanup()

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

				addr, entryLim, remoteLim := startRealTCPDualPoolGateway(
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

				select {
				case <-canceled:
				case <-time.After(3 * time.Second):
					t.Fatal("remote upstream did not observe deadline cancellation")
				}
				select {
				case <-exited:
				case <-time.After(3 * time.Second):
					t.Fatal("remote upstream handler did not exit")
				}
				waitForLimiterActive(t, entryLim, 0, 3*time.Second)
				waitForLimiterActive(t, remoteLim, 0, 3*time.Second)
			})
		}
	})
}

func TestB3GatewayCancelVsNormalCompletionRace(t *testing.T) {
	// 并发场景 B（B3-T11，Gateway 真实 TCP 侧）：
	// 通过同步信号固定“上游发送终帧 + EOF”与“HTTP 客户端断开取消”的竞态窗口，覆盖本地与远程流：
	//   - 允许先发生的合法终态获胜；
	//   - 若收到 [DONE] 则必恰好出现 1 次且不得伴随 SSE error 帧；
	//   - 入口 HandlerLimiter 与 RemoteLimiter 严格归零，无重复释放或下溢。
	const rounds = 12

	var (
		mu       sync.Mutex
		entered  chan struct{}
		raceGate chan struct{}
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
							mu.Unlock()
							close(eCh)
							select {
							case <-gate:
							case <-c.Done():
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
		mu.Unlock()
		close(eCh)
		select {
		case <-gate:
			_, _ = io.WriteString(w, `data: {"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}`+"\n\ndata: [DONE]\n\n")
			flusher.Flush()
		case <-r.Context().Done():
		}
	}))
	defer remoteSrv.Close()

	rc, err := backend.NewOpenAICompatClient(remoteSrv.URL+"/v1", "synthetic-remote-key")
	if err != nil {
		t.Fatalf("NewOpenAICompatClient: %v", err)
	}
	defer rc.Close()

	addr, entryLim, remoteLim := startRealTCPDualPoolGateway(
		t, 1, 1, 5*time.Second, 5*time.Second,
		workerStub,
		gatewayRemoteClientAdapter{OpenAICompatClient: rc},
	)

	for _, model := range []string{"mock-chat", "remote-chat"} {
		t.Run(model, func(t *testing.T) {
			httpClient := &http.Client{}
			defer httpClient.CloseIdleConnections()

			for i := 0; i < rounds; i++ {
				eCh := make(chan struct{})
				gate := make(chan struct{})
				mu.Lock()
				entered = eCh
				raceGate = gate
				mu.Unlock()

				reqCtx, cancelReq := context.WithCancel(context.Background())
				payload := `{"model":"` + model + `","messages":[{"role":"user","content":"race"}],"stream":true}`
				req, _ := http.NewRequestWithContext(reqCtx, http.MethodPost, "http://"+addr+"/v1/chat/completions", strings.NewReader(payload))
				req.Header.Set("Authorization", "Bearer "+testRouterAPIKey)

				resp, err := httpClient.Do(req)
				if err != nil {
					cancelReq()
					t.Fatalf("round %d: Do: %v", i, err)
				}
				br := bufio.NewReader(resp.Body)
				// 先读出首条已提交的 SSE delta，随后等待上游到达竞态点。
				if _, err := br.ReadString('\n'); err != nil {
					_ = resp.Body.Close()
					cancelReq()
					t.Fatalf("round %d: read first delta line: %v", i, err)
				}
				<-eCh

				bodyCh := make(chan string, 1)
				go func() {
					rest, _ := io.ReadAll(br)
					_ = resp.Body.Close()
					bodyCh <- string(rest)
				}()

				var wg sync.WaitGroup
				wg.Add(2)
				go func() { defer wg.Done(); close(gate) }()
				go func() { defer wg.Done(); cancelReq() }()
				wg.Wait()

				restBody := <-bodyCh
				doneCount := strings.Count(restBody, "data: [DONE]")
				if doneCount > 1 {
					t.Fatalf("round %d: duplicate [DONE] count=%d body=%q", i, doneCount, restBody)
				}
				if doneCount == 1 && strings.Contains(restBody, `"error":`) {
					t.Fatalf("round %d: emitted both [DONE] and SSE error: %q", i, restBody)
				}

				waitForLimiterActive(t, entryLim, 0, 3*time.Second)
				waitForLimiterActive(t, remoteLim, 0, 3*time.Second)
			}
		})
	}
}

func TestB3GatewayRepeatedCancelAndSharedConnectionIsolation(t *testing.T) {
	// 并发场景 C（B3-T12 连续取消与容量恢复）与场景 D（共享连接隔离）：
	//   - 容量设为 MaxHandlers=2、RemoteMaxConcurrency=2（隔离阶段并发跑 A/B），
	//     先验证共享客户端下取消请求 A 不影响在途兄弟请求 B；
	//   - 再连续多轮取消本地与远程的 Unary 与 Stream 请求，每轮核对双 Limiter 归零，
	//     最终正常本地与远程请求全部恢复成功。
	var (
		mu          sync.Mutex
		blockByText = map[string]struct {
			entered  chan struct{}
			release  chan struct{}
			canceled chan struct{}
		}{}
	)
	registerBlock := func(key string) (entered, release, canceled chan struct{}) {
		entered = make(chan struct{})
		release = make(chan struct{})
		canceled = make(chan struct{})
		mu.Lock()
		blockByText[key] = struct {
			entered  chan struct{}
			release  chan struct{}
			canceled chan struct{}
		}{entered: entered, release: release, canceled: canceled}
		mu.Unlock()
		return
	}
	lookupBlock := func(text string) (entered, release, canceled chan struct{}, ok bool) {
		mu.Lock()
		defer mu.Unlock()
		for k, v := range blockByText {
			if strings.Contains(text, k) {
				return v.entered, v.release, v.canceled, true
			}
		}
		return nil, nil, nil, false
	}

	workerStub := &stubStreamWorkerClient{
		generateFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
			txt := req.Messages[len(req.Messages)-1].GetContent()
			if entered, release, canceled, ok := lookupBlock(txt); ok {
				close(entered)
				select {
				case <-release:
				case <-ctx.Done():
					close(canceled)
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
			if entered, release, canceled, ok := lookupBlock(txt); ok {
				return &scriptedChunkStream{
					ctx: ctx,
					steps: []streamStep{
						{
							hook: func(c context.Context) {
								close(entered)
								select {
								case <-release:
								case <-c.Done():
									close(canceled)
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
		if entered, release, canceled, ok := lookupBlock(bodyStr); ok {
			close(entered)
			select {
			case <-release:
			case <-r.Context().Done():
				close(canceled)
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
	defer remoteSrv.Close()

	rc, err := backend.NewOpenAICompatClient(remoteSrv.URL+"/v1", "synthetic-remote-key")
	if err != nil {
		t.Fatalf("NewOpenAICompatClient: %v", err)
	}
	defer rc.Close()

	addr, entryLim, remoteLim := startRealTCPDualPoolGateway(
		t, 2, 2, 10*time.Second, 10*time.Second,
		workerStub,
		gatewayRemoteClientAdapter{OpenAICompatClient: rc},
	)

	httpClient := &http.Client{}
	defer httpClient.CloseIdleConnections()

	// 场景 D：远程共享客户端上同时运行请求 A 与兄弟请求 B，取消 A 后 B 正常完成。
	t.Run("场景 D：共享远程连接取消请求 A 不影响兄弟请求 B", func(t *testing.T) {
		aEntered, aRelease, aCanceled := registerBlock("iso-a")
		bEntered, bRelease, _ := registerBlock("iso-b")
		defer func() {
			select {
			case <-aRelease:
			default:
				close(aRelease)
			}
			select {
			case <-bRelease:
			default:
				close(bRelease)
			}
		}()

		ctxA, cancelA := context.WithCancel(context.Background())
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

		<-aEntered
		<-bEntered
		if entryLim.Active() != 2 || remoteLim.Active() != 2 {
			cancelA()
			t.Fatalf("active during sibling run = (entry=%d, remote=%d), want (2, 2)", entryLim.Active(), remoteLim.Active())
		}

		cancelA()
		if err := <-errACh; !errors.Is(err, context.Canceled) {
			t.Fatalf("req A err = %v, want context.Canceled", err)
		}
		select {
		case <-aCanceled:
		case <-time.After(3 * time.Second):
			t.Fatal("remote upstream did not observe iso-a cancel")
		}
		waitForLimiterActive(t, entryLim, 1, 3*time.Second)
		waitForLimiterActive(t, remoteLim, 1, 3*time.Second)

		close(bRelease)
		if code := <-statusBCh; code != http.StatusOK {
			t.Fatalf("sibling req B status = %d, want 200", code)
		}
		waitForLimiterActive(t, entryLim, 0, 3*time.Second)
		waitForLimiterActive(t, remoteLim, 0, 3*time.Second)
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
			p := patterns[round%len(patterns)]
			key := "cancel-round-" + string(rune('a'+seq.Add(1)))
			entered, release, canceled := registerBlock(key)

			ctx, cancel := context.WithCancel(context.Background())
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

			select {
			case <-entered:
			case err := <-errCh:
				close(release)
				t.Fatalf("round %d exited prematurely: %v", round, err)
			case <-time.After(3 * time.Second):
				cancel()
				close(release)
				t.Fatalf("round %d timed out entering upstream", round)
			}

			cancel()
			if err := <-errCh; !errors.Is(err, context.Canceled) {
				close(release)
				t.Fatalf("round %d err = %v, want context.Canceled", round, err)
			}
			select {
			case <-canceled:
			case <-time.After(3 * time.Second):
				close(release)
				t.Fatalf("round %d upstream did not observe cancel", round)
			}
			close(release)

			waitForLimiterActive(t, entryLim, 0, 3*time.Second)
			waitForLimiterActive(t, remoteLim, 0, 3*time.Second)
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
		waitForLimiterActive(t, remoteLim, 0, 3*time.Second)
	})
}
