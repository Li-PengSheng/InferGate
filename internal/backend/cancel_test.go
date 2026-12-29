package backend

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	inferencev1 "github.com/Li-PengSheng/InferGate/gen/inference/v1"
	"google.golang.org/protobuf/proto"
)

// trackedReadCloser 包装响应体以显式观测 Close() 是否被可靠调用，区分取消上下文与本地关闭响应体。
type trackedReadCloser struct {
	io.Reader
	closed atomic.Bool
}

func (r *trackedReadCloser) Close() error {
	r.closed.Store(true)
	return nil
}

// callbackReader 允许在 Reader.Read 被实际调用时精确触发上下文取消或超时，
// 用于确定性覆盖“入口 ctx 有效 -> 进入 Read -> Read 期间取消/到期 -> 返回 EOF 或完整帧”的边界顺序。
type callbackReader struct {
	mu        sync.Mutex
	readCalls int
	onRead    func(call int, p []byte) (int, error)
}

func (r *callbackReader) Read(p []byte) (int, error) {
	r.mu.Lock()
	r.readCalls++
	call := r.readCalls
	fn := r.onRead
	r.mu.Unlock()
	if fn != nil {
		return fn(call, p)
	}
	return 0, io.EOF
}

func (r *callbackReader) calls() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.readCalls
}

// awaitSignalOrErr 等待目标信号到达，同时观察错误通道与超时上界；
// 若错误通道先返回，直接返回带诊断信息的错误，由调用方立刻中止而绝不重复消费 errCh。
func awaitSignalOrErr(label string, sig <-chan struct{}, errCh <-chan error, timeout time.Duration) error {
	select {
	case <-sig:
		return nil
	case err := <-errCh:
		return fmt.Errorf("%s: request exited before signal (err=%v)", label, err)
	case <-time.After(timeout):
		return fmt.Errorf("%s: timed out after %v waiting for signal", label, timeout)
	}
}

func waitSignalOrErr(t *testing.T, label string, sig <-chan struct{}, errCh <-chan error, timeout time.Duration) {
	t.Helper()
	if err := awaitSignalOrErr(label, sig, errCh, timeout); err != nil {
		t.Fatal(err)
	}
}

func TestB3BoundedWaitFailsFastOnEarlyExitAndTimeout(t *testing.T) {
	// P1-01 负向自证：验证有界等待辅助函数在请求提前失败或信号永不触发时迅速报错退出，
	// 不会退化为等待 go test 全局 10 分钟超时。
	t.Run("请求提前失败时立即返回且不挂死", func(t *testing.T) {
		neverSig := make(chan struct{})
		errCh := make(chan error, 1)
		errCh <- errors.New("early transport failure")

		start := time.Now()
		err := awaitSignalOrErr("early-fail", neverSig, errCh, 2*time.Second)
		if err == nil || !strings.Contains(err.Error(), "early transport failure") {
			t.Fatalf("awaitSignalOrErr = %v, want early transport failure", err)
		}
		if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
			t.Fatalf("early-fail took %v, expected immediate return", elapsed)
		}
	})

	t.Run("信号永不触发时在有界超时内报错返回", func(t *testing.T) {
		neverSig := make(chan struct{})
		neverErr := make(chan error, 1)

		start := time.Now()
		err := awaitSignalOrErr("stuck-signal", neverSig, neverErr, 30*time.Millisecond)
		if err == nil || !strings.Contains(err.Error(), "timed out") {
			t.Fatalf("awaitSignalOrErr = %v, want timeout error", err)
		}
		if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
			t.Fatalf("bounded timeout took %v, expected prompt return", elapsed)
		}
	})
}

func waitErrBounded(t *testing.T, label string, errCh <-chan error, timeout time.Duration) error {
	t.Helper()
	select {
	case err := <-errCh:
		return err
	case <-time.After(timeout):
		t.Fatalf("%s: timed out after %v waiting for result", label, timeout)
		return nil
	}
}

func waitSignalBounded(t *testing.T, label string, sig <-chan struct{}, timeout time.Duration) {
	t.Helper()
	select {
	case <-sig:
		return
	case <-time.After(timeout):
		t.Fatalf("%s: timed out after %v", label, timeout)
	}
}

func TestOpenAICompatStreamRecvContextEntryBufferedAndEOFRace(t *testing.T) {
	// B3-01（含 P1-02 补强）回归测试：
	//   1. 入口取消：上下文在 Recv 入口已过期时直接关闭响应体并返回上下文错误，不触发底层 Reader.Read；
	//   2. 缓冲取消：上下文在两次 Recv 之间取消时，即便 bufio.Reader 已有预读事件也立即停止并关闭响应体；
	//   3. 读取期间取消/到期后返回干净 io.EOF：入口时 ctx 有效 -> 实际进入 Reader.Read() -> Read 期间取消/到期 ->
	//      Reader 返回干净 io.EOF -> 命中 if eof 分支并返回 context.Canceled / context.DeadlineExceeded（非 UpstreamErrProtocol）；
	//   4. 对照组：ctx 正常有效但 Reader 返回非法提前 io.EOF，必须返回 UpstreamErrProtocol 并关闭响应体。
	t.Run("入口取消：Recv 入口上下文已过期时直接返回且不触发 Reader.Read", func(t *testing.T) {
		ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Millisecond))
		defer cancel()

		cr := &callbackReader{
			onRead: func(call int, p []byte) (int, error) {
				return 0, io.EOF
			},
		}
		body := &trackedReadCloser{Reader: cr}
		st := &OpenAICompatStream{
			ctx:           ctx,
			resp:          &http.Response{Body: body},
			reader:        bufio.NewReader(body),
			maxEventBytes: DefaultMaxUpstreamEventBytes,
		}

		ch, err := st.Recv()
		if ch != nil || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Recv on pre-expired ctx = (%+v, %v), want (nil, context.DeadlineExceeded)", ch, err)
		}
		if cr.calls() != 0 {
			t.Fatalf("Reader.Read calls = %d on pre-expired ctx, want 0", cr.calls())
		}
		if !body.closed.Load() {
			t.Fatal("response body was not closed on pre-expired ctx")
		}
	})

	t.Run("缓冲取消：上下文已取消且 bufio 已缓存后续帧时立即停止并关闭响应体", func(t *testing.T) {
		rawSSE := strings.Join([]string{
			`data: {"choices":[{"index":0,"delta":{"role":"assistant","content":"first"},"finish_reason":null}]}`,
			"",
			`data: {"choices":[{"index":0,"delta":{"content":"buffered-second"},"finish_reason":"stop"}]}`,
			"",
			"data: [DONE]",
			"",
			"",
		}, "\n")

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		body := &trackedReadCloser{Reader: strings.NewReader(rawSSE)}
		st := &OpenAICompatStream{
			ctx:           ctx,
			resp:          &http.Response{Body: body},
			reader:        bufio.NewReaderSize(body, 4096),
			maxEventBytes: DefaultMaxUpstreamEventBytes,
		}

		ch, err := st.Recv()
		if err != nil || ch.GetDelta().GetContent() != "first" {
			t.Fatalf("first Recv = (%+v, %v), want delta first", ch, err)
		}

		cancel()
		ch2, err2 := st.Recv()
		if ch2 != nil || !errors.Is(err2, context.Canceled) {
			t.Fatalf("second Recv after cancel = (%+v, %v), want (nil, context.Canceled)", ch2, err2)
		}
		if !body.closed.Load() {
			t.Fatal("response body was not closed when Recv observed context cancellation")
		}
	})

	t.Run("EOF 竞态（Canceled）：入口 ctx 有效 -> 进入 Read -> Read 期间取消并返回干净 EOF", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		cr := &callbackReader{
			onRead: func(call int, p []byte) (int, error) {
				// 确认 Recv 入口时 ctx 有效，在 Read 内部才触发取消随后返回干净 io.EOF。
				if ctx.Err() != nil {
					t.Errorf("ctx unexpectedly done before Read call %d: %v", call, ctx.Err())
				}
				cancel()
				return 0, io.EOF
			},
		}
		body := &trackedReadCloser{Reader: cr}
		st := &OpenAICompatStream{
			ctx:           ctx,
			resp:          &http.Response{Body: body},
			reader:        bufio.NewReader(body),
			maxEventBytes: DefaultMaxUpstreamEventBytes,
		}

		ch, err := st.Recv()
		if ch != nil {
			t.Fatalf("expected nil chunk on cancel+EOF race, got %+v", ch)
		}
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Recv err = %v, want context.Canceled (must not return UpstreamErrProtocol)", err)
		}
		var ue *UpstreamError
		if errors.As(err, &ue) {
			t.Fatalf("Recv must not wrap as *UpstreamError, got %+v", ue)
		}
		if cr.calls() < 1 {
			t.Fatalf("Reader.Read calls = %d, want >= 1 (must actually enter Read)", cr.calls())
		}
		if !body.closed.Load() {
			t.Fatal("response body was not closed on Read cancel+EOF")
		}
	})

	t.Run("EOF 竞态（DeadlineExceeded）：入口 ctx 有效 -> 进入 Read -> Read 期间到期并返回干净 EOF", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()

		cr := &callbackReader{
			onRead: func(call int, p []byte) (int, error) {
				// 等待真实 deadline 在 Read 期间到期后再返回干净 io.EOF。
				<-ctx.Done()
				return 0, io.EOF
			},
		}
		body := &trackedReadCloser{Reader: cr}
		st := &OpenAICompatStream{
			ctx:           ctx,
			resp:          &http.Response{Body: body},
			reader:        bufio.NewReader(body),
			maxEventBytes: DefaultMaxUpstreamEventBytes,
		}

		ch, err := st.Recv()
		if ch != nil {
			t.Fatalf("expected nil chunk on deadline+EOF race, got %+v", ch)
		}
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Recv err = %v, want context.DeadlineExceeded", err)
		}
		var ue *UpstreamError
		if errors.As(err, &ue) {
			t.Fatalf("Recv must not wrap as *UpstreamError, got %+v", ue)
		}
		if cr.calls() < 1 {
			t.Fatalf("Reader.Read calls = %d, want >= 1 (must actually enter Read)", cr.calls())
		}
		if !body.closed.Load() {
			t.Fatal("response body was not closed on Read deadline+EOF")
		}
	})

	t.Run("对照组：ctx 正常但上游非法提前干净 EOF 仍返回 UpstreamErrProtocol", func(t *testing.T) {
		ctx := context.Background()
		cr := &callbackReader{
			onRead: func(call int, p []byte) (int, error) {
				return 0, io.EOF
			},
		}
		body := &trackedReadCloser{Reader: cr}
		st := &OpenAICompatStream{
			ctx:           ctx,
			resp:          &http.Response{Body: body},
			reader:        bufio.NewReader(body),
			maxEventBytes: DefaultMaxUpstreamEventBytes,
		}

		ch, err := st.Recv()
		if ch != nil {
			t.Fatalf("expected nil chunk on premature EOF, got %+v", ch)
		}
		var ue *UpstreamError
		if !errors.As(err, &ue) || ue.Kind != UpstreamErrProtocol {
			t.Fatalf("Recv err = %v, want *UpstreamError(Protocol)", err)
		}
		if cr.calls() < 1 {
			t.Fatalf("Reader.Read calls = %d, want >= 1", cr.calls())
		}
		if !body.closed.Load() {
			t.Fatal("response body was not closed on premature EOF")
		}
	})
}

func TestStreamPostReadCancellationWindowClosesStaleFrames(t *testing.T) {
	// P2-02 回归测试：
	// 验证“读取前 ctx 有效 -> 进入 Reader.Read() -> Read 期间 ctx 取消 -> Read 仍返回完整合法 SSE/NDJSON”时，
	// 读取完成后与输出前检查 ctx.Err()，立即关闭响应体并返回上下文错误，不向外吐出过期 delta 或伪成功终态。
	t.Run("OpenAICompatStream Read 期间取消后仍返回完整 delta SSE -> 返回 Canceled 且不吐帧", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		event := `data: {"choices":[{"index":0,"delta":{"role":"assistant","content":"stale-after-cancel"},"finish_reason":null}]}` + "\n\n"
		cr := &callbackReader{
			onRead: func(call int, p []byte) (int, error) {
				if call == 1 {
					cancel()
					return copy(p, event), nil
				}
				return 0, io.EOF
			},
		}
		body := &trackedReadCloser{Reader: cr}
		st := &OpenAICompatStream{
			ctx:           ctx,
			resp:          &http.Response{Body: body},
			reader:        bufio.NewReader(body),
			maxEventBytes: DefaultMaxUpstreamEventBytes,
		}

		ch, err := st.Recv()
		if ch != nil || !errors.Is(err, context.Canceled) {
			t.Fatalf("Recv after cancel-during-Read = (%+v, %v), want (nil, context.Canceled)", ch, err)
		}
		if cr.calls() < 1 {
			t.Fatalf("Reader.Read calls = %d, want >= 1", cr.calls())
		}
		if !body.closed.Load() {
			t.Fatal("response body was not closed after cancel-during-Read")
		}
	})

	t.Run("OpenAICompatStream Read 期间取消后仍返回 [DONE] -> 返回 Canceled 且不发 FinalChunk", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		donePayload := "data: [DONE]\n\n"
		cr := &callbackReader{
			onRead: func(call int, p []byte) (int, error) {
				if call == 1 {
					cancel()
					return copy(p, donePayload), nil
				}
				return 0, io.EOF
			},
		}
		body := &trackedReadCloser{Reader: cr}
		st := &OpenAICompatStream{
			ctx:           ctx,
			resp:          &http.Response{Body: body},
			reader:        bufio.NewReader(body),
			maxEventBytes: DefaultMaxUpstreamEventBytes,
			finalSeen:     true,
			pendingFinal:  &inferencev1.FinalChunk{FinishReason: "stop"},
		}

		ch, err := st.Recv()
		if ch != nil || !errors.Is(err, context.Canceled) {
			t.Fatalf("Recv on [DONE] after cancel-during-Read = (%+v, %v), want (nil, context.Canceled)", ch, err)
		}
		if !body.closed.Load() {
			t.Fatal("response body was not closed")
		}
	})

	t.Run("OllamaExecutor Read 期间取消后仍返回完整 NDJSON -> 返回 Canceled 且 0 次 emit", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		line := `{"model":"qwen","message":{"role":"assistant","content":"stale-ollama"},"done":false}` + "\n"
		cr := &callbackReader{
			onRead: func(call int, p []byte) (int, error) {
				if call == 1 {
					cancel()
					return copy(p, line), nil
				}
				return 0, io.EOF
			},
		}
		body := &trackedReadCloser{Reader: cr}

		exec := &OllamaExecutor{
			endpoint: "http://ollama.test/api/chat",
			client: &http.Client{
				Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
					return &http.Response{
						StatusCode: http.StatusOK,
						Header:     http.Header{"Content-Type": []string{"application/x-ndjson"}},
						Body:       body,
					}, nil
				}),
			},
			maxResponseBytes: DefaultMaxUpstreamResponseBytes,
			maxEventBytes:    DefaultMaxUpstreamEventBytes,
		}

		var emitted int
		err := exec.GenerateStream(ctx, &inferencev1.GenerateRequest{
			Model:     "qwen",
			MaxTokens: 32,
			Messages:  []*inferencev1.Message{{Role: "user", Content: proto.String("hi")}},
		}, func(chunk *inferencev1.GenerateChunk) error {
			emitted++
			return nil
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Ollama GenerateStream err = %v, want context.Canceled", err)
		}
		if emitted != 0 {
			t.Fatalf("Ollama emitted %d stale frames after cancel-during-Read, want 0", emitted)
		}
		if cr.calls() < 1 {
			t.Fatalf("Reader.Read calls = %d, want >= 1", cr.calls())
		}
		if !body.closed.Load() {
			t.Fatal("Ollama response body was not closed")
		}
	})
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestOllamaExecutorStreamStopsBufferedFramesAfterCancel(t *testing.T) {
	// 当上游单次 TCP 写入包含多条 NDJSON 行且回调内取消了 ctx（即便回调返回 nil），
	// OllamaExecutor.GenerateStream 必须在下一次迭代前检查 ctx.Err()，不得继续推送后续缓存帧。
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/x-ndjson")
		_, _ = io.WriteString(w, strings.Join([]string{
			`{"model":"qwen","message":{"role":"assistant","content":"p1"},"done":false}`,
			`{"model":"qwen","message":{"role":"assistant","content":"p2"},"done":false}`,
			`{"model":"qwen","message":{"role":"assistant","content":""},"done":true,"done_reason":"stop"}`,
			"",
		}, "\n"))
	}))
	defer srv.Close()

	exec, err := NewOllamaExecutor(srv.URL)
	if err != nil {
		t.Fatalf("NewOllamaExecutor: %v", err)
	}
	defer exec.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var emitted int
	err = exec.GenerateStream(ctx, &inferencev1.GenerateRequest{
		Model:     "qwen",
		MaxTokens: 32,
		Messages:  []*inferencev1.Message{{Role: "user", Content: proto.String("hi")}},
	}, func(chunk *inferencev1.GenerateChunk) error {
		emitted++
		cancel()
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("GenerateStream err = %v, want context.Canceled", err)
	}
	if emitted != 1 {
		t.Fatalf("emitted = %d after context canceled on first frame, want 1", emitted)
	}
}

func TestBackendHTTPCancellationStagesAndSharedTransportIsolation(t *testing.T) {
	// 验证真实 loopback HTTP 上游下 Ollama 与 OpenAICompatClient 在三个阻塞阶段的取消传播与共享连接隔离：
	//   1. Unary 阻塞在响应头前取消（尚未收到任何响应头）；
	//   2. Unary 响应头已发送但正文阻塞期间取消；
	//   3. Stream 阻塞在响应头前、响应头已发首帧前、首帧已发后取消；
	//   4. 场景 D：同一共享 http.Client/Transport 下取消请求 A 不得影响并发在途兄弟请求 B。
	sampleReq := func(model string) *inferencev1.GenerateRequest {
		return &inferencev1.GenerateRequest{
			RequestId: "b3-backend-cancel",
			Model:     model,
			MaxTokens: 32,
			Messages:  []*inferencev1.Message{{Role: "user", Content: proto.String("hi")}},
		}
	}

	t.Run("Ollama Unary 阻塞响应头前与正文阶段取消均传至上游", func(t *testing.T) {
		for _, sendHeaderFirst := range []bool{false, true} {
			name := "阻塞响应头前"
			if sendHeaderFirst {
				name = "响应头已发正文阻塞"
			}
			t.Run(name, func(t *testing.T) {
				entered := make(chan struct{})
				canceled := make(chan struct{})
				exited := make(chan struct{})
				releaseCleanup := make(chan struct{})
				var cleanupOnce sync.Once
				unblock := func() { cleanupOnce.Do(func() { close(releaseCleanup) }) }

				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					defer close(exited)
					_, _ = io.ReadAll(r.Body)
					if sendHeaderFirst {
						w.Header().Set("Content-Type", "application/json")
						w.WriteHeader(http.StatusOK)
						w.(http.Flusher).Flush()
					}
					close(entered)
					select {
					case <-r.Context().Done():
						close(canceled)
					case <-releaseCleanup:
					}
				}))
				// 确保先放行阻塞 Handler 再关闭 httptest.Server，避免异常退出时 srv.Close 挂死。
				defer func() {
					unblock()
					srv.Close()
				}()

				exec, err := NewOllamaExecutor(srv.URL)
				if err != nil {
					t.Fatalf("NewOllamaExecutor: %v", err)
				}
				defer exec.Close()

				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				errCh := make(chan error, 1)
				go func() {
					_, gErr := exec.Generate(ctx, sampleReq("qwen"))
					errCh <- gErr
				}()

				waitSignalOrErr(t, "ollama-unary-entered", entered, errCh, 2*time.Second)
				cancel()

				if err := waitErrBounded(t, "ollama-unary-exit", errCh, 2*time.Second); !errors.Is(err, context.Canceled) {
					t.Fatalf("Generate err = %v, want context.Canceled", err)
				}
				waitSignalBounded(t, "ollama-upstream-canceled", canceled, 2*time.Second)
				waitSignalBounded(t, "ollama-upstream-exited", exited, 2*time.Second)
			})
		}
	})

	t.Run("Remote OpenAICompat Unary 与 Stream 各阻塞阶段取消与共享连接隔离", func(t *testing.T) {
		for _, tc := range []struct {
			name            string
			stream          bool
			sendHeaderFirst bool
			sendFirstDelta  bool
		}{
			{name: "Unary 阻塞响应头前", stream: false, sendHeaderFirst: false},
			{name: "Unary 响应头已发正文阻塞", stream: false, sendHeaderFirst: true},
			{name: "Stream 阻塞响应头前", stream: true, sendHeaderFirst: false},
			{name: "Stream 响应头已发首帧前阻塞", stream: true, sendHeaderFirst: true, sendFirstDelta: false},
			{name: "Stream 首帧已发后阻塞", stream: true, sendHeaderFirst: true, sendFirstDelta: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				entered := make(chan struct{})
				canceled := make(chan struct{})
				exited := make(chan struct{})
				releaseCleanup := make(chan struct{})
				var cleanupOnce sync.Once
				unblock := func() { cleanupOnce.Do(func() { close(releaseCleanup) }) }

				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					defer close(exited)
					_, _ = io.ReadAll(r.Body)
					if tc.sendHeaderFirst {
						if tc.stream {
							w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
						} else {
							w.Header().Set("Content-Type", "application/json")
						}
						w.WriteHeader(http.StatusOK)
						if tc.sendFirstDelta {
							_, _ = io.WriteString(w, `data: {"choices":[{"index":0,"delta":{"role":"assistant","content":"hi"},"finish_reason":null}]}`+"\n\n")
						}
						w.(http.Flusher).Flush()
					}
					close(entered)
					select {
					case <-r.Context().Done():
						close(canceled)
					case <-releaseCleanup:
					}
				}))
				defer func() {
					unblock()
					srv.Close()
				}()

				client, err := NewOpenAICompatClient(srv.URL+"/v1", "synthetic-remote-key")
				if err != nil {
					t.Fatalf("NewOpenAICompatClient: %v", err)
				}
				defer client.Close()

				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				errCh := make(chan error, 1)
				firstGot := make(chan struct{})
				go func() {
					if !tc.stream {
						_, gErr := client.Generate(ctx, sampleReq("remote-m"))
						errCh <- gErr
						return
					}
					st, sErr := client.GenerateStream(ctx, sampleReq("remote-m"), false)
					if sErr != nil {
						errCh <- sErr
						return
					}
					defer st.Close()
					if tc.sendFirstDelta {
						ch, rErr := st.Recv()
						if rErr != nil {
							errCh <- rErr
							return
						}
						if ch.GetDelta().GetContent() != "hi" {
							errCh <- fmt.Errorf("unexpected first delta: %+v", ch)
							return
						}
						close(firstGot)
					}
					_, rErr := st.Recv()
					errCh <- rErr
				}()

				waitSignalOrErr(t, "remote-upstream-entered", entered, errCh, 2*time.Second)
				if tc.sendFirstDelta {
					waitSignalOrErr(t, "remote-first-delta", firstGot, errCh, 2*time.Second)
				}

				cancel()

				if err := waitErrBounded(t, "remote-call-exit", errCh, 2*time.Second); !errors.Is(err, context.Canceled) {
					t.Fatalf("remote call err = %v, want context.Canceled", err)
				}
				waitSignalBounded(t, "remote-upstream-canceled", canceled, 2*time.Second)
				waitSignalBounded(t, "remote-upstream-exited", exited, 2*time.Second)
			})
		}

		t.Run("场景 D：同一共享 HTTP Client 下取消请求 A 不影响并发兄弟请求 B", func(t *testing.T) {
			aEntered := make(chan struct{})
			aCanceled := make(chan struct{})
			bEntered := make(chan struct{})
			releaseB := make(chan struct{})
			var releaseOnce sync.Once
			unblockB := func() { releaseOnce.Do(func() { close(releaseB) }) }

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				raw, _ := io.ReadAll(r.Body)
				isA := strings.Contains(string(raw), `"req-a"`)
				if isA {
					close(aEntered)
					select {
					case <-r.Context().Done():
						close(aCanceled)
					case <-releaseB:
					}
					return
				}
				close(bEntered)
				select {
				case <-releaseB:
					w.Header().Set("Content-Type", "application/json")
					_, _ = io.WriteString(w, `{"model":"remote-m","choices":[{"index":0,"message":{"role":"assistant","content":"sibling-ok"},"finish_reason":"stop"}]}`)
				case <-r.Context().Done():
				}
			}))
			defer func() {
				unblockB()
				srv.Close()
			}()

			client, err := NewOpenAICompatClient(srv.URL+"/v1", "synthetic-remote-key")
			if err != nil {
				t.Fatalf("NewOpenAICompatClient: %v", err)
			}
			defer client.Close()

			ctxA, cancelA := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancelA()
			errACh := make(chan error, 1)
			go func() {
				_, gErr := client.Generate(ctxA, &inferencev1.GenerateRequest{
					Model:     "remote-m",
					MaxTokens: 32,
					Messages:  []*inferencev1.Message{{Role: "user", Content: proto.String("req-a")}},
				})
				errACh <- gErr
			}()

			ctxB, cancelB := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancelB()
			type resB struct {
				content string
				err     error
			}
			resBCh := make(chan resB, 1)
			go func() {
				resp, gErr := client.Generate(ctxB, &inferencev1.GenerateRequest{
					Model:     "remote-m",
					MaxTokens: 32,
					Messages:  []*inferencev1.Message{{Role: "user", Content: proto.String("req-b")}},
				})
				if gErr != nil {
					resBCh <- resB{err: gErr}
					return
				}
				resBCh <- resB{content: resp.GetMessage().GetContent()}
			}()

			// 有界等待 A/B 均进入上游，同时监控任一请求提前退出避免无界阻塞。
			waitSignalOrErr(t, "req-a-entered", aEntered, errACh, 2*time.Second)
			select {
			case <-bEntered:
			case rb := <-resBCh:
				t.Fatalf("req-b exited before entering upstream: %+v", rb)
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for req-b entry")
			}

			cancelA()
			if errA := waitErrBounded(t, "req-a-exit", errACh, 2*time.Second); !errors.Is(errA, context.Canceled) {
				t.Fatalf("req-a err = %v, want context.Canceled", errA)
			}
			waitSignalBounded(t, "req-a-upstream-canceled", aCanceled, 2*time.Second)

			unblockB()
			select {
			case rb := <-resBCh:
				if rb.err != nil {
					t.Fatalf("sibling req-b failed after req-a cancel: %v", rb.err)
				}
				if rb.content != "sibling-ok" {
					t.Fatalf("sibling req-b content = %q, want sibling-ok", rb.content)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("sibling req-b did not complete within timeout")
			}
		})
	})
}
