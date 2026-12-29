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

func TestOpenAICompatStreamRecvPrefersContextErrorOnBufferedAndEOFRace(t *testing.T) {
	// B3-01 回归测试：
	//   1. 当上下文在两次 Recv() 之间已取消或超时，即便 bufio.Reader 内存缓冲区已有预读事件，
	//      下一次 Recv() 必须立即关闭响应体并返回上下文错误，不得继续向外吐帧或返回成功终态；
	//   2. 当上下文已超时/取消且上游流在未发 [DONE] 时提前闭合返回干净 io.EOF，
	//      Recv() 必须优先返回上下文错误（使 Gateway 映射为 504/cancelled），而非误报 UpstreamErrProtocol（502）。
	t.Run("上下文已取消且 bufio 已缓存后续帧时立即停止并关闭响应体", func(t *testing.T) {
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
		body := &trackedReadCloser{Reader: strings.NewReader(rawSSE)}
		st := &OpenAICompatStream{
			ctx:           ctx,
			resp:          &http.Response{Body: body},
			reader:        bufio.NewReaderSize(body, 4096),
			maxEventBytes: DefaultMaxUpstreamEventBytes,
		}

		// 首帧正常读取（同时 bufio.Reader 已把剩余事件预读入内存缓冲）。
		ch, err := st.Recv()
		if err != nil || ch.GetDelta().GetContent() != "first" {
			t.Fatalf("first Recv = (%+v, %v), want delta first", ch, err)
		}

		// 取消上下文后再调用 Recv：绝不能继续吐出缓存的 buffered-second 或 FinalChunk。
		cancel()
		ch2, err2 := st.Recv()
		if !errors.Is(err2, context.Canceled) {
			t.Fatalf("second Recv after cancel = (%+v, %v), want context.Canceled", ch2, err2)
		}
		if !body.closed.Load() {
			t.Fatal("response body was not closed when Recv observed context cancellation")
		}
	})

	t.Run("上游提前干净 EOF 与上下文超时竞态时优先返回 DeadlineExceeded 而非 UpstreamErrProtocol", func(t *testing.T) {
		// 模拟上游发出首帧后因感知取消而干净结束 Handler（输出 chunked 结束块产生 io.EOF），
		// 客户端侧此时上下文已经 DeadlineExceeded。
		ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Millisecond))
		defer cancel()

		body := &trackedReadCloser{Reader: strings.NewReader("")}
		st := &OpenAICompatStream{
			ctx:           ctx,
			resp:          &http.Response{Body: body},
			reader:        bufio.NewReader(body),
			maxEventBytes: DefaultMaxUpstreamEventBytes,
		}

		_, err := st.Recv()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Recv on EOF with expired ctx = %v, want context.DeadlineExceeded", err)
		}
		if !body.closed.Load() {
			t.Fatal("response body was not closed on EOF + expired ctx")
		}
	})
}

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
		// 首帧到达后取消 ctx（模拟取消在两次 emit 间隙发生）。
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
				defer unblock()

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
				defer func() {
					unblock()
					srv.Close()
				}()

				exec, err := NewOllamaExecutor(srv.URL)
				if err != nil {
					t.Fatalf("NewOllamaExecutor: %v", err)
				}
				defer exec.Close()

				ctx, cancel := context.WithCancel(context.Background())
				errCh := make(chan error, 1)
				go func() {
					_, gErr := exec.Generate(ctx, sampleReq("qwen"))
					errCh <- gErr
				}()

				select {
				case <-entered:
				case <-time.After(2 * time.Second):
					t.Fatal("timed out waiting for upstream entry")
				}

				cancel()

				select {
				case err := <-errCh:
					if !errors.Is(err, context.Canceled) {
						t.Fatalf("Generate err = %v, want context.Canceled", err)
					}
				case <-time.After(2 * time.Second):
					t.Fatal("Ollama Generate did not exit after cancel")
				}

				select {
				case <-canceled:
				case <-time.After(2 * time.Second):
					t.Fatal("Ollama upstream did not observe request cancel")
				}
				select {
				case <-exited:
				case <-time.After(2 * time.Second):
					t.Fatal("Ollama upstream handler did not exit")
				}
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
				defer unblock()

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

				ctx, cancel := context.WithCancel(context.Background())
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

				select {
				case <-entered:
				case <-time.After(2 * time.Second):
					t.Fatal("timed out waiting for remote upstream entry")
				}
				if tc.sendFirstDelta {
					select {
					case <-firstGot:
					case <-time.After(2 * time.Second):
						t.Fatal("timed out waiting for first delta before cancel")
					}
				}

				cancel()

				select {
				case err := <-errCh:
					if !errors.Is(err, context.Canceled) {
						t.Fatalf("remote call err = %v, want context.Canceled", err)
					}
				case <-time.After(2 * time.Second):
					t.Fatal("remote client did not exit after cancel")
				}

				select {
				case <-canceled:
				case <-time.After(2 * time.Second):
					t.Fatal("remote upstream did not observe request cancel")
				}
				select {
				case <-exited:
				case <-time.After(2 * time.Second):
					t.Fatal("remote upstream handler did not exit")
				}
			})
		}

		t.Run("场景 D：同一共享 HTTP Client 下取消请求 A 不影响并发兄弟请求 B", func(t *testing.T) {
			aEntered := make(chan struct{})
			aCanceled := make(chan struct{})
			bEntered := make(chan struct{})
			releaseB := make(chan struct{})
			var releaseOnce sync.Once
			unblockB := func() { releaseOnce.Do(func() { close(releaseB) }) }
			defer unblockB()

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

			ctxA, cancelA := context.WithCancel(context.Background())
			errACh := make(chan error, 1)
			go func() {
				_, gErr := client.Generate(ctxA, &inferencev1.GenerateRequest{
					Model:     "remote-m",
					MaxTokens: 32,
					Messages:  []*inferencev1.Message{{Role: "user", Content: proto.String("req-a")}},
				})
				errACh <- gErr
			}()

			resBCh := make(chan string, 1)
			errBCh := make(chan error, 1)
			go func() {
				resp, gErr := client.Generate(context.Background(), &inferencev1.GenerateRequest{
					Model:     "remote-m",
					MaxTokens: 32,
					Messages:  []*inferencev1.Message{{Role: "user", Content: proto.String("req-b")}},
				})
				if gErr != nil {
					errBCh <- gErr
					return
				}
				resBCh <- resp.GetMessage().GetContent()
			}()

			<-aEntered
			<-bEntered

			cancelA()
			select {
			case errA := <-errACh:
				if !errors.Is(errA, context.Canceled) {
					t.Fatalf("req-a err = %v, want context.Canceled", errA)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("req-a did not return after cancel")
			}
			select {
			case <-aCanceled:
			case <-time.After(2 * time.Second):
				t.Fatal("upstream did not observe req-a cancel")
			}

			// 放行兄弟请求 B，验证其不受 req-a 取消影响并正常完成。
			unblockB()
			select {
			case errB := <-errBCh:
				t.Fatalf("sibling req-b failed after req-a cancel: %v", errB)
			case content := <-resBCh:
				if content != "sibling-ok" {
					t.Fatalf("sibling req-b content = %q, want sibling-ok", content)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("sibling req-b did not complete")
			}
		})
	})
}
