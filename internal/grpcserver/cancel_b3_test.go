package grpcserver

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	inferencev1 "github.com/Li-PengSheng/InferGate/gen/inference/v1"
	"github.com/Li-PengSheng/InferGate/internal/worker"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestB3WorkerDelayedExecutorCancelHoldsCapacityUntilExit(t *testing.T) {
	// 并发场景 A（执行器延迟响应取消，容量上限=1）：
	// 验证 Unary 与 Stream 两种 RPC 在取消传播后的六项契约：
	//   1. 客户端 RPC 取消已发生；
	//   2. Executor 已观察到 ctx.Done()；
	//   3. Executor 尚未真正退出前，Worker active_requests 保持 1；
	//   4. 容量上限为 1 时，并发新请求（Unary 与 Stream）均立即被 CAPACITY_FULL 拒绝，不得提前抢占名额；
	//   5. 放行 Executor 退出后，active_requests 归零；
	//   6. 新请求（Unary 与 Stream）可立即正常准入并成功完成。
	for _, isStream := range []bool{false, true} {
		name := "Unary"
		if isStream {
			name = "Stream"
		}
		t.Run(name, func(t *testing.T) {
			entered := make(chan struct{})
			cancelObserved := make(chan struct{})
			allowExit := make(chan struct{})
			var exitOnce sync.Once
			letExit := func() { exitOnce.Do(func() { close(allowExit) }) }
			t.Cleanup(letExit)

			var mode atomic.Int32 // 0=首次受控延迟退出请求，1=放行后的正常恢复请求
			exec := &controllableDualExecutor{
				unaryFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
					if mode.Load() == 0 {
						close(entered)
						<-ctx.Done()
						close(cancelObserved)
						<-allowExit
						return nil, ctx.Err()
					}
					return &inferencev1.GenerateResponse{
						Model:        req.Model,
						Message:      &inferencev1.Message{Role: "assistant", Content: proto.String("recovered-unary")},
						FinishReason: "stop",
					}, nil
				},
				streamFn: func(ctx context.Context, req *inferencev1.GenerateRequest, emit worker.StreamEmitter) error {
					if mode.Load() == 0 {
						if err := emit(&inferencev1.GenerateChunk{
							Payload: &inferencev1.GenerateChunk_Delta{Delta: &inferencev1.DeltaChunk{Content: proto.String("first")}},
						}); err != nil {
							return err
						}
						close(entered)
						<-ctx.Done()
						close(cancelObserved)
						<-allowExit
						return ctx.Err()
					}
					if err := emit(&inferencev1.GenerateChunk{
						Payload: &inferencev1.GenerateChunk_Delta{Delta: &inferencev1.DeltaChunk{Content: proto.String("recovered-stream")}},
					}); err != nil {
						return err
					}
					return emit(&inferencev1.GenerateChunk{
						Payload: &inferencev1.GenerateChunk_Final{Final: &inferencev1.FinalChunk{FinishReason: "stop"}},
					})
				},
			}

			env := startTestGRPCServer(t, 1, "worker-b3-delayed-exit", exec)

			callCtx, cancelCall := context.WithCancel(context.Background())
			callDone := make(chan error, 1)
			go func() {
				if !isStream {
					_, err := env.client.Generate(callCtx, validGenerateRequest("first-unary"))
					callDone <- err
					return
				}
				st, err := env.client.GenerateStream(callCtx, validGenerateRequest("first-stream"))
				if err != nil {
					callDone <- err
					return
				}
				// 读取首帧确保流已真正进入执行器后再继续等待后续取消。
				if _, rErr := st.Recv(); rErr != nil {
					callDone <- rErr
					return
				}
				_, rErr := st.Recv()
				callDone <- rErr
			}()

			select {
			case <-entered:
			case err := <-callDone:
				t.Fatalf("initial RPC exited before entering executor: %v", err)
			case <-time.After(3 * time.Second):
				t.Fatal("timed out waiting for executor entry")
			}

			// 1. 触发客户端取消并验证客户端侧 RPC 立刻结束。
			cancelCall()
			select {
			case err := <-callDone:
				if status.Code(err) != codes.Canceled {
					t.Fatalf("canceled RPC code = %v (err=%v), want Canceled", status.Code(err), err)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("canceled RPC did not return promptly on client side")
			}

			// 2. 验证执行器已观察到取消上下文。
			select {
			case <-cancelObserved:
			case <-time.After(3 * time.Second):
				t.Fatal("executor did not observe RPC cancellation")
			}

			// 3. 执行器尚未真正退出前，active_requests 必须仍为 1 且 accepting_requests 仍为 true。
			stBefore, err := env.client.GetStatus(context.Background(), &inferencev1.StatusRequest{})
			if err != nil {
				t.Fatalf("GetStatus before exit: %v", err)
			}
			if stBefore.ActiveRequests != 1 || !stBefore.AcceptingRequests {
				t.Fatalf("GetStatus while executor delayed = %+v, want active=1 accepting=true", stBefore)
			}

			// 4. 容量上限为 1 且旧执行器未退出：新的 Unary 与 Stream 均必须立即被 CAPACITY_FULL 拒绝。
			checkCtx, cancelCheck := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancelCheck()

			_, uErr := env.client.Generate(checkCtx, validGenerateRequest("probe-unary"))
			if status.Code(uErr) != codes.ResourceExhausted || extractErrorInfoReason(t, uErr) != ErrorReasonCapacityFull {
				t.Fatalf("probe unary while delayed exit = %v, want ResourceExhausted/CAPACITY_FULL", uErr)
			}

			probeStream, sErr := env.client.GenerateStream(checkCtx, validGenerateRequest("probe-stream"))
			if sErr == nil {
				_, sErr = probeStream.Recv()
			}
			if status.Code(sErr) != codes.ResourceExhausted || extractErrorInfoReason(t, sErr) != ErrorReasonCapacityFull {
				t.Fatalf("probe stream while delayed exit = %v, want ResourceExhausted/CAPACITY_FULL", sErr)
			}

			// 5. 放行执行器退出后，active_requests 必须归零。
			mode.Store(1)
			letExit()

			deadline := time.Now().Add(3 * time.Second)
			for {
				stAfter, err := env.client.GetStatus(context.Background(), &inferencev1.StatusRequest{})
				if err == nil && stAfter.ActiveRequests == 0 {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("active_requests did not return to 0 after executor exit: (%+v, %v)", stAfter, err)
				}
				time.Sleep(10 * time.Millisecond)
			}

			// 6. 归零后，新的 Unary 与 Stream 请求必须正常准入并成功完成。
			uResp, err := env.client.Generate(checkCtx, validGenerateRequest("recover-unary"))
			if err != nil || uResp.GetMessage().GetContent() != "recovered-unary" {
				t.Fatalf("recovery unary = (%+v, %v), want recovered-unary", uResp, err)
			}

			recStream, err := env.client.GenerateStream(checkCtx, validGenerateRequest("recover-stream"))
			if err != nil {
				t.Fatalf("recovery GenerateStream: %v", err)
			}
			var gotDelta, gotFinal bool
			for {
				ch, rErr := recStream.Recv()
				if errors.Is(rErr, io.EOF) {
					break
				}
				if rErr != nil {
					t.Fatalf("recovery stream Recv: %v", rErr)
				}
				switch p := ch.Payload.(type) {
				case *inferencev1.GenerateChunk_Delta:
					if p.Delta.GetContent() == "recovered-stream" {
						gotDelta = true
					}
				case *inferencev1.GenerateChunk_Final:
					gotFinal = true
				}
			}
			if !gotDelta || !gotFinal {
				t.Fatalf("recovery stream missing frames: gotDelta=%v gotFinal=%v", gotDelta, gotFinal)
			}

			stFinal, err := env.client.GetStatus(context.Background(), &inferencev1.StatusRequest{})
			if err != nil || stFinal.ActiveRequests != 0 {
				t.Fatalf("final GetStatus = (%+v, %v), want active=0", stFinal, err)
			}
		})
	}
}

func TestB3WorkerCancelVsNormalCompletionRace(t *testing.T) {
	// 并发场景 B（B3-T11，Worker 侧）：
	// 通过显式同步屏障固定“执行器即将返回最终结果”与“客户端取消 RPC”的精确竞态点，
	// 重复多轮覆盖 Unary 与 Stream：
	//   - 允许实际先发生的合法终态（成功或 Canceled）获胜；
	//   - 绝无重复释放、绝无容量下溢（ActiveRequests 严格归零）；
	//   - 流式路径绝无重复 FinalChunk；
	//   - 每轮仅产生唯一终态。
	const rounds = 20

	t.Run("Unary 取消与正常返回竞争", func(t *testing.T) {
		var (
			mu        sync.Mutex
			enteredCh chan struct{}
			raceGate  chan struct{}
		)
		exec := &controllableDualExecutor{
			unaryFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
				mu.Lock()
				eCh := enteredCh
				gate := raceGate
				mu.Unlock()
				close(eCh)
				<-gate
				return &inferencev1.GenerateResponse{
					Model:        req.Model,
					Message:      &inferencev1.Message{Role: "assistant", Content: proto.String("race-ok")},
					FinishReason: "stop",
				}, nil
			},
		}
		env := startTestGRPCServer(t, 1, "worker-b3-race-unary", exec)

		for i := 0; i < rounds; i++ {
			eCh := make(chan struct{})
			gate := make(chan struct{})
			mu.Lock()
			enteredCh = eCh
			raceGate = gate
			mu.Unlock()

			callCtx, cancel := context.WithCancel(context.Background())
			resCh := make(chan struct {
				resp *inferencev1.GenerateResponse
				err  error
			}, 1)
			go func() {
				resp, err := env.client.Generate(callCtx, validGenerateRequest("race"))
				resCh <- struct {
					resp *inferencev1.GenerateResponse
					err  error
				}{resp: resp, err: err}
			}()

			<-eCh
			// 在同一屏障同时触发正常返回与客户端取消。
			var wg sync.WaitGroup
			wg.Add(2)
			go func() { defer wg.Done(); close(gate) }()
			go func() { defer wg.Done(); cancel() }()
			wg.Wait()

			res := <-resCh
			if res.err == nil {
				if res.resp == nil || res.resp.GetMessage().GetContent() != "race-ok" {
					t.Fatalf("round %d: success with unexpected resp %+v", i, res.resp)
				}
			} else if status.Code(res.err) != codes.Canceled {
				t.Fatalf("round %d: unexpected non-Canceled error: %v", i, res.err)
			}

			waitWorkerStatusZero(t, env)
		}
	})

	t.Run("Stream 取消与 FinalChunk 正常完成竞争", func(t *testing.T) {
		var (
			mu        sync.Mutex
			enteredCh chan struct{}
			raceGate  chan struct{}
		)
		exec := &controllableDualExecutor{
			streamFn: func(ctx context.Context, req *inferencev1.GenerateRequest, emit worker.StreamEmitter) error {
				if err := emit(&inferencev1.GenerateChunk{
					Payload: &inferencev1.GenerateChunk_Delta{Delta: &inferencev1.DeltaChunk{Content: proto.String("delta")}},
				}); err != nil {
					return err
				}
				mu.Lock()
				eCh := enteredCh
				gate := raceGate
				mu.Unlock()
				close(eCh)
				<-gate
				return emit(&inferencev1.GenerateChunk{
					Payload: &inferencev1.GenerateChunk_Final{Final: &inferencev1.FinalChunk{FinishReason: "stop"}},
				})
			},
		}
		env := startTestGRPCServer(t, 1, "worker-b3-race-stream", exec)

		for i := 0; i < rounds; i++ {
			eCh := make(chan struct{})
			gate := make(chan struct{})
			mu.Lock()
			enteredCh = eCh
			raceGate = gate
			mu.Unlock()

			callCtx, cancel := context.WithCancel(context.Background())
			st, err := env.client.GenerateStream(callCtx, validGenerateRequest("race-stream"))
			if err != nil {
				cancel()
				t.Fatalf("round %d: GenerateStream: %v", i, err)
			}
			first, err := st.Recv()
			if err != nil || first.GetDelta().GetContent() != "delta" {
				cancel()
				t.Fatalf("round %d: first Recv = (%+v, %v)", i, first, err)
			}
			<-eCh

			type streamOutcome struct {
				finals int
				eof    bool
				err    error
			}
			outCh := make(chan streamOutcome, 1)
			go func() {
				var out streamOutcome
				for {
					ch, rErr := st.Recv()
					if errors.Is(rErr, io.EOF) {
						out.eof = true
						outCh <- out
						return
					}
					if rErr != nil {
						out.err = rErr
						outCh <- out
						return
					}
					if ch.GetFinal() != nil {
						out.finals++
					}
				}
			}()

			var wg sync.WaitGroup
			wg.Add(2)
			go func() { defer wg.Done(); close(gate) }()
			go func() { defer wg.Done(); cancel() }()
			wg.Wait()

			out := <-outCh
			if out.finals > 1 {
				t.Fatalf("round %d: duplicate FinalChunk observed (%d)", i, out.finals)
			}
			if out.eof && out.err != nil {
				t.Fatalf("round %d: observed both EOF and error (%v)", i, out.err)
			}
			if out.eof && out.finals != 1 {
				t.Fatalf("round %d: clean EOF with finals=%d, want 1", i, out.finals)
			}
			if out.err != nil && status.Code(out.err) != codes.Canceled {
				t.Fatalf("round %d: unexpected stream error: %v", i, out.err)
			}

			waitWorkerStatusZero(t, env)
		}
	})
}

func TestB3WorkerRepeatedCancelAndCapacityRecovery(t *testing.T) {
	// 并发场景 C（B3-T12，Worker 侧）：
	// 容量上限为 1，连续多轮交替执行 Unary 取消、Stream 首帧前取消与 Stream 首帧后取消；
	// 每轮等待 active_requests 归零后继续，最终正常 Unary 与 Stream 请求均成功。
	const cancelRounds = 9

	var (
		mu         sync.Mutex
		enteredCh  chan struct{}
		shouldWait atomic.Bool
		emitFirst  atomic.Bool
	)
	exec := &controllableDualExecutor{
		unaryFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
			if shouldWait.Load() {
				mu.Lock()
				ch := enteredCh
				mu.Unlock()
				close(ch)
				<-ctx.Done()
				return nil, ctx.Err()
			}
			return &inferencev1.GenerateResponse{
				Model:        req.Model,
				Message:      &inferencev1.Message{Role: "assistant", Content: proto.String("final-unary-ok")},
				FinishReason: "stop",
			}, nil
		},
		streamFn: func(ctx context.Context, req *inferencev1.GenerateRequest, emit worker.StreamEmitter) error {
			if shouldWait.Load() {
				if emitFirst.Load() {
					if err := emit(&inferencev1.GenerateChunk{
						Payload: &inferencev1.GenerateChunk_Delta{Delta: &inferencev1.DeltaChunk{Content: proto.String("pre")}},
					}); err != nil {
						return err
					}
				}
				mu.Lock()
				ch := enteredCh
				mu.Unlock()
				close(ch)
				<-ctx.Done()
				return ctx.Err()
			}
			if err := emit(&inferencev1.GenerateChunk{
				Payload: &inferencev1.GenerateChunk_Delta{Delta: &inferencev1.DeltaChunk{Content: proto.String("final-stream-ok")}},
			}); err != nil {
				return err
			}
			return emit(&inferencev1.GenerateChunk{
				Payload: &inferencev1.GenerateChunk_Final{Final: &inferencev1.FinalChunk{FinishReason: "stop"}},
			})
		},
	}
	env := startTestGRPCServer(t, 1, "worker-b3-repeated-cancel", exec)

	shouldWait.Store(true)
	for i := 0; i < cancelRounds; i++ {
		func() {
			ch := make(chan struct{})
			mu.Lock()
			enteredCh = ch
			mu.Unlock()

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan error, 1)

			switch i % 3 {
			case 0: // Unary 取消
				go func() {
					_, err := env.client.Generate(ctx, validGenerateRequest("cancel-u"))
					done <- err
				}()
				<-ch
				cancel()
			case 1: // Stream 首帧前取消
				emitFirst.Store(false)
				go func() {
					st, err := env.client.GenerateStream(ctx, validGenerateRequest("cancel-s-pre"))
					if err != nil {
						done <- err
						return
					}
					_, rErr := st.Recv()
					done <- rErr
				}()
				<-ch
				cancel()
			default: // Stream 首帧后取消
				emitFirst.Store(true)
				st, err := env.client.GenerateStream(ctx, validGenerateRequest("cancel-s-post"))
				if err != nil {
					t.Fatalf("round %d: GenerateStream: %v", i, err)
				}
				if _, rErr := st.Recv(); rErr != nil {
					t.Fatalf("round %d: first Recv: %v", i, rErr)
				}
				<-ch
				go func() {
					_, rErr := st.Recv()
					done <- rErr
				}()
				cancel()
			}

			select {
			case err := <-done:
				if status.Code(err) != codes.Canceled {
					t.Fatalf("round %d: code = %v (err=%v), want Canceled", i, status.Code(err), err)
				}
			case <-time.After(3 * time.Second):
				t.Fatalf("round %d: canceled RPC did not return", i)
			}

			waitWorkerStatusZero(t, env)
		}()
	}

	// 恢复正常请求：Unary 与 Stream 均必须成功且最终 active_requests == 0。
	shouldWait.Store(false)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	resp, err := env.client.Generate(ctx, validGenerateRequest("ok-u"))
	if err != nil || resp.GetMessage().GetContent() != "final-unary-ok" {
		t.Fatalf("recovery unary = (%+v, %v), want final-unary-ok", resp, err)
	}

	st, err := env.client.GenerateStream(ctx, validGenerateRequest("ok-s"))
	if err != nil {
		t.Fatalf("recovery stream: %v", err)
	}
	var gotText string
	var gotFinal bool
	for {
		chunk, rErr := st.Recv()
		if errors.Is(rErr, io.EOF) {
			break
		}
		if rErr != nil {
			t.Fatalf("recovery stream Recv: %v", rErr)
		}
		if d := chunk.GetDelta(); d != nil && d.Content != nil {
			gotText += *d.Content
		}
		if chunk.GetFinal() != nil {
			gotFinal = true
		}
	}
	if gotText != "final-stream-ok" || !gotFinal {
		t.Fatalf("recovery stream = (%q, final=%v), want final-stream-ok/true", gotText, gotFinal)
	}
	waitWorkerStatusZero(t, env)
}

func waitWorkerStatusZero(t *testing.T, env *testGRPCEnv) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		st, err := env.client.GetStatus(context.Background(), &inferencev1.StatusRequest{})
		if err == nil && st.ActiveRequests == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("worker active_requests did not return to 0: (%+v, %v)", st, err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}
