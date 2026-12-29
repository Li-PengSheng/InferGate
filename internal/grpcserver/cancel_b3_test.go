package grpcserver

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	inferencev1 "github.com/Li-PengSheng/InferGate/gen/inference/v1"
	"github.com/Li-PengSheng/InferGate/internal/worker"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// observedGRPCEnv 在真实回环 gRPC Server 上通过标准拦截器观测服务端 RPC 实际返回次数与终态错误，
// 无需修改生产代码即可直接验证服务端终态唯一性与取消/完成竞争结果。
type observedGRPCEnv struct {
	client          inferencev1.InferenceServiceClient
	admission       *worker.Admission
	serverTermCount atomic.Int32
	serverErrCh     chan error
}

func startObservedGRPCServer(t *testing.T, maxConcurrency int, workerID string, exec worker.UnaryExecutor) *observedGRPCEnv {
	t.Helper()
	adm, err := worker.NewAdmission(maxConcurrency)
	if err != nil {
		t.Fatalf("NewAdmission: %v", err)
	}
	infSrv, err := NewInferenceServer(workerID, adm, exec)
	if err != nil {
		t.Fatalf("NewInferenceServer: %v", err)
	}

	env := &observedGRPCEnv{
		admission:   adm,
		serverErrCh: make(chan error, 64),
	}

	unaryInterceptor := func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		resp, hErr := handler(ctx, req)
		if info.FullMethod == "/inference.v1.InferenceService/Generate" {
			env.serverTermCount.Add(1)
			env.serverErrCh <- hErr
		}
		return resp, hErr
	}
	streamInterceptor := func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		hErr := handler(srv, ss)
		if info.FullMethod == "/inference.v1.InferenceService/GenerateStream" {
			env.serverTermCount.Add(1)
			env.serverErrCh <- hErr
		}
		return hErr
	}

	grpcSrv := grpc.NewServer(
		grpc.UnaryInterceptor(unaryInterceptor),
		grpc.StreamInterceptor(streamInterceptor),
	)
	inferencev1.RegisterInferenceServiceServer(grpcSrv, infSrv)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		_ = grpcSrv.Serve(ln)
	}()

	conn, err := grpc.NewClient(ln.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		grpcSrv.Stop()
		_ = ln.Close()
		t.Fatalf("grpc.NewClient: %v", err)
	}
	env.client = inferencev1.NewInferenceServiceClient(conn)

	t.Cleanup(func() {
		_ = conn.Close()
		grpcSrv.Stop()
		select {
		case <-serveDone:
		case <-time.After(3 * time.Second):
			t.Errorf("observed gRPC server did not exit during cleanup")
		}
		_ = ln.Close()
	})
	return env
}

func waitGRPCChannel[T any](t *testing.T, label string, ch <-chan T, timeout time.Duration) T {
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

func waitGRPCSignalOrResult[T any](t *testing.T, label string, sig <-chan struct{}, resCh <-chan T, timeout time.Duration) {
	t.Helper()
	select {
	case <-sig:
		return
	case r := <-resCh:
		t.Fatalf("%s: RPC exited early before signal: %+v", label, r)
	case <-time.After(timeout):
		t.Fatalf("%s: timed out after %v waiting for signal", label, timeout)
	}
}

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

			// 注意 t.Cleanup 为 LIFO 逆序执行：先注册 server cleanup，再注册 letExit，
			// 确保任何失败路径先放行阻塞在 allowExit 的执行器，再调用 grpcSrv.Stop()。
			env := startTestGRPCServer(t, 1, "worker-b3-delayed-exit", exec)
			t.Cleanup(letExit)

			callCtx, cancelCall := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancelCall()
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
				if _, rErr := st.Recv(); rErr != nil {
					callDone <- rErr
					return
				}
				_, rErr := st.Recv()
				callDone <- rErr
			}()

			waitGRPCSignalOrResult(t, "delayed-exit-entered", entered, callDone, 3*time.Second)

			// 1. 触发客户端取消并验证客户端侧 RPC 立刻结束。
			cancelCall()
			if err := waitGRPCChannel(t, "canceled-rpc-return", callDone, 3*time.Second); status.Code(err) != codes.Canceled {
				t.Fatalf("canceled RPC code = %v (err=%v), want Canceled", status.Code(err), err)
			}

			// 2. 验证执行器已观察到取消上下文。
			waitGRPCChannel(t, "cancel-observed", cancelObserved, 3*time.Second)

			// 3. 执行器尚未真正退出前，active_requests 必须仍为 1 且 accepting_requests 仍为 true。
			checkCtx, cancelCheck := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancelCheck()
			stBefore, err := env.client.GetStatus(checkCtx, &inferencev1.StatusRequest{})
			if err != nil {
				t.Fatalf("GetStatus before exit: %v", err)
			}
			if stBefore.ActiveRequests != 1 || !stBefore.AcceptingRequests {
				t.Fatalf("GetStatus while executor delayed = %+v, want active=1 accepting=true", stBefore)
			}

			// 4. 容量上限为 1 且旧执行器未退出：新的 Unary 与 Stream 均必须立即被 CAPACITY_FULL 拒绝。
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
			waitWorkerStatusZero(t, env.client)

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

			waitWorkerStatusZero(t, env.client)
		})
	}
}

func TestB3WorkerCancelVsNormalCompletionRace(t *testing.T) {
	// 并发场景 B（B3-T11，Worker 侧，含 P2-01 服务端终态唯一观测）：
	// 通过标准 gRPC 拦截器直接观测服务端实际终态返回次数与终态错误，分别覆盖三种顺序：
	//   1. 确定性正常完成先发生 -> 服务端返回 nil（恰好 1 次），客户端获得完整结果 / 唯一 FinalChunk + EOF；
	//   2. 确定性取消先发生 -> 服务端返回 Canceled（恰好 1 次），客户端返回 Canceled 且 0 个 FinalChunk（绝不伪造成功）；
	//   3. 同步屏障竞争（多轮）-> 服务端恰好产生 1 次终态返回，客户端与服务端终态一致，无重复 FinalChunk，
	//      每轮结束后 active_requests 严格归零（无重复释放或下溢）。
	const raceRounds = 15

	t.Run("Unary 确定性顺序与屏障竞争", func(t *testing.T) {
		var (
			mu          sync.Mutex
			enteredCh   chan struct{}
			raceGate    chan struct{}
			canceledObs chan struct{}
		)
		exec := &controllableDualExecutor{
			unaryFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
				mu.Lock()
				eCh := enteredCh
				gate := raceGate
				cObs := canceledObs
				mu.Unlock()
				close(eCh)
				select {
				case <-gate:
					return &inferencev1.GenerateResponse{
						Model:        req.Model,
						Message:      &inferencev1.Message{Role: "assistant", Content: proto.String("race-ok")},
						FinishReason: "stop",
					}, nil
				case <-ctx.Done():
					if cObs != nil {
						close(cObs)
					}
					return nil, ctx.Err()
				}
			},
		}
		env := startObservedGRPCServer(t, 1, "worker-b3-race-unary", exec)

		type unaryRes struct {
			resp *inferencev1.GenerateResponse
			err  error
		}

		runRound := func(t *testing.T, mode string) (unaryRes, error, int32) {
			t.Helper()
			beforeTerms := env.serverTermCount.Load()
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
			enteredCh = eCh
			raceGate = gate
			canceledObs = cObs
			mu.Unlock()

			callCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			resCh := make(chan unaryRes, 1)
			go func() {
				resp, err := env.client.Generate(callCtx, validGenerateRequest("race"))
				resCh <- unaryRes{resp: resp, err: err}
			}()

			waitGRPCSignalOrResult(t, "unary-"+mode+"-entered", eCh, resCh, 3*time.Second)

			switch mode {
			case "normal-first":
				openGate()
				res := waitGRPCChannel(t, "unary-normal-first-res", resCh, 3*time.Second)
				cancel()
				srvErr := waitGRPCChannel(t, "unary-normal-first-srvErr", env.serverErrCh, 3*time.Second)
				waitWorkerStatusZero(t, env.client)
				return res, srvErr, env.serverTermCount.Load() - beforeTerms
			case "cancel-first":
				cancel()
				waitGRPCChannel(t, "unary-cancel-observed", cObs, 3*time.Second)
				openGate()
			default: // barrier-race
				var wg sync.WaitGroup
				wg.Add(2)
				go func() { defer wg.Done(); openGate() }()
				go func() { defer wg.Done(); cancel() }()
				wg.Wait()
			}

			res := waitGRPCChannel(t, "unary-"+mode+"-res", resCh, 3*time.Second)
			srvErr := waitGRPCChannel(t, "unary-"+mode+"-srvErr", env.serverErrCh, 3*time.Second)
			waitWorkerStatusZero(t, env.client)
			return res, srvErr, env.serverTermCount.Load() - beforeTerms
		}

		// 1. 确定性正常完成先发生
		res, srvErr, terms := runRound(t, "normal-first")
		if terms != 1 || srvErr != nil || res.err != nil || res.resp.GetMessage().GetContent() != "race-ok" {
			t.Fatalf("normal-first: terms=%d srvErr=%v res=%+v", terms, srvErr, res)
		}

		// 2. 确定性取消先发生
		res, srvErr, terms = runRound(t, "cancel-first")
		if terms != 1 || status.Code(srvErr) != codes.Canceled || status.Code(res.err) != codes.Canceled || res.resp != nil {
			t.Fatalf("cancel-first: terms=%d srvErr=%v res=%+v", terms, srvErr, res)
		}

		// 3. 同步屏障竞争
		for i := 0; i < raceRounds; i++ {
			res, srvErr, terms := runRound(t, "barrier-race")
			if terms != 1 {
				t.Fatalf("round %d: server terminal count = %d, want 1", i, terms)
			}
			if res.err == nil {
				if srvErr != nil || res.resp.GetMessage().GetContent() != "race-ok" {
					t.Fatalf("round %d: client ok but srvErr=%v resp=%+v", i, srvErr, res.resp)
				}
			} else {
				if status.Code(res.err) != codes.Canceled {
					t.Fatalf("round %d: unexpected client error %v", i, res.err)
				}
				if srvErr != nil && status.Code(srvErr) != codes.Canceled {
					t.Fatalf("round %d: unexpected server error %v", i, srvErr)
				}
			}
		}
	})

	t.Run("Stream 确定性顺序与屏障竞争", func(t *testing.T) {
		var (
			mu            sync.Mutex
			enteredCh     chan struct{}
			raceGate      chan struct{}
			canceledObs   chan struct{}
			finalEmitSucc atomic.Int32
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
				cObs := canceledObs
				mu.Unlock()
				close(eCh)
				select {
				case <-gate:
					err := emit(&inferencev1.GenerateChunk{
						Payload: &inferencev1.GenerateChunk_Final{Final: &inferencev1.FinalChunk{FinishReason: "stop"}},
					})
					if err == nil {
						finalEmitSucc.Add(1)
					}
					return err
				case <-ctx.Done():
					if cObs != nil {
						close(cObs)
					}
					return ctx.Err()
				}
			},
		}
		env := startObservedGRPCServer(t, 1, "worker-b3-race-stream", exec)

		type streamOutcome struct {
			finals int
			eof    bool
			err    error
		}

		runRound := func(t *testing.T, mode string) (streamOutcome, error, int32, int32) {
			t.Helper()
			beforeTerms := env.serverTermCount.Load()
			beforeFinals := finalEmitSucc.Load()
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
			enteredCh = eCh
			raceGate = gate
			canceledObs = cObs
			mu.Unlock()

			callCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			st, err := env.client.GenerateStream(callCtx, validGenerateRequest("race-stream"))
			if err != nil {
				t.Fatalf("stream %s GenerateStream: %v", mode, err)
			}
			first, err := st.Recv()
			if err != nil || first.GetDelta().GetContent() != "delta" {
				t.Fatalf("stream %s first Recv = (%+v, %v)", mode, first, err)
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

			waitGRPCSignalOrResult(t, "stream-"+mode+"-entered", eCh, outCh, 3*time.Second)

			switch mode {
			case "normal-first":
				openGate()
				out := waitGRPCChannel(t, "stream-normal-first-out", outCh, 3*time.Second)
				cancel()
				srvErr := waitGRPCChannel(t, "stream-normal-first-srvErr", env.serverErrCh, 3*time.Second)
				waitWorkerStatusZero(t, env.client)
				return out, srvErr, env.serverTermCount.Load() - beforeTerms, finalEmitSucc.Load() - beforeFinals
			case "cancel-first":
				cancel()
				waitGRPCChannel(t, "stream-cancel-observed", cObs, 3*time.Second)
				openGate()
			default: // barrier-race
				var wg sync.WaitGroup
				wg.Add(2)
				go func() { defer wg.Done(); openGate() }()
				go func() { defer wg.Done(); cancel() }()
				wg.Wait()
			}

			out := waitGRPCChannel(t, "stream-"+mode+"-out", outCh, 3*time.Second)
			srvErr := waitGRPCChannel(t, "stream-"+mode+"-srvErr", env.serverErrCh, 3*time.Second)
			waitWorkerStatusZero(t, env.client)
			return out, srvErr, env.serverTermCount.Load() - beforeTerms, finalEmitSucc.Load() - beforeFinals
		}

		// 1. 确定性正常完成先发生
		out, srvErr, terms, srvFinals := runRound(t, "normal-first")
		if terms != 1 || srvErr != nil || srvFinals != 1 || !out.eof || out.finals != 1 || out.err != nil {
			t.Fatalf("stream normal-first: terms=%d srvErr=%v srvFinals=%d out=%+v", terms, srvErr, srvFinals, out)
		}

		// 2. 确定性取消先发生
		out, srvErr, terms, srvFinals = runRound(t, "cancel-first")
		if terms != 1 || status.Code(srvErr) != codes.Canceled || srvFinals != 0 || out.eof || out.finals != 0 || status.Code(out.err) != codes.Canceled {
			t.Fatalf("stream cancel-first: terms=%d srvErr=%v srvFinals=%d out=%+v", terms, srvErr, srvFinals, out)
		}

		// 3. 同步屏障竞争
		for i := 0; i < raceRounds; i++ {
			out, srvErr, terms, srvFinals := runRound(t, "barrier-race")
			if terms != 1 {
				t.Fatalf("round %d: server terminal count = %d, want 1", i, terms)
			}
			if srvFinals > 1 || out.finals > 1 {
				t.Fatalf("round %d: duplicate final emitted (server=%d client=%d)", i, srvFinals, out.finals)
			}
			if out.eof {
				if out.finals != 1 || srvErr != nil || srvFinals != 1 {
					t.Fatalf("round %d: client clean EOF inconsistent with server (out=%+v srvErr=%v srvFinals=%d)", i, out, srvErr, srvFinals)
				}
			} else {
				if status.Code(out.err) != codes.Canceled {
					t.Fatalf("round %d: unexpected stream client error: %v", i, out.err)
				}
				if srvErr != nil && status.Code(srvErr) != codes.Canceled {
					t.Fatalf("round %d: unexpected stream server error: %v", i, srvErr)
				}
			}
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

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			done := make(chan error, 1)

			switch i % 3 {
			case 0: // Unary 取消
				go func() {
					_, err := env.client.Generate(ctx, validGenerateRequest("cancel-u"))
					done <- err
				}()
				waitGRPCSignalOrResult(t, "repeated-unary-entered", ch, done, 3*time.Second)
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
				waitGRPCSignalOrResult(t, "repeated-stream-pre-entered", ch, done, 3*time.Second)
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
				go func() {
					_, rErr := st.Recv()
					done <- rErr
				}()
				waitGRPCSignalOrResult(t, "repeated-stream-post-entered", ch, done, 3*time.Second)
				cancel()
			}

			if err := waitGRPCChannel(t, "repeated-cancel-done", done, 3*time.Second); status.Code(err) != codes.Canceled {
				t.Fatalf("round %d: code = %v (err=%v), want Canceled", i, status.Code(err), err)
			}
			waitWorkerStatusZero(t, env.client)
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
	waitWorkerStatusZero(t, env.client)
}

func waitWorkerStatusZero(t *testing.T, client inferencev1.InferenceServiceClient) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		st, err := client.GetStatus(ctx, &inferencev1.StatusRequest{})
		cancel()
		if err == nil && st.ActiveRequests == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("worker active_requests did not return to 0: (%+v, %v)", st, err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}
