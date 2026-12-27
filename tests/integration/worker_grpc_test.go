package integration

import (
	"context"
	"errors"
	"os/exec"
	"testing"
	"time"

	inferencev1 "github.com/Li-PengSheng/InferGate/gen/inference/v1"
	"github.com/Li-PengSheng/InferGate/internal/config"
	"github.com/Li-PengSheng/InferGate/internal/grpcserver"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func dialWorkerGRPC(t *testing.T, grpcAddr string) *grpc.ClientConn {
	t.Helper()
	conn, err := grpc.NewClient(grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient(%s): %v", grpcAddr, err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

// waitForGRPCHealth 主动探测真实 Worker 进程的标准 gRPC Health，确保 gRPC 服务已进入 SERVING 状态。
func waitForGRPCHealth(t *testing.T, proc *managedProcess, conn *grpc.ClientConn, timeout time.Duration) {
	t.Helper()
	hc := healthpb.NewHealthClient(conn)
	deadline := time.Now().Add(timeout)
	var lastErr error

	for time.Now().Before(deadline) {
		select {
		case <-proc.done:
			t.Fatalf("%s exited prematurely (%v) before gRPC health became SERVING\nlogs:\n%s",
				proc.name, proc.exitErr, proc.output.String())
		default:
		}

		ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		resp, err := hc.Check(ctx, &healthpb.HealthCheckRequest{Service: grpcserver.InferenceServiceName})
		cancel()
		if err == nil && resp.Status == healthpb.HealthCheckResponse_SERVING {
			return
		}
		lastErr = err
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("%s gRPC health not SERVING within %v (last err: %v)\nlogs:\n%s",
		proc.name, timeout, lastErr, proc.output.String())
}

// waitForActiveRequests 使用有截止时间的轮询等待真实 Worker 进程报告目标 active_requests 数量。
func waitForActiveRequests(t *testing.T, client inferencev1.InferenceServiceClient, want int32, timeout time.Duration) *inferencev1.StatusResponse {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var last *inferencev1.StatusResponse
	var lastErr error

	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		st, err := client.GetStatus(ctx, &inferencev1.StatusRequest{})
		cancel()
		if err == nil {
			last = st
			if st.ActiveRequests == want {
				return st
			}
		} else {
			lastErr = err
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("Worker active_requests did not reach %d within %v (last=%+v, err=%v)", want, timeout, last, lastErr)
	return nil
}

func assertCapacityFullError(t *testing.T, err error) {
	t.Helper()
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("gRPC status code = %v (err=%v), want ResourceExhausted", status.Code(err), err)
	}
	st, ok := status.FromError(err)
	if !ok {
		t.Fatalf("expected gRPC status error, got %v", err)
	}
	for _, detail := range st.Details() {
		if info, ok := detail.(*errdetails.ErrorInfo); ok {
			if info.GetReason() != grpcserver.ErrorReasonCapacityFull {
				t.Fatalf("ErrorInfo.reason = %q, want %q", info.GetReason(), grpcserver.ErrorReasonCapacityFull)
			}
			return
		}
	}
	t.Fatalf("gRPC status %v missing ErrorInfo detail", st)
}

func TestWorkerGRPCRealTCPGenerateReuseCancelDeadlineAndSaturation(t *testing.T) {
	// 真实进程 + 真实 TCP 端到端验收：
	//   - HTTP /healthz 与标准 gRPC Health 均正常；
	//   - GetStatus 初始容量、稳定 worker_id 与 Mock GPU 字段正确；
	//   - 复用同一个 ClientConn 多次调用 Generate 并验证中文与换行原文保真；
	//   - 客户端取消与 deadline 超时后 Worker active_requests 均归零；
	//   - 满载返回 ResourceExhausted + CAPACITY_FULL，且满载时 accepting_requests=true、Health=SERVING；
	//   - SIGTERM 正常退出后 HTTP 与 gRPC 端口均可重新绑定。
	addrs := reserveLoopbackAddrs(t, 2)
	adminAddr, grpcAddr := addrs[0], addrs[1]

	proc := startProcess(t, "worker-grpc", workerBinPath, map[string]string{
		config.EnvWorkerAdminAddr:       adminAddr,
		config.EnvWorkerGRPCAddr:        grpcAddr,
		config.EnvWorkerMaxConcurrency:  "2",
		config.EnvWorkerMockDelay:       "150ms",
		config.EnvWorkerID:              "worker-e2e-1",
		config.EnvWorkerShutdownTimeout: "3s",
	})

	waitForHealthz(t, proc, adminAddr, "worker", 5*time.Second)
	conn := dialWorkerGRPC(t, grpcAddr)
	waitForGRPCHealth(t, proc, conn, 5*time.Second)

	client := inferencev1.NewInferenceServiceClient(conn)
	healthClient := healthpb.NewHealthClient(conn)

	// 1. GetStatus 初始容量与稳定 ID。
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	st0, err := client.GetStatus(ctx, &inferencev1.StatusRequest{})
	if err != nil {
		t.Fatalf("GetStatus() error: %v", err)
	}
	if st0.WorkerId != "worker-e2e-1" || st0.MaxConcurrency != 2 || st0.ActiveRequests != 0 || !st0.AcceptingRequests {
		t.Fatalf("initial GetStatus = %+v, want id=worker-e2e-1 max=2 active=0 accepting=true", st0)
	}
	if st0.GpuGuardEnabled || st0.GpuGuardState != inferencev1.GpuGuardState_GPU_GUARD_STATE_DISABLED {
		t.Fatalf("initial GPU fields = (%v, %v), want (false, DISABLED)", st0.GpuGuardEnabled, st0.GpuGuardState)
	}

	// 2. 复用同一个 ClientConn 多次调用 Generate，验证中文、换行、空格与 Emoji 原文保真。
	samples := []string{
		"  中文第一行\n第二行测试 🚀  ",
		"第二次复用同一连接\r\n保留引号 \"ok\" 与反斜杠 \\",
	}
	for i, text := range samples {
		callCtx, callCancel := context.WithTimeout(context.Background(), 3*time.Second)
		resp, err := client.Generate(callCtx, &inferencev1.GenerateRequest{
			RequestId: "req-e2e",
			Model:     "mock-chat",
			MaxTokens: 128,
			Messages:  []*inferencev1.Message{{Role: "user", Content: proto.String(text)}},
		})
		callCancel()
		if err != nil {
			t.Fatalf("Generate #%d failed: %v", i+1, err)
		}
		if resp.Model != "mock-chat" || resp.FinishReason != "stop" || resp.Usage != nil {
			t.Fatalf("Generate #%d meta = (model=%q finish=%q usage=%v)", i+1, resp.Model, resp.FinishReason, resp.Usage)
		}
		if resp.Message == nil || resp.Message.Content == nil || *resp.Message.Content != text {
			t.Fatalf("Generate #%d content mismatch: got %v, want %q", i+1, resp.Message, text)
		}
	}

	// 3. RPC 请求取消后验证服务端 active 归零。
	cancelCtx, cancelRPC := context.WithCancel(context.Background())
	cancelDone := make(chan error, 1)
	go func() {
		_, err := client.Generate(cancelCtx, &inferencev1.GenerateRequest{
			RequestId: "req-cancel",
			Model:     "mock-chat",
			MaxTokens: 32,
			Messages:  []*inferencev1.Message{{Role: "user", Content: proto.String("cancel me")}},
		})
		cancelDone <- err
	}()
	waitForActiveRequests(t, client, 1, 2*time.Second)
	cancelRPC()
	select {
	case err := <-cancelDone:
		if status.Code(err) != codes.Canceled {
			t.Fatalf("canceled Generate code = %v, want Canceled", status.Code(err))
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for canceled Generate")
	}
	waitForActiveRequests(t, client, 0, 2*time.Second)

	// 4. RPC deadline 超时后验证服务端 active 归零。
	dlCtx, dlCancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	_, err = client.Generate(dlCtx, &inferencev1.GenerateRequest{
		RequestId: "req-deadline",
		Model:     "mock-chat",
		MaxTokens: 32,
		Messages:  []*inferencev1.Message{{Role: "user", Content: proto.String("deadline me")}},
	})
	dlCancel()
	if status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("deadline Generate code = %v (err=%v), want DeadlineExceeded", status.Code(err), err)
	}
	waitForActiveRequests(t, client, 0, 2*time.Second)

	// 5. 占满 2 个容量后第 3 个请求立即返回 CAPACITY_FULL，同时 accepting_requests=true 且 Health=SERVING。
	satDone := make(chan error, 2)
	for i := 0; i < 2; i++ {
		go func() {
			c, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			_, err := client.Generate(c, &inferencev1.GenerateRequest{
				RequestId: "req-sat",
				Model:     "mock-chat",
				MaxTokens: 32,
				Messages:  []*inferencev1.Message{{Role: "user", Content: proto.String("sat")}},
			})
			satDone <- err
		}()
	}

	satStatus := waitForActiveRequests(t, client, 2, 2*time.Second)
	if !satStatus.AcceptingRequests {
		t.Fatalf("saturated GetStatus.accepting_requests = false, want true")
	}
	hResp, err := healthClient.Check(ctx, &healthpb.HealthCheckRequest{Service: grpcserver.InferenceServiceName})
	if err != nil || hResp.Status != healthpb.HealthCheckResponse_SERVING {
		t.Fatalf("saturated gRPC Health = (%+v, %v), want SERVING", hResp, err)
	}

	thirdCtx, thirdCancel := context.WithTimeout(context.Background(), 2*time.Second)
	_, thirdErr := client.Generate(thirdCtx, &inferencev1.GenerateRequest{
		RequestId: "req-overflow",
		Model:     "mock-chat",
		MaxTokens: 32,
		Messages:  []*inferencev1.Message{{Role: "user", Content: proto.String("overflow")}},
	})
	thirdCancel()
	assertCapacityFullError(t, thirdErr)

	for i := 0; i < 2; i++ {
		select {
		case err := <-satDone:
			if err != nil {
				t.Fatalf("in-flight saturated Generate #%d failed: %v", i+1, err)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("timed out waiting for saturated Generate #%d", i+1)
		}
	}
	waitForActiveRequests(t, client, 0, 2*time.Second)

	// 6. SIGTERM 正常退出后 HTTP 与 gRPC 两个端口均释放可复用。
	proc.signalTerminate(t)
	if err := proc.waitExit(t, 5*time.Second); err != nil {
		t.Fatalf("worker exited with error on SIGTERM: %v\nlogs:\n%s", err, proc.output.String())
	}
	assertPortReusable(t, adminAddr)
	assertPortReusable(t, grpcAddr)
}

func TestWorkerSIGTERMGracefulDrainCompletesInFlightRPC(t *testing.T) {
	// 真实进程验证：在途推理耗时 250ms、停机预算 3s；收到 SIGTERM 后允许在途请求完成并返回退出码 0。
	addrs := reserveLoopbackAddrs(t, 2)
	adminAddr, grpcAddr := addrs[0], addrs[1]

	proc := startProcess(t, "worker-drain", workerBinPath, map[string]string{
		config.EnvWorkerAdminAddr:       adminAddr,
		config.EnvWorkerGRPCAddr:        grpcAddr,
		config.EnvWorkerMaxConcurrency:  "2",
		config.EnvWorkerMockDelay:       "250ms",
		config.EnvWorkerShutdownTimeout: "3s",
	})

	waitForHealthz(t, proc, adminAddr, "worker", 5*time.Second)
	conn := dialWorkerGRPC(t, grpcAddr)
	waitForGRPCHealth(t, proc, conn, 5*time.Second)

	client := inferencev1.NewInferenceServiceClient(conn)
	callDone := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		resp, err := client.Generate(ctx, &inferencev1.GenerateRequest{
			RequestId: "req-drain",
			Model:     "mock-chat",
			MaxTokens: 32,
			Messages:  []*inferencev1.Message{{Role: "user", Content: proto.String("排空期间完成")}},
		})
		if err == nil && (resp.Message == nil || resp.Message.Content == nil || *resp.Message.Content != "排空期间完成") {
			err = errors.New("unexpected drained response")
		}
		callDone <- err
	}()

	waitForActiveRequests(t, client, 1, 2*time.Second)
	proc.signalTerminate(t)

	select {
	case err := <-callDone:
		if err != nil {
			t.Fatalf("in-flight Generate failed during graceful drain: %v", err)
		}
	case <-time.After(4 * time.Second):
		t.Fatal("timed out waiting for in-flight Generate to complete during drain")
	}

	if err := proc.waitExit(t, 5*time.Second); err != nil {
		t.Fatalf("worker exited with error during graceful drain: %v\nlogs:\n%s", err, proc.output.String())
	}
	assertPortReusable(t, adminAddr)
	assertPortReusable(t, grpcAddr)
}

func TestWorkerSIGTERMForcedStopWhenExceedingShutdownBudget(t *testing.T) {
	// 真实进程验证：在途请求耗时 10s，超过 250ms 停机预算；
	// 收到 SIGTERM 后在停机预算到期时触发 grpc.Server.Stop 强制终止，非零退出并释放两个端口。
	addrs := reserveLoopbackAddrs(t, 2)
	adminAddr, grpcAddr := addrs[0], addrs[1]

	proc := startProcess(t, "worker-force-stop", workerBinPath, map[string]string{
		config.EnvWorkerAdminAddr:       adminAddr,
		config.EnvWorkerGRPCAddr:        grpcAddr,
		config.EnvWorkerMaxConcurrency:  "2",
		config.EnvWorkerMockDelay:       "10s",
		config.EnvWorkerShutdownTimeout: "250ms",
	})

	waitForHealthz(t, proc, adminAddr, "worker", 5*time.Second)
	conn := dialWorkerGRPC(t, grpcAddr)
	waitForGRPCHealth(t, proc, conn, 5*time.Second)

	client := inferencev1.NewInferenceServiceClient(conn)
	callDone := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, err := client.Generate(ctx, &inferencev1.GenerateRequest{
			RequestId: "req-long",
			Model:     "mock-chat",
			MaxTokens: 32,
			Messages:  []*inferencev1.Message{{Role: "user", Content: proto.String("too slow")}},
		})
		callDone <- err
	}()

	waitForActiveRequests(t, client, 1, 2*time.Second)
	start := time.Now()
	proc.signalTerminate(t)

	err := proc.waitExit(t, 4*time.Second)
	if err == nil {
		t.Fatalf("expected non-zero exit when forced stop timed out, got exit 0\nlogs:\n%s", proc.output.String())
	}
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) || exitErr.ExitCode() == 0 {
		t.Fatalf("expected non-zero ExitError, got: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 4*time.Second {
		t.Fatalf("forced stop took too long (%v); process did not abort long request", elapsed)
	}

	select {
	case rpcErr := <-callDone:
		if status.Code(rpcErr) == codes.OK {
			t.Fatal("long-running Generate unexpectedly succeeded after forced stop")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("client call did not fail after worker forced stop")
	}

	assertPortReusable(t, adminAddr)
	assertPortReusable(t, grpcAddr)
}
