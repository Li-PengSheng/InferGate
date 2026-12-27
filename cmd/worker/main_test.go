package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	inferencev1 "github.com/Li-PengSheng/InferGate/gen/inference/v1"
	"github.com/Li-PengSheng/InferGate/internal/config"
	"github.com/Li-PengSheng/InferGate/internal/worker"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func TestWorkerRunInvalidConfig(t *testing.T) {
	// 触发条件：环境变量配置非法。
	// 可观察结果：run 立即返回包含出错字段名的错误，不尝试监听端口。
	t.Setenv(config.EnvWorkerAdminAddr, "[]:9091")
	t.Setenv(config.EnvWorkerGRPCAddr, ":50051")
	t.Setenv(config.EnvWorkerMaxConcurrency, "4")
	t.Setenv(config.EnvWorkerMockDelay, "0s")
	t.Setenv(config.EnvWorkerShutdownTimeout, "1s")

	err := run(context.Background(), discardLogger())
	if err == nil {
		t.Fatal("run() expected error for invalid config, got nil")
	}
	if !strings.Contains(err.Error(), config.EnvWorkerAdminAddr) {
		t.Fatalf("error %q should mention %s", err.Error(), config.EnvWorkerAdminAddr)
	}
}

func TestWorkerRunPortOccupiedCleansSiblingListener(t *testing.T) {
	// 触发条件：分别模拟管理 HTTP 端口被占用与 gRPC 端口被占用。
	// 可观察结果：run 同步返回监听错误，且另一侧端口立即可重新绑定（不泄漏任何 Listener）。
	t.Run("管理 HTTP 端口被占用", func(t *testing.T) {
		occupied, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("bind occupied listener: %v", err)
		}
		t.Cleanup(func() { _ = occupied.Close() })

		grpcProbe, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("reserve distinct grpc addr: %v", err)
		}
		grpcAddr := grpcProbe.Addr().String()
		_ = grpcProbe.Close()

		t.Setenv(config.EnvWorkerAdminAddr, occupied.Addr().String())
		t.Setenv(config.EnvWorkerGRPCAddr, grpcAddr)
		t.Setenv(config.EnvWorkerMaxConcurrency, "4")
		t.Setenv(config.EnvWorkerMockDelay, "0s")
		t.Setenv(config.EnvWorkerShutdownTimeout, "1s")

		err = run(context.Background(), discardLogger())
		if err == nil || !strings.Contains(err.Error(), "listen worker admin http") {
			t.Fatalf("run() error = %v, want admin http listen failure", err)
		}
		ln, rebindErr := net.Listen("tcp", grpcAddr)
		if rebindErr != nil {
			t.Fatalf("sibling grpc port %s was not free: %v", grpcAddr, rebindErr)
		}
		_ = ln.Close()
	})

	t.Run("gRPC 端口被占用时释放已绑定的管理 HTTP Listener", func(t *testing.T) {
		occupiedGRPC, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("bind occupied grpc listener: %v", err)
		}
		t.Cleanup(func() { _ = occupiedGRPC.Close() })

		adminProbe, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("reserve distinct admin addr: %v", err)
		}
		adminAddr := adminProbe.Addr().String()
		_ = adminProbe.Close()

		t.Setenv(config.EnvWorkerAdminAddr, adminAddr)
		t.Setenv(config.EnvWorkerGRPCAddr, occupiedGRPC.Addr().String())
		t.Setenv(config.EnvWorkerMaxConcurrency, "4")
		t.Setenv(config.EnvWorkerMockDelay, "0s")
		t.Setenv(config.EnvWorkerShutdownTimeout, "1s")

		err = run(context.Background(), discardLogger())
		if err == nil || !strings.Contains(err.Error(), "listen worker grpc") {
			t.Fatalf("run() error = %v, want grpc listen failure", err)
		}
		// 关键断言：admin HTTP Listener 已被立即关闭，端口可立即重新绑定。
		ln, rebindErr := net.Listen("tcp", adminAddr)
		if rebindErr != nil {
			t.Fatalf("sibling admin http port %s leaked after grpc bind failure: %v", adminAddr, rebindErr)
		}
		_ = ln.Close()
	})
}

type failingListener struct {
	addr *net.TCPAddr
	err  error
}

func (l failingListener) Accept() (net.Conn, error) { return nil, l.err }
func (l failingListener) Close() error              { return nil }
func (l failingListener) Addr() net.Addr            { return l.addr }

type funcExecutor struct {
	fn func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error)
}

func (f funcExecutor) Generate(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
	return f.fn(ctx, req)
}

func TestServeDualUnexpectedServerExitStopsSibling(t *testing.T) {
	// 触发条件：HTTP 或 gRPC 任一 Listener 在运行期发生 Accept 故障。
	// 可观察结果：serveDual 自动协调关闭另一端服务并返回包含底层错误的非 nil 结果，不残留后台服务。
	boom := errors.New("synthetic accept error")

	t.Run("管理 HTTP 意外退出时关闭 gRPC", func(t *testing.T) {
		grpcLn, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen grpc: %v", err)
		}
		grpcAddr := grpcLn.Addr().String()
		adm, _ := worker.NewAdmission(2)
		cfg := config.WorkerConfig{WorkerID: "w-err-http", MaxConcurrency: 2, ShutdownTimeout: time.Second}

		err = serveDual(context.Background(),
			failingListener{addr: &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 9091}, err: boom},
			grpcLn, cfg, adm, funcExecutor{}, discardLogger())
		if !errors.Is(err, boom) {
			t.Fatalf("serveDual() error = %v, want %v", err, boom)
		}
		ln, rebindErr := net.Listen("tcp", grpcAddr)
		if rebindErr != nil {
			t.Fatalf("grpc port %s not released after http failure: %v", grpcAddr, rebindErr)
		}
		_ = ln.Close()
	})

	t.Run("gRPC 意外退出时关闭管理 HTTP", func(t *testing.T) {
		adminLn, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen admin: %v", err)
		}
		adminAddr := adminLn.Addr().String()
		adm, _ := worker.NewAdmission(2)
		cfg := config.WorkerConfig{WorkerID: "w-err-grpc", MaxConcurrency: 2, ShutdownTimeout: time.Second}

		err = serveDual(context.Background(),
			adminLn,
			failingListener{addr: &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 50051}, err: boom},
			cfg, adm, funcExecutor{}, discardLogger())
		if !errors.Is(err, boom) {
			t.Fatalf("serveDual() error = %v, want %v", err, boom)
		}
		ln, rebindErr := net.Listen("tcp", adminAddr)
		if rebindErr != nil {
			t.Fatalf("admin port %s not released after grpc failure: %v", adminAddr, rebindErr)
		}
		_ = ln.Close()
	})
}

func TestServeDualGracefulDrainAndForcedStop(t *testing.T) {
	// 并发测试验证两条停机路径：
	//   1. 排空窗口内完成在途 RPC -> 客户端收到成功响应、serveDual 返回 nil；
	//   2. 在途 RPC 超过停机预算 -> 触发 Stop 与强停取消、执行器退出释放名额、serveDual 返回 DeadlineExceeded。
	t.Run("排空窗口内完成在途推理返回 nil", func(t *testing.T) {
		adminLn, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen admin: %v", err)
		}
		grpcLn, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			_ = adminLn.Close()
			t.Fatalf("listen grpc: %v", err)
		}
		grpcAddr := grpcLn.Addr().String()

		entered := make(chan struct{})
		release := make(chan struct{})
		var relOnce sync.Once
		doRelease := func() { relOnce.Do(func() { close(release) }) }

		exec := funcExecutor{
			fn: func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
				close(entered)
				select {
				case <-release:
					return &inferencev1.GenerateResponse{
						Model:        req.Model,
						FinishReason: "stop",
						Message:      &inferencev1.Message{Role: "assistant", Content: proto.String("drained-ok")},
					}, nil
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			},
		}

		adm, _ := worker.NewAdmission(2)
		cfg := config.WorkerConfig{WorkerID: "w-drain", MaxConcurrency: 2, ShutdownTimeout: 2 * time.Second}
		ctx, cancel := context.WithCancel(context.Background())

		serveDone := make(chan error, 1)
		go func() {
			serveDone <- serveDual(ctx, adminLn, grpcLn, cfg, adm, exec, discardLogger())
		}()

		conn, err := grpc.NewClient(grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			cancel()
			doRelease()
			<-serveDone
			t.Fatalf("grpc.NewClient: %v", err)
		}
		t.Cleanup(func() {
			doRelease()
			cancel()
			_ = conn.Close()
		})

		client := inferencev1.NewInferenceServiceClient(conn)
		callDone := make(chan error, 1)
		go func() {
			resp, err := client.Generate(context.Background(), &inferencev1.GenerateRequest{
				Model:     "m",
				MaxTokens: 16,
				Messages:  []*inferencev1.Message{{Role: "user", Content: proto.String("hi")}},
			})
			if err == nil && (resp.Message == nil || resp.Message.Content == nil || *resp.Message.Content != "drained-ok") {
				err = errors.New("unexpected response content")
			}
			callDone <- err
		}()

		select {
		case <-entered:
		case err := <-callDone:
			t.Fatalf("call exited before entering executor: %v", err)
		case err := <-serveDone:
			t.Fatalf("serveDual exited prematurely: %v", err)
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for executor entry")
		}

		// 触发停机信号，验证排空期间进入 Draining 后新请求被拒绝，而在途请求不被提前取消。
		cancel()

		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) && !adm.Snapshot().Draining {
			time.Sleep(5 * time.Millisecond)
		}
		if !adm.Snapshot().Draining {
			t.Fatal("admission did not enter draining state after signal")
		}

		doRelease()

		select {
		case err := <-callDone:
			if err != nil {
				t.Fatalf("in-flight Generate failed during graceful drain: %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for in-flight Generate")
		}

		select {
		case err := <-serveDone:
			if err != nil {
				t.Fatalf("serveDual() = %v, want nil", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for serveDual exit")
		}
		if got := adm.Snapshot().ActiveRequests; got != 0 {
			t.Fatalf("final active = %d, want 0", got)
		}
	})

	t.Run("超过停机预算触发强制终止并确保执行器退出归还名额", func(t *testing.T) {
		adminLn, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen admin: %v", err)
		}
		grpcLn, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			_ = adminLn.Close()
			t.Fatalf("listen grpc: %v", err)
		}
		grpcAddr := grpcLn.Addr().String()

		entered := make(chan struct{})
		execExited := make(chan struct{})
		exec := funcExecutor{
			fn: func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
				defer close(execExited)
				close(entered)
				<-ctx.Done()
				return nil, ctx.Err()
			},
		}

		adm, _ := worker.NewAdmission(2)
		cfg := config.WorkerConfig{WorkerID: "w-force", MaxConcurrency: 2, ShutdownTimeout: 80 * time.Millisecond}
		ctx, cancel := context.WithCancel(context.Background())

		serveDone := make(chan error, 1)
		go func() {
			serveDone <- serveDual(ctx, adminLn, grpcLn, cfg, adm, exec, discardLogger())
		}()

		conn, err := grpc.NewClient(grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			cancel()
			<-serveDone
			t.Fatalf("grpc.NewClient: %v", err)
		}
		t.Cleanup(func() {
			cancel()
			_ = conn.Close()
		})

		client := inferencev1.NewInferenceServiceClient(conn)
		callDone := make(chan error, 1)
		go func() {
			_, err := client.Generate(context.Background(), &inferencev1.GenerateRequest{
				Model:     "m",
				MaxTokens: 16,
				Messages:  []*inferencev1.Message{{Role: "user", Content: proto.String("stuck")}},
			})
			callDone <- err
		}()

		select {
		case <-entered:
		case err := <-callDone:
			t.Fatalf("call exited before entering executor: %v", err)
		case err := <-serveDone:
			t.Fatalf("serveDual exited prematurely: %v", err)
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for stuck executor entry")
		}

		cancel()

		select {
		case err := <-serveDone:
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("serveDual() error = %v, want DeadlineExceeded", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("serveDual did not force-stop after shutdown timeout")
		}

		select {
		case <-execExited:
		case <-time.After(2 * time.Second):
			t.Fatal("executor did not exit after forced stop")
		}

		select {
		case err := <-callDone:
			if status.Code(err) == codes.OK {
				t.Fatal("stuck Generate unexpectedly returned OK after forced stop")
			}
		case <-time.After(2 * time.Second):
			t.Fatal("client call did not return after forced stop")
		}

		if got := adm.Snapshot().ActiveRequests; got != 0 {
			t.Fatalf("final active = %d after forced stop, want 0", got)
		}
	})
}
