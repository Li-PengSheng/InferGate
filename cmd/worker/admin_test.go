package main

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	inferencev1 "github.com/Li-PengSheng/InferGate/gen/inference/v1"
	"github.com/Li-PengSheng/InferGate/internal/config"
	"github.com/Li-PengSheng/InferGate/internal/grpcserver"
	"github.com/Li-PengSheng/InferGate/internal/worker"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func adminRequest(t *testing.T, mux http.Handler, method, target string) (int, string) {
	t.Helper()
	return adminRequestFrom(t, mux, method, target, "127.0.0.1:43210", nil)
}

func adminRequestFrom(t *testing.T, mux http.Handler, method, target, remoteAddr string, headers map[string]string) (int, string) {
	t.Helper()
	req := httptest.NewRequest(method, target, nil)
	if remoteAddr != "" {
		req.RemoteAddr = remoteAddr
	}
	for key, value := range headers {
		req.Header.Set(key, value)
	}
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	return rec.Code, rec.Body.String()
}

func TestWorkerDrainRequiresLoopbackRemoteAddr(t *testing.T) {
	// 普通非本地请求即使伪造 X-Forwarded-For 为回环，也不得触发不可逆排空；
	// 回环请求即使携带外部 X-Forwarded-For 仍按 RemoteAddr 判断，不信任代理头。
	for _, tc := range []struct {
		name       string
		remoteAddr string
		xff        string
	}{
		{name: "外部地址伪造回环 X-Forwarded-For", remoteAddr: "10.0.0.5:1234", xff: "127.0.0.1"},
		{name: "外部地址无代理头", remoteAddr: "203.0.113.10:5000"},
		{name: "IPv4-mapped 非回环", remoteAddr: "[::ffff:203.0.113.10]:5000"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			adm, healthSrv, mux := newAdminTestMux(t)
			headers := map[string]string{}
			if tc.xff != "" {
				headers["X-Forwarded-For"] = tc.xff
			}
			code, body := adminRequestFrom(t, mux, http.MethodGet, "/drain", tc.remoteAddr, headers)
			if code != http.StatusForbidden {
				t.Fatalf("/drain from %s = (%d, %s), want 403", tc.remoteAddr, code, body)
			}
			if code, _ := adminRequestFrom(t, mux, http.MethodGet, "/readyz", tc.remoteAddr, nil); code != http.StatusOK {
				t.Fatalf("/readyz after rejected drain = %d, want 200", code)
			}
			if check, err := healthSrv.Check(context.Background(), &healthpb.HealthCheckRequest{Service: grpcserver.InferenceServiceName}); err != nil || check.Status != healthpb.HealthCheckResponse_SERVING {
				t.Fatalf("gRPC health after rejected drain = (%v, %v), want SERVING", check, err)
			}
			if _, err := adm.Acquire(); err != nil {
				t.Fatalf("Acquire() after rejected drain err = %v, want success", err)
			}
		})
	}

	for _, remoteAddr := range []string{"127.0.0.1:43210", "[::1]:43210"} {
		t.Run("回环允许 "+remoteAddr, func(t *testing.T) {
			adm, healthSrv, mux := newAdminTestMux(t)
			code, body := adminRequestFrom(t, mux, http.MethodGet, "/drain", remoteAddr, map[string]string{"X-Forwarded-For": "203.0.113.9"})
			if code != http.StatusOK || !strings.Contains(body, `"draining":true`) {
				t.Fatalf("/drain from %s = (%d, %s), want 200", remoteAddr, code, body)
			}
			if !adm.Snapshot().Draining {
				t.Fatal("admission was not switched to draining")
			}
			if check, err := healthSrv.Check(context.Background(), &healthpb.HealthCheckRequest{Service: grpcserver.InferenceServiceName}); err != nil || check.Status != healthpb.HealthCheckResponse_NOT_SERVING {
				t.Fatalf("gRPC health after loopback drain = (%v, %v), want NOT_SERVING", check, err)
			}
		})
	}
}

func newAdminTestMux(t *testing.T) (*worker.Admission, *health.Server, *http.ServeMux) {
	t.Helper()
	adm, err := worker.NewAdmission(2)
	if err != nil {
		t.Fatalf("NewAdmission() error = %v", err)
	}
	healthSrv := health.NewServer()
	healthSrv.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	healthSrv.SetServingStatus(grpcserver.InferenceServiceName, healthpb.HealthCheckResponse_SERVING)
	return adm, healthSrv, newWorkerAdminMux(adm, healthSrv, http.NotFoundHandler())
}

func TestWorkerAdminReadinessAndDrainHandlers(t *testing.T) {
	adm, err := worker.NewAdmission(2)
	if err != nil {
		t.Fatalf("NewAdmission() error = %v", err)
	}
	healthSrv := health.NewServer()
	healthSrv.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	healthSrv.SetServingStatus(grpcserver.InferenceServiceName, healthpb.HealthCheckResponse_SERVING)
	mux := newWorkerAdminMux(adm, healthSrv, http.NotFoundHandler())

	if code, _ := adminRequest(t, mux, http.MethodGet, "/healthz"); code != http.StatusOK {
		t.Fatalf("/healthz status = %d, want 200", code)
	}
	if code, body := adminRequest(t, mux, http.MethodGet, "/readyz"); code != http.StatusOK ||
		!strings.Contains(body, `"accepting_requests":true`) || !strings.Contains(body, `"draining":false`) {
		t.Fatalf("/readyz = (%d, %s), want ready before drain", code, body)
	}

	// 满载不等于不健康：active == max 时 readiness 仍必须返回 200。
	release1, err := adm.Acquire()
	if err != nil {
		t.Fatalf("first Acquire() error = %v", err)
	}
	release2, err := adm.Acquire()
	if err != nil {
		t.Fatalf("second Acquire() error = %v", err)
	}
	defer release1()
	defer release2()
	if code, body := adminRequest(t, mux, http.MethodGet, "/readyz"); code != http.StatusOK ||
		!strings.Contains(body, `"active_requests":2`) {
		t.Fatalf("/readyz at full capacity = (%d, %s), want 200", code, body)
	}

	// /drain 幂等：重复调用均返回 200，不等待在途请求。
	for i := 0; i < 2; i++ {
		if code, body := adminRequest(t, mux, http.MethodGet, "/drain"); code != http.StatusOK ||
			!strings.Contains(body, `"draining":true`) {
			t.Fatalf("/drain attempt %d = (%d, %s), want 200", i, code, body)
		}
	}
	if code, body := adminRequest(t, mux, http.MethodGet, "/readyz"); code != http.StatusServiceUnavailable ||
		!strings.Contains(body, `"accepting_requests":false`) || !strings.Contains(body, `"draining":true`) {
		t.Fatalf("/readyz after drain = (%d, %s), want 503 draining", code, body)
	}
	checkResp, err := healthSrv.Check(context.Background(), &healthpb.HealthCheckRequest{Service: grpcserver.InferenceServiceName})
	if err != nil || checkResp.Status != healthpb.HealthCheckResponse_NOT_SERVING {
		t.Fatalf("gRPC health after drain = (%v, %v), want NOT_SERVING", checkResp, err)
	}
	if _, err := adm.Acquire(); !errors.Is(err, worker.ErrDraining) {
		t.Fatalf("Acquire() after drain err = %v, want ErrDraining", err)
	}

	// 在途请求继续持有名额，释放后 readiness 仍保持失败，不会因 GPU 状态恢复而重新接流。
	release1()
	if code, _ := adminRequest(t, mux, http.MethodGet, "/readyz"); code != http.StatusServiceUnavailable {
		t.Fatalf("/readyz after one release = %d, want 503", code)
	}
}

func TestWorkerPreStopDrainKeepsInFlightAndRejectsNewRPC(t *testing.T) {
	// 触发条件：在途 Generate 阻塞时，通过内部管理端口调用 preStop 使用的 /drain。
	// 可观察结果：/drain 立即幂等返回；readiness 与 gRPC Health 变为失败/NOT_SERVING；新 RPC 被拒绝；
	// 已准入请求继续运行，释放后正常完成；SIGTERM 路径随后完成有界 GracefulStop。
	adminLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen admin: %v", err)
	}
	grpcLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = adminLn.Close()
		t.Fatalf("listen grpc: %v", err)
	}
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	var releaseOnce sync.Once
	doRelease := func() { releaseOnce.Do(func() { close(release) }) }
	exec := funcExecutor{fn: func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
		entered <- struct{}{}
		select {
		case <-release:
			out := "prestop-ok"
			return &inferencev1.GenerateResponse{
				Model:        req.Model,
				Message:      &inferencev1.Message{Role: "assistant", Content: &out},
				FinishReason: "stop",
			}, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}}
	adm, err := worker.NewAdmission(2)
	if err != nil {
		t.Fatalf("NewAdmission() error = %v", err)
	}
	healthSrv := health.NewServer()
	adminMux := newWorkerAdminMux(adm, healthSrv, http.NotFoundHandler())
	cfg := config.WorkerConfig{WorkerID: "w-prestop", MaxConcurrency: 2, ShutdownTimeout: 2 * time.Second}
	ctx, cancel := context.WithCancel(context.Background())
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- serveDualWithConfig(ctx, adminLn, grpcLn, adminMux, healthSrv, cfg, adm, exec, discardLogger(), 100*time.Millisecond)
	}()
	conn, err := grpc.NewClient(grpcLn.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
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
	request := &inferencev1.GenerateRequest{
		Model:     "m",
		MaxTokens: 16,
		Messages:  []*inferencev1.Message{{Role: "user", Content: proto.String("hi")}},
	}
	callDone := make(chan error, 1)
	go func() {
		resp, err := client.Generate(context.Background(), request)
		if err == nil && (resp.Message == nil || resp.Message.Content == nil || *resp.Message.Content != "prestop-ok") {
			err = errors.New("unexpected in-flight response content")
		}
		callDone <- err
	}()
	select {
	case <-entered:
	case err := <-callDone:
		t.Fatalf("in-flight call exited before entering executor: %v", err)
	case err := <-serveDone:
		t.Fatalf("serveDual exited prematurely: %v", err)
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for in-flight request")
	}

	adminClient := &http.Client{Timeout: 2 * time.Second, Transport: &http.Transport{DisableKeepAlives: true}}
	defer adminClient.CloseIdleConnections()
	adminBase := "http://" + adminLn.Addr().String()
	getStatus := func(path string) (int, string) {
		t.Helper()
		resp, err := adminClient.Get(adminBase + path)
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(body)
	}

	if code, body := getStatus("/readyz"); code != http.StatusOK {
		t.Fatalf("/readyz before drain = (%d, %s), want 200", code, body)
	}
	for i := 0; i < 2; i++ {
		if code, body := getStatus("/drain"); code != http.StatusOK || !strings.Contains(body, `"draining":true`) {
			t.Fatalf("/drain attempt %d = (%d, %s), want 200", i, code, body)
		}
	}
	if code, _ := getStatus("/readyz"); code != http.StatusServiceUnavailable {
		t.Fatalf("/readyz after drain = %d, want 503", code)
	}

	newCallCtx, cancelNewCall := context.WithTimeout(context.Background(), 2*time.Second)
	_, err = client.Generate(newCallCtx, request)
	cancelNewCall()
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("new RPC after drain err = %v, want Unavailable", err)
	}
	select {
	case err := <-callDone:
		t.Fatalf("in-flight request ended before release: %v", err)
	default:
	}
	healthCheck, err := healthpb.NewHealthClient(conn).Check(context.Background(), &healthpb.HealthCheckRequest{Service: grpcserver.InferenceServiceName})
	if err != nil || healthCheck.Status != healthpb.HealthCheckResponse_NOT_SERVING {
		t.Fatalf("gRPC health after /drain = (%v, %v), want NOT_SERVING", healthCheck, err)
	}

	doRelease()
	select {
	case err := <-callDone:
		if err != nil {
			t.Fatalf("in-flight Generate after /drain failed: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("in-flight Generate did not finish after release")
	}
	cancel()
	select {
	case err := <-serveDone:
		if err != nil {
			t.Fatalf("serveDual() shutdown error = %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("serveDual did not exit after SIGTERM path")
	}
}
