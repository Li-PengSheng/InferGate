package main

import (
	"context"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/Li-PengSheng/InferGate/internal/config"
)

func waitWorkerHTTPStatus(t *testing.T, url string, want int) {
	t.Helper()
	client := &http.Client{Timeout: time.Second}
	deadline := time.Now().Add(3 * time.Second)
	var lastErr error
	var lastStatus int
	for {
		resp, err := client.Get(url)
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			lastStatus = resp.StatusCode
			if resp.StatusCode == want {
				return
			}
		} else {
			lastErr = err
		}
		if time.Now().After(deadline) {
			t.Fatalf("GET %s = (status=%d, err=%v), want %d", url, lastStatus, lastErr, want)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func workerTestConfig(adminAddr, grpcAddr string) config.WorkerConfig {
	return config.WorkerConfig{
		AdminAddr:       adminAddr,
		GRPCAddr:        grpcAddr,
		MaxConcurrency:  1,
		MockDelay:       0,
		WorkerID:        "worker-d31-pprof-test",
		ShutdownTimeout: 250 * time.Millisecond,
		Backend:         config.WorkerBackendMock,
	}
}

func TestRunWithConfigPProfIsolationAndNormalShutdown(t *testing.T) {
	// D3.1：Worker 独立开启 pprof 后诊断口可访问，管理口无 pprof；正常停机返回且端口全部释放。
	adminAddr, grpcAddr := reserveTwoLoopbackAddrs(t)
	pprofReserve, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve pprof port: %v", err)
	}
	pprofAddr := pprofReserve.Addr().String()
	_ = pprofReserve.Close()
	cfg := workerTestConfig(adminAddr, grpcAddr)
	cfg.PProf = config.PProfConfig{Enabled: true, Addr: pprofAddr}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- runWithConfig(ctx, cfg, nil, 50*time.Millisecond, discardLogger())
	}()

	pprofBase := "http://" + cfg.PProf.Addr
	adminBase := "http://" + cfg.AdminAddr
	waitWorkerHTTPStatus(t, pprofBase+"/debug/pprof/", http.StatusOK)
	waitWorkerHTTPStatus(t, adminBase+"/healthz", http.StatusOK)

	for _, target := range []string{
		adminBase + "/debug/pprof/",
		adminBase + "/debug/pprof/heap",
		adminBase + "/debug/pprof/goroutine",
	} {
		resp, err := http.Get(target)
		if err != nil {
			t.Fatalf("GET %s error = %v", target, err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("GET %s status = %d, want 404 on worker admin port", target, resp.StatusCode)
		}
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("runWithConfig() shutdown error = %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("runWithConfig did not exit after cancel")
	}
	for _, addr := range []string{cfg.AdminAddr, cfg.GRPCAddr, cfg.PProf.Addr} {
		ln, err := net.Listen("tcp", addr)
		if err != nil {
			t.Fatalf("address %s was not released: %v", addr, err)
		}
		_ = ln.Close()
	}
}

func TestRunWithConfigPProfPortOccupiedReleasesSiblingListeners(t *testing.T) {
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen occupied: %v", err)
	}
	t.Cleanup(func() { _ = occupied.Close() })
	adminAddr, grpcAddr := reserveTwoLoopbackAddrs(t)
	cfg := workerTestConfig(adminAddr, grpcAddr)
	cfg.PProf = config.PProfConfig{Enabled: true, Addr: occupied.Addr().String()}

	err = runWithConfig(context.Background(), cfg, nil, 50*time.Millisecond, discardLogger())
	if err == nil {
		t.Fatal("runWithConfig() expected pprof listen error, got nil")
	}
	if !strings.Contains(err.Error(), cfg.PProf.Addr) {
		t.Fatalf("error %q does not mention pprof address", err.Error())
	}
	// 诊断端口冲突时，已绑定的管理 HTTP 与 gRPC 监听器必须立即释放。
	for _, addr := range []string{adminAddr, grpcAddr} {
		ln, rebindErr := net.Listen("tcp", addr)
		if rebindErr != nil {
			t.Fatalf("sibling listener %s was not released: %v", addr, rebindErr)
		}
		_ = ln.Close()
	}
}
