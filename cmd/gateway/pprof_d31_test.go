package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/Li-PengSheng/InferGate/internal/config"
	"github.com/Li-PengSheng/InferGate/internal/workerclient"
)

func waitGatewayHTTPStatus(t *testing.T, url string, want int) {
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

func assertGatewayHTTPStatus(t *testing.T, url string, want int) {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatalf("GET %s error = %v", url, err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != want {
		t.Fatalf("GET %s status = %d, want %d", url, resp.StatusCode, want)
	}
}

func assertGatewayAddrReleased(t *testing.T, addr string) {
	t.Helper()
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("address %s was not released: %v", addr, err)
	}
	_ = ln.Close()
}

func TestRunWithDepsPProfIsolationAndShutdown(t *testing.T) {
	// D3.1：Gateway 独立开启 pprof 后诊断口可访问，公开业务口与管理口均无 pprof；
	// 正常停机返回且三个监听端口全部释放。
	httpLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen HTTP: %v", err)
	}
	adminLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = httpLn.Close()
		t.Fatalf("listen admin: %v", err)
	}
	pprofLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = httpLn.Close()
		_ = adminLn.Close()
		t.Fatalf("listen pprof: %v", err)
	}
	t.Cleanup(func() {
		_ = httpLn.Close()
		_ = adminLn.Close()
		_ = pprofLn.Close()
	})

	cfg := testGatewayConfig(httpLn.Addr().String())
	cfg.AdminAddr = adminLn.Addr().String()
	cfg.PProf = config.PProfConfig{Enabled: true, Addr: pprofLn.Addr().String()}
	listeners := map[string]net.Listener{
		cfg.HTTPAddr:   httpLn,
		cfg.AdminAddr:  adminLn,
		cfg.PProf.Addr: pprofLn,
	}
	client := &orderTrackingWorkerClient{closeCh: make(chan struct{})}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- runWithDeps(
			ctx,
			cfg,
			func(string) (closableWorkerClient, error) { return client, nil },
			func(_, addr string) (net.Listener, error) {
				ln, ok := listeners[addr]
				if !ok {
					return nil, fmt.Errorf("unexpected listen address %s", addr)
				}
				return ln, nil
			},
			discardLogger(),
			time.Second,
			workerclient.WithProbeInterval(5*time.Millisecond),
		)
	}()

	pprofBase := "http://" + cfg.PProf.Addr
	publicBase := "http://" + cfg.HTTPAddr
	adminBase := "http://" + cfg.AdminAddr
	waitGatewayHTTPStatus(t, pprofBase+"/debug/pprof/", http.StatusOK)
	waitGatewayHTTPStatus(t, publicBase+"/healthz", http.StatusOK)
	waitGatewayHTTPStatus(t, adminBase+"/healthz", http.StatusOK)

	for _, target := range []string{
		publicBase + "/debug/pprof/",
		publicBase + "/debug/pprof/heap",
		publicBase + "/debug/pprof/goroutine",
		adminBase + "/debug/pprof/",
		adminBase + "/debug/pprof/heap",
	} {
		assertGatewayHTTPStatus(t, target, http.StatusNotFound)
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("runWithDeps() shutdown error = %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("runWithDeps did not exit after cancel")
	}
	for _, addr := range []string{cfg.HTTPAddr, cfg.AdminAddr, cfg.PProf.Addr} {
		assertGatewayAddrReleased(t, addr)
	}
	if got := client.closeCount.Load(); got != 1 {
		t.Fatalf("workerClient.Close() count = %d, want 1", got)
	}
}

func TestRunWithDepsPProfListenFailureClosesExistingResources(t *testing.T) {
	// 诊断端口绑定失败时必须释放已绑定的公开/管理监听器并关闭共享 Worker 客户端。
	httpLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen HTTP: %v", err)
	}
	adminLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = httpLn.Close()
		t.Fatalf("listen admin: %v", err)
	}
	t.Cleanup(func() {
		_ = httpLn.Close()
		_ = adminLn.Close()
	})

	cfg := testGatewayConfig(httpLn.Addr().String())
	cfg.AdminAddr = adminLn.Addr().String()
	cfg.PProf = config.PProfConfig{Enabled: true, Addr: "127.0.0.1:16060"}
	wantErr := errors.New("simulated pprof bind failure")
	listeners := map[string]net.Listener{
		cfg.HTTPAddr:  httpLn,
		cfg.AdminAddr: adminLn,
	}
	client := &orderTrackingWorkerClient{closeCh: make(chan struct{})}
	err = runWithDeps(
		context.Background(),
		cfg,
		func(string) (closableWorkerClient, error) { return client, nil },
		func(_, addr string) (net.Listener, error) {
			if addr == cfg.PProf.Addr {
				return nil, wantErr
			}
			ln, ok := listeners[addr]
			if !ok {
				return nil, fmt.Errorf("unexpected listen address %s", addr)
			}
			return ln, nil
		},
		discardLogger(),
		time.Second,
		workerclient.WithProbeInterval(5*time.Millisecond),
	)
	if !errors.Is(err, wantErr) {
		t.Fatalf("runWithDeps() err = %v, want %v", err, wantErr)
	}
	if !strings.Contains(err.Error(), cfg.PProf.Addr) {
		t.Fatalf("error %q does not mention pprof address", err.Error())
	}
	if got := client.closeCount.Load(); got != 1 {
		t.Fatalf("workerClient.Close() count on pprof listen failure = %d, want 1", got)
	}
	for _, addr := range []string{cfg.HTTPAddr, cfg.AdminAddr} {
		assertGatewayAddrReleased(t, addr)
	}
}
