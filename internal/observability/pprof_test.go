package observability

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Li-PengSheng/InferGate/internal/httpserver"
)

func TestNewPProfMuxCollectsCPUHeapGoroutine(t *testing.T) {
	// D3.1：专用 ServeMux 显式注册标准 pprof Handler，可采集 CPU、heap 与 goroutine。
	srv := httptest.NewServer(NewPProfMux())
	defer srv.Close()

	client := &http.Client{Timeout: 5 * time.Second}
	cases := []struct {
		name       string
		path       string
		wantSubstr string
	}{
		{name: "index", path: "/debug/pprof/", wantSubstr: "Types of profiles"},
		{name: "heap", path: "/debug/pprof/heap?gc=1"},
		{name: "goroutine", path: "/debug/pprof/goroutine?debug=1", wantSubstr: "goroutine profile"},
		{name: "cpu", path: "/debug/pprof/profile?seconds=1"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resp, err := client.Get(srv.URL + tc.path)
			if err != nil {
				t.Fatalf("GET %s error = %v", tc.path, err)
			}
			body, err := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if err != nil {
				t.Fatalf("read %s body error = %v", tc.path, err)
			}
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("GET %s status = %d, want 200", tc.path, resp.StatusCode)
			}
			if len(body) == 0 {
				t.Fatalf("GET %s returned empty profile body", tc.path)
			}
			if tc.wantSubstr != "" && !strings.Contains(string(body), tc.wantSubstr) {
				t.Fatalf("GET %s body does not contain %q", tc.path, tc.wantSubstr)
			}
		})
	}
}

func TestServeDiagnosticsBoundedShutdownDuringCPUProfile(t *testing.T) {
	// 采样进行中收到停机信号时，诊断服务立即关闭连接并释放端口，不等待 CPU profile 完成。
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := ln.Addr().String()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- httpserver.ServeDiagnostics(ctx, ln, NewPProfMux(), slog.New(slog.NewTextHandler(io.Discard, nil)))
	}()

	client := &http.Client{Timeout: 5 * time.Second}
	reqDone := make(chan error, 1)
	go func() {
		resp, err := client.Get("http://" + addr + "/debug/pprof/profile?seconds=1")
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
		}
		reqDone <- err
	}()

	// 等待 CPU profile 请求进入处理阶段（短轮询确保请求已发出并开始采样）。
	deadline := time.Now().Add(2 * time.Second)
	for {
		conn, dialErr := net.DialTimeout("tcp", addr, 100*time.Millisecond)
		if dialErr == nil {
			_ = conn.Close()
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("diagnostics server did not start: %v", dialErr)
		}
		time.Sleep(10 * time.Millisecond)
	}
	time.Sleep(100 * time.Millisecond)

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("ServeDiagnostics() error = %v", err)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("ServeDiagnostics did not exit promptly during CPU profile")
	}
	rebind, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("diagnostics port was not released: %v", err)
	}
	_ = rebind.Close()

	select {
	case <-reqDone:
	case <-time.After(2 * time.Second):
		t.Fatal("CPU profile request did not finish after diagnostics shutdown")
	}
	// 等待标准库 pprof.Profile 协程在原始采样窗口结束后自然退出，避免影响后续 CPU profile 测试。
	time.Sleep(1100 * time.Millisecond)
}
