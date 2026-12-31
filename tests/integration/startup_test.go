// Package integration 通过编译并启动真实的 Gateway 与 Worker 二进制，
// 在真实 TCP 环回端口与操作系统信号上验证两个进程的独立启动、环境变量隔离、配置校验失败、
// 健康检查、端口占用失败与优雅停机行为。
package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/Li-PengSheng/InferGate/internal/config"
)

var (
	gatewayBinPath string
	workerBinPath  string
)

// TestMain 在整组集成测试运行前将 cmd/gateway 与 cmd/worker 编译到临时目录，
// 测试全部结束后清理临时目录，避免在仓库内留下构建产物。
func TestMain(m *testing.M) {
	repoRoot, err := findRepoRoot()
	if err != nil {
		fmt.Fprintf(os.Stderr, "locate repo root: %v\n", err)
		os.Exit(1)
	}

	tmpDir, err := os.MkdirTemp("", "infergate-integration-bins-*")
	if err != nil {
		fmt.Fprintf(os.Stderr, "create temp bin dir: %v\n", err)
		os.Exit(1)
	}

	gatewayBinPath = filepath.Join(tmpDir, "gateway")
	workerBinPath = filepath.Join(tmpDir, "worker")

	if err := buildBinary(repoRoot, "./cmd/gateway", gatewayBinPath); err != nil {
		_ = os.RemoveAll(tmpDir)
		fmt.Fprintf(os.Stderr, "build gateway binary: %v\n", err)
		os.Exit(1)
	}
	if err := buildBinary(repoRoot, "./cmd/worker", workerBinPath); err != nil {
		_ = os.RemoveAll(tmpDir)
		fmt.Fprintf(os.Stderr, "build worker binary: %v\n", err)
		os.Exit(1)
	}

	code := m.Run()
	_ = os.RemoveAll(tmpDir)
	os.Exit(code)
}

func findRepoRoot() (string, error) {
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		return "", errors.New("runtime.Caller failed")
	}
	return filepath.Clean(filepath.Join(filepath.Dir(file), "..", "..")), nil
}

func buildBinary(repoRoot, pkgPath, outPath string) error {
	args := []string{"build"}
	if raceBuild {
		args = append(args, "-race")
	}
	args = append(args, "-o", outPath, pkgPath)

	cmd := exec.Command("go", args...)
	cmd.Dir = repoRoot
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("%w\n%s", err, string(out))
	}
	return nil
}

// syncBuffer 保护子进程标准输出/错误缓冲区的并发读写，
// 避免 exec.Cmd 写入与测试失败打印日志之间出现数据竞争。
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// managedProcess 封装单个测试子进程及其退出回收同步。
type managedProcess struct {
	name    string
	cmd     *exec.Cmd
	output  *syncBuffer
	done    chan struct{}
	exitErr error
}

// startProcess 启动指定二进制，并在后台唯一 goroutine 中执行 cmd.Wait 回收子进程。
//
// 该 goroutine 在子进程退出且 Wait 返回后关闭 done channel；
// t.Cleanup 保证任何失败路径下都会向本测试创建的子进程发送 SIGTERM（超时后 SIGKILL）并等待 done 关闭。
func startProcess(t *testing.T, name, binPath string, envOverrides map[string]string) *managedProcess {
	t.Helper()

	cmd := exec.Command(binPath)
	cmd.Env = buildIsolatedEnv(envOverrides)

	out := &syncBuffer{}
	cmd.Stdout = out
	cmd.Stderr = out

	if err := cmd.Start(); err != nil {
		t.Fatalf("start %s: %v", name, err)
	}

	proc := &managedProcess{
		name:   name,
		cmd:    cmd,
		output: out,
		done:   make(chan struct{}),
	}

	// 该 goroutine 唯一负责回收子进程并记录退出状态，退出条件为 cmd.Wait 返回；
	// 关闭 done 后由测试主流程或 t.Cleanup 读取 exitErr，保证不产生僵尸进程且无数据竞争。
	go func() {
		proc.exitErr = cmd.Wait()
		close(proc.done)
	}()

	t.Cleanup(func() {
		if !proc.exited() {
			_ = proc.cmd.Process.Signal(syscall.SIGTERM)
			select {
			case <-proc.done:
			case <-time.After(3 * time.Second):
				_ = proc.cmd.Process.Kill()
				<-proc.done
			}
		}
		if t.Failed() {
			t.Logf("[%s logs]\n%s", proc.name, proc.output.String())
		}
	})

	return proc
}

func (p *managedProcess) exited() bool {
	select {
	case <-p.done:
		return true
	default:
		return false
	}
}

func (p *managedProcess) waitExit(t *testing.T, timeout time.Duration) error {
	t.Helper()
	select {
	case <-p.done:
		return p.exitErr
	case <-time.After(timeout):
		t.Fatalf("%s did not exit within %v\nlogs:\n%s", p.name, timeout, p.output.String())
		return nil
	}
}

func (p *managedProcess) signalTerminate(t *testing.T) {
	t.Helper()
	if err := p.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("send SIGTERM to %s: %v", p.name, err)
	}
}

// allowedChildEnvKeys 定义传递给真实测试子进程的宿主机环境变量最小白名单。
//
// 采用显式白名单而非黑名单过滤（仅删 INFERGATE_*），可避免将宿主机上的云凭据、
// 模型 API Key 或其他无关环境变量泄露给测试子进程，同时保留普通运行与 -race 运行所需的
// 基础系统及 Go 运行时诊断变量（如 GORACE、GOTRACEBACK、TMPDIR）。
var allowedChildEnvKeys = []string{
	"PATH",
	"HOME",
	"TMPDIR",
	"TZ",
	"LANG",
	"LC_ALL",
	"GORACE",
	"GOTRACEBACK",
}

// buildIsolatedEnv 基于最小白名单构建子进程环境变量，再注入当前用例的显式覆盖项。
func buildIsolatedEnv(overrides map[string]string) []string {
	env := make([]string, 0, len(allowedChildEnvKeys)+len(overrides))
	for _, key := range allowedChildEnvKeys {
		if _, overridden := overrides[key]; overridden {
			continue
		}
		if val, ok := os.LookupEnv(key); ok {
			env = append(env, key+"="+val)
		}
	}
	for k, v := range overrides {
		env = append(env, k+"="+v)
	}
	return env
}

// reserveLoopbackAddrs 同时向内核申请 n 个 127.0.0.1 临时监听端口并统一释放。
//
// 之所以先同时持有全部 n 个 listener 再一并关闭，是因为逐个申请后立即释放可能让内核把刚释放的
// 端口再次分配给同一测试的下一次调用；同时持有可在数学上保证单次测试内分配的 n 个端口互不重复。
//
// 残余竞争说明：由于生产配置契约要求显式传入 1–65535 端口且不允许用 :0 迁就测试，
// 从此处释放套接字到子进程实际调用 bind() 之间仍存在极短的内核级 TOCTOU 窗口；
// 若外部进程恰好抢占该端口，子进程会在启动阶段同步报错并输出日志，由 waitForHealthz 立即暴露。
func reserveLoopbackAddrs(t *testing.T, n int) []string {
	t.Helper()
	if n <= 0 {
		return nil
	}

	listeners := make([]net.Listener, 0, n)
	addrs := make([]string, 0, n)
	closeAll := func() {
		for _, ln := range listeners {
			_ = ln.Close()
		}
	}

	for i := 0; i < n; i++ {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			closeAll()
			t.Fatalf("reserve loopback port %d/%d: %v", i+1, n, err)
		}
		listeners = append(listeners, ln)
		addrs = append(addrs, ln.Addr().String())
	}

	for i, ln := range listeners {
		if err := ln.Close(); err != nil {
			t.Fatalf("release reserved port %s (%d/%d): %v", addrs[i], i+1, n, err)
		}
	}
	return addrs
}

func reserveLoopbackAddr(t *testing.T) string {
	t.Helper()
	return reserveLoopbackAddrs(t, 1)[0]
}

type healthResponse struct {
	Status  string `json:"status"`
	Service string `json:"service"`
}

// waitForHealthz 主动轮询目标进程的 /healthz 直到返回 HTTP 200，不使用固定 sleep 猜测启动完成。
// 若子进程在探测期间提前退出，会立即失败并输出子进程日志。
func waitForHealthz(t *testing.T, proc *managedProcess, addr, wantService string, timeout time.Duration) {
	t.Helper()

	client := &http.Client{
		Timeout: 300 * time.Millisecond,
		Transport: &http.Transport{
			DisableKeepAlives: true,
		},
	}
	defer client.CloseIdleConnections()

	deadline := time.Now().Add(timeout)
	url := "http://" + addr + "/healthz"
	var lastErr error

	for time.Now().Before(deadline) {
		select {
		case <-proc.done:
			t.Fatalf("%s exited prematurely (%v) before /healthz became ready\nlogs:\n%s",
				proc.name, proc.exitErr, proc.output.String())
		default:
		}

		req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, url, nil)
		if err != nil {
			t.Fatalf("build healthz request: %v", err)
		}
		resp, err := client.Do(req)
		if err != nil {
			lastErr = err
			time.Sleep(20 * time.Millisecond)
			continue
		}

		body, readErr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if readErr != nil {
			lastErr = readErr
			time.Sleep(20 * time.Millisecond)
			continue
		}

		if resp.StatusCode != http.StatusOK {
			lastErr = fmt.Errorf("unexpected status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
			time.Sleep(20 * time.Millisecond)
			continue
		}

		assertHealthPayload(t, resp.Header.Get("Content-Type"), body, wantService)
		return
	}

	t.Fatalf("%s /healthz at %s not ready within %v (last err: %v)\nlogs:\n%s",
		proc.name, url, timeout, lastErr, proc.output.String())
}

func assertHealthPayload(t *testing.T, contentType string, body []byte, wantService string) {
	t.Helper()
	if !strings.HasPrefix(contentType, "application/json") {
		t.Fatalf("Content-Type = %q, want application/json", contentType)
	}
	var payload healthResponse
	if err := json.Unmarshal(body, &payload); err != nil {
		t.Fatalf("unmarshal healthz body %q: %v", string(body), err)
	}
	if payload.Status != "ok" || payload.Service != wantService {
		t.Fatalf("healthz payload = %+v, want status=ok service=%s", payload, wantService)
	}
}

func assertHealthzOK(t *testing.T, addr, wantService string) {
	t.Helper()
	client := &http.Client{
		Timeout:   2 * time.Second,
		Transport: &http.Transport{DisableKeepAlives: true},
	}
	defer client.CloseIdleConnections()

	resp, err := client.Get("http://" + addr + "/healthz")
	if err != nil {
		t.Fatalf("GET /healthz on %s failed: %v", addr, err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read /healthz body: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /healthz status = %d, want 200 (body=%q)", resp.StatusCode, string(body))
	}
	assertHealthPayload(t, resp.Header.Get("Content-Type"), body, wantService)
}

// assertGatewayReadyzOK 验证真实 Gateway 进程的公开 /readyz：
// 无需 Authorization 即返回 200 JSON status=ready，并沿用通用 X-Request-ID。
func assertGatewayReadyzOK(t *testing.T, addr string) {
	t.Helper()
	client := &http.Client{
		Timeout:   2 * time.Second,
		Transport: &http.Transport{DisableKeepAlives: true},
	}
	defer client.CloseIdleConnections()

	resp, err := client.Get("http://" + addr + "/readyz")
	if err != nil {
		t.Fatalf("GET /readyz on %s failed: %v", addr, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read /readyz body: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /readyz status = %d, want 200 (body=%q)", resp.StatusCode, string(body))
	}
	if resp.Header.Get("X-Request-ID") == "" {
		t.Fatal("GET /readyz response missing X-Request-ID")
	}
	if !strings.HasPrefix(resp.Header.Get("Content-Type"), "application/json") {
		t.Fatalf("GET /readyz Content-Type = %q, want application/json", resp.Header.Get("Content-Type"))
	}
	var payload struct {
		Status string `json:"status"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		t.Fatalf("decode /readyz body %q: %v", string(body), err)
	}
	if payload.Status != "ready" {
		t.Fatalf("GET /readyz payload = %+v, want status=ready", payload)
	}
}

// assertWorkerReadyzOK 验证真实 Worker 的 readiness 来自准入状态而非固定成功响应：
// HTTP 200 且 accepting_requests=true、draining=false；满载与排空行为由 Worker 包内测试覆盖。
func assertWorkerReadyzOK(t *testing.T, addr string) {
	t.Helper()
	client := &http.Client{
		Timeout:   2 * time.Second,
		Transport: &http.Transport{DisableKeepAlives: true},
	}
	defer client.CloseIdleConnections()

	resp, err := client.Get("http://" + addr + "/readyz")
	if err != nil {
		t.Fatalf("GET /readyz on %s failed: %v", addr, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read /readyz body: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /readyz status = %d, want 200 (body=%q)", resp.StatusCode, string(body))
	}
	var payload struct {
		AcceptingRequests bool `json:"accepting_requests"`
		Draining          bool `json:"draining"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		t.Fatalf("decode /readyz body %q: %v", string(body), err)
	}
	if !payload.AcceptingRequests || payload.Draining {
		t.Fatalf("/readyz payload = %+v, want accepting_requests=true draining=false", payload)
	}
}

func assertPortReusable(t *testing.T, addr string) {
	t.Helper()
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("port %s was not released after process exit: %v", addr, err)
	}
	if err := ln.Close(); err != nil {
		t.Fatalf("close re-bound listener %s: %v", addr, err)
	}
}

const testGatewayAPIKey = "test-integration-gateway-key"

func TestGatewayStandaloneStartupAndSIGTERM(t *testing.T) {
	// 触发条件：单独启动真实 Gateway 二进制，不启动 Worker。
	// 可观察结果：/healthz 返回 200 JSON，/readyz 在无 Worker 时仍返回 200 ready，
	// 收到 SIGTERM 后退出码为 0 且端口可复用。
	addr := reserveLoopbackAddr(t)
	proc := startProcess(t, "gateway", gatewayBinPath, map[string]string{
		config.EnvGatewayHTTPAddr:    addr,
		config.EnvGatewayMaxHandlers: "32",
		config.EnvGatewayAPIKey:      testGatewayAPIKey,
	})

	waitForHealthz(t, proc, addr, "gateway", 5*time.Second)
	assertGatewayReadyzOK(t, addr)

	proc.signalTerminate(t)
	if err := proc.waitExit(t, 5*time.Second); err != nil {
		t.Fatalf("gateway exited with error on SIGTERM: %v\nlogs:\n%s", err, proc.output.String())
	}

	assertPortReusable(t, addr)
}

func TestBuildIsolatedEnvWhitelist(t *testing.T) {
	// 触发条件：宿主机存在敏感环境变量与无关 INFERGATE_* 变量，同时配置了 GORACE 与显式覆盖。
	// 可观察结果：白名单外的敏感变量和无关配置不会透传给子进程，白名单变量与显式覆盖正常保留。
	t.Setenv("OPENAI_API_KEY", "sk-should-not-leak")
	t.Setenv(config.EnvGatewayHTTPAddr, ":19999")
	t.Setenv("GORACE", "halt_on_error=1")

	env := buildIsolatedEnv(map[string]string{
		config.EnvGatewayHTTPAddr: "127.0.0.1:18080",
	})

	envMap := make(map[string]string, len(env))
	for _, kv := range env {
		k, v, ok := strings.Cut(kv, "=")
		if !ok {
			t.Fatalf("malformed env entry %q", kv)
		}
		envMap[k] = v
	}

	if _, leaked := envMap["OPENAI_API_KEY"]; leaked {
		t.Fatal("OPENAI_API_KEY must not be forwarded to child process")
	}
	if got := envMap["GORACE"]; got != "halt_on_error=1" {
		t.Fatalf("GORACE = %q, want halt_on_error=1", got)
	}
	if got := envMap[config.EnvGatewayHTTPAddr]; got != "127.0.0.1:18080" {
		t.Fatalf("%s = %q, want override 127.0.0.1:18080", config.EnvGatewayHTTPAddr, got)
	}
}

func TestReserveLoopbackAddrsUnique(t *testing.T) {
	// 验证批量申请多个临时端口时彼此严格不重复。
	addrs := reserveLoopbackAddrs(t, 8)
	seen := make(map[string]struct{}, len(addrs))
	for _, addr := range addrs {
		if _, dup := seen[addr]; dup {
			t.Fatalf("duplicate reserved address %s in %v", addr, addrs)
		}
		seen[addr] = struct{}{}
	}
}

func TestWorkerStandaloneStartupAndSIGTERM(t *testing.T) {
	// 触发条件：单独启动真实 Worker 二进制，不启动 Gateway。
	// 可观察结果：管理端口 /healthz 返回 200 JSON，/readyz 返回由真实准入状态派生的 200 与 accepting_requests=true，
	// gRPC 端口标准 Health 返回 SERVING，收到 SIGTERM 后退出码为 0 且管理端口与 gRPC 端口均可复用。
	addrs := reserveLoopbackAddrs(t, 2)
	adminAddr, grpcAddr := addrs[0], addrs[1]
	proc := startProcess(t, "worker", workerBinPath, map[string]string{
		config.EnvWorkerAdminAddr:      adminAddr,
		config.EnvWorkerGRPCAddr:       grpcAddr,
		config.EnvWorkerMaxConcurrency: "4",
	})

	waitForHealthz(t, proc, adminAddr, "worker", 5*time.Second)
	assertWorkerReadyzOK(t, adminAddr)

	// A3 迁移自 A1 断言：验证运行时 gRPC Health 可调用且为 SERVING。
	conn := dialWorkerGRPC(t, grpcAddr)
	waitForGRPCHealth(t, proc, conn, 5*time.Second)

	proc.signalTerminate(t)
	if err := proc.waitExit(t, 5*time.Second); err != nil {
		t.Fatalf("worker exited with error on SIGTERM: %v\nlogs:\n%s", err, proc.output.String())
	}

	assertPortReusable(t, adminAddr)
	assertPortReusable(t, grpcAddr)
}

func TestDualProcessIndependentLifecycle(t *testing.T) {
	// 触发条件：同时运行真实的 Gateway 与 Worker 进程，先向 Worker 发送 SIGTERM 使其退出。
	// 可观察结果：两个进程均可响应 /healthz 且 Gateway /readyz 就绪；Worker 退出后 Gateway 仍保持健康与就绪，
	// Worker 双端口释放；随后 Gateway 也可正常停机并释放端口。
	addrs := reserveLoopbackAddrs(t, 3)
	gwAddr, workerAdminAddr, workerGRPCAddr := addrs[0], addrs[1], addrs[2]

	gw := startProcess(t, "gateway", gatewayBinPath, map[string]string{
		config.EnvGatewayHTTPAddr:   gwAddr,
		config.EnvGatewayAPIKey:     testGatewayAPIKey,
		config.EnvGatewayWorkerAddr: workerGRPCAddr,
	})
	wk := startProcess(t, "worker", workerBinPath, map[string]string{
		config.EnvWorkerAdminAddr: workerAdminAddr,
		config.EnvWorkerGRPCAddr:  workerGRPCAddr,
	})

	waitForHealthz(t, gw, gwAddr, "gateway", 5*time.Second)
	waitForHealthz(t, wk, workerAdminAddr, "worker", 5*time.Second)
	wkConn := dialWorkerGRPC(t, workerGRPCAddr)
	waitForGRPCHealth(t, wk, wkConn, 5*time.Second)
	assertGatewayReadyzOK(t, gwAddr)

	wk.signalTerminate(t)
	if err := wk.waitExit(t, 5*time.Second); err != nil {
		t.Fatalf("worker exited with error on SIGTERM: %v", err)
	}
	assertPortReusable(t, workerAdminAddr)
	assertPortReusable(t, workerGRPCAddr)

	// Worker 退出不应影响 Gateway 存活与调度就绪。
	assertHealthzOK(t, gwAddr, "gateway")
	assertGatewayReadyzOK(t, gwAddr)

	gw.signalTerminate(t)
	if err := gw.waitExit(t, 5*time.Second); err != nil {
		t.Fatalf("gateway exited with error on SIGTERM: %v", err)
	}
	assertPortReusable(t, gwAddr)
}

func TestStartupFailsWhenPortOccupied(t *testing.T) {
	// 触发条件：预先占用目标 TCP 监听端口，再启动真实 Gateway 或 Worker 进程。
	// 可观察结果：进程立即感知监听失败并以非零退出码退出；Worker 任一端口失败时另一侧端口被释放。
	tests := []struct {
		name          string
		binPath       string
		envKey        string
		siblingEnvKey string
	}{
		{
			name:    "Gateway HTTP 端口被占用",
			binPath: gatewayBinPath,
			envKey:  config.EnvGatewayHTTPAddr,
		},
		{
			name:          "Worker 管理 HTTP 端口被占用",
			binPath:       workerBinPath,
			envKey:        config.EnvWorkerAdminAddr,
			siblingEnvKey: config.EnvWorkerGRPCAddr,
		},
		{
			name:          "Worker gRPC 端口被占用",
			binPath:       workerBinPath,
			envKey:        config.EnvWorkerGRPCAddr,
			siblingEnvKey: config.EnvWorkerAdminAddr,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			occupied, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatalf("bind occupied listener: %v", err)
			}
			t.Cleanup(func() { _ = occupied.Close() })

			env := map[string]string{
				tc.envKey: occupied.Addr().String(),
			}
			if tc.binPath == gatewayBinPath {
				env[config.EnvGatewayAPIKey] = testGatewayAPIKey
			}
			var siblingAddr string
			if tc.siblingEnvKey != "" {
				siblingAddr = reserveLoopbackAddr(t)
				env[tc.siblingEnvKey] = siblingAddr
			}

			proc := startProcess(t, tc.name, tc.binPath, env)
			err = proc.waitExit(t, 5*time.Second)
			if err == nil {
				t.Fatalf("%s unexpectedly exited with code 0 when port %s was occupied", tc.name, occupied.Addr())
			}
			var exitErr *exec.ExitError
			if !errors.As(err, &exitErr) || exitErr.ExitCode() == 0 {
				t.Fatalf("expected non-zero exit code, got: %v", err)
			}
			if siblingAddr != "" {
				assertPortReusable(t, siblingAddr)
			}
		})
	}
}

func TestStartupFailsOnInvalidConfig(t *testing.T) {
	// 触发条件：向真实进程注入空值、非法容量或冲突监听地址等错误配置。
	// 可观察结果：进程以非零退出码退出，且错误日志包含出错环境变量名。
	tests := []struct {
		name      string
		binPath   string
		env       map[string]string
		wantField string
	}{
		{
			name:    "Gateway 显式空地址",
			binPath: gatewayBinPath,
			env: map[string]string{
				config.EnvGatewayHTTPAddr: "",
				config.EnvGatewayAPIKey:   testGatewayAPIKey,
			},
			wantField: config.EnvGatewayHTTPAddr,
		},
		{
			name:    "Gateway 容量为零",
			binPath: gatewayBinPath,
			env: map[string]string{
				config.EnvGatewayHTTPAddr:    "127.0.0.1:18080",
				config.EnvGatewayMaxHandlers: "0",
				config.EnvGatewayAPIKey:      testGatewayAPIKey,
			},
			wantField: config.EnvGatewayMaxHandlers,
		},
		{
			name:    "Gateway 缺失必填 API Key",
			binPath: gatewayBinPath,
			env: map[string]string{
				config.EnvGatewayHTTPAddr: "127.0.0.1:18080",
			},
			wantField: config.EnvGatewayAPIKey,
		},
		{
			name:    "Worker 并发上限为负数",
			binPath: workerBinPath,
			env: map[string]string{
				config.EnvWorkerAdminAddr:      "127.0.0.1:19091",
				config.EnvWorkerGRPCAddr:       "127.0.0.1:50051",
				config.EnvWorkerMaxConcurrency: "-2",
			},
			wantField: config.EnvWorkerMaxConcurrency,
		},
		{
			name:    "Worker 管理地址与 gRPC 地址冲突",
			binPath: workerBinPath,
			env: map[string]string{
				config.EnvWorkerAdminAddr: "127.0.0.1:19091",
				config.EnvWorkerGRPCAddr:  "127.0.0.1:19091",
			},
			wantField: config.EnvWorkerGRPCAddr,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			proc := startProcess(t, tc.name, tc.binPath, tc.env)
			err := proc.waitExit(t, 5*time.Second)
			if err == nil {
				t.Fatalf("%s unexpectedly exited with code 0 on invalid config", tc.name)
			}
			var exitErr *exec.ExitError
			if !errors.As(err, &exitErr) || exitErr.ExitCode() == 0 {
				t.Fatalf("expected non-zero exit code, got: %v", err)
			}
			if !strings.Contains(proc.output.String(), tc.wantField) {
				t.Fatalf("output %q does not mention offending field %q", proc.output.String(), tc.wantField)
			}
		})
	}
}
