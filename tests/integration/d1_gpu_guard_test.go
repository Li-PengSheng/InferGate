package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	inferencev1 "github.com/Li-PengSheng/InferGate/gen/inference/v1"
	"github.com/Li-PengSheng/InferGate/internal/config"
)

func waitForWorkerGPUStatus(
	t *testing.T,
	client inferencev1.InferenceServiceClient,
	timeout time.Duration,
	pred func(*inferencev1.StatusResponse) bool,
	desc string,
) *inferencev1.StatusResponse {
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
			if pred(st) {
				return st
			}
		} else {
			lastErr = err
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("Worker GetStatus did not satisfy %q within %v (last=%+v, err=%v)", desc, timeout, last, lastErr)
	return nil
}

func writeAtomicFile(t *testing.T, path, content string) {
	t.Helper()
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, []byte(content), 0o600); err != nil {
		t.Fatalf("write temp state file: %v", err)
	}
	if err := os.Rename(tmp, path); err != nil {
		t.Fatalf("rename temp state file: %v", err)
	}
}

func TestD1GPUGuardDualProcessRejectHysteresisAndRecovery(t *testing.T) {
	// D1-T18 真实双进程 TCP 集成验收（Gateway -> gRPC -> Worker(ollama + GPU Guard auto 回退受控 nvidia-smi)）：
	//   1. 无首样本（STALE）：GetStatus optional 字段缺失，Gateway Unary 与 Stream 均返回 HTTP 503 gpu_stale，不触达 Ollama；
	//   2. 样本 40.96%（OK）：在途 Unary 请求进入 Ollama 后，显存升至 91%（PAUSED），在途请求不受影响正常 200，
	//      新 Unary 与 Stream 请求立即返回 HTTP 503 gpu_guard；
	//   3. 样本 88%（迟滞带）：继续保持 PAUSED 与 HTTP 503 gpu_guard；
	//   4. 样本 85%（恢复阈值）：恢复 OK，Gateway Unary 与 Stream 均返回 HTTP 200；
	//   5. SIGTERM 优雅退出且端口全部释放。
	const (
		boundUUID     = "GPU-d1-integration-0001"
		localAlias    = "local-gpu-chat"
		upstreamModel = "qwen2.5:0.5b"
		mib           = uint64(1024 * 1024)
	)

	tmpDir := t.TempDir()
	stateFile := filepath.Join(tmpDir, "gpu_state.txt")
	writeAtomicFile(t, stateFile, "FAIL\n")

	// 构造受控的外部 nvidia-smi 测试替身，挂载到子进程 PATH 最前，
	// 完整走生产代码中的 INFERGATE_WORKER_GPU_READER=auto -> NVML(无驱动回退) -> exec.CommandContext("nvidia-smi", ...) 路径。
	smiStubPath := filepath.Join(tmpDir, "nvidia-smi")
	smiStubScript := fmt.Sprintf("#!/bin/sh\nval=$(cat %q 2>/dev/null)\nif [ \"$val\" = \"FAIL\" ] || [ -z \"$val\" ]; then\n  exit 1\nfi\nprintf '%%s\\n' \"$val\"\n", stateFile)
	if err := os.WriteFile(smiStubPath, []byte(smiStubScript), 0o755); err != nil {
		t.Fatalf("write fake nvidia-smi stub: %v", err)
	}

	var (
		ollamaHits atomic.Int32
		blockMu    sync.Mutex
		blockCh    chan struct{}
		enteredCh  chan struct{}
	)
	ollamaSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ollamaHits.Add(1)
		var req struct {
			Model  string `json:"model"`
			Stream bool   `json:"stream"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}

		blockMu.Lock()
		bc := blockCh
		ec := enteredCh
		blockMu.Unlock()
		if bc != nil {
			if ec != nil {
				select {
				case <-ec:
				default:
					close(ec)
				}
			}
			select {
			case <-bc:
			case <-r.Context().Done():
				return
			}
		}

		if !req.Stream {
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w, `{"model":%q,"message":{"role":"assistant","content":"gpu-unary-ok"},"done":true,"done_reason":"stop"}`+"\n", req.Model)
			return
		}
		w.Header().Set("Content-Type", "application/x-ndjson")
		_, _ = fmt.Fprintf(w, `{"model":%q,"message":{"role":"assistant","content":"gpu-stream-ok"},"done":false}`+"\n", req.Model)
		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}
		_, _ = fmt.Fprintf(w, `{"model":%q,"message":{"role":"assistant","content":""},"done":true,"done_reason":"stop"}`+"\n", req.Model)
	}))
	t.Cleanup(ollamaSrv.Close)

	addrs := reserveLoopbackAddrs(t, 3)
	gwAddr, wkAdminAddr, wkGRPCAddr := addrs[0], addrs[1], addrs[2]

	childPath := tmpDir + ":" + os.Getenv("PATH")
	wkProc := startProcess(t, "worker-d1-gpu", workerBinPath, map[string]string{
		"PATH":                          childPath,
		config.EnvWorkerAdminAddr:       wkAdminAddr,
		config.EnvWorkerGRPCAddr:        wkGRPCAddr,
		config.EnvWorkerMaxConcurrency:  "4",
		config.EnvWorkerBackend:         config.WorkerBackendOllama,
		config.EnvWorkerOllamaBaseURL:   ollamaSrv.URL,
		config.EnvWorkerGPUGuardEnabled: "true",
		config.EnvWorkerGPUUUID:         boundUUID,
		config.EnvWorkerGPUReader:       config.WorkerGPUReaderAuto,
		config.EnvWorkerShutdownTimeout: "2s",
	})

	gwProc := startProcess(t, "gateway-d1-gpu", gatewayBinPath, map[string]string{
		config.EnvGatewayHTTPAddr:            gwAddr,
		config.EnvGatewayAPIKey:              testGatewayAPIKey,
		config.EnvGatewayWorkerAddr:          wkGRPCAddr,
		config.EnvGatewayModelAlias:          localAlias,
		config.EnvGatewayUpstreamModel:       upstreamModel,
		config.EnvGatewayLocalMaxConcurrency: "4",
		config.EnvGatewayWorkerCapacity:      "4",
		config.EnvGatewayLocalQueueCapacity:  "0",
		config.EnvGatewayRequestTimeout:      "5s",
	})

	waitForHealthz(t, wkProc, wkAdminAddr, "worker", 5*time.Second)
	waitForHealthz(t, gwProc, gwAddr, "gateway", 5*time.Second)

	conn := dialWorkerGRPC(t, wkGRPCAddr)
	waitForGRPCHealth(t, wkProc, conn, 5*time.Second)
	wkRPC := inferencev1.NewInferenceServiceClient(conn)

	httpClient := &http.Client{Timeout: 5 * time.Second}
	t.Cleanup(httpClient.CloseIdleConnections)

	auth := "Bearer " + testGatewayAPIKey
	unaryBody := fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":"ping"}],"max_tokens":16}`, localAlias)
	streamBody := fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":"ping"}],"max_tokens":16,"stream":true}`, localAlias)

	// 阶段 1：无首样本（STALE）-> Gateway Unary/Stream 均返回 503 gpu_stale，不触达 Ollama。
	st := waitForWorkerGPUStatus(t, wkRPC, 3*time.Second, func(s *inferencev1.StatusResponse) bool {
		return s.GpuGuardEnabled && s.GpuGuardState == inferencev1.GpuGuardState_GPU_GUARD_STATE_STALE && !s.AcceptingRequests
	}, "initial GPU STALE")
	if st.GpuMemoryUsedBytes != nil || st.GpuMemoryTotalBytes != nil || st.GpuSampledAtUnixMs != nil {
		t.Fatalf("optional GPU fields must be nil before first valid sample: %+v", st)
	}

	code, _, body, err := doChatRequest(t, context.Background(), httpClient, gwAddr, auth, strings.NewReader(unaryBody), false)
	if err != nil {
		t.Fatalf("unary while STALE failed: %v", err)
	}
	if code != http.StatusServiceUnavailable {
		t.Fatalf("unary while STALE status = %d, want 503 (body=%s)", code, string(body))
	}
	assertErrorEnvelope(t, body, "gpu_stale")

	code, _, body, err = doChatRequest(t, context.Background(), httpClient, gwAddr, auth, strings.NewReader(streamBody), false)
	if err != nil {
		t.Fatalf("stream while STALE failed: %v", err)
	}
	if code != http.StatusServiceUnavailable {
		t.Fatalf("stream while STALE status = %d, want 503 (body=%s)", code, string(body))
	}
	assertErrorEnvelope(t, body, "gpu_stale")
	if got := ollamaHits.Load(); got != 0 {
		t.Fatalf("ollama hits while STALE = %d, want 0", got)
	}

	// 阶段 2：样本恢复 40.96%（OK）-> 发起在途请求 -> 显存升至 91%（PAUSED）-> 新请求 503 gpu_guard，在途请求正常完成。
	writeAtomicFile(t, stateFile, boundUUID+", 4096, 10000\n")
	waitForWorkerGPUStatus(t, wkRPC, 4*time.Second, func(s *inferencev1.StatusResponse) bool {
		return s.GpuGuardState == inferencev1.GpuGuardState_GPU_GUARD_STATE_OK &&
			s.AcceptingRequests &&
			s.GpuMemoryUsedBytes != nil && *s.GpuMemoryUsedBytes == 4096*mib
	}, "GPU OK at 4096/10000 MiB")

	inFlightRelease := make(chan struct{})
	inFlightEntered := make(chan struct{})
	var releaseOnce sync.Once
	releaseInFlight := func() { releaseOnce.Do(func() { close(inFlightRelease) }) }
	t.Cleanup(releaseInFlight)

	blockMu.Lock()
	blockCh = inFlightRelease
	enteredCh = inFlightEntered
	blockMu.Unlock()

	inFlightCode := make(chan int, 1)
	go func() {
		c, _, _, reqErr := doChatRequest(t, context.Background(), httpClient, gwAddr, auth, strings.NewReader(unaryBody), false)
		if reqErr != nil {
			t.Errorf("in-flight request transport error: %v", reqErr)
			inFlightCode <- 0
			return
		}
		inFlightCode <- c
	}()

	select {
	case <-inFlightEntered:
	case <-time.After(3 * time.Second):
		t.Fatal("in-flight request did not reach fake Ollama")
	}

	writeAtomicFile(t, stateFile, boundUUID+", 9100, 10000\n")
	waitForWorkerGPUStatus(t, wkRPC, 4*time.Second, func(s *inferencev1.StatusResponse) bool {
		return s.GpuGuardState == inferencev1.GpuGuardState_GPU_GUARD_STATE_PAUSED && !s.AcceptingRequests && s.ActiveRequests == 1
	}, "GPU PAUSED at 9100/10000 MiB with 1 active")

	code, _, body, err = doChatRequest(t, context.Background(), httpClient, gwAddr, auth, strings.NewReader(unaryBody), false)
	if err != nil {
		t.Fatalf("unary while PAUSED failed: %v", err)
	}
	if code != http.StatusServiceUnavailable {
		t.Fatalf("unary while PAUSED status = %d, want 503 (body=%s)", code, string(body))
	}
	assertErrorEnvelope(t, body, "gpu_guard")

	code, _, body, err = doChatRequest(t, context.Background(), httpClient, gwAddr, auth, strings.NewReader(streamBody), false)
	if err != nil {
		t.Fatalf("stream while PAUSED failed: %v", err)
	}
	if code != http.StatusServiceUnavailable {
		t.Fatalf("stream while PAUSED status = %d, want 503 (body=%s)", code, string(body))
	}
	assertErrorEnvelope(t, body, "gpu_guard")

	// 放行在途请求，必须不受暂停影响而正常返回 200。
	releaseInFlight()
	select {
	case c := <-inFlightCode:
		if c != http.StatusOK {
			t.Fatalf("in-flight request status = %d, want 200", c)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("in-flight request did not complete after release")
	}
	waitForActiveRequests(t, wkRPC, 0, 3*time.Second)

	blockMu.Lock()
	blockCh = nil
	enteredCh = nil
	blockMu.Unlock()

	// 阶段 3：显存降至 88%（迟滞带）仍保持 PAUSED；降至 85% 恢复 OK，Unary 与 Stream 均返回 200。
	writeAtomicFile(t, stateFile, boundUUID+", 8800, 10000\n")
	waitForWorkerGPUStatus(t, wkRPC, 4*time.Second, func(s *inferencev1.StatusResponse) bool {
		return s.GpuMemoryUsedBytes != nil && *s.GpuMemoryUsedBytes == 8800*mib &&
			s.GpuGuardState == inferencev1.GpuGuardState_GPU_GUARD_STATE_PAUSED && !s.AcceptingRequests
	}, "GPU stays PAUSED at 8800/10000 MiB")

	code, _, body, err = doChatRequest(t, context.Background(), httpClient, gwAddr, auth, strings.NewReader(unaryBody), false)
	if err != nil || code != http.StatusServiceUnavailable {
		t.Fatalf("unary at 88%% = (%d, %v), want 503 (body=%s)", code, err, string(body))
	}
	assertErrorEnvelope(t, body, "gpu_guard")

	writeAtomicFile(t, stateFile, boundUUID+", 8500, 10000\n")
	waitForWorkerGPUStatus(t, wkRPC, 4*time.Second, func(s *inferencev1.StatusResponse) bool {
		return s.GpuGuardState == inferencev1.GpuGuardState_GPU_GUARD_STATE_OK && s.AcceptingRequests
	}, "GPU recovered OK at 8500/10000 MiB")

	code, _, body, err = doChatRequest(t, context.Background(), httpClient, gwAddr, auth, strings.NewReader(unaryBody), false)
	if err != nil || code != http.StatusOK || !strings.Contains(string(body), "gpu-unary-ok") {
		t.Fatalf("recovered unary = (%d, %v, %s), want 200 gpu-unary-ok", code, err, string(body))
	}

	code, _, body, err = doChatRequest(t, context.Background(), httpClient, gwAddr, auth, strings.NewReader(streamBody), false)
	if err != nil || code != http.StatusOK || !strings.Contains(string(body), "gpu-stream-ok") || !strings.Contains(string(body), "data: [DONE]") {
		t.Fatalf("recovered stream = (%d, %v, %s), want 200 SSE with gpu-stream-ok and [DONE]", code, err, string(body))
	}

	// 阶段 4：双进程 SIGTERM 干净退出并释放端口。
	gwProc.signalTerminate(t)
	if err := gwProc.waitExit(t, 5*time.Second); err != nil {
		t.Fatalf("gateway SIGTERM exit error: %v", err)
	}
	wkProc.signalTerminate(t)
	if err := wkProc.waitExit(t, 5*time.Second); err != nil {
		t.Fatalf("worker SIGTERM exit error: %v", err)
	}
	assertPortReusable(t, gwAddr)
	assertPortReusable(t, wkAdminAddr)
	assertPortReusable(t, wkGRPCAddr)
}
