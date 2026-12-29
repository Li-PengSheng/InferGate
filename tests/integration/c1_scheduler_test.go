package integration

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Li-PengSheng/InferGate/internal/config"
	"github.com/Li-PengSheng/InferGate/internal/gateway"
)

type c1OllamaTracker struct {
	mu     sync.Mutex
	order  []string
	active atomic.Int32
	peak   atomic.Int32
	hits   atomic.Int32
}

func (tr *c1OllamaTracker) recordEnter(token string) {
	tr.hits.Add(1)
	cur := tr.active.Add(1)
	for {
		prev := tr.peak.Load()
		if cur <= prev || tr.peak.CompareAndSwap(prev, cur) {
			break
		}
	}
	if token != "" {
		tr.mu.Lock()
		tr.order = append(tr.order, token)
		tr.mu.Unlock()
	}
}

func (tr *c1OllamaTracker) snapshotOrder() []string {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	out := make([]string, len(tr.order))
	copy(out, tr.order)
	return out
}

type c1ChatOutcome struct {
	status int
	hdr    http.Header
	body   []byte
	err    error
}

// startC1OllamaCluster 启动真实 Gateway + 真实 Worker(ollama) + 可追踪受控 Ollama 上游，
// 确保所有失败路径先放行受控门闩再关闭 httptest.Server。
func startC1OllamaCluster(
	t *testing.T,
	alias, upstream string,
	tokens []string,
	gwOverrides map[string]string,
) (*dualProcessCluster, *controlledHookRegistry, *c1OllamaTracker) {
	t.Helper()
	reg := newControlledHookRegistry()
	tr := &c1OllamaTracker{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/chat" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		rawBody, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		var req struct {
			Model  string `json:"model"`
			Stream bool   `json:"stream"`
		}
		if err := json.Unmarshal(rawBody, &req); err != nil || req.Model != upstream {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		bodyStr := string(rawBody)
		matchedToken := ""
		for _, tok := range tokens {
			if strings.Contains(bodyStr, tok) {
				matchedToken = tok
				break
			}
		}
		tr.recordEnter(matchedToken)
		defer tr.active.Add(-1)

		if hook := reg.match(bodyStr); hook != nil {
			defer hook.markExited()
			hook.markEntered()
			select {
			case <-r.Context().Done():
				hook.markCanceled()
				return
			case <-hook.release:
			}
		}
		if req.Stream {
			w.Header().Set("Content-Type", "application/x-ndjson")
			flusher := w.(http.Flusher)
			_, _ = io.WriteString(w, fmt.Sprintf(`{"model":%q,"message":{"role":"assistant","content":"stream-ok:%s"},"done":false}`+"\n", upstream, matchedToken))
			flusher.Flush()
			_, _ = io.WriteString(w, fmt.Sprintf(`{"model":%q,"message":{"role":"assistant","content":""},"done":true,"done_reason":"stop","prompt_eval_count":5,"eval_count":2}`+"\n", upstream))
			flusher.Flush()
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, fmt.Sprintf(`{"model":%q,"message":{"role":"assistant","content":"unary-ok:%s"},"done":true,"done_reason":"stop","prompt_eval_count":5,"eval_count":2}`, upstream, matchedToken))
	}))
	t.Cleanup(func() {
		reg.unblockAll()
		srv.Close()
	})

	gwEnv := map[string]string{
		config.EnvGatewayMaxHandlers:         "16",
		config.EnvGatewayModelAlias:          alias,
		config.EnvGatewayUpstreamModel:       upstream,
		config.EnvGatewayLocalMaxConcurrency: "1",
		config.EnvGatewayWorkerCapacity:      "1",
		config.EnvGatewayLocalQueueCapacity:  "2",
		config.EnvGatewayLocalMaxQueueWait:   "5s",
		config.EnvGatewayRequestTimeout:      "10s",
	}
	for k, v := range gwOverrides {
		gwEnv[k] = v
	}
	c := startDualProcessCluster(t, gwEnv, map[string]string{
		config.EnvWorkerBackend:        config.WorkerBackendOllama,
		config.EnvWorkerOllamaBaseURL:  srv.URL,
		config.EnvWorkerMaxConcurrency: "1",
	})
	return c, reg, tr
}

func sendC1ChatAsync(t *testing.T, ctx context.Context, c *dualProcessCluster, alias, token string, stream bool) <-chan c1ChatOutcome {
	t.Helper()
	ch := make(chan c1ChatOutcome, 1)
	go func() {
		payload := fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":%q}],"stream":%t}`, alias, token, stream)
		code, hdr, raw, err := doChatRequest(t, ctx, c.httpClient, c.gwAddr, "Bearer "+testGatewayAPIKey, strings.NewReader(payload), false)
		ch <- c1ChatOutcome{status: code, hdr: hdr, body: raw, err: err}
	}()
	return ch
}

// countGatewayEnqueueLogs 解析 Gateway 结构化 stderr 日志，统计指定池上 "gateway request queued" 的次数与最新 queue_depth。
func countGatewayEnqueueLogs(rawLogs, pool string) (count int, lastDepth int) {
	sc := bufio.NewScanner(strings.NewReader(rawLogs))
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if !strings.HasPrefix(line, "{") {
			continue
		}
		var rec struct {
			Msg        string `json:"msg"`
			Pool       string `json:"pool"`
			QueueDepth int    `json:"queue_depth"`
		}
		if json.Unmarshal([]byte(line), &rec) == nil && rec.Msg == "gateway request queued" && rec.Pool == pool {
			count++
			lastDepth = rec.QueueDepth
		}
	}
	return count, lastDepth
}

func waitGatewayEnqueueEvent(t *testing.T, gwProc *managedProcess, pool string, wantCount, wantDepth int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		cnt, depth := countGatewayEnqueueLogs(gwProc.output.String(), pool)
		if cnt >= wantCount && (wantDepth < 0 || depth == wantDepth) {
			return
		}
		if gwProc.exited() {
			t.Fatalf("gateway exited while waiting for enqueue event (want count=%d depth=%d)", wantCount, wantDepth)
		}
		time.Sleep(10 * time.Millisecond)
	}
	cnt, depth := countGatewayEnqueueLogs(gwProc.output.String(), pool)
	t.Fatalf("timed out waiting for gateway enqueue log on %q: got (%d, %d), want (>=%d, %d)", pool, cnt, depth, wantCount, wantDepth)
}

func waitGatewayLogMessage(t *testing.T, gwProc *managedProcess, msg string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	needle := `"msg":"` + msg + `"`
	for time.Now().Before(deadline) {
		if strings.Contains(gwProc.output.String(), needle) {
			return
		}
		if gwProc.exited() {
			t.Fatalf("gateway exited while waiting for log %q", msg)
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for gateway log %q within %v", msg, timeout)
}

func TestC1DualProcessQueueBackpressureFIFOAndRecovery(t *testing.T) {
	// C1 核心双进程端到端验收：容量 1 + 队列 2 下验证 A 占位、B/C 严格 FIFO 入队、
	// D（Unary+Stream）429 queue_full、满载 /healthz=200、放行后顺序 [A,B,C] 且峰值=1、归零恢复。
	const alias = "local-c1"
	c, reg, tracker := startC1OllamaCluster(t, alias, "c1-ollama-model", []string{"c1-req-A", "c1-req-B", "c1-req-C", "c1-req-D", "c1-req-E"}, nil)

	hookA := reg.register(t, "c1-req-A", modeBlockBeforeHeader)
	hookB := reg.register(t, "c1-req-B", modeBlockBeforeHeader)
	hookC := reg.register(t, "c1-req-C", modeBlockBeforeHeader)

	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()

	resA := sendC1ChatAsync(t, ctx, c, alias, "c1-req-A", false)
	waitHookEnteredOrResult(t, "req-A-entered", hookA, resA, 5*time.Second)
	waitForActiveRequests(t, c.workerRPC, 1, 3*time.Second)

	resB := sendC1ChatAsync(t, ctx, c, alias, "c1-req-B", false)
	waitGatewayEnqueueEvent(t, c.gwProc, alias, 1, 1, 3*time.Second)

	resC := sendC1ChatAsync(t, ctx, c, alias, "c1-req-C", true)
	waitGatewayEnqueueEvent(t, c.gwProc, alias, 2, 2, 3*time.Second)

	for _, streamFlag := range []bool{false, true} {
		payload := fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":"c1-req-D"}],"stream":%t}`, alias, streamFlag)
		start := time.Now()
		code, hdr, raw, err := doChatRequest(t, context.Background(), c.httpClient, c.gwAddr, "Bearer "+testGatewayAPIKey, strings.NewReader(payload), false)
		if err != nil || code != http.StatusTooManyRequests || hdr.Get(gateway.HeaderRequestID) == "" || strings.Contains(hdr.Get("Content-Type"), "text/event-stream") || time.Since(start) > time.Second {
			t.Fatalf("queue-full D (stream=%t) = (%d, %v, ct=%q, body=%s)", streamFlag, code, err, hdr.Get("Content-Type"), string(raw))
		}
		assertErrorEnvelope(t, raw, "queue_full")
	}

	assertHealthzOK(t, c.gwAddr, "gateway")
	assertHealthzOK(t, c.workerAdminAddr, "worker")
	waitForActiveRequests(t, c.workerRPC, 1, 2*time.Second)
	if hits := tracker.hits.Load(); hits != 1 {
		t.Fatalf("ollama hits while queue full = %d, want 1", hits)
	}

	hookA.unblock()
	if outA := waitIntChan(t, "req-A-done", resA, 5*time.Second); outA.err != nil || outA.status != http.StatusOK || !strings.Contains(string(outA.body), "unary-ok:c1-req-A") {
		t.Fatalf("req A = %+v", outA)
	}
	waitHookEnteredOrResult(t, "req-B-entered", hookB, resB, 5*time.Second)
	select {
	case <-hookC.entered:
		t.Fatal("req C entered Ollama while req B was still running")
	default:
	}

	hookB.unblock()
	if outB := waitIntChan(t, "req-B-done", resB, 5*time.Second); outB.err != nil || outB.status != http.StatusOK || !strings.Contains(string(outB.body), "unary-ok:c1-req-B") {
		t.Fatalf("req B = %+v", outB)
	}
	waitHookEnteredOrResult(t, "req-C-entered", hookC, resC, 5*time.Second)

	hookC.unblock()
	if outC := waitIntChan(t, "req-C-done", resC, 5*time.Second); outC.err != nil || outC.status != http.StatusOK || !strings.Contains(string(outC.body), "stream-ok:c1-req-C") || strings.Count(string(outC.body), "data: [DONE]") != 1 {
		t.Fatalf("req C = %+v", outC)
	}

	if got := tracker.snapshotOrder(); !reflect.DeepEqual(got, []string{"c1-req-A", "c1-req-B", "c1-req-C"}) || tracker.peak.Load() != 1 {
		t.Fatalf("order=%v peak=%d, want [A B C] peak=1", got, tracker.peak.Load())
	}
	waitForActiveRequests(t, c.workerRPC, 0, 3*time.Second)

	for _, streamFlag := range []bool{false, true} {
		payload := fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":"c1-req-E"}],"stream":%t}`, alias, streamFlag)
		code, _, raw, err := doChatRequest(t, context.Background(), c.httpClient, c.gwAddr, "Bearer "+testGatewayAPIKey, strings.NewReader(payload), false)
		if err != nil || code != http.StatusOK || (streamFlag && strings.Count(string(raw), "data: [DONE]") != 1) {
			t.Fatalf("recovery E (stream=%t) = (%d, %v, %s)", streamFlag, code, err, string(raw))
		}
	}
	waitForActiveRequests(t, c.workerRPC, 0, 3*time.Second)
}

func TestC1DualProcessQueuedCancelTimeoutOverloadAndShutdown(t *testing.T) {
	const alias, upstream = "local-c1-edge", "c1-edge-model"

	t.Run("C1-T07_排队中客户端取消释放队列容量且绝不触碰后端", func(t *testing.T) {
		c, reg, tracker := startC1OllamaCluster(t, alias, upstream, []string{"hold-A", "cancel-B", "after-C"}, map[string]string{
			config.EnvGatewayLocalQueueCapacity: "1",
		})
		hookA := reg.register(t, "hold-A", modeBlockBeforeHeader)
		resA := sendC1ChatAsync(t, context.Background(), c, alias, "hold-A", false)
		waitHookEnteredOrResult(t, "hold-A-entered", hookA, resA, 5*time.Second)

		ctxB, cancelB := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancelB()
		resB := sendC1ChatAsync(t, ctxB, c, alias, "cancel-B", false)
		waitGatewayEnqueueEvent(t, c.gwProc, alias, 1, 1, 3*time.Second)

		cancelB()
		if outB := waitIntChan(t, "cancel-B-exit", resB, 3*time.Second); !errors.Is(outB.err, context.Canceled) {
			t.Fatalf("canceled queued B = %+v, want context.Canceled", outB)
		}
		waitGatewayLogMessage(t, c.gwProc, "gateway request cancelled while queued", 3*time.Second)

		resC := sendC1ChatAsync(t, context.Background(), c, alias, "after-C", false)
		waitGatewayEnqueueEvent(t, c.gwProc, alias, 2, 1, 3*time.Second)

		hookA.unblock()
		if outA := waitIntChan(t, "hold-A-done", resA, 5*time.Second); outA.err != nil || outA.status != http.StatusOK {
			t.Fatalf("hold-A = %+v, want 200", outA)
		}
		if outC := waitIntChan(t, "after-C-done", resC, 5*time.Second); outC.err != nil || outC.status != http.StatusOK {
			t.Fatalf("after-C = %+v, want 200", outC)
		}
		if got := tracker.snapshotOrder(); !reflect.DeepEqual(got, []string{"hold-A", "after-C"}) {
			t.Fatalf("upstream order = %v, want [hold-A after-C]", got)
		}
		waitForActiveRequests(t, c.workerRPC, 0, 3*time.Second)
	})

	t.Run("C1-T08_排队超时返回504_queue_timeout且流式不提交200", func(t *testing.T) {
		c, reg, tracker := startC1OllamaCluster(t, alias, upstream, []string{"qt-hold", "qt-unary", "qt-stream"}, map[string]string{
			config.EnvGatewayLocalMaxQueueWait: "250ms",
			config.EnvGatewayRequestTimeout:    "5s",
		})
		hookHold := reg.register(t, "qt-hold", modeBlockBeforeHeader)
		resHold := sendC1ChatAsync(t, context.Background(), c, alias, "qt-hold", false)
		waitHookEnteredOrResult(t, "qt-hold-entered", hookHold, resHold, 5*time.Second)

		for _, tc := range []struct {
			tok    string
			stream bool
		}{{"qt-unary", false}, {"qt-stream", true}} {
			payload := fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":%q}],"stream":%t}`, alias, tc.tok, tc.stream)
			code, hdr, raw, err := doChatRequest(t, context.Background(), c.httpClient, c.gwAddr, "Bearer "+testGatewayAPIKey, strings.NewReader(payload), false)
			if err != nil || code != http.StatusGatewayTimeout || strings.Contains(hdr.Get("Content-Type"), "text/event-stream") {
				t.Fatalf("%s = (%d, %v, ct=%q, body=%s), want 504 JSON", tc.tok, code, err, hdr.Get("Content-Type"), string(raw))
			}
			assertErrorEnvelope(t, raw, "queue_timeout")
		}

		hookHold.unblock()
		if out := waitIntChan(t, "qt-hold-done", resHold, 5*time.Second); out.err != nil || out.status != http.StatusOK {
			t.Fatalf("qt-hold = %+v, want 200", out)
		}
		if got := tracker.snapshotOrder(); !reflect.DeepEqual(got, []string{"qt-hold"}) {
			t.Fatalf("upstream order = %v, want [qt-hold]", got)
		}
		waitForActiveRequests(t, c.workerRPC, 0, 3*time.Second)
	})

	t.Run("C1-T10_Gateway停机立即以503唤醒排队等待者并优雅排空在途请求", func(t *testing.T) {
		c, reg, tracker := startC1OllamaCluster(t, alias, upstream, []string{"sd-inflight", "sd-queued"}, map[string]string{
			config.EnvGatewayLocalMaxQueueWait: "10s",
			config.EnvGatewayRequestTimeout:    "15s",
		})
		hookInflight := reg.register(t, "sd-inflight", modeBlockBeforeHeader)
		resInflight := sendC1ChatAsync(t, context.Background(), c, alias, "sd-inflight", false)
		waitHookEnteredOrResult(t, "sd-inflight-entered", hookInflight, resInflight, 5*time.Second)

		resQueued := sendC1ChatAsync(t, context.Background(), c, alias, "sd-queued", false)
		waitGatewayEnqueueEvent(t, c.gwProc, alias, 1, 1, 3*time.Second)

		shutdownStart := time.Now()
		c.gwProc.signalTerminate(t)

		qRes := waitIntChan(t, "sd-queued-503", resQueued, 3*time.Second)
		if qRes.err != nil || qRes.status != http.StatusServiceUnavailable || time.Since(shutdownStart) > 2*time.Second {
			t.Fatalf("queued on SIGTERM = (%d, %v, elapsed=%v, body=%s), want fast 503", qRes.status, qRes.err, time.Since(shutdownStart), string(qRes.body))
		}
		assertErrorEnvelope(t, qRes.body, "service_shutting_down")

		hookInflight.unblock()
		if out := waitIntChan(t, "sd-inflight-200", resInflight, 5*time.Second); out.err != nil || out.status != http.StatusOK {
			t.Fatalf("in-flight during SIGTERM drain = %+v, want 200", out)
		}
		if err := c.gwProc.waitExit(t, 5*time.Second); err != nil {
			t.Fatalf("gateway SIGTERM exit error: %v", err)
		}
		assertPortReusable(t, c.gwAddr)
		waitForActiveRequests(t, c.workerRPC, 0, 3*time.Second)
		if got := tracker.snapshotOrder(); !reflect.DeepEqual(got, []string{"sd-inflight"}) {
			t.Fatalf("upstream order = %v, want [sd-inflight]", got)
		}
	})
}
