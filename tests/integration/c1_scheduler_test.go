package integration

import (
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
	token  string
	stream bool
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
		ch <- c1ChatOutcome{token: token, stream: stream, status: code, hdr: hdr, body: raw, err: err}
	}()
	return ch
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

func TestC1DualProcessQueueBackpressureAndRecovery(t *testing.T) {
	// C1 双进程端到端队列背压与容量恢复验收（真实 Gateway + 真实 Worker(ollama) + 受控 Ollama 上游）：
	//   - 容量 1、队列 2：A 确定性占满运行槽（Worker active_requests == 1）；
	//   - 并发提交 B(Unary)、C(Stream)、D(Unary) 共 3 条请求（不假设并发发起顺序等于入队顺序）：
	//     放行 A 前必有恰好 1 条快速返回 429 queue_full，确定性证明队列已满（Queued=2）；
	//   - 队满时追加 Stream 探测也立即返回 429 queue_full 且不提交 HTTP 200，两侧 /healthz=200，Ollama hits=1；
	//   - 放行 A 后，剩余 2 条排队请求逐一串行执行完成 200（峰值并发=1，总上游命中=3），Worker 归零并恢复请求 E。
	//   - 严格 FIFO 顺序证据由 internal/scheduler 与 internal/gateway 真实 TCP 包级测试提供。
	const alias = "local-c1"
	c, reg, tracker := startC1OllamaCluster(t, alias, "c1-ollama-model", []string{"c1-req-A", "c1-req-B", "c1-req-C", "c1-req-D", "c1-req-E"}, nil)

	hookA := reg.register(t, "c1-req-A", modeBlockBeforeHeader)
	hooks := map[string]*upstreamHook{
		"c1-req-B": reg.register(t, "c1-req-B", modeBlockBeforeHeader),
		"c1-req-C": reg.register(t, "c1-req-C", modeBlockBeforeHeader),
		"c1-req-D": reg.register(t, "c1-req-D", modeBlockBeforeHeader),
	}

	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()

	resA := sendC1ChatAsync(t, ctx, c, alias, "c1-req-A", false)
	waitHookEnteredOrResult(t, "req-A-entered", hookA, resA, 5*time.Second)
	waitForActiveRequests(t, c.workerRPC, 1, 3*time.Second)

	// 并发发送 3 条请求（队列上限 2）：放行 A 前必有恰好 1 条快速返回 429 queue_full。
	batchDone := make(chan c1ChatOutcome, 3)
	specs := []struct {
		tok    string
		stream bool
	}{
		{"c1-req-B", false},
		{"c1-req-C", true},
		{"c1-req-D", false},
	}
	for _, sp := range specs {
		ch := sendC1ChatAsync(t, ctx, c, alias, sp.tok, sp.stream)
		go func() { batchDone <- <-ch }()
	}

	firstReject := waitIntChan(t, "first-queue-full-from-batch", batchDone, 3*time.Second)
	if firstReject.err != nil || firstReject.status != http.StatusTooManyRequests || firstReject.hdr.Get(gateway.HeaderRequestID) == "" || strings.Contains(firstReject.hdr.Get("Content-Type"), "text/event-stream") {
		t.Fatalf("first early outcome = (%s status=%d err=%v ct=%q body=%s), want 429 queue_full JSON",
			firstReject.token, firstReject.status, firstReject.err, firstReject.hdr.Get("Content-Type"), string(firstReject.body))
	}
	assertErrorEnvelope(t, firstReject.body, "queue_full")

	// 队列已确定性打满，额外发送一条 Stream 探测确认快速 429 且绝不提交 HTTP 200。
	probeStart := time.Now()
	pCode, pHdr, pRaw, pErr := doChatRequest(t, context.Background(), c.httpClient, c.gwAddr, "Bearer "+testGatewayAPIKey,
		strings.NewReader(fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":"c1-req-D"}],"stream":true}`, alias)), false)
	if pErr != nil || pCode != http.StatusTooManyRequests || pHdr.Get(gateway.HeaderRequestID) == "" || strings.Contains(pHdr.Get("Content-Type"), "text/event-stream") || time.Since(probeStart) > time.Second {
		t.Fatalf("extra stream probe = (%d, %v, ct=%q, body=%s), want fast 429 queue_full JSON", pCode, pErr, pHdr.Get("Content-Type"), string(pRaw))
	}
	assertErrorEnvelope(t, pRaw, "queue_full")

	assertHealthzOK(t, c.gwAddr, "gateway")
	assertHealthzOK(t, c.workerAdminAddr, "worker")
	waitForActiveRequests(t, c.workerRPC, 1, 2*time.Second)
	if hits := tracker.hits.Load(); hits != 1 {
		t.Fatalf("ollama hits while queue full = %d, want 1", hits)
	}

	// 放行 A -> A 完成 200，剩余 2 条排队请求依次串行进入上游并完成 200。
	hookA.unblock()
	if outA := waitIntChan(t, "req-A-done", resA, 5*time.Second); outA.err != nil || outA.status != http.StatusOK || !strings.Contains(string(outA.body), "unary-ok:c1-req-A") {
		t.Fatalf("req A = %+v", outA)
	}

	var survivors []string
	for _, sp := range specs {
		if sp.tok != firstReject.token {
			survivors = append(survivors, sp.tok)
		}
	}
	h1, h2 := hooks[survivors[0]], hooks[survivors[1]]

	// 观测哪一条先进入上游，确认另一条尚未并发进入，再逐一放行。
	var firstEntered, secondEntered *upstreamHook
	select {
	case <-h1.entered:
		firstEntered, secondEntered = h1, h2
	case <-h2.entered:
		firstEntered, secondEntered = h2, h1
	case <-time.After(5 * time.Second):
		t.Fatal("neither surviving queued request entered Ollama after A released")
	}
	select {
	case <-secondEntered.entered:
		t.Fatal("both surviving queued requests entered Ollama concurrently (violated capacity=1)")
	default:
	}
	firstEntered.unblock()

	select {
	case <-secondEntered.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("second surviving queued request did not enter Ollama after first released")
	}
	secondEntered.unblock()

	for i := 0; i < 2; i++ {
		out := waitIntChan(t, fmt.Sprintf("survivor-%d-done", i+1), batchDone, 5*time.Second)
		if out.err != nil || out.status != http.StatusOK {
			t.Fatalf("surviving queued request %s = (%d, %v, %s), want 200", out.token, out.status, out.err, string(out.body))
		}
		if out.stream && strings.Count(string(out.body), "data: [DONE]") != 1 {
			t.Fatalf("surviving stream %s missing single [DONE]: %s", out.token, string(out.body))
		}
	}

	if tracker.peak.Load() != 1 || tracker.hits.Load() != 3 {
		t.Fatalf("peak=%d hits=%d order=%v, want peak=1 hits=3", tracker.peak.Load(), tracker.hits.Load(), tracker.snapshotOrder())
	}
	for _, seen := range tracker.snapshotOrder() {
		if seen == firstReject.token {
			t.Fatalf("rejected 429 request %s unexpectedly reached Ollama: %v", firstReject.token, tracker.snapshotOrder())
		}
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
		c, reg, tracker := startC1OllamaCluster(t, alias, upstream, []string{"hold-A", "cancel-B1", "cancel-B2", "after-C1", "after-C2"}, map[string]string{
			config.EnvGatewayLocalQueueCapacity: "1",
		})
		hookA := reg.register(t, "hold-A", modeBlockBeforeHeader)
		resA := sendC1ChatAsync(t, context.Background(), c, alias, "hold-A", false)
		waitHookEnteredOrResult(t, "hold-A-entered", hookA, resA, 5*time.Second)

		// QueueCapacity=1：并发发出 B1/B2，率先返回 429 queue_full 者确定性证明另一条已占位在队列中。
		ctx1, cancel1 := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel1()
		ctx2, cancel2 := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel2()
		ch1 := sendC1ChatAsync(t, ctx1, c, alias, "cancel-B1", false)
		ch2 := sendC1ChatAsync(t, ctx2, c, alias, "cancel-B2", false)

		var (
			survCh     <-chan c1ChatOutcome
			survCancel context.CancelFunc
			survTok    string
		)
		select {
		case r1 := <-ch1:
			if r1.err != nil || r1.status != http.StatusTooManyRequests {
				t.Fatalf("expected 429 probe from B1, got %+v", r1)
			}
			assertErrorEnvelope(t, r1.body, "queue_full")
			survCh, survCancel, survTok = ch2, cancel2, "cancel-B2"
		case r2 := <-ch2:
			if r2.err != nil || r2.status != http.StatusTooManyRequests {
				t.Fatalf("expected 429 probe from B2, got %+v", r2)
			}
			assertErrorEnvelope(t, r2.body, "queue_full")
			survCh, survCancel, survTok = ch1, cancel1, "cancel-B1"
		case <-time.After(3 * time.Second):
			t.Fatal("neither B1 nor B2 returned 429 queue_full")
		}

		survCancel()
		if outB := waitIntChan(t, "cancel-survivor-exit", survCh, 3*time.Second); !errors.Is(outB.err, context.Canceled) {
			t.Fatalf("canceled queued %s = %+v, want context.Canceled", survTok, outB)
		}
		waitGatewayLogMessage(t, c.gwProc, "gateway request cancelled while queued", 3*time.Second)

		// 再次并发发 C1/C2：验证已释放的唯一队列槽位可重新接纳 1 条、拒绝 1 条（未泄漏队列名额）。
		chC1 := sendC1ChatAsync(t, context.Background(), c, alias, "after-C1", false)
		chC2 := sendC1ChatAsync(t, context.Background(), c, alias, "after-C2", false)
		var survC <-chan c1ChatOutcome
		var survCTok string
		select {
		case r1 := <-chC1:
			if r1.err != nil || r1.status != http.StatusTooManyRequests {
				t.Fatalf("expected 429 probe from C1, got %+v", r1)
			}
			assertErrorEnvelope(t, r1.body, "queue_full")
			survC, survCTok = chC2, "after-C2"
		case r2 := <-chC2:
			if r2.err != nil || r2.status != http.StatusTooManyRequests {
				t.Fatalf("expected 429 probe from C2, got %+v", r2)
			}
			assertErrorEnvelope(t, r2.body, "queue_full")
			survC, survCTok = chC1, "after-C1"
		case <-time.After(3 * time.Second):
			t.Fatal("neither C1 nor C2 returned 429 queue_full after slot freed")
		}

		hookA.unblock()
		if outA := waitIntChan(t, "hold-A-done", resA, 5*time.Second); outA.err != nil || outA.status != http.StatusOK {
			t.Fatalf("hold-A = %+v, want 200", outA)
		}
		if outC := waitIntChan(t, "after-C-done", survC, 5*time.Second); outC.err != nil || outC.status != http.StatusOK {
			t.Fatalf("%s = %+v, want 200", survCTok, outC)
		}
		if got := tracker.snapshotOrder(); !reflect.DeepEqual(got, []string{"hold-A", survCTok}) {
			t.Fatalf("upstream order = %v, want [hold-A %s] (canceled %s must never execute)", got, survCTok, survTok)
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
		c, reg, tracker := startC1OllamaCluster(t, alias, upstream, []string{"sd-inflight", "sd-q1", "sd-q2"}, map[string]string{
			config.EnvGatewayLocalQueueCapacity: "1",
			config.EnvGatewayLocalMaxQueueWait:  "10s",
			config.EnvGatewayRequestTimeout:     "15s",
		})
		hookInflight := reg.register(t, "sd-inflight", modeBlockBeforeHeader)
		resInflight := sendC1ChatAsync(t, context.Background(), c, alias, "sd-inflight", false)
		waitHookEnteredOrResult(t, "sd-inflight-entered", hookInflight, resInflight, 5*time.Second)

		// QueueCapacity=1：并发发出 Q1/Q2，先返回 429 queue_full 者确定性证明另一条已在队列中等待。
		chQ1 := sendC1ChatAsync(t, context.Background(), c, alias, "sd-q1", false)
		chQ2 := sendC1ChatAsync(t, context.Background(), c, alias, "sd-q2", false)
		var survQ <-chan c1ChatOutcome
		select {
		case r1 := <-chQ1:
			if r1.err != nil || r1.status != http.StatusTooManyRequests {
				t.Fatalf("expected 429 probe from Q1, got %+v", r1)
			}
			assertErrorEnvelope(t, r1.body, "queue_full")
			survQ = chQ2
		case r2 := <-chQ2:
			if r2.err != nil || r2.status != http.StatusTooManyRequests {
				t.Fatalf("expected 429 probe from Q2, got %+v", r2)
			}
			assertErrorEnvelope(t, r2.body, "queue_full")
			survQ = chQ1
		case <-time.After(3 * time.Second):
			t.Fatal("neither Q1 nor Q2 returned 429 queue_full")
		}

		shutdownStart := time.Now()
		c.gwProc.signalTerminate(t)

		qRes := waitIntChan(t, "sd-queued-503", survQ, 3*time.Second)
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
