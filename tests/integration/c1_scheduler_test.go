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

func (tr *c1OllamaTracker) recordExit() {
	tr.active.Add(-1)
}

func (tr *c1OllamaTracker) snapshotOrder() []string {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	out := make([]string, len(tr.order))
	copy(out, tr.order)
	return out
}

// newTrackedControlledOllamaServer 创建用于 C1 双进程集成验收的受控 Ollama HTTP 上游：
// 记录每次请求的进入顺序、实时/峰值并发与总命中数，并按 token 路由至受控阻塞门闩。
func newTrackedControlledOllamaServer(
	t *testing.T,
	upstreamModel string,
	reg *controlledHookRegistry,
	tokens []string,
) (*httptest.Server, *c1OllamaTracker) {
	t.Helper()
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
		if err := json.Unmarshal(rawBody, &req); err != nil || req.Model != upstreamModel {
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
		defer tr.recordExit()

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
			_, _ = io.WriteString(w, fmt.Sprintf(`{"model":%q,"message":{"role":"assistant","content":"stream-ok:%s"},"done":false}`+"\n", upstreamModel, matchedToken))
			flusher.Flush()
			_, _ = io.WriteString(w, fmt.Sprintf(`{"model":%q,"message":{"role":"assistant","content":""},"done":true,"done_reason":"stop","prompt_eval_count":5,"eval_count":2}`+"\n", upstreamModel))
			flusher.Flush()
			return
		}

		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, fmt.Sprintf(`{"model":%q,"message":{"role":"assistant","content":"unary-ok:%s"},"done":true,"done_reason":"stop","prompt_eval_count":5,"eval_count":2}`, upstreamModel, matchedToken))
	}))
	// 确保在 srv.Close() 等待所有 Handler 退出前先放行全部受控门闩，杜绝失败路径挂死。
	t.Cleanup(func() {
		reg.unblockAll()
		srv.Close()
	})
	return srv, tr
}

// countGatewayEnqueueLogs 解析 Gateway 结构化 stderr 日志，统计指定池上 "gateway request queued" 的出现次数及最近一次 queue_depth。
// 仅依赖现有脱敏结构化日志，不引入任何公开生产调试接口。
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
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			continue
		}
		if rec.Msg == "gateway request queued" && rec.Pool == pool {
			count++
			lastDepth = rec.QueueDepth
		}
	}
	return count, lastDepth
}

func waitGatewayEnqueueEvent(t *testing.T, gwProc *managedProcess, pool string, wantCount int, wantDepth int, timeout time.Duration) {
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
	t.Fatalf("timed out waiting for gateway enqueue log on pool %q: got (count=%d, lastDepth=%d), want (count>=%d, depth=%d)",
		pool, cnt, depth, wantCount, wantDepth)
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
			t.Fatalf("gateway exited while waiting for log message %q", msg)
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for gateway log message %q within %v", msg, timeout)
}

func TestC1DualProcessQueueBackpressureFIFOAndRecovery(t *testing.T) {
	// C1 核心双进程端到端验收（真实 Gateway + 真实 Worker(ollama) + 受控 Ollama HTTP 上游）：
	//   - Gateway: MaxHandlers=16, LocalMaxConcurrency=1, WorkerCapacity=1, LocalQueueCapacity=2, LocalMaxQueueWait=5s
	//   - Worker:  MaxConcurrency=1
	// 验证：
	//   1. A 占用唯一运行槽（Worker active_requests == 1）；
	//   2. B 先入队（queue_depth=1），C 后入队（queue_depth=2）；
	//   3. 队满时 D（Unary 与 Stream）立即返回 429 queue_full（绝不提交 HTTP 200，不触碰 Worker/Ollama）；
	//   4. 队列满期间 Gateway 与 Worker 的 /healthz 均返回 200；
	//   5. 依次放行 A -> B -> C，上游实际执行顺序严格为 [A, B, C] 且峰值并发始终为 1；
	//   6. 全部完成后 Worker active_requests 归零，后续 Unary 与 Stream 恢复请求均返回 200。
	const (
		localAlias    = "local-c1"
		upstreamModel = "c1-ollama-model"
	)
	auth := "Bearer " + testGatewayAPIKey
	tokens := []string{"c1-req-A", "c1-req-B", "c1-req-C", "c1-req-D", "c1-req-E"}

	reg := newControlledHookRegistry()
	ollamaSrv, tracker := newTrackedControlledOllamaServer(t, upstreamModel, reg, tokens)

	c := startDualProcessCluster(
		t,
		map[string]string{
			config.EnvGatewayMaxHandlers:         "16",
			config.EnvGatewayModelAlias:          localAlias,
			config.EnvGatewayUpstreamModel:       upstreamModel,
			config.EnvGatewayLocalMaxConcurrency: "1",
			config.EnvGatewayWorkerCapacity:      "1",
			config.EnvGatewayLocalQueueCapacity:  "2",
			config.EnvGatewayLocalMaxQueueWait:   "5s",
			config.EnvGatewayRequestTimeout:      "10s",
		},
		map[string]string{
			config.EnvWorkerBackend:        config.WorkerBackendOllama,
			config.EnvWorkerOllamaBaseURL:  ollamaSrv.URL,
			config.EnvWorkerMaxConcurrency: "1",
		},
	)

	type chatOutcome struct {
		status int
		hdr    http.Header
		body   string
		err    error
	}
	sendAsync := func(token string, stream bool) <-chan chatOutcome {
		ch := make(chan chatOutcome, 1)
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
			defer cancel()
			payload := fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":%q}],"stream":%t}`, localAlias, token, stream)
			code, hdr, raw, err := doChatRequest(t, ctx, c.httpClient, c.gwAddr, auth, strings.NewReader(payload), false)
			ch <- chatOutcome{status: code, hdr: hdr, body: string(raw), err: err}
		}()
		return ch
	}

	hookA := reg.register(t, "c1-req-A", modeBlockBeforeHeader)
	hookB := reg.register(t, "c1-req-B", modeBlockBeforeHeader)
	hookC := reg.register(t, "c1-req-C", modeBlockBeforeHeader)

	// 1. 发送 A 并确认进入受控 Ollama 上游且 Worker active_requests == 1。
	resA := sendAsync("c1-req-A", false)
	waitHookEnteredOrResult(t, "req-A-entered", hookA, resA, 5*time.Second)
	waitForActiveRequests(t, c.workerRPC, 1, 3*time.Second)

	// 2. 依次发送 B（Unary）与 C（Stream），通过脱敏入队日志确定性确认 FIFO 入队顺序 B(#1) -> C(#2)。
	resB := sendAsync("c1-req-B", false)
	waitGatewayEnqueueEvent(t, c.gwProc, localAlias, 1, 1, 3*time.Second)

	resC := sendAsync("c1-req-C", true)
	waitGatewayEnqueueEvent(t, c.gwProc, localAlias, 2, 2, 3*time.Second)

	// 3. 队满时发送 D（Unary 与 Stream），均应快速返回 429 queue_full 且不提交 HTTP 200。
	for _, streamFlag := range []bool{false, true} {
		payload := fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":"c1-req-D"}],"stream":%t}`, localAlias, streamFlag)
		start := time.Now()
		code, hdr, raw, err := doChatRequest(t, context.Background(), c.httpClient, c.gwAddr, auth, strings.NewReader(payload), false)
		elapsed := time.Since(start)
		if err != nil {
			t.Fatalf("queue-full D (stream=%t) transport err: %v", streamFlag, err)
		}
		if code != http.StatusTooManyRequests {
			t.Fatalf("queue-full D (stream=%t) status = %d, want 429 (body=%s)", streamFlag, code, string(raw))
		}
		if hdr.Get(gateway.HeaderRequestID) == "" {
			t.Fatal("queue-full D missing X-Request-ID")
		}
		if ct := hdr.Get("Content-Type"); strings.Contains(ct, "text/event-stream") {
			t.Fatalf("queue-full stream D must not commit SSE content-type, got %q", ct)
		}
		assertErrorEnvelope(t, raw, "queue_full")
		if elapsed > time.Second {
			t.Fatalf("queue-full D (stream=%t) took %v, expected immediate fast-fail", streamFlag, elapsed)
		}
	}

	// 4. 满载期间 /healthz 保持 200，Worker active_requests == 1，Ollama 总命中数仍为 1。
	assertHealthzOK(t, c.gwAddr, "gateway")
	assertHealthzOK(t, c.workerAdminAddr, "worker")
	waitForActiveRequests(t, c.workerRPC, 1, 2*time.Second)
	if hits := tracker.hits.Load(); hits != 1 {
		t.Fatalf("ollama hits while A blocked and queue full = %d, want 1", hits)
	}

	// 5. 放行 A -> A 完成 200，B 立即出队进入上游（且 C 仍未进入）。
	hookA.unblock()
	outA := waitIntChan(t, "req-A-done", resA, 5*time.Second)
	if outA.err != nil || outA.status != http.StatusOK || !strings.Contains(outA.body, "unary-ok:c1-req-A") {
		t.Fatalf("req A outcome = %+v, want 200 unary-ok:c1-req-A", outA)
	}
	waitHookEnteredOrResult(t, "req-B-entered", hookB, resB, 5*time.Second)
	select {
	case <-hookC.entered:
		t.Fatal("req C entered Ollama while req B was still running (violated concurrency=1 or FIFO)")
	default:
	}

	// 6. 放行 B -> B 完成 200，C（流式）出队进入上游。
	hookB.unblock()
	outB := waitIntChan(t, "req-B-done", resB, 5*time.Second)
	if outB.err != nil || outB.status != http.StatusOK || !strings.Contains(outB.body, "unary-ok:c1-req-B") {
		t.Fatalf("req B outcome = %+v, want 200 unary-ok:c1-req-B", outB)
	}
	waitHookEnteredOrResult(t, "req-C-entered", hookC, resC, 5*time.Second)

	// 7. 放行 C -> C 完成 200 且含唯一 [DONE]。
	hookC.unblock()
	outC := waitIntChan(t, "req-C-done", resC, 5*time.Second)
	if outC.err != nil || outC.status != http.StatusOK || !strings.Contains(outC.body, "stream-ok:c1-req-C") || strings.Count(outC.body, "data: [DONE]") != 1 {
		t.Fatalf("req C outcome = %+v, want 200 SSE with single [DONE]", outC)
	}

	// 8. 严格核对 FIFO 顺序、并发不变量与两端归零。
	wantOrder := []string{"c1-req-A", "c1-req-B", "c1-req-C"}
	if gotOrder := tracker.snapshotOrder(); !reflect.DeepEqual(gotOrder, wantOrder) {
		t.Fatalf("upstream FIFO order = %v, want %v", gotOrder, wantOrder)
	}
	if peak := tracker.peak.Load(); peak != 1 {
		t.Fatalf("upstream peak concurrency = %d, want 1", peak)
	}
	waitForActiveRequests(t, c.workerRPC, 0, 3*time.Second)

	// 9. 容量恢复验证：新发 Unary 与 Stream 请求 E 均正常 200。
	for _, streamFlag := range []bool{false, true} {
		payload := fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":"c1-req-E"}],"stream":%t}`, localAlias, streamFlag)
		code, _, raw, err := doChatRequest(t, context.Background(), c.httpClient, c.gwAddr, auth, strings.NewReader(payload), false)
		if err != nil || code != http.StatusOK {
			t.Fatalf("recovery E (stream=%t) = (%d, %v, %s), want 200", streamFlag, code, err, string(raw))
		}
		if streamFlag && strings.Count(string(raw), "data: [DONE]") != 1 {
			t.Fatalf("recovery stream E missing single [DONE]: %s", string(raw))
		}
	}
	waitForActiveRequests(t, c.workerRPC, 0, 3*time.Second)
}

func TestC1DualProcessQueuedCancelTimeoutOverloadAndShutdown(t *testing.T) {
	const (
		localAlias    = "local-c1-edge"
		upstreamModel = "c1-edge-model"
	)
	auth := "Bearer " + testGatewayAPIKey

	t.Run("C1-T07_排队中客户端取消及时释放队列容量且绝不触碰后端", func(t *testing.T) {
		reg := newControlledHookRegistry()
		ollamaSrv, tracker := newTrackedControlledOllamaServer(t, upstreamModel, reg, []string{"hold-A", "cancel-B", "after-C"})

		c := startDualProcessCluster(
			t,
			map[string]string{
				config.EnvGatewayMaxHandlers:         "16",
				config.EnvGatewayModelAlias:          localAlias,
				config.EnvGatewayUpstreamModel:       upstreamModel,
				config.EnvGatewayLocalMaxConcurrency: "1",
				config.EnvGatewayWorkerCapacity:      "1",
				config.EnvGatewayLocalQueueCapacity:  "1",
				config.EnvGatewayLocalMaxQueueWait:   "5s",
				config.EnvGatewayRequestTimeout:      "10s",
			},
			map[string]string{
				config.EnvWorkerBackend:        config.WorkerBackendOllama,
				config.EnvWorkerOllamaBaseURL:  ollamaSrv.URL,
				config.EnvWorkerMaxConcurrency: "1",
			},
		)

		hookA := reg.register(t, "hold-A", modeBlockBeforeHeader)
		resA := make(chan int, 1)
		go func() {
			code, _, _, err := doChatRequest(t, context.Background(), c.httpClient, c.gwAddr, auth,
				strings.NewReader(fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":"hold-A"}]}`, localAlias)), false)
			if err != nil {
				resA <- -1
				return
			}
			resA <- code
		}()
		waitHookEnteredOrResult(t, "hold-A-entered", hookA, resA, 5*time.Second)

		// B 填满唯一的排队槽（queue_capacity=1）。
		ctxB, cancelB := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancelB()
		errB := make(chan error, 1)
		go func() {
			_, _, _, err := doChatRequest(t, ctxB, c.httpClient, c.gwAddr, auth,
				strings.NewReader(fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":"cancel-B"}]}`, localAlias)), false)
			errB <- err
		}()
		waitGatewayEnqueueEvent(t, c.gwProc, localAlias, 1, 1, 3*time.Second)

		// 取消排队中的 B，等待 Gateway 观测到断连并记录取消日志后再发送 C，
		// 确定性验证 B 已释放排队名额，C 可立刻入队（queue_depth=1）而非误报 429。
		cancelB()
		if err := waitIntChan(t, "cancel-B-exit", errB, 3*time.Second); !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled queued B err = %v, want context.Canceled", err)
		}
		waitGatewayLogMessage(t, c.gwProc, "gateway request cancelled while queued", 3*time.Second)

		// C 应该能立刻入队（第 2 次入队日志，且 queue_depth == 1），而不是被已取消的 B 占满而报 429。
		resC := make(chan int, 1)
		go func() {
			code, _, _, err := doChatRequest(t, context.Background(), c.httpClient, c.gwAddr, auth,
				strings.NewReader(fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":"after-C"}]}`, localAlias)), false)
			if err != nil {
				resC <- -1
				return
			}
			resC <- code
		}()
		// 若 B 的 TCP 关闭通知稍有微秒级延迟，允许最多短时间确认 C 入队；若 B 泄漏名额则 C 会直接 429 退出。
		waitGatewayEnqueueEvent(t, c.gwProc, localAlias, 2, 1, 3*time.Second)

		hookA.unblock()
		if codeA := waitIntChan(t, "hold-A-done", resA, 5*time.Second); codeA != http.StatusOK {
			t.Fatalf("hold-A status = %d, want 200", codeA)
		}
		if codeC := waitIntChan(t, "after-C-done", resC, 5*time.Second); codeC != http.StatusOK {
			t.Fatalf("after-C status = %d, want 200", codeC)
		}

		// B 绝不能触碰受控 Ollama 上游。
		wantOrder := []string{"hold-A", "after-C"}
		if gotOrder := tracker.snapshotOrder(); !reflect.DeepEqual(gotOrder, wantOrder) {
			t.Fatalf("upstream order = %v, want %v (canceled B must never execute)", gotOrder, wantOrder)
		}
		waitForActiveRequests(t, c.workerRPC, 0, 3*time.Second)
	})

	t.Run("C1-T08_排队超时返回504_queue_timeout且流式不提交200", func(t *testing.T) {
		reg := newControlledHookRegistry()
		ollamaSrv, tracker := newTrackedControlledOllamaServer(t, upstreamModel, reg, []string{"qt-hold", "qt-unary", "qt-stream"})

		c := startDualProcessCluster(
			t,
			map[string]string{
				config.EnvGatewayMaxHandlers:         "16",
				config.EnvGatewayModelAlias:          localAlias,
				config.EnvGatewayUpstreamModel:       upstreamModel,
				config.EnvGatewayLocalMaxConcurrency: "1",
				config.EnvGatewayWorkerCapacity:      "1",
				config.EnvGatewayLocalQueueCapacity:  "2",
				config.EnvGatewayLocalMaxQueueWait:   "250ms",
				config.EnvGatewayRequestTimeout:      "5s",
			},
			map[string]string{
				config.EnvWorkerBackend:        config.WorkerBackendOllama,
				config.EnvWorkerOllamaBaseURL:  ollamaSrv.URL,
				config.EnvWorkerMaxConcurrency: "1",
			},
		)

		hookHold := reg.register(t, "qt-hold", modeBlockBeforeHeader)
		resHold := make(chan int, 1)
		go func() {
			code, _, _, err := doChatRequest(t, context.Background(), c.httpClient, c.gwAddr, auth,
				strings.NewReader(fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":"qt-hold"}]}`, localAlias)), false)
			if err != nil {
				resHold <- -1
				return
			}
			resHold <- code
		}()
		waitHookEnteredOrResult(t, "qt-hold-entered", hookHold, resHold, 5*time.Second)

		// 并发验证 Unary 与 Stream 在队列中超时的错误信封与状态码。
		for _, tc := range []struct {
			tok    string
			stream bool
		}{
			{tok: "qt-unary", stream: false},
			{tok: "qt-stream", stream: true},
		} {
			payload := fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":%q}],"stream":%t}`, localAlias, tc.tok, tc.stream)
			code, hdr, raw, err := doChatRequest(t, context.Background(), c.httpClient, c.gwAddr, auth, strings.NewReader(payload), false)
			if err != nil {
				t.Fatalf("%s transport err: %v", tc.tok, err)
			}
			if code != http.StatusGatewayTimeout {
				t.Fatalf("%s status = %d, want 504 (body=%s)", tc.tok, code, string(raw))
			}
			if strings.Contains(hdr.Get("Content-Type"), "text/event-stream") {
				t.Fatalf("%s must not commit SSE header on queue timeout", tc.tok)
			}
			assertErrorEnvelope(t, raw, "queue_timeout")
		}

		hookHold.unblock()
		if code := waitIntChan(t, "qt-hold-done", resHold, 5*time.Second); code != http.StatusOK {
			t.Fatalf("qt-hold status = %d, want 200", code)
		}
		if gotOrder := tracker.snapshotOrder(); !reflect.DeepEqual(gotOrder, []string{"qt-hold"}) {
			t.Fatalf("upstream order = %v, want only [qt-hold]", gotOrder)
		}
		waitForActiveRequests(t, c.workerRPC, 0, 3*time.Second)
	})

	t.Run("C1-T10_Gateway停机立即以503唤醒排队等待者并优雅排空在途请求", func(t *testing.T) {
		reg := newControlledHookRegistry()
		ollamaSrv, tracker := newTrackedControlledOllamaServer(t, upstreamModel, reg, []string{"sd-inflight", "sd-queued"})

		c := startDualProcessCluster(
			t,
			map[string]string{
				config.EnvGatewayMaxHandlers:         "16",
				config.EnvGatewayModelAlias:          localAlias,
				config.EnvGatewayUpstreamModel:       upstreamModel,
				config.EnvGatewayLocalMaxConcurrency: "1",
				config.EnvGatewayWorkerCapacity:      "1",
				config.EnvGatewayLocalQueueCapacity:  "2",
				config.EnvGatewayLocalMaxQueueWait:   "10s",
				config.EnvGatewayRequestTimeout:      "15s",
			},
			map[string]string{
				config.EnvWorkerBackend:        config.WorkerBackendOllama,
				config.EnvWorkerOllamaBaseURL:  ollamaSrv.URL,
				config.EnvWorkerMaxConcurrency: "1",
			},
		)

		hookInflight := reg.register(t, "sd-inflight", modeBlockBeforeHeader)
		resInflight := make(chan int, 1)
		go func() {
			code, _, _, err := doChatRequest(t, context.Background(), c.httpClient, c.gwAddr, auth,
				strings.NewReader(fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":"sd-inflight"}]}`, localAlias)), false)
			if err != nil {
				resInflight <- -1
				return
			}
			resInflight <- code
		}()
		waitHookEnteredOrResult(t, "sd-inflight-entered", hookInflight, resInflight, 5*time.Second)

		type queuedRes struct {
			code int
			body []byte
			err  error
		}
		resQueued := make(chan queuedRes, 1)
		go func() {
			code, _, raw, err := doChatRequest(t, context.Background(), c.httpClient, c.gwAddr, auth,
				strings.NewReader(fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":"sd-queued"}]}`, localAlias)), false)
			resQueued <- queuedRes{code: code, body: raw, err: err}
		}()
		waitGatewayEnqueueEvent(t, c.gwProc, localAlias, 1, 1, 3*time.Second)

		// 向真实 Gateway 进程发送 SIGTERM：排队中的 sd-queued 必须立刻以 503 service_shutting_down 返回，
		// 不得拖延到 10s 队列超时。
		shutdownStart := time.Now()
		c.gwProc.signalTerminate(t)

		qRes := waitIntChan(t, "sd-queued-503", resQueued, 3*time.Second)
		if qRes.err != nil || qRes.code != http.StatusServiceUnavailable {
			t.Fatalf("queued request on SIGTERM = (%d, %v, %s), want 503", qRes.code, qRes.err, string(qRes.body))
		}
		assertErrorEnvelope(t, qRes.body, "service_shutting_down")
		if elapsed := time.Since(shutdownStart); elapsed > 2*time.Second {
			t.Fatalf("queued request took %v to fail on SIGTERM, expected immediate wakeup", elapsed)
		}

		// 放行在途 sd-inflight：应在优雅停机排空窗口内完成并返回 200，随后 Gateway 正常退出且释放端口。
		hookInflight.unblock()
		if code := waitIntChan(t, "sd-inflight-200", resInflight, 5*time.Second); code != http.StatusOK {
			t.Fatalf("in-flight request during SIGTERM drain = %d, want 200", code)
		}
		if err := c.gwProc.waitExit(t, 5*time.Second); err != nil {
			t.Fatalf("gateway SIGTERM exit error: %v", err)
		}
		assertPortReusable(t, c.gwAddr)
		waitForActiveRequests(t, c.workerRPC, 0, 3*time.Second)
		if gotOrder := tracker.snapshotOrder(); !reflect.DeepEqual(gotOrder, []string{"sd-inflight"}) {
			t.Fatalf("upstream order = %v, want only [sd-inflight]", gotOrder)
		}
	})
}
