package integration

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	inferencev1 "github.com/Li-PengSheng/InferGate/gen/inference/v1"
	"github.com/Li-PengSheng/InferGate/internal/config"
	"github.com/Li-PengSheng/InferGate/internal/gateway"
	"github.com/Li-PengSheng/InferGate/internal/grpcserver"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

// readNextSSEEvent 从实时 SSE 响应流中按空行边界读取单个完整 "data: ..." 事件，
// 使集成测试能够在整条响应完成之前逐事件观测增量到达。
func readNextSSEEvent(r *bufio.Reader) (string, error) {
	var dataLine string
	var gotData bool
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			if errors.Is(err, io.EOF) && line == "" && !gotData {
				return "", io.EOF
			}
			return "", err
		}
		trimmed := strings.TrimRight(line, "\r\n")
		if trimmed == "" {
			if gotData {
				return dataLine, nil
			}
			continue
		}
		if strings.HasPrefix(trimmed, "data: ") {
			dataLine = strings.TrimPrefix(trimmed, "data: ")
			gotData = true
		}
	}
}

func doOpenStreamRequest(
	t *testing.T,
	ctx context.Context,
	client *http.Client,
	gwAddr string,
	payload string,
) (*http.Response, error) {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+gwAddr+"/v1/chat/completions", strings.NewReader(payload))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+testGatewayAPIKey)
	return client.Do(req)
}

func TestGatewayWorkerStreamingEndToEndIncrementalAndUTF8(t *testing.T) {
	// 真实双进程 TCP 验收：
	//   1. stream=true 逐事件增量交付，且在 Worker 尚未结束前即可读到早期增量帧；
	//   2. 中文、Emoji、LF/CRLF、前后空格、引号与反斜杠跨分片拼接逐字节保真；
	//   3. 对外始终暴露配置别名 mock-chat，Mock 不伪造 usage，且仅发送唯一 [DONE]；
	//   4. 显式空字符串 "" 流式往返保留非空 content="" 字段；
	//   5. 流结束后 Worker active_requests 归零。
	c := startDualProcessCluster(
		t,
		map[string]string{
			config.EnvGatewayRequestTimeout: "10s",
		},
		map[string]string{
			config.EnvWorkerMockDelay: "400ms",
		},
	)

	t.Run("真实增量交付与中文Emoji换行保真及唯一DONE", func(t *testing.T) {
		rawText := "  第一行中文\n第二行 🚀🔥\r\n第三行 \"引号\"与\\反斜杠  "
		reqBytes, err := json.Marshal(map[string]any{
			"model": "mock-chat",
			"messages": []any{
				map[string]any{"role": "system", "content": "sys"},
				map[string]any{"role": "user", "content": rawText},
			},
			"max_tokens": 128,
			"stream":     true,
			"stream_options": map[string]any{
				"include_usage": true,
			},
		})
		if err != nil {
			t.Fatalf("marshal request: %v", err)
		}

		resp, err := doOpenStreamRequest(t, context.Background(), c.httpClient, c.gwAddr, string(reqBytes))
		if err != nil {
			t.Fatalf("stream request failed: %v", err)
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusOK {
			raw, _ := io.ReadAll(resp.Body)
			t.Fatalf("status = %d, want 200 (body=%s)", resp.StatusCode, string(raw))
		}
		if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
			t.Fatalf("Content-Type = %q, want text/event-stream", ct)
		}
		reqID := resp.Header.Get(gateway.HeaderRequestID)
		if reqID == "" {
			t.Fatal("missing X-Request-ID header")
		}

		reader := bufio.NewReader(resp.Body)
		firstEvent, err := readNextSSEEvent(reader)
		if err != nil {
			t.Fatalf("read first SSE event: %v", err)
		}

		// 验证“整条响应完成之前就能读到早期增量事件”：此时 Worker 仍有后续分片在执行，active_requests 应为 1。
		stCtx, cancelSt := context.WithTimeout(context.Background(), time.Second)
		stMid, stErr := c.workerRPC.GetStatus(stCtx, &inferencev1.StatusRequest{})
		cancelSt()
		if stErr != nil {
			t.Fatalf("mid-stream GetStatus failed: %v", stErr)
		}
		if stMid.ActiveRequests != 1 {
			t.Fatalf("mid-stream worker active_requests = %d, want 1 (first event should arrive before full completion)", stMid.ActiveRequests)
		}

		events := []string{firstEvent}
		for {
			ev, rErr := readNextSSEEvent(reader)
			if errors.Is(rErr, io.EOF) {
				break
			}
			if rErr != nil {
				t.Fatalf("read subsequent SSE event: %v", rErr)
			}
			events = append(events, ev)
		}

		doneCount := 0
		for _, ev := range events {
			if ev == "[DONE]" {
				doneCount++
			}
		}
		if doneCount != 1 || events[len(events)-1] != "[DONE]" {
			t.Fatalf("DONE count = %d, last = %q; want exactly 1 [DONE] at end", doneCount, events[len(events)-1])
		}

		wantID := "chatcmpl-" + reqID
		var joined strings.Builder
		var finishReason string
		contentChunks := 0
		for i := 0; i < len(events)-1; i++ {
			var chunk map[string]any
			if err := json.Unmarshal([]byte(events[i]), &chunk); err != nil {
				t.Fatalf("unmarshal event #%d: %v (%s)", i, err, events[i])
			}
			if chunk["id"] != wantID || chunk["model"] != "mock-chat" || chunk["object"] != "chat.completion.chunk" {
				t.Fatalf("event #%d metadata = %v, want id=%s model=mock-chat", i, chunk, wantID)
			}
			if _, hasUsage := chunk["usage"]; hasUsage {
				t.Fatalf("mock stream must not fabricate usage: %s", events[i])
			}
			choice := chunk["choices"].([]any)[0].(map[string]any)
			delta := choice["delta"].(map[string]any)
			if s, ok := delta["content"].(string); ok {
				joined.WriteString(s)
				contentChunks++
			}
			if fr, ok := choice["finish_reason"].(string); ok {
				finishReason = fr
			}
		}

		if contentChunks < 3 {
			t.Fatalf("contentChunks = %d, want >= 3 incremental chunks", contentChunks)
		}
		if joined.String() != rawText {
			t.Fatalf("joined stream text = %q, want %q", joined.String(), rawText)
		}
		if finishReason != "stop" {
			t.Fatalf("finishReason = %q, want stop", finishReason)
		}
		waitForActiveRequests(t, c.workerRPC, 0, 3*time.Second)
	})

	t.Run("显式空字符串流式往返保留空串增量", func(t *testing.T) {
		payload := `{"model":"mock-chat","messages":[{"role":"user","content":""}],"stream":true}`
		resp, err := doOpenStreamRequest(t, context.Background(), c.httpClient, c.gwAddr, payload)
		if err != nil {
			t.Fatalf("empty-string stream failed: %v", err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status = %d, want 200", resp.StatusCode)
		}
		reader := bufio.NewReader(resp.Body)
		var sawEmptyContent bool
		var sawDone bool
		for {
			ev, rErr := readNextSSEEvent(reader)
			if errors.Is(rErr, io.EOF) {
				break
			}
			if rErr != nil {
				t.Fatalf("read SSE event: %v", rErr)
			}
			if ev == "[DONE]" {
				sawDone = true
				continue
			}
			var chunk map[string]any
			if err := json.Unmarshal([]byte(ev), &chunk); err != nil {
				t.Fatalf("unmarshal event: %v", err)
			}
			delta := chunk["choices"].([]any)[0].(map[string]any)["delta"].(map[string]any)
			if v, ok := delta["content"]; ok && v == "" {
				sawEmptyContent = true
			}
		}
		if !sawEmptyContent || !sawDone {
			t.Fatalf("sawEmptyContent=%v sawDone=%v, want both true", sawEmptyContent, sawDone)
		}
		waitForActiveRequests(t, c.workerRPC, 0, 3*time.Second)
	})
}

func TestGatewayWorkerStreamingPreFirstFrameErrorsAndMixedConcurrency(t *testing.T) {
	t.Run("Worker 离线时流式请求在首帧前返回 503 JSON", func(t *testing.T) {
		addrs := reserveLoopbackAddrs(t, 2)
		gwAddr, offlineWorkerAddr := addrs[0], addrs[1]

		gwProc := startProcess(t, "gateway-stream-offline", gatewayBinPath, map[string]string{
			config.EnvGatewayHTTPAddr:   gwAddr,
			config.EnvGatewayAPIKey:     testGatewayAPIKey,
			config.EnvGatewayWorkerAddr: offlineWorkerAddr,
		})
		waitForHealthz(t, gwProc, gwAddr, "gateway", 5*time.Second)

		client := &http.Client{Timeout: 5 * time.Second}
		t.Cleanup(func() { client.CloseIdleConnections() })

		resp, err := doOpenStreamRequest(t, context.Background(), client, gwAddr,
			`{"model":"mock-chat","messages":[{"role":"user","content":"offline"}],"stream":true}`)
		if err != nil {
			t.Fatalf("request failed: %v", err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()

		if resp.StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("status = %d, want 503 (body=%s)", resp.StatusCode, string(body))
		}
		if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
			t.Fatalf("Content-Type = %q, want application/json (must not commit SSE 200)", ct)
		}
		assertErrorEnvelope(t, body, "worker_unavailable")
	})

	t.Run("Unary 与 Streaming 共享 Worker 并发容量，满载时新流式请求首帧前返回 429 JSON", func(t *testing.T) {
		c := startDualProcessCluster(
			t,
			map[string]string{
				config.EnvGatewayMaxHandlers:    "8",
				config.EnvGatewayRequestTimeout: "5s",
			},
			map[string]string{
				config.EnvWorkerMaxConcurrency: "2",
				config.EnvWorkerMockDelay:      "600ms",
			},
		)

		unaryPayload := `{"model":"mock-chat","messages":[{"role":"user","content":"unary-load"}],"stream":false}`
		streamPayload := `{"model":"mock-chat","messages":[{"role":"user","content":"流式负载第一段第二段第三段"}],"stream":true}`

		var wg sync.WaitGroup
		errCh := make(chan error, 2)
		wg.Add(2)
		go func() {
			defer wg.Done()
			code, _, body, err := doChatRequest(t, context.Background(), c.httpClient, c.gwAddr, "Bearer "+testGatewayAPIKey, strings.NewReader(unaryPayload), false)
			if err != nil || code != http.StatusOK {
				errCh <- errors.New("unary failed: " + string(body))
			}
		}()
		go func() {
			defer wg.Done()
			resp, err := doOpenStreamRequest(t, context.Background(), c.httpClient, c.gwAddr, streamPayload)
			if err != nil {
				errCh <- err
				return
			}
			raw, rErr := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if rErr != nil || resp.StatusCode != http.StatusOK || !strings.Contains(string(raw), "[DONE]") {
				errCh <- errors.New("stream failed: " + string(raw))
			}
		}()

		st := waitForActiveRequests(t, c.workerRPC, 2, 3*time.Second)
		if !st.AcceptingRequests {
			t.Fatal("saturated worker must keep accepting_requests=true")
		}
		hCtx, cancelH := context.WithTimeout(context.Background(), time.Second)
		hResp, err := c.workerHealth.Check(hCtx, &healthpb.HealthCheckRequest{Service: grpcserver.InferenceServiceName})
		cancelH()
		if err != nil || hResp.Status != healthpb.HealthCheckResponse_SERVING {
			t.Fatalf("Health when saturated = (%+v, %v), want SERVING", hResp, err)
		}

		// 第 3 个流式请求必须在首帧前收到 429 capacity_full JSON（不能提交 200 SSE）。
		overflowResp, err := doOpenStreamRequest(t, context.Background(), c.httpClient, c.gwAddr, streamPayload)
		if err != nil {
			t.Fatalf("overflow stream failed: %v", err)
		}
		overflowBody, _ := io.ReadAll(overflowResp.Body)
		_ = overflowResp.Body.Close()
		if overflowResp.StatusCode != http.StatusTooManyRequests {
			t.Fatalf("overflow status = %d, want 429 (body=%s)", overflowResp.StatusCode, string(overflowBody))
		}
		if ct := overflowResp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
			t.Fatalf("overflow Content-Type = %q, want application/json", ct)
		}
		assertErrorEnvelope(t, overflowBody, "capacity_full")

		wg.Wait()
		close(errCh)
		for e := range errCh {
			t.Fatalf("in-flight mixed request error: %v", e)
		}
		waitForActiveRequests(t, c.workerRPC, 0, 3*time.Second)
	})
}

func TestGatewayWorkerStreamingClientCancelAndShutdown(t *testing.T) {
	t.Run("客户端中途断开流后 Worker 执行名额迅速归零", func(t *testing.T) {
		c := startDualProcessCluster(
			t,
			map[string]string{
				config.EnvGatewayRequestTimeout: "10s",
			},
			map[string]string{
				config.EnvWorkerMockDelay: "4s",
			},
		)

		reqCtx, cancelReq := context.WithCancel(context.Background())
		payload := `{"model":"mock-chat","messages":[{"role":"user","content":"第一段第二段第三段第四段第五段第六段第七段第八段"}],"stream":true}`
		resp, err := doOpenStreamRequest(t, reqCtx, c.httpClient, c.gwAddr, payload)
		if err != nil {
			t.Fatalf("open stream failed: %v", err)
		}
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status = %d, want 200", resp.StatusCode)
		}

		reader := bufio.NewReader(resp.Body)
		if _, err := readNextSSEEvent(reader); err != nil {
			t.Fatalf("read first event before cancel: %v", err)
		}
		waitForActiveRequests(t, c.workerRPC, 1, 2*time.Second)

		// 中途取消并关闭连接，验证 Worker 远早于 4s MockDelay 即释放名额。
		startCancel := time.Now()
		cancelReq()
		_ = resp.Body.Close()

		waitForActiveRequests(t, c.workerRPC, 0, 2*time.Second)
		if elapsed := time.Since(startCancel); elapsed >= 2*time.Second {
			t.Fatalf("worker took %v to reclaim slot after mid-stream client disconnect", elapsed)
		}
	})

	t.Run("流式请求过程中向 Worker 发送 SIGTERM 优雅排空完成交付并退 0", func(t *testing.T) {
		c := startDualProcessCluster(
			t,
			map[string]string{
				config.EnvGatewayRequestTimeout: "10s",
			},
			map[string]string{
				config.EnvWorkerMockDelay:       "600ms",
				config.EnvWorkerShutdownTimeout: "3s",
			},
		)

		payload := `{"model":"mock-chat","messages":[{"role":"user","content":"排空期间继续完成全部流式分片输出"}],"stream":true}`
		resp, err := doOpenStreamRequest(t, context.Background(), c.httpClient, c.gwAddr, payload)
		if err != nil {
			t.Fatalf("open stream failed: %v", err)
		}
		defer resp.Body.Close()

		reader := bufio.NewReader(resp.Body)
		first, err := readNextSSEEvent(reader)
		if err != nil {
			t.Fatalf("read first event: %v", err)
		}

		// 读到首帧时向 Worker 发送 SIGTERM：在途流必须在排空窗口内完整结束并收到 [DONE]。
		c.wkProc.signalTerminate(t)

		events := []string{first}
		for {
			ev, rErr := readNextSSEEvent(reader)
			if errors.Is(rErr, io.EOF) {
				break
			}
			if rErr != nil {
				t.Fatalf("read event during worker drain: %v", rErr)
			}
			events = append(events, ev)
		}
		if events[len(events)-1] != "[DONE]" {
			t.Fatalf("last event during worker drain = %q, want [DONE]", events[len(events)-1])
		}
		if err := c.wkProc.waitExit(t, 5*time.Second); err != nil {
			t.Fatalf("worker exit error during stream drain: %v", err)
		}
		assertPortReusable(t, c.workerAdminAddr)
		assertPortReusable(t, c.workerGRPCAddr)
	})

	t.Run("流式请求过程中向 Gateway 发送 SIGTERM 优雅排空完成交付并退 0", func(t *testing.T) {
		c := startDualProcessCluster(
			t,
			map[string]string{
				config.EnvGatewayRequestTimeout: "10s",
			},
			map[string]string{
				config.EnvWorkerMockDelay: "500ms",
			},
		)

		payload := `{"model":"mock-chat","messages":[{"role":"user","content":"网关停机排空期间继续完成全部流式分片"}],"stream":true}`
		resp, err := doOpenStreamRequest(t, context.Background(), c.httpClient, c.gwAddr, payload)
		if err != nil {
			t.Fatalf("open stream failed: %v", err)
		}
		defer resp.Body.Close()

		reader := bufio.NewReader(resp.Body)
		first, err := readNextSSEEvent(reader)
		if err != nil {
			t.Fatalf("read first event: %v", err)
		}

		c.gwProc.signalTerminate(t)

		events := []string{first}
		for {
			ev, rErr := readNextSSEEvent(reader)
			if errors.Is(rErr, io.EOF) {
				break
			}
			if rErr != nil {
				t.Fatalf("read event during gateway drain: %v", rErr)
			}
			events = append(events, ev)
		}
		if events[len(events)-1] != "[DONE]" {
			t.Fatalf("last event during gateway drain = %q, want [DONE]", events[len(events)-1])
		}
		if err := c.gwProc.waitExit(t, 5*time.Second); err != nil {
			t.Fatalf("gateway exit error during stream drain: %v", err)
		}
		assertPortReusable(t, c.gwAddr)
		waitForActiveRequests(t, c.workerRPC, 0, 3*time.Second)
	})
}
