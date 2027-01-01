package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type runConfig struct {
	GatewayURL        string
	GatewayMetricsURL string
	WorkerMetricsURL  string
	APIKey            string
	Model             string
	PromptBytes       int
	MaxTokens         int
	MaxInflight       int
	RequestTimeout    time.Duration
	SampleInterval    time.Duration
	DurationScale     float64
	LateTolerance     time.Duration
	DrainTimeout      time.Duration
	RecoveryWindow    time.Duration
	OutDir            string
	Pool              string
	Phases            []PhaseSpec
}

func (c runConfig) validate() (runConfig, error) {
	if c.GatewayURL == "" || c.GatewayMetricsURL == "" || c.WorkerMetricsURL == "" {
		return c, fmt.Errorf("gateway URL and both metrics URLs are required")
	}
	if c.APIKey == "" {
		return c, fmt.Errorf("api key is required")
	}
	if c.Model == "" {
		return c, fmt.Errorf("model is required")
	}
	if c.PromptBytes <= 0 || c.MaxTokens <= 0 || c.MaxInflight <= 0 {
		return c, fmt.Errorf("prompt-bytes, max-tokens and max-inflight must be positive")
	}
	if c.RequestTimeout <= 0 || c.SampleInterval <= 0 || c.DrainTimeout <= 0 || c.RecoveryWindow <= 0 {
		return c, fmt.Errorf("timeouts, sample interval, recovery window must be positive")
	}
	if c.LateTolerance < 0 || c.DurationScale <= 0 {
		return c, fmt.Errorf("late tolerance must be non-negative and duration scale positive")
	}
	if c.OutDir == "" {
		return c, fmt.Errorf("out-dir is required")
	}
	if c.Pool == "" {
		c.Pool = "mock-chat"
	}
	if len(c.Phases) == 0 {
		scaled, err := scalePhases(formalPhases, c.DurationScale)
		if err != nil {
			return c, err
		}
		c.Phases = scaled
	}
	return c, nil
}

type samplerOutput struct {
	Samples      []metricsSample
	ErrorSamples int
	Satisfied    bool
	FirstZeroAt  time.Time
	RecoveryAt   time.Time
	FinalSample  metricsSample
	FinalGateway gatewayMetrics
}

type unsentCollector struct {
	mu    sync.Mutex
	items []unsentRecord
}

func (u *unsentCollector) add(index int, phase string, scheduledMs float64, reason string) {
	u.mu.Lock()
	u.items = append(u.items, unsentRecord{Index: index, Phase: phase, ScheduledOffsetMs: scheduledMs, Reason: reason})
	u.mu.Unlock()
}

func (u *unsentCollector) snapshot() []unsentRecord {
	u.mu.Lock()
	defer u.mu.Unlock()
	out := make([]unsentRecord, len(u.items))
	copy(out, u.items)
	return out
}

func fetchURL(client *http.Client, target string) (string, error) {
	req, err := http.NewRequest(http.MethodGet, target, nil)
	if err != nil {
		return "", err
	}
	resp, err := client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return "", err
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("GET %s status %d", target, resp.StatusCode)
	}
	return string(body), nil
}

func fetchGatewayMetrics(client *http.Client, cfg runConfig) (gatewayMetrics, error) {
	text, err := fetchURL(client, cfg.GatewayMetricsURL)
	if err != nil {
		return gatewayMetrics{}, err
	}
	return parseGatewayMetrics(text, cfg.Pool)
}

func fetchWorkerMetrics(client *http.Client, cfg runConfig) (workerMetrics, error) {
	text, err := fetchURL(client, cfg.WorkerMetricsURL)
	if err != nil {
		return workerMetrics{}, err
	}
	return parseWorkerMetrics(text)
}

func scrape(client *http.Client, cfg runConfig) (gatewayMetrics, workerMetrics, time.Duration, error) {
	start := time.Now()
	gw, err := fetchGatewayMetrics(client, cfg)
	if err != nil {
		return gatewayMetrics{}, workerMetrics{}, time.Since(start), err
	}
	wm, err := fetchWorkerMetrics(client, cfg)
	if err != nil {
		return gatewayMetrics{}, workerMetrics{}, time.Since(start), err
	}
	return gw, wm, time.Since(start), nil
}

func relativeMs(t, origin time.Time) float64 {
	return roundMs(float64(t.Sub(origin)) / float64(time.Millisecond))
}

func waitUntil(t time.Time) {
	if d := time.Until(t); d > 0 {
		time.Sleep(d)
	}
}

func buildPayload(cfg runConfig) ([]byte, error) {
	unit := "synthetic-e1-"
	repeats := (cfg.PromptBytes + len(unit) - 1) / len(unit)
	prompt := strings.Repeat(unit, repeats)
	if len(prompt) > cfg.PromptBytes {
		prompt = prompt[:cfg.PromptBytes]
	}
	body := struct {
		Model    string `json:"model"`
		Messages []struct {
			Role    string `json:"role"`
			Content string `json:"content"`
		} `json:"messages"`
		MaxTokens int `json:"max_tokens"`
	}{
		Model:     cfg.Model,
		MaxTokens: cfg.MaxTokens,
	}
	body.Messages = []struct {
		Role    string `json:"role"`
		Content string `json:"content"`
	}{{Role: "user", Content: prompt}}
	return json.Marshal(body)
}

func newRequestClient(cfg runConfig) (*http.Client, *http.Transport) {
	dialer := &net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}
	transport := &http.Transport{
		Proxy:               nil,
		DialContext:         dialer.DialContext,
		MaxIdleConns:        cfg.MaxInflight,
		MaxIdleConnsPerHost: cfg.MaxInflight,
		MaxConnsPerHost:     cfg.MaxInflight,
		IdleConnTimeout:     90 * time.Second,
		DisableCompression:  true,
		ForceAttemptHTTP2:   false,
	}
	client := &http.Client{Transport: transport, Timeout: cfg.RequestTimeout}
	return client, transport
}

func newMetricsClient() (*http.Client, *http.Transport) {
	transport := &http.Transport{
		Proxy:               nil,
		MaxIdleConns:        4,
		MaxIdleConnsPerHost: 4,
		IdleConnTimeout:     90 * time.Second,
		DisableCompression:  true,
		ForceAttemptHTTP2:   false,
	}
	return &http.Client{Transport: transport, Timeout: 2 * time.Second}, transport
}

func executeRequest(client *http.Client, url string, payload []byte, apiKey string, start time.Time, plan PlannedRequest) requestRecord {
	rec := requestRecord{
		Index: plan.Index, OriginPhase: plan.Phase,
		ScheduledOffsetMs: roundMs(float64(plan.At) / float64(time.Millisecond)),
	}
	req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(payload))
	if err != nil {
		rec.Outcome = outcomeTransportError
		rec.CompletedOffsetMs = rec.ActualStartOffsetMs
		return rec
	}
	req.Header.Set("Authorization", "Bearer "+apiKey)
	req.Header.Set("Content-Type", "application/json")
	actualStart := time.Now()
	rec.ActualStartOffsetMs = relativeMs(actualStart, start)
	resp, err := client.Do(req)
	if err != nil {
		completed := time.Now()
		rec.CompletedOffsetMs = relativeMs(completed, start)
		rec.LatencyMs = roundMs(float64(completed.Sub(actualStart)) / float64(time.Millisecond))
		rec.Outcome = classifyError(err)
		return rec
	}
	body, readErr := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	completed := time.Now()
	rec.CompletedOffsetMs = relativeMs(completed, start)
	rec.LatencyMs = roundMs(float64(completed.Sub(actualStart)) / float64(time.Millisecond))
	rec.Status = resp.StatusCode
	if readErr != nil {
		rec.Outcome = classifyError(readErr)
		return rec
	}
	outcome, code, valid := classifyHTTPOutcome(resp.StatusCode, body)
	rec.Outcome = outcome
	rec.ErrorCode = code
	rec.ValidBusiness = valid
	return rec
}

func boundaryFromGateway(label string, offsetMs float64, m gatewayMetrics) boundaryRecord {
	return boundaryRecord{
		Label: label, OffsetMs: offsetMs, At: time.Now().UTC().Format(time.RFC3339Nano),
		Inflight: m.Inflight, QueueDepth: m.QueueDepth, QueueCount: m.QueueCount, QueueSum: m.QueueSum,
		RequestsTotal: m.RequestsTotal, RejectedTotal: m.RejectedTotal, QueueBuckets: m.QueueBuckets,
	}
}

func gatewayFromBoundary(b boundaryRecord) gatewayMetrics {
	return gatewayMetrics{
		Inflight: b.Inflight, QueueDepth: b.QueueDepth, QueueBuckets: b.QueueBuckets,
		QueueCount: b.QueueCount, QueueSum: b.QueueSum, RequestsTotal: b.RequestsTotal, RejectedTotal: b.RejectedTotal,
	}
}

func runSampler(start, scheduleEnd time.Time, cfg runConfig, client *http.Client, allDone *atomic.Bool, out chan<- samplerOutput) {
	samples := make([]metricsSample, 0)
	var zeroSince time.Time
	var firstZeroAt time.Time
	var lastSample metricsSample
	var lastGW gatewayMetrics
	errorSamples := 0
	doSample := func() (metricsSample, gatewayMetrics, time.Time, bool) {
		sampleAt := time.Now()
		gw, wm, dur, err := scrape(client, cfg)
		sample := metricsSample{
			OffsetMs: relativeMs(sampleAt, start), FetchDurationMs: roundMs(float64(dur) / float64(time.Millisecond)),
		}
		ok := err == nil
		if err != nil {
			sample.Error = err.Error()
			errorSamples++
		} else {
			sample.GatewayInflight = gw.Inflight
			sample.GatewayQueueDepth = gw.QueueDepth
			sample.WorkerActiveRequests = wm.ActiveRequests
			sample.WorkerMockActive = wm.MockActiveRequests
			lastGW = gw
		}
		lastSample = sample
		samples = append(samples, sample)
		return sample, gw, sampleAt, ok
	}

	sample, _, sampleAt, ok := doSample()
	if ok && !sampleAt.Before(scheduleEnd) && allDone.Load() && sample.GatewayInflight == 0 && sample.GatewayQueueDepth == 0 && sample.WorkerActiveRequests == 0 {
		zeroSince = sampleAt
		firstZeroAt = sampleAt
	}
	ticker := time.NewTicker(cfg.SampleInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			sample, _, sampleAt, ok := doSample()
			if ok && !sampleAt.Before(scheduleEnd) && allDone.Load() &&
				sample.GatewayInflight == 0 && sample.GatewayQueueDepth == 0 && sample.WorkerActiveRequests == 0 {
				if zeroSince.IsZero() {
					zeroSince = sampleAt
					firstZeroAt = sampleAt
				}
				if sampleAt.Sub(zeroSince) >= cfg.RecoveryWindow {
					out <- samplerOutput{
						Samples: samples, ErrorSamples: errorSamples, Satisfied: true,
						FirstZeroAt: firstZeroAt, RecoveryAt: sampleAt, FinalSample: sample, FinalGateway: lastGW,
					}
					return
				}
			} else {
				zeroSince = time.Time{}
				firstZeroAt = time.Time{}
			}
			if time.Now().After(scheduleEnd.Add(cfg.DrainTimeout)) {
				out <- samplerOutput{
					Samples: samples, ErrorSamples: errorSamples, Satisfied: false,
					FinalSample: lastSample, FinalGateway: lastGW,
				}
				return
			}
		}
	}
}

func runBoundaries(start time.Time, windows []PhaseWindow, cfg runConfig, client *http.Client, eventWriter io.Writer, baseline boundaryRecord, done chan<- []boundaryRecord) {
	out := []boundaryRecord{baseline}
	for i, w := range windows {
		waitUntil(start.Add(w.End))
		offsetMs := relativeMs(time.Now(), start)
		label := w.Name + "_end"
		gw, err := fetchGatewayMetrics(client, cfg)
		rec := boundaryRecord{Label: label, OffsetMs: offsetMs, At: time.Now().UTC().Format(time.RFC3339Nano)}
		if err != nil {
			rec.Error = err.Error()
		} else {
			rec = boundaryFromGateway(label, offsetMs, gw)
		}
		out = append(out, rec)
		now := time.Now().UTC().Format(time.RFC3339Nano)
		fmt.Fprintf(eventWriter, "EVENT PHASE_END %s %s\n", w.Name, now)
		if i+1 < len(windows) {
			fmt.Fprintf(eventWriter, "EVENT PHASE_START %s %s\n", windows[i+1].Name, now)
		}
	}
	fmt.Fprintf(eventWriter, "EVENT SCHEDULE_END %s\n", time.Now().UTC().Format(time.RFC3339Nano))
	done <- out
}

type outputReservation struct {
	files map[string]*os.File
}

var e1LoadOutputFiles = [...]string{"requests.jsonl", "unsent.jsonl", "samples.jsonl", "summary.json"}

// reserveOutputFiles 在发出实际负载前一次性认领本次运行的全部输出文件。
// 先检查全部目标再进行 O_CREATE|O_EXCL 创建，避免只靠预检查导致并发覆盖，
// 也避免在发现后续文件冲突前先留下前面创建的空文件；失败时只清理本次创建的文件。
func reserveOutputFiles(outDir string, names []string) (*outputReservation, error) {
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return nil, err
	}
	for _, name := range names {
		path := filepath.Join(outDir, name)
		if _, err := os.Lstat(path); err == nil {
			return nil, fmt.Errorf("refusing to overwrite existing %s", path)
		} else if !errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("stat %s: %w", path, err)
		}
	}
	reservation := &outputReservation{files: make(map[string]*os.File, len(names))}
	created := make([]string, 0, len(names))
	for _, name := range names {
		path := filepath.Join(outDir, name)
		f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
		if err != nil {
			for _, openFile := range reservation.files {
				_ = openFile.Close()
			}
			for _, createdPath := range created {
				_ = os.Remove(createdPath)
			}
			return nil, fmt.Errorf("create %s exclusively: %w", path, err)
		}
		reservation.files[name] = f
		created = append(created, path)
	}
	return reservation, nil
}

func (r *outputReservation) file(name string) *os.File {
	return r.files[name]
}

func (r *outputReservation) close() error {
	var firstErr error
	for _, f := range r.files {
		if err := f.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func writeOutputBytes(f *os.File, data []byte) error {
	n, err := f.Write(data)
	if err != nil {
		return err
	}
	if n != len(data) {
		return io.ErrShortWrite
	}
	return nil
}

func executeRun(cfg runConfig, eventWriter io.Writer) error {
	if eventWriter == nil {
		eventWriter = io.Discard
	}
	var err error
	if cfg, err = cfg.validate(); err != nil {
		return err
	}
	plans, windows, totalDuration, err := buildSchedule(cfg.Phases)
	if err != nil {
		return err
	}
	payload, err := buildPayload(cfg)
	if err != nil {
		return err
	}
	requestURL := strings.TrimRight(cfg.GatewayURL, "/") + "/v1/chat/completions"
	client, transport := newRequestClient(cfg)
	defer transport.CloseIdleConnections()
	metricsClient, metricsTransport := newMetricsClient()
	defer metricsTransport.CloseIdleConnections()

	// 初始基线必须在正式调度起点前取得，且只用于阶段增量；就绪探测由外部在启动流程中完成。
	baselineGM, err := fetchGatewayMetrics(metricsClient, cfg)
	if err != nil {
		return fmt.Errorf("initial gateway metrics scrape: %w", err)
	}
	baseline := boundaryFromGateway("baseline", 0, baselineGM)
	reservation, err := reserveOutputFiles(cfg.OutDir, e1LoadOutputFiles[:])
	if err != nil {
		return err
	}

	start := time.Now()
	fmt.Fprintf(eventWriter, "EVENT PHASE_START %s %s\n", windows[0].Name, start.UTC().Format(time.RFC3339Nano))
	scheduleEnd := start.Add(totalDuration)

	var allDone atomic.Bool
	samplerDone := make(chan samplerOutput, 1)
	go runSampler(start, scheduleEnd, cfg, metricsClient, &allDone, samplerDone)
	boundaryDone := make(chan []boundaryRecord, 1)
	go runBoundaries(start, windows, cfg, metricsClient, eventWriter, baseline, boundaryDone)

	slots := make(chan struct{}, cfg.MaxInflight)
	unsent := &unsentCollector{}
	var recordsMu sync.Mutex
	records := make([]requestRecord, 0, len(plans))
	var wg sync.WaitGroup

	for _, plan := range plans {
		scheduled := start.Add(plan.At)
		waitUntil(scheduled)
		if late := time.Since(scheduled); late > cfg.LateTolerance {
			unsent.add(plan.Index, plan.Phase, roundMs(float64(plan.At)/float64(time.Millisecond)), "missed")
			continue
		}
		select {
		case slots <- struct{}{}:
		default:
			unsent.add(plan.Index, plan.Phase, roundMs(float64(plan.At)/float64(time.Millisecond)), "dropped")
			continue
		}
		wg.Add(1)
		go func(p PlannedRequest) {
			defer wg.Done()
			defer func() { <-slots }()
			rec := executeRequest(client, requestURL, payload, cfg.APIKey, start, p)
			recordsMu.Lock()
			records = append(records, rec)
			recordsMu.Unlock()
		}(plan)
	}
	wgDone := make(chan struct{})
	var wgDoneAt time.Time
	go func() {
		wg.Wait()
		wgDoneAt = time.Now()
		allDone.Store(true)
		close(wgDone)
	}()

	waitUntil(scheduleEnd)
	sampler := <-samplerDone
	<-wgDone
	boundaries := <-boundaryDone

	// 汇总与守恒核对。
	recordsMu.Lock()
	copiedRecords := append([]requestRecord(nil), records...)
	recordsMu.Unlock()
	sort.Slice(copiedRecords, func(i, j int) bool { return copiedRecords[i].Index < copiedRecords[j].Index })
	unsentItems := unsent.snapshot()
	sort.Slice(unsentItems, func(i, j int) bool { return unsentItems[i].Index < unsentItems[j].Index })
	assignCompletionPhases(copiedRecords, windows)

	anomalies := make([]string, 0)
	for _, b := range boundaries {
		if b.Error != "" {
			anomalies = append(anomalies, fmt.Sprintf("boundary %s scrape error: %s", b.Label, b.Error))
		}
	}
	queueByPhase := map[string]queueWaitSummary{}
	for i, w := range windows {
		if i+1 >= len(boundaries) {
			break
		}
		if boundaries[i].Error != "" || boundaries[i+1].Error != "" {
			queueByPhase[w.Name] = queueWaitSummary{}
			continue
		}
		q, qAnomalies := queueWaitDelta(gatewayFromBoundary(boundaries[i]), gatewayFromBoundary(boundaries[i+1]))
		queueByPhase[w.Name] = q
		for _, a := range qAnomalies {
			anomalies = append(anomalies, fmt.Sprintf("phase %s: %s", w.Name, a))
		}
	}
	phases := summarizePhases(windows, copiedRecords, unsentItems, sampler.Samples, queueByPhase)
	overallCounts, overallStatus, overallCodes, overallLatency := summarizeOutcomes(copiedRecords)
	latenessValues := make([]float64, 0, len(copiedRecords))
	for _, rec := range copiedRecords {
		latenessValues = append(latenessValues, roundMs(rec.ActualStartOffsetMs-rec.ScheduledOffsetMs))
	}
	overall := overallSummary{
		Planned: len(plans), Sent: len(copiedRecords), Missed: 0, Dropped: 0,
		Outcomes: overallCounts, OutcomeRates: outcomeRates(overallCounts, len(copiedRecords)),
		HTTPStatusCounts: overallStatus, ErrorCodeCounts: overallCodes, LatencyByOutcome: overallLatency,
		StartLatenessMs: summarizeTimings(latenessValues),
	}
	for _, p := range phases {
		overall.Missed += p.Missed
		overall.Dropped += p.Dropped
		if p.Planned != p.Sent+p.Missed+p.Dropped {
			anomalies = append(anomalies, fmt.Sprintf("phase %s planned %d != sent %d + missed %d + dropped %d", p.Name, p.Planned, p.Sent, p.Missed, p.Dropped))
		}
	}
	if overall.Planned != overall.Sent+overall.Missed+overall.Dropped {
		anomalies = append(anomalies, fmt.Sprintf("overall planned %d != sent %d + missed %d + dropped %d", overall.Planned, overall.Sent, overall.Missed, overall.Dropped))
	}
	if sampler.ErrorSamples > 0 {
		anomalies = append(anomalies, fmt.Sprintf("metrics sampling errors: %d", sampler.ErrorSamples))
	}

	// 采样统计与观测开销。
	offsets := make([]float64, 0, len(sampler.Samples))
	fetchDurations := make([]float64, 0, len(sampler.Samples))
	for _, s := range sampler.Samples {
		offsets = append(offsets, s.OffsetMs)
		fetchDurations = append(fetchDurations, s.FetchDurationMs)
	}
	intervals := make([]float64, 0, len(offsets))
	for i := 1; i < len(offsets); i++ {
		intervals = append(intervals, roundMs(offsets[i]-offsets[i-1]))
	}
	overheadPct := 0.0
	if len(offsets) >= 2 && offsets[len(offsets)-1] > offsets[0] {
		var sumFetch float64
		for _, d := range fetchDurations {
			sumFetch += d
		}
		overheadPct = roundMs(sumFetch / (offsets[len(offsets)-1] - offsets[0]) * 100)
	}
	sampling := samplingSummary{
		TargetIntervalMs: roundMs(float64(cfg.SampleInterval) / float64(time.Millisecond)),
		SampleCount:      len(sampler.Samples), ErrorSamples: sampler.ErrorSamples,
		ActualIntervalMs: summarizeTimings(intervals), FetchDurationMs: summarizeTimings(fetchDurations),
		EstimatedOverheadPct: overheadPct,
	}

	scheduleEndOffsetMs := roundMs(float64(totalDuration) / float64(time.Millisecond))
	drain := drainResult{
		ScheduleEndOffsetMs: scheduleEndOffsetMs, AllRequestsCompleted: true,
		AllRequestsCompletedOffsetMs: samplerPointer(relativeMs(wgDoneAt, start)),
		RecoveryWindowMs:             roundMs(float64(cfg.RecoveryWindow) / float64(time.Millisecond)),
		FinalMetrics: metricsValues{
			GatewayInflight: sampler.FinalSample.GatewayInflight, GatewayQueueDepth: sampler.FinalSample.GatewayQueueDepth,
			WorkerActiveRequests: sampler.FinalSample.WorkerActiveRequests, WorkerMockActive: sampler.FinalSample.WorkerMockActive,
		},
		FinalMetricsZero: sampler.FinalSample.Error == "" && sampler.FinalSample.GatewayInflight == 0 && sampler.FinalSample.GatewayQueueDepth == 0 && sampler.FinalSample.WorkerActiveRequests == 0,
	}
	if sampler.Satisfied {
		drain.DrainCompleted = true
		drain.DrainCompletedOffsetMs = samplerPointer(relativeMs(sampler.FirstZeroAt, start))
		dt := roundMs((sampler.FirstZeroAt.Sub(scheduleEnd).Seconds()))
		if dt < 0 {
			dt = 0
		}
		drain.DrainTimeSeconds = &dt
		drain.RecoverySatisfied = true
		drain.RecoveryOffsetMs = samplerPointer(relativeMs(sampler.RecoveryAt, start))
		rt := roundMs(sampler.RecoveryAt.Sub(scheduleEnd).Seconds())
		if rt < 0 {
			rt = 0
		}
		drain.RecoveryTimeSeconds = &rt
	} else {
		anomalies = append(anomalies, "recovery stable window not satisfied before drain timeout")
	}
	recoveryEndOffset := totalDuration
	if sampler.Satisfied {
		recoveryEndOffset = sampler.RecoveryAt.Sub(start)
	} else {
		recoveryEndOffset = scheduleEnd.Add(cfg.DrainTimeout).Sub(start)
	}
	completionWindows := summarizeCompletionWindows(windows, copiedRecords, totalDuration, recoveryEndOffset)

	requestsDelta := sampler.FinalGateway.RequestsTotal - baselineGM.RequestsTotal
	rejectedDelta := sampler.FinalGateway.RejectedTotal - baselineGM.RejectedTotal
	rejectedResponses := overallCounts[outcomeHTTP429] + overallCounts[outcomeHTTP503]
	conservation := conservationSummary{
		RequestsTotalDelta: requestsDelta, RejectedTotalDelta: rejectedDelta,
		CompletedResponses: len(copiedRecords), RejectedResponses: rejectedResponses,
		RequestsTotalMatch: absFloat(requestsDelta-float64(len(copiedRecords))) <= 0.5,
		RejectedTotalMatch: absFloat(rejectedDelta-float64(rejectedResponses)) <= 0.5,
	}
	if !conservation.RequestsTotalMatch {
		anomalies = append(anomalies, fmt.Sprintf("gateway requests_total delta %v != completed responses %d", requestsDelta, len(copiedRecords)))
	}
	if !conservation.RejectedTotalMatch {
		anomalies = append(anomalies, fmt.Sprintf("gateway rejected_total delta %v != 429+503 responses %d", rejectedDelta, rejectedResponses))
	}

	requestsPath := filepath.Join(cfg.OutDir, "requests.jsonl")
	unsentPath := filepath.Join(cfg.OutDir, "unsent.jsonl")
	samplesPath := filepath.Join(cfg.OutDir, "samples.jsonl")
	summaryPath := filepath.Join(cfg.OutDir, "summary.json")
	if err := writeJSONLFile(reservation.file("requests.jsonl"), copiedRecords); err != nil {
		_ = reservation.close()
		return fmt.Errorf("write %s: %w", requestsPath, err)
	}
	if err := writeJSONLFile(reservation.file("unsent.jsonl"), unsentItems); err != nil {
		_ = reservation.close()
		return fmt.Errorf("write %s: %w", unsentPath, err)
	}
	if err := writeJSONLFile(reservation.file("samples.jsonl"), sampler.Samples); err != nil {
		_ = reservation.close()
		return fmt.Errorf("write %s: %w", samplesPath, err)
	}
	phaseConfigs := make([]map[string]any, 0, len(cfg.Phases))
	for _, p := range cfg.Phases {
		phaseConfigs = append(phaseConfigs, map[string]any{"name": p.Name, "rps": p.RPS, "duration_ms": roundMs(float64(p.Duration) / float64(time.Millisecond))})
	}
	configSummary := map[string]any{
		"gateway_url": cfg.GatewayURL, "gateway_metrics_url": cfg.GatewayMetricsURL, "worker_metrics_url": cfg.WorkerMetricsURL,
		"model": cfg.Model, "prompt_bytes": cfg.PromptBytes, "max_tokens": cfg.MaxTokens,
		"phases": phaseConfigs, "duration_scale": cfg.DurationScale, "planned_total": len(plans),
		"schedule_duration_ms": roundMs(float64(totalDuration) / float64(time.Millisecond)),
		"max_inflight":         cfg.MaxInflight, "request_timeout_ms": roundMs(float64(cfg.RequestTimeout) / float64(time.Millisecond)),
		"sample_interval_ms":         roundMs(float64(cfg.SampleInterval) / float64(time.Millisecond)),
		"schedule_late_tolerance_ms": roundMs(float64(cfg.LateTolerance) / float64(time.Millisecond)),
		"drain_timeout_ms":           roundMs(float64(cfg.DrainTimeout) / float64(time.Millisecond)),
		"recovery_stable_window_ms":  roundMs(float64(cfg.RecoveryWindow) / float64(time.Millisecond)),
		"started_at":                 start.UTC().Format(time.RFC3339Nano), "finished_at": time.Now().UTC().Format(time.RFC3339Nano),
	}
	summary := runSummary{
		Config: configSummary, Phases: phases, CompletionWindows: completionWindows, Overall: overall,
		Drain: drain, Sampling: sampling, Boundaries: boundaries, Conservation: conservation, Anomalies: anomalies,
		Files: map[string]string{"directory": cfg.OutDir, "summary": summaryPath, "requests": requestsPath, "unsent": unsentPath, "samples": samplesPath},
	}
	data, err := json.MarshalIndent(summary, "", "  ")
	if err != nil {
		_ = reservation.close()
		return err
	}
	if err := writeOutputBytes(reservation.file("summary.json"), append(data, '\n')); err != nil {
		_ = reservation.close()
		return fmt.Errorf("write %s: %w", summaryPath, err)
	}
	if err := reservation.close(); err != nil {
		return fmt.Errorf("close output files: %w", err)
	}
	fmt.Fprintf(eventWriter, "EVENT RECOVERY_SATISFIED %t %s\n", sampler.Satisfied, time.Now().UTC().Format(time.RFC3339Nano))
	fmt.Println(summaryPath)
	return nil
}

func samplerPointer(v float64) *float64 { return &v }

func absFloat(v float64) float64 {
	if v < 0 {
		return -v
	}
	return v
}

func writeJSONLFile[T any](f *os.File, items []T) error {
	enc := json.NewEncoder(f)
	for _, item := range items {
		if err := enc.Encode(item); err != nil {
			return err
		}
	}
	return nil
}
