package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// 离线补充分析判据（在计算前固定；不因结果调整）。
const (
	overloadRecoveryWindowMs        = 1000.0
	overloadRecoveryStepMs          = 50.0
	overloadRecoveryMinSentRequests = 95
	overloadRecoveryMinSuccessRate  = 0.99
	overloadRecoveryMaxSuccessP95Ms = 50.0
	overloadRecoveryMinValidSamples = 18
	overloadRecoveryMaxSampleGapMs  = 150.0
	overloadRecoveryMaxEdgeGapMs    = 100.0
	idleStableWindowMs              = 1000.0
)

type analysisCriteria struct {
	WindowMs        float64 `json:"window_ms"`
	StepMs          float64 `json:"step_ms"`
	MinSentRequests int     `json:"min_sent_requests"`
	MinSuccessRate  float64 `json:"min_success_rate"`
	MaxSuccessP95Ms float64 `json:"max_success_p95_ms"`
	MinValidSamples int     `json:"min_valid_samples"`
	MaxSampleGapMs  float64 `json:"max_sample_gap_ms"`
	MaxEdgeGapMs    float64 `json:"max_edge_gap_ms"`
}

type overloadWindowStats struct {
	StartOffsetMs     float64  `json:"window_start_offset_ms"`
	EndOffsetMs       float64  `json:"window_end_offset_ms"`
	AllSamples        int      `json:"all_samples"`
	ValidSamples      int      `json:"valid_samples"`
	ErrorSamples      int      `json:"error_samples"`
	MaxSampleGapMs    float64  `json:"max_sample_gap_ms"`
	FirstSampleGapMs  float64  `json:"first_sample_gap_ms"`
	LastSampleGapMs   float64  `json:"last_sample_gap_ms"`
	QueueDepthAllZero bool     `json:"gateway_queue_depth_all_zero"`
	SentRequests      int      `json:"sent_requests"`
	SuccessRequests   int      `json:"success_requests"`
	SuccessRate       float64  `json:"success_rate"`
	SuccessP95Ms      *float64 `json:"success_p95_ms"`
	Satisfied         bool     `json:"satisfied"`
	Failures          []string `json:"failures,omitempty"`
}

type analysisResult struct {
	SourceDir                           string               `json:"source_dir"`
	ScheduleEndOffsetMs                 float64              `json:"schedule_end_offset_ms"`
	RecoveryPhaseStartOffsetMs          float64              `json:"recovery_phase_start_offset_ms"`
	DrainTimeSeconds                    *float64             `json:"drain_time_seconds"`
	SummaryOriginalRecoveryTimeSeconds  *float64             `json:"summary_original_recovery_time_seconds"`
	IdleStableTimeSeconds               *float64             `json:"idle_stable_time_seconds"`
	IdleStableWindowStartOffsetMs       *float64             `json:"idle_stable_window_start_offset_ms"`
	IdleStableConfirmOffsetMs           *float64             `json:"idle_stable_confirm_offset_ms"`
	OverloadRecoveryTimeSeconds         *float64             `json:"overload_recovery_time_seconds"`
	OverloadRecoveryWindowStartOffsetMs *float64             `json:"overload_recovery_window_start_offset_ms"`
	OverloadRecoveryConfirmOffsetMs     *float64             `json:"overload_recovery_confirm_offset_ms"`
	OverloadRecoverySatisfied           bool                 `json:"overload_recovery_satisfied"`
	OverloadRecoveryWindowsEvaluated    int                  `json:"overload_recovery_windows_evaluated"`
	OverloadRecoveryWindow              *overloadWindowStats `json:"overload_recovery_window,omitempty"`
	Criteria                            analysisCriteria     `json:"criteria"`
	Anomalies                           []string             `json:"anomalies"`
}

func readJSONL[T any](path string) ([]T, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	dec := json.NewDecoder(bufio.NewReader(f))
	var out []T
	for {
		var v T
		if err := dec.Decode(&v); err != nil {
			if err == io.EOF {
				break
			}
			return nil, fmt.Errorf("decode %s: %w", path, err)
		}
		out = append(out, v)
	}
	return out, nil
}

func recoveryPhaseStartMs(config map[string]any) (float64, error) {
	rawPhases, ok := config["phases"].([]any)
	if !ok || len(rawPhases) == 0 {
		return 0, fmt.Errorf("summary config missing phases")
	}
	var elapsed float64
	for _, raw := range rawPhases {
		p, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		name, _ := p["name"].(string)
		if name == "recovery" {
			return elapsed, nil
		}
		dur, ok := p["duration_ms"].(float64)
		if !ok {
			return 0, fmt.Errorf("phase %q missing duration_ms", name)
		}
		elapsed += dur
	}
	return 0, fmt.Errorf("summary config missing recovery phase")
}

func sortedSamples(samples []metricsSample) []metricsSample {
	out := append([]metricsSample(nil), samples...)
	sort.Slice(out, func(i, j int) bool { return out[i].OffsetMs < out[j].OffsetMs })
	return out
}

func maxCompletedOffsetMs(requests []requestRecord) float64 {
	max := 0.0
	for _, r := range requests {
		if r.CompletedOffsetMs > max {
			max = r.CompletedOffsetMs
		}
	}
	return max
}

// evaluateOverloadWindow 评估一个 [start, start+1000ms) 窗口是否满足固定判据。
func evaluateOverloadWindow(start float64, samples []metricsSample, requests []requestRecord) overloadWindowStats {
	end := start + overloadRecoveryWindowMs
	stats := overloadWindowStats{
		StartOffsetMs: start, EndOffsetMs: end, QueueDepthAllZero: true,
	}
	var windowSamples []metricsSample
	for _, s := range samples {
		if s.OffsetMs >= start && s.OffsetMs < end {
			windowSamples = append(windowSamples, s)
		}
	}
	stats.AllSamples = len(windowSamples)
	validOffsets := make([]float64, 0, len(windowSamples))
	for _, s := range windowSamples {
		if s.Error != "" {
			stats.ErrorSamples++
			continue
		}
		stats.ValidSamples++
		validOffsets = append(validOffsets, s.OffsetMs)
		if s.GatewayQueueDepth != 0 {
			stats.QueueDepthAllZero = false
		}
	}
	if stats.ErrorSamples > 0 {
		stats.Failures = append(stats.Failures, "error_samples_present")
	}
	if stats.ValidSamples < overloadRecoveryMinValidSamples {
		stats.Failures = append(stats.Failures, "insufficient_valid_samples")
	}
	if len(validOffsets) > 0 {
		sort.Float64s(validOffsets)
		stats.FirstSampleGapMs = roundMs(validOffsets[0] - start)
		stats.LastSampleGapMs = roundMs(end - validOffsets[len(validOffsets)-1])
		if stats.FirstSampleGapMs > overloadRecoveryMaxEdgeGapMs {
			stats.Failures = append(stats.Failures, "first_sample_gap_too_large")
		}
		if stats.LastSampleGapMs > overloadRecoveryMaxEdgeGapMs {
			stats.Failures = append(stats.Failures, "last_sample_gap_too_large")
		}
		for i := 1; i < len(validOffsets); i++ {
			gap := validOffsets[i] - validOffsets[i-1]
			if gap > stats.MaxSampleGapMs {
				stats.MaxSampleGapMs = roundMs(gap)
			}
		}
		if stats.MaxSampleGapMs > overloadRecoveryMaxSampleGapMs {
			stats.Failures = append(stats.Failures, "sample_gap_too_large")
		}
	} else {
		stats.Failures = append(stats.Failures, "no_valid_samples")
	}
	if !stats.QueueDepthAllZero {
		stats.Failures = append(stats.Failures, "queue_depth_nonzero")
	}

	var successLatencies []float64
	for _, r := range requests {
		if r.ActualStartOffsetMs < start || r.ActualStartOffsetMs >= end {
			continue
		}
		stats.SentRequests++
		if r.Outcome == outcomeSuccess {
			stats.SuccessRequests++
			successLatencies = append(successLatencies, r.LatencyMs)
		}
	}
	if stats.SentRequests > 0 {
		stats.SuccessRate = float64(stats.SuccessRequests) / float64(stats.SentRequests)
	} else {
		stats.SuccessRate = 0
	}
	if stats.SentRequests < overloadRecoveryMinSentRequests {
		stats.Failures = append(stats.Failures, "insufficient_sent_requests")
	}
	if stats.SuccessRate+1e-12 < overloadRecoveryMinSuccessRate {
		stats.Failures = append(stats.Failures, "success_rate_below_threshold")
	}
	if len(successLatencies) > 0 {
		lat := summarizeLatencies(successLatencies)
		stats.SuccessP95Ms = lat.P95Ms
		if lat.P95Ms == nil || *lat.P95Ms > overloadRecoveryMaxSuccessP95Ms+1e-9 {
			stats.Failures = append(stats.Failures, "success_p95_above_threshold")
		}
	} else {
		stats.Failures = append(stats.Failures, "no_success_requests")
	}
	stats.Satisfied = len(stats.Failures) == 0
	return stats
}

// findOverloadRecovery 从 recoveryStartMs 起按 50ms 步长滑动 1s 窗口，返回首个满足窗口。
func findOverloadRecovery(recoveryStartMs, maxDataOffsetMs float64, samples []metricsSample, requests []requestRecord) (start, confirm *float64, evaluated int, stats *overloadWindowStats) {
	if maxDataOffsetMs < recoveryStartMs+overloadRecoveryWindowMs {
		return nil, nil, 0, nil
	}
	for s := recoveryStartMs; s+overloadRecoveryWindowMs <= maxDataOffsetMs; s += overloadRecoveryStepMs {
		evaluated++
		w := evaluateOverloadWindow(s, samples, requests)
		if w.Satisfied {
			startVal := s
			confirmVal := s + overloadRecoveryWindowMs
			return &startVal, &confirmVal, evaluated, &w
		}
	}
	return nil, nil, evaluated, nil
}

// findIdleStable 从停止发压且所有客户端请求完成之后寻找连续 1s 全零指标稳定窗口。
func findIdleStable(scheduleEndMs float64, requests []requestRecord, samples []metricsSample) (windowStart, confirm *float64) {
	allDoneMs := maxCompletedOffsetMs(requests)
	startFrom := scheduleEndMs
	if allDoneMs > startFrom {
		startFrom = allDoneMs
	}
	sorted := sortedSamples(samples)
	zeroStart := -1.0
	count := 0
	lastOffset := 0.0
	for _, s := range sorted {
		if s.OffsetMs < startFrom {
			continue
		}
		validZero := s.Error == "" && s.GatewayInflight == 0 && s.GatewayQueueDepth == 0 && s.WorkerActiveRequests == 0
		if !validZero {
			zeroStart = -1
			count = 0
			continue
		}
		if zeroStart < 0 {
			zeroStart = s.OffsetMs
			count = 1
		} else {
			if s.OffsetMs-lastOffset > overloadRecoveryMaxSampleGapMs {
				zeroStart = s.OffsetMs
				count = 1
			} else {
				count++
			}
		}
		lastOffset = s.OffsetMs
		if s.OffsetMs-zeroStart >= idleStableWindowMs && count >= overloadRecoveryMinValidSamples {
			ws := zeroStart
			cf := s.OffsetMs
			return &ws, &cf
		}
	}
	return nil, nil
}

func analyzeRunDir(dir string) (analysisResult, error) {
	summaryBytes, err := os.ReadFile(filepath.Join(dir, "summary.json"))
	if err != nil {
		return analysisResult{}, err
	}
	var summary runSummary
	if err := json.Unmarshal(summaryBytes, &summary); err != nil {
		return analysisResult{}, fmt.Errorf("decode summary.json: %w", err)
	}
	requests, err := readJSONL[requestRecord](filepath.Join(dir, "requests.jsonl"))
	if err != nil {
		return analysisResult{}, err
	}
	samples, err := readJSONL[metricsSample](filepath.Join(dir, "samples.jsonl"))
	if err != nil {
		return analysisResult{}, err
	}
	samples = sortedSamples(samples)
	recoveryStart, err := recoveryPhaseStartMs(summary.Config)
	if err != nil {
		return analysisResult{}, err
	}
	scheduleEnd := summary.Drain.ScheduleEndOffsetMs
	if scheduleEnd == 0 {
		if v, ok := summary.Config["schedule_duration_ms"].(float64); ok {
			scheduleEnd = v
		}
	}
	maxData := scheduleEnd
	for _, s := range samples {
		if s.OffsetMs > maxData {
			maxData = s.OffsetMs
		}
	}
	if done := maxCompletedOffsetMs(requests); done > maxData {
		maxData = done
	}
	result := analysisResult{
		SourceDir:           strings.TrimSpace(dir),
		ScheduleEndOffsetMs: scheduleEnd, RecoveryPhaseStartOffsetMs: recoveryStart,
		DrainTimeSeconds:                   summary.Drain.DrainTimeSeconds,
		SummaryOriginalRecoveryTimeSeconds: summary.Drain.RecoveryTimeSeconds,
		Criteria: analysisCriteria{
			WindowMs: overloadRecoveryWindowMs, StepMs: overloadRecoveryStepMs,
			MinSentRequests: overloadRecoveryMinSentRequests, MinSuccessRate: overloadRecoveryMinSuccessRate,
			MaxSuccessP95Ms: overloadRecoveryMaxSuccessP95Ms, MinValidSamples: overloadRecoveryMinValidSamples,
			MaxSampleGapMs: overloadRecoveryMaxSampleGapMs, MaxEdgeGapMs: overloadRecoveryMaxEdgeGapMs,
		},
		Anomalies: make([]string, 0),
	}
	idleStart, idleConfirm := findIdleStable(scheduleEnd, requests, samples)
	if idleStart != nil && idleConfirm != nil {
		v := roundMs((*idleConfirm - scheduleEnd) / 1000)
		ws := roundMs(*idleStart)
		cf := roundMs(*idleConfirm)
		result.IdleStableTimeSeconds = &v
		result.IdleStableWindowStartOffsetMs = &ws
		result.IdleStableConfirmOffsetMs = &cf
	} else {
		result.Anomalies = append(result.Anomalies, "idle stable window not found")
	}
	start, confirm, evaluated, stats := findOverloadRecovery(recoveryStart, maxData, samples, requests)
	result.OverloadRecoveryWindowsEvaluated = evaluated
	if start != nil && confirm != nil {
		v := roundMs((*confirm - recoveryStart) / 1000)
		result.OverloadRecoveryTimeSeconds = &v
		vs := roundMs(*start)
		vc := roundMs(*confirm)
		result.OverloadRecoveryWindowStartOffsetMs = &vs
		result.OverloadRecoveryConfirmOffsetMs = &vc
		result.OverloadRecoverySatisfied = true
		result.OverloadRecoveryWindow = stats
	}
	return result, nil
}

func runOfflineAnalysis(analyzeDir, outDir string) (string, error) {
	if outDir == "" {
		return "", fmt.Errorf("-out-dir is required with -analyze-dir")
	}
	path := filepath.Join(outDir, "analysis.json")
	if _, err := os.Lstat(path); err == nil {
		return "", fmt.Errorf("refusing to overwrite existing %s", path)
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", fmt.Errorf("stat %s: %w", path, err)
	}
	result, err := analyzeRunDir(analyzeDir)
	if err != nil {
		return "", err
	}
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return "", err
	}
	data, err := json.MarshalIndent(result, "", "  ")
	if err != nil {
		return "", err
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return "", fmt.Errorf("create %s exclusively: %w", path, err)
	}
	if err := writeOutputBytes(f, append(data, '\n')); err != nil {
		_ = f.Close()
		return "", fmt.Errorf("write %s: %w", path, err)
	}
	if err := f.Close(); err != nil {
		return "", fmt.Errorf("close %s: %w", path, err)
	}
	return path, nil
}
