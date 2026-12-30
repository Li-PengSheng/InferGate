package main

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"net"
	"sort"
	"time"
)

const (
	outcomeSuccess         = "success"
	outcomeHTTP429         = "http_429"
	outcomeHTTP503         = "http_503"
	outcomeHTTP504         = "http_504"
	outcomeHTTP4xxOther    = "http_4xx_other"
	outcomeHTTP5xxOther    = "http_5xx_other"
	outcomeHTTPOther       = "http_other"
	outcomeClientTimeout   = "client_timeout"
	outcomeTransportError  = "transport_error"
	outcomeInvalidResponse = "invalid_response"
)

var outcomeOrder = []string{
	outcomeSuccess,
	outcomeHTTP429,
	outcomeHTTP503,
	outcomeHTTP504,
	outcomeHTTP4xxOther,
	outcomeHTTP5xxOther,
	outcomeHTTPOther,
	outcomeClientTimeout,
	outcomeTransportError,
	outcomeInvalidResponse,
}

type requestRecord struct {
	Index               int     `json:"index"`
	OriginPhase         string  `json:"origin_phase"`
	CompletionPhase     string  `json:"completion_phase"`
	ScheduledOffsetMs   float64 `json:"scheduled_offset_ms"`
	ActualStartOffsetMs float64 `json:"actual_start_offset_ms"`
	CompletedOffsetMs   float64 `json:"completed_offset_ms"`
	LatencyMs           float64 `json:"latency_ms"`
	Status              int     `json:"status"`
	ErrorCode           string  `json:"error_code,omitempty"`
	Outcome             string  `json:"outcome"`
	ValidBusiness       bool    `json:"valid_business"`
}

type unsentRecord struct {
	Index             int     `json:"index"`
	Phase             string  `json:"phase"`
	ScheduledOffsetMs float64 `json:"scheduled_offset_ms"`
	Reason            string  `json:"reason"`
}

type latencyStats struct {
	Count int      `json:"count"`
	P50Ms *float64 `json:"p50_ms"`
	P95Ms *float64 `json:"p95_ms"`
	P99Ms *float64 `json:"p99_ms"`
}

type timingStats struct {
	Count  int      `json:"count"`
	MinMs  *float64 `json:"min_ms"`
	MeanMs *float64 `json:"mean_ms"`
	P50Ms  *float64 `json:"p50_ms"`
	P95Ms  *float64 `json:"p95_ms"`
	MaxMs  *float64 `json:"max_ms"`
}

type phasePeaks struct {
	Samples              int      `json:"samples"`
	GatewayInflightMax   *float64 `json:"gateway_inflight_max"`
	GatewayQueueDepthMax *float64 `json:"gateway_queue_depth_max"`
	WorkerActiveMax      *float64 `json:"worker_active_requests_max"`
}

type phaseSummary struct {
	Name             string                  `json:"name"`
	PlannedRPS       int                     `json:"planned_rps"`
	DurationMs       float64                 `json:"duration_ms"`
	Planned          int                     `json:"planned"`
	Sent             int                     `json:"sent"`
	Missed           int                     `json:"missed"`
	Dropped          int                     `json:"dropped"`
	ActualArrivalRPS float64                 `json:"actual_arrival_rps"`
	Outcomes         map[string]int          `json:"outcomes"`
	OutcomeRates     map[string]float64      `json:"outcome_rates"`
	HTTPStatusCounts map[string]int          `json:"http_status_counts"`
	ErrorCodeCounts  map[string]int          `json:"error_code_counts"`
	LatencyByOutcome map[string]latencyStats `json:"latency_by_outcome_ms"`
	QueueWait        queueWaitSummary        `json:"queue_wait_seconds"`
	Peaks            phasePeaks              `json:"peaks"`
}

type completionWindow struct {
	Name          string   `json:"name"`
	StartOffsetMs float64  `json:"start_offset_ms"`
	EndOffsetMs   float64  `json:"end_offset_ms"`
	DurationMs    float64  `json:"duration_ms"`
	Success       int      `json:"success"`
	SuccessRPS    *float64 `json:"success_rps"`
}

type overallSummary struct {
	Planned          int                     `json:"planned"`
	Sent             int                     `json:"sent"`
	Missed           int                     `json:"missed"`
	Dropped          int                     `json:"dropped"`
	Outcomes         map[string]int          `json:"outcomes"`
	OutcomeRates     map[string]float64      `json:"outcome_rates"`
	HTTPStatusCounts map[string]int          `json:"http_status_counts"`
	ErrorCodeCounts  map[string]int          `json:"error_code_counts"`
	LatencyByOutcome map[string]latencyStats `json:"latency_by_outcome_ms"`
	StartLatenessMs  *timingStats            `json:"start_lateness_ms"`
}

type metricsValues struct {
	GatewayInflight      float64 `json:"gateway_inflight"`
	GatewayQueueDepth    float64 `json:"gateway_queue_depth"`
	WorkerActiveRequests float64 `json:"worker_active_requests"`
	WorkerMockActive     float64 `json:"mock_worker_active_requests"`
}

type metricsSample struct {
	OffsetMs             float64 `json:"offset_ms"`
	GatewayInflight      float64 `json:"gateway_inflight"`
	GatewayQueueDepth    float64 `json:"gateway_queue_depth"`
	WorkerActiveRequests float64 `json:"worker_active_requests"`
	WorkerMockActive     float64 `json:"mock_worker_active_requests"`
	FetchDurationMs      float64 `json:"fetch_duration_ms"`
	Error                string  `json:"error,omitempty"`
}

type boundaryRecord struct {
	Label         string             `json:"label"`
	OffsetMs      float64            `json:"offset_ms"`
	At            string             `json:"at"`
	Inflight      float64            `json:"gateway_inflight"`
	QueueDepth    float64            `json:"gateway_queue_depth"`
	QueueCount    float64            `json:"queue_wait_seconds_count"`
	QueueSum      float64            `json:"queue_wait_seconds_sum"`
	RequestsTotal float64            `json:"requests_total"`
	RejectedTotal float64            `json:"rejected_total"`
	QueueBuckets  map[string]float64 `json:"queue_wait_seconds_buckets"`
	Error         string             `json:"error,omitempty"`
}

type drainResult struct {
	ScheduleEndOffsetMs          float64       `json:"schedule_end_offset_ms"`
	AllRequestsCompleted         bool          `json:"all_requests_completed"`
	AllRequestsCompletedOffsetMs *float64      `json:"all_requests_completed_offset_ms"`
	DrainCompleted               bool          `json:"drain_completed"`
	DrainCompletedOffsetMs       *float64      `json:"drain_completed_offset_ms"`
	DrainTimeSeconds             *float64      `json:"drain_time_seconds"`
	RecoveryWindowMs             float64       `json:"recovery_stable_window_ms"`
	RecoverySatisfied            bool          `json:"recovery_satisfied"`
	RecoveryOffsetMs             *float64      `json:"recovery_offset_ms"`
	RecoveryTimeSeconds          *float64      `json:"recovery_time_seconds"`
	FinalMetrics                 metricsValues `json:"final_metrics"`
	FinalMetricsZero             bool          `json:"final_metrics_zero"`
}

type samplingSummary struct {
	TargetIntervalMs     float64      `json:"target_interval_ms"`
	SampleCount          int          `json:"sample_count"`
	ErrorSamples         int          `json:"error_samples"`
	ActualIntervalMs     *timingStats `json:"actual_interval_ms"`
	FetchDurationMs      *timingStats `json:"fetch_duration_ms"`
	EstimatedOverheadPct float64      `json:"estimated_overhead_pct"`
}

type conservationSummary struct {
	RequestsTotalDelta float64 `json:"gateway_requests_total_delta"`
	RejectedTotalDelta float64 `json:"gateway_rejected_total_delta"`
	CompletedResponses int     `json:"completed_responses"`
	RejectedResponses  int     `json:"rejected_http_429_plus_503"`
	RequestsTotalMatch bool    `json:"requests_total_matches_completed"`
	RejectedTotalMatch bool    `json:"rejected_total_matches_rejected"`
}

type runSummary struct {
	Config            map[string]any      `json:"config"`
	Phases            []phaseSummary      `json:"phases"`
	CompletionWindows []completionWindow  `json:"completion_windows"`
	Overall           overallSummary      `json:"overall"`
	Drain             drainResult         `json:"drain"`
	Sampling          samplingSummary     `json:"sampling"`
	Boundaries        []boundaryRecord    `json:"boundaries"`
	Conservation      conservationSummary `json:"conservation"`
	Anomalies         []string            `json:"anomalies"`
	Files             map[string]string   `json:"files"`
}

type successResponse struct {
	ID      string `json:"id"`
	Object  string `json:"object"`
	Model   string `json:"model"`
	Choices []struct {
		Message struct {
			Role    string  `json:"role"`
			Content *string `json:"content"`
		} `json:"message"`
		FinishReason *string `json:"finish_reason"`
	} `json:"choices"`
}

func validSuccessResponse(body []byte) bool {
	var resp successResponse
	if err := json.Unmarshal(body, &resp); err != nil {
		return false
	}
	if resp.ID == "" || resp.Object != "chat.completion" || resp.Model == "" || len(resp.Choices) == 0 {
		return false
	}
	choice := resp.Choices[0]
	return choice.Message.Role == "assistant" && choice.FinishReason != nil && *choice.FinishReason != ""
}

func parseErrorCode(body []byte) string {
	var env struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	if err := json.Unmarshal(body, &env); err != nil {
		return ""
	}
	return env.Error.Code
}

func classifyHTTPOutcome(status int, body []byte) (outcome string, errorCode string, valid bool) {
	if status == 200 {
		if validSuccessResponse(body) {
			return outcomeSuccess, "", true
		}
		return outcomeInvalidResponse, "", false
	}
	errorCode = parseErrorCode(body)
	switch {
	case status == 429:
		return outcomeHTTP429, errorCode, false
	case status == 503:
		return outcomeHTTP503, errorCode, false
	case status == 504:
		return outcomeHTTP504, errorCode, false
	case status >= 400 && status < 500:
		return outcomeHTTP4xxOther, errorCode, false
	case status >= 500 && status < 600:
		return outcomeHTTP5xxOther, errorCode, false
	default:
		return outcomeHTTPOther, errorCode, false
	}
}

func classifyError(err error) string {
	if errors.Is(err, context.DeadlineExceeded) {
		return outcomeClientTimeout
	}
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		return outcomeClientTimeout
	}
	return outcomeTransportError
}

func roundMs(v float64) float64 {
	return math.Round(v*1000) / 1000
}

func percentileStats(values []float64, p float64) *float64 {
	n := len(values)
	if n == 0 {
		return nil
	}
	idx := int(math.Ceil(p/100*float64(n))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= n {
		idx = n - 1
	}
	v := roundMs(values[idx])
	return &v
}

func summarizeLatencies(values []float64) latencyStats {
	if len(values) == 0 {
		return latencyStats{}
	}
	sorted := append([]float64(nil), values...)
	sort.Float64s(sorted)
	return latencyStats{Count: len(sorted), P50Ms: percentileStats(sorted, 50), P95Ms: percentileStats(sorted, 95), P99Ms: percentileStats(sorted, 99)}
}

func summarizeTimings(values []float64) *timingStats {
	if len(values) == 0 {
		return nil
	}
	sorted := append([]float64(nil), values...)
	sort.Float64s(sorted)
	var sum float64
	for _, v := range sorted {
		sum += v
	}
	minV := roundMs(sorted[0])
	maxV := roundMs(sorted[len(sorted)-1])
	meanV := roundMs(sum / float64(len(sorted)))
	return &timingStats{
		Count: len(sorted), MinMs: &minV, MeanMs: &meanV,
		P50Ms: percentileStats(sorted, 50), P95Ms: percentileStats(sorted, 95), MaxMs: &maxV,
	}
}

func emptyOutcomeCounts() map[string]int {
	m := make(map[string]int, len(outcomeOrder))
	for _, o := range outcomeOrder {
		m[o] = 0
	}
	return m
}

func outcomeRates(counts map[string]int, sent int) map[string]float64 {
	rates := make(map[string]float64, len(outcomeOrder))
	for _, o := range outcomeOrder {
		if sent > 0 {
			rates[o] = float64(counts[o]) / float64(sent)
		} else {
			rates[o] = 0
		}
	}
	return rates
}

func summarizeOutcomes(records []requestRecord) (map[string]int, map[string]int, map[string]int, map[string]latencyStats) {
	counts := emptyOutcomeCounts()
	statusCounts := map[string]int{}
	errorCodes := map[string]int{}
	latencies := map[string][]float64{}
	for _, rec := range records {
		counts[rec.Outcome]++
		if rec.Status > 0 {
			statusCounts[itoa(rec.Status)]++
		}
		if rec.ErrorCode != "" {
			errorCodes[rec.ErrorCode]++
		}
		latencies[rec.Outcome] = append(latencies[rec.Outcome], rec.LatencyMs)
	}
	latencyByOutcome := map[string]latencyStats{}
	for o, vals := range latencies {
		if len(vals) > 0 {
			latencyByOutcome[o] = summarizeLatencies(vals)
		}
	}
	return counts, statusCounts, errorCodes, latencyByOutcome
}

func itoa(v int) string {
	if v == 0 {
		return "0"
	}
	neg := v < 0
	if neg {
		v = -v
	}
	var buf [20]byte
	i := len(buf)
	for v > 0 {
		i--
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}

func assignCompletionPhases(records []requestRecord, windows []PhaseWindow) {
	for i := range records {
		offset := time.Duration(records[i].CompletedOffsetMs * float64(time.Millisecond))
		records[i].CompletionPhase = phaseWindowAt(windows, offset)
	}
}

func summarizePhases(windows []PhaseWindow, records []requestRecord, unsent []unsentRecord, samples []metricsSample, queueByPhase map[string]queueWaitSummary) []phaseSummary {
	byPhase := map[string][]requestRecord{}
	for _, rec := range records {
		byPhase[rec.OriginPhase] = append(byPhase[rec.OriginPhase], rec)
	}
	missedByPhase := map[string]int{}
	droppedByPhase := map[string]int{}
	for _, u := range unsent {
		if u.Reason == "missed" {
			missedByPhase[u.Phase]++
		} else if u.Reason == "dropped" {
			droppedByPhase[u.Phase]++
		}
	}
	out := make([]phaseSummary, 0, len(windows))
	for _, w := range windows {
		recs := byPhase[w.Name]
		counts, statusCounts, errorCodes, latencyByOutcome := summarizeOutcomes(recs)
		durationSec := w.Duration.Seconds()
		arrivalRPS := 0.0
		if durationSec > 0 {
			arrivalRPS = float64(len(recs)) / durationSec
		}
		peaks := phasePeaksForSamples(samples, w.Start, w.End)
		out = append(out, phaseSummary{
			Name: w.Name, PlannedRPS: w.RPS, DurationMs: float64(w.Duration) / float64(time.Millisecond),
			Planned: w.Planned, Sent: len(recs), Missed: missedByPhase[w.Name], Dropped: droppedByPhase[w.Name],
			ActualArrivalRPS: arrivalRPS, Outcomes: counts, OutcomeRates: outcomeRates(counts, len(recs)),
			HTTPStatusCounts: statusCounts, ErrorCodeCounts: errorCodes, LatencyByOutcome: latencyByOutcome,
			QueueWait: queueByPhase[w.Name], Peaks: peaks,
		})
	}
	return out
}

func phasePeaksForSamples(samples []metricsSample, start, end time.Duration) phasePeaks {
	startMs := float64(start) / float64(time.Millisecond)
	endMs := float64(end) / float64(time.Millisecond)
	var peaks phasePeaks
	for _, s := range samples {
		if s.Error != "" || s.OffsetMs < startMs || s.OffsetMs >= endMs {
			continue
		}
		peaks.Samples++
		if peaks.GatewayInflightMax == nil || s.GatewayInflight > *peaks.GatewayInflightMax {
			v := s.GatewayInflight
			peaks.GatewayInflightMax = &v
		}
		if peaks.GatewayQueueDepthMax == nil || s.GatewayQueueDepth > *peaks.GatewayQueueDepthMax {
			v := s.GatewayQueueDepth
			peaks.GatewayQueueDepthMax = &v
		}
		if peaks.WorkerActiveMax == nil || s.WorkerActiveRequests > *peaks.WorkerActiveMax {
			v := s.WorkerActiveRequests
			peaks.WorkerActiveMax = &v
		}
	}
	return peaks
}

func summarizeCompletionWindows(windows []PhaseWindow, records []requestRecord, totalDuration time.Duration, recoveryEndOffset time.Duration) []completionWindow {
	phaseSuccess := map[string]int{}
	drainSuccess := 0
	totalMs := float64(totalDuration) / float64(time.Millisecond)
	for _, rec := range records {
		if rec.Outcome != outcomeSuccess {
			continue
		}
		if rec.CompletedOffsetMs < totalMs {
			for _, w := range windows {
				startMs := float64(w.Start) / float64(time.Millisecond)
				endMs := float64(w.End) / float64(time.Millisecond)
				if rec.CompletedOffsetMs >= startMs && rec.CompletedOffsetMs < endMs {
					phaseSuccess[w.Name]++
					break
				}
			}
		} else {
			drainSuccess++
		}
	}
	out := make([]completionWindow, 0, len(windows)+1)
	for _, w := range windows {
		durationMs := float64(w.Duration) / float64(time.Millisecond)
		rps := 0.0
		if durationMs > 0 {
			rps = float64(phaseSuccess[w.Name]) / (durationMs / 1000)
		}
		v := roundMs(rps)
		out = append(out, completionWindow{
			Name: w.Name, StartOffsetMs: float64(w.Start) / float64(time.Millisecond), EndOffsetMs: float64(w.End) / float64(time.Millisecond),
			DurationMs: durationMs, Success: phaseSuccess[w.Name], SuccessRPS: &v,
		})
	}
	drainStartMs := totalMs
	drainEndMs := float64(recoveryEndOffset) / float64(time.Millisecond)
	if drainEndMs < drainStartMs {
		drainEndMs = drainStartMs
	}
	durationMs := drainEndMs - drainStartMs
	var rpsPtr *float64
	if durationMs > 0 {
		v := roundMs(float64(drainSuccess) / (durationMs / 1000))
		rpsPtr = &v
	}
	out = append(out, completionWindow{Name: "drain", StartOffsetMs: drainStartMs, EndOffsetMs: drainEndMs, DurationMs: durationMs, Success: drainSuccess, SuccessRPS: rpsPtr})
	return out
}
