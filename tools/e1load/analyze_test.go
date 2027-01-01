package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func validWindowSamples() []metricsSample {
	samples := make([]metricsSample, 0, 20)
	for i := 0; i < 20; i++ {
		samples = append(samples, metricsSample{OffsetMs: float64(i) * 50})
	}
	return samples
}

func validWindowRequests() []requestRecord {
	reqs := make([]requestRecord, 0, 100)
	for i := 0; i < 100; i++ {
		reqs = append(reqs, requestRecord{
			ActualStartOffsetMs: float64(i) * 10,
			Outcome:             outcomeSuccess,
			LatencyMs:           20,
		})
	}
	return reqs
}

func hasFailure(stats overloadWindowStats, want string) bool {
	for _, f := range stats.Failures {
		if f == want {
			return true
		}
	}
	return false
}

func TestEvaluateOverloadWindowCriteriaBoundaries(t *testing.T) {
	baseSamples := validWindowSamples()
	baseRequests := validWindowRequests()
	tests := []struct {
		name       string
		mutate     func(samples []metricsSample, requests []requestRecord) ([]metricsSample, []requestRecord)
		wantOK     bool
		wantFailed string
	}{
		{name: "满足全部判据", mutate: func(s []metricsSample, r []requestRecord) ([]metricsSample, []requestRecord) { return s, r }, wantOK: true},
		{name: "错误采样在窗口内", mutate: func(s []metricsSample, r []requestRecord) ([]metricsSample, []requestRecord) {
			s[3].Error = "scrape error"
			return s, r
		}, wantFailed: "error_samples_present"},
		{name: "有效样本不足18个", mutate: func(s []metricsSample, r []requestRecord) ([]metricsSample, []requestRecord) {
			return s[:17], r
		}, wantFailed: "insufficient_valid_samples"},
		{name: "采样缺口超过150ms", mutate: func(s []metricsSample, r []requestRecord) ([]metricsSample, []requestRecord) {
			out := append([]metricsSample(nil), s[:6]...)
			return append(out, s[10:]...), r
		}, wantFailed: "sample_gap_too_large"},
		{name: "首样本距窗口起点超过100ms", mutate: func(s []metricsSample, r []requestRecord) ([]metricsSample, []requestRecord) {
			return s[3:], r
		}, wantFailed: "first_sample_gap_too_large"},
		{name: "末样本距窗口终点超过100ms", mutate: func(s []metricsSample, r []requestRecord) ([]metricsSample, []requestRecord) {
			return s[:16], r
		}, wantFailed: "last_sample_gap_too_large"},
		{name: "队列深度出现非零", mutate: func(s []metricsSample, r []requestRecord) ([]metricsSample, []requestRecord) {
			s[5].GatewayQueueDepth = 1
			return s, r
		}, wantFailed: "queue_depth_nonzero"},
		{name: "发送请求不足95个", mutate: func(s []metricsSample, r []requestRecord) ([]metricsSample, []requestRecord) {
			return s, r[:94]
		}, wantFailed: "insufficient_sent_requests"},
		{name: "成功率低于99%", mutate: func(s []metricsSample, r []requestRecord) ([]metricsSample, []requestRecord) {
			r[0].Outcome = outcomeHTTP429
			r[1].Outcome = outcomeHTTP429
			return s, r
		}, wantFailed: "success_rate_below_threshold"},
		{name: "成功率恰好99%可通过", mutate: func(s []metricsSample, r []requestRecord) ([]metricsSample, []requestRecord) {
			r[0].Outcome = outcomeHTTP429
			return s, r
		}, wantOK: true},
		{name: "成功P95恰好50ms可通过", mutate: func(s []metricsSample, r []requestRecord) ([]metricsSample, []requestRecord) {
			for i := range r {
				r[i].LatencyMs = 50
			}
			return s, r
		}, wantOK: true},
		{name: "成功P95超过50ms", mutate: func(s []metricsSample, r []requestRecord) ([]metricsSample, []requestRecord) {
			for i := 94; i < 100; i++ {
				r[i].LatencyMs = 60
			}
			return s, r
		}, wantFailed: "success_p95_above_threshold"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			samples := append([]metricsSample(nil), baseSamples...)
			requests := append([]requestRecord(nil), baseRequests...)
			samples, requests = tc.mutate(samples, requests)
			stats := evaluateOverloadWindow(0, samples, requests)
			if stats.Satisfied != tc.wantOK {
				t.Fatalf("Satisfied = %v, want %v (failures=%v)", stats.Satisfied, tc.wantOK, stats.Failures)
			}
			if tc.wantFailed != "" && !hasFailure(stats, tc.wantFailed) {
				t.Fatalf("failures = %v, want %s", stats.Failures, tc.wantFailed)
			}
		})
	}
}

func TestFindOverloadRecoverySlidesBy50msForFirstValidWindow(t *testing.T) {
	samples := make([]metricsSample, 0, 51)
	for i := 0; i <= 50; i++ {
		s := metricsSample{OffsetMs: float64(i) * 50}
		if i == 2 {
			s.GatewayQueueDepth = 1
		}
		samples = append(samples, s)
	}
	requests := make([]requestRecord, 0, 250)
	for i := 0; i < 250; i++ {
		requests = append(requests, requestRecord{ActualStartOffsetMs: float64(i) * 10, Outcome: outcomeSuccess, LatencyMs: 10})
	}
	start, confirm, evaluated, stats := findOverloadRecovery(0, 2500, samples, requests)
	if start == nil || confirm == nil || *start != 150 || *confirm != 1150 {
		t.Fatalf("window = (%v, %v), want (150, 1150), evaluated=%d", start, confirm, evaluated)
	}
	if !stats.Satisfied || evaluated != 4 {
		t.Fatalf("stats=%+v evaluated=%d, want satisfied with 4 evaluated windows", stats, evaluated)
	}
}

// 所有窗口均不满足时应返回 N/A，并保留评估过的窗口数；不能把失败窗口当作成功。
func TestFindOverloadRecoveryReturnsNilWhenNoWindowSatisfies(t *testing.T) {
	samples := make([]metricsSample, 0, 41)
	for i := 0; i <= 40; i++ {
		samples = append(samples, metricsSample{OffsetMs: float64(i) * 50})
	}
	requests := make([]requestRecord, 0, 100)
	for i := 0; i < 100; i++ {
		requests = append(requests, requestRecord{ActualStartOffsetMs: float64(i) * 10, Outcome: outcomeHTTP504})
	}
	start, confirm, evaluated, stats := findOverloadRecovery(0, 2000, samples, requests)
	if start != nil || confirm != nil || stats != nil {
		t.Fatalf("expected N/A window, got start=%v confirm=%v stats=%+v", start, confirm, stats)
	}
	if evaluated != 21 {
		t.Fatalf("evaluated = %d, want 21", evaluated)
	}
}

func TestFindIdleStableAndAnalyzeRunDir(t *testing.T) {
	// idle stable：all requests 完成于 2020ms，之后从 2050ms 起连续全零，到 3050ms 确认。
	samples := make([]metricsSample, 0, 30)
	for i := 0; i <= 70; i++ {
		samples = append(samples, metricsSample{OffsetMs: float64(i) * 50})
	}
	requests := make([]requestRecord, 0, 100)
	for i := 0; i < 100; i++ {
		requests = append(requests, requestRecord{
			ActualStartOffsetMs: 1000 + float64(i)*10,
			CompletedOffsetMs:   2020,
			Outcome:             outcomeSuccess,
			LatencyMs:           20,
		})
	}
	ws, cf := findIdleStable(2000, requests, samples)
	if ws == nil || cf == nil || *ws != 2050 || *cf != 3050 {
		t.Fatalf("idle stable window = (%v, %v), want (2050, 3050)", ws, cf)
	}
	if ws, cf := findIdleStable(2000, requests, []metricsSample{{OffsetMs: 2050, GatewayQueueDepth: 1}, {OffsetMs: 3050, GatewayQueueDepth: 1}}); ws != nil || cf != nil {
		t.Fatalf("idle stable should be nil when non-zero: (%v, %v)", ws, cf)
	}

	dir := writeAnalyzeRunFixture(t)
	res, err := analyzeRunDir(dir)
	if err != nil {
		t.Fatalf("analyzeRunDir error = %v", err)
	}
	if res.IdleStableTimeSeconds == nil || *res.IdleStableTimeSeconds != 1.05 {
		t.Fatalf("IdleStableTime = %v, want 1.05", res.IdleStableTimeSeconds)
	}
	if !res.OverloadRecoverySatisfied || res.OverloadRecoveryTimeSeconds == nil || *res.OverloadRecoveryTimeSeconds != 1.0 {
		t.Fatalf("OverloadRecovery = %+v", res)
	}
	if res.OverloadRecoveryWindowStartOffsetMs == nil || *res.OverloadRecoveryWindowStartOffsetMs != 1000 {
		t.Fatalf("Overload window start = %v, want 1000", res.OverloadRecoveryWindowStartOffsetMs)
	}
	if len(res.Anomalies) != 0 {
		t.Fatalf("unexpected anomalies: %v", res.Anomalies)
	}
}

func writeAnalyzeRunFixture(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	samples := make([]metricsSample, 0, 71)
	for i := 0; i <= 70; i++ {
		samples = append(samples, metricsSample{OffsetMs: float64(i) * 50})
	}
	requests := make([]requestRecord, 0, 100)
	for i := 0; i < 100; i++ {
		requests = append(requests, requestRecord{
			ActualStartOffsetMs: 1000 + float64(i)*10,
			CompletedOffsetMs:   2020,
			Outcome:             outcomeSuccess,
			LatencyMs:           20,
		})
	}
	summary := runSummary{
		Config: map[string]any{
			"schedule_duration_ms": 2000.0,
			"phases": []any{
				map[string]any{"name": "warmup", "duration_ms": 1000.0},
				map[string]any{"name": "recovery", "duration_ms": 1000.0},
			},
		},
		Drain: drainResult{
			ScheduleEndOffsetMs: 2000,
			DrainTimeSeconds:    samplerPointer(0.05),
			RecoveryTimeSeconds: samplerPointer(1.05),
		},
	}
	summaryBytes, err := json.Marshal(summary)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "summary.json"), summaryBytes, 0o644); err != nil {
		t.Fatal(err)
	}
	writeFixtureJSONL := func(name string, count int, value func(int) any) {
		t.Helper()
		f, err := os.Create(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		enc := json.NewEncoder(f)
		for i := 0; i < count; i++ {
			if err := enc.Encode(value(i)); err != nil {
				_ = f.Close()
				t.Fatal(err)
			}
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
	}
	writeFixtureJSONL("requests.jsonl", len(requests), func(i int) any { return requests[i] })
	writeFixtureJSONL("samples.jsonl", len(samples), func(i int) any { return samples[i] })
	return dir
}

func TestRunOfflineAnalysisRefusesExistingAnalysisFile(t *testing.T) {
	runDir := writeAnalyzeRunFixture(t)
	outDir := t.TempDir()
	const sentinel = "existing analysis content\n"
	if err := os.WriteFile(filepath.Join(outDir, "analysis.json"), []byte(sentinel), 0o644); err != nil {
		t.Fatal(err)
	}
	const unrelated = "unrelated file content\n"
	if err := os.WriteFile(filepath.Join(outDir, "keep.txt"), []byte(unrelated), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := runOfflineAnalysis(runDir, outDir); err == nil {
		t.Fatal("runOfflineAnalysis() succeeded with pre-existing analysis.json")
	} else if !strings.Contains(err.Error(), "analysis.json") {
		t.Fatalf("runOfflineAnalysis() error = %v, want mention of analysis.json", err)
	}
	got, err := os.ReadFile(filepath.Join(outDir, "analysis.json"))
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != sentinel {
		t.Fatalf("existing analysis.json was modified: %q", got)
	}
	gotUnrelated, err := os.ReadFile(filepath.Join(outDir, "keep.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if string(gotUnrelated) != unrelated {
		t.Fatalf("unrelated file was modified: %q", gotUnrelated)
	}
}

func TestRunOfflineAnalysisWritesAnalysisToEmptyDirectory(t *testing.T) {
	runDir := writeAnalyzeRunFixture(t)
	outDir := t.TempDir()
	path, err := runOfflineAnalysis(runDir, outDir)
	if err != nil {
		t.Fatalf("runOfflineAnalysis() error = %v", err)
	}
	if path != filepath.Join(outDir, "analysis.json") {
		t.Fatalf("analysis path = %q, want %q", path, filepath.Join(outDir, "analysis.json"))
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read analysis: %v", err)
	}
	var got analysisResult
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatalf("decode analysis: %v", err)
	}
	if got.SourceDir != runDir {
		t.Fatalf("SourceDir = %q, want %q", got.SourceDir, runDir)
	}
}
