package main

import (
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
)

// metricSample 是 Prometheus 文本格式中的一个样本点。
type metricSample struct {
	Name   string
	Labels map[string]string
	Value  float64
}

func parsePrometheusText(text string) ([]metricSample, error) {
	var out []metricSample
	for lineNo, raw := range strings.Split(text, "\n") {
		line := strings.TrimSpace(raw)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		name, labels, rest, err := splitMetricLine(line)
		if err != nil {
			return nil, fmt.Errorf("line %d: %w", lineNo+1, err)
		}
		fields := strings.Fields(rest)
		if len(fields) == 0 {
			return nil, fmt.Errorf("line %d: missing metric value", lineNo+1)
		}
		value, err := strconv.ParseFloat(fields[0], 64)
		if err != nil {
			return nil, fmt.Errorf("line %d: invalid metric value %q", lineNo+1, fields[0])
		}
		out = append(out, metricSample{Name: name, Labels: labels, Value: value})
	}
	return out, nil
}

func splitMetricLine(line string) (string, map[string]string, string, error) {
	open := strings.IndexByte(line, '{')
	if open < 0 {
		fields := strings.Fields(line)
		if len(fields) < 2 {
			return "", nil, "", fmt.Errorf("invalid metric line")
		}
		return fields[0], map[string]string{}, fields[1], nil
	}
	name := strings.TrimSpace(line[:open])
	if name == "" {
		return "", nil, "", fmt.Errorf("empty metric name")
	}
	closeRel := strings.IndexByte(line[open+1:], '}')
	if closeRel < 0 {
		return "", nil, "", fmt.Errorf("unterminated label set")
	}
	closeIdx := open + 1 + closeRel
	labels, err := parseLabelSet(line[open+1 : closeIdx])
	if err != nil {
		return "", nil, "", err
	}
	return name, labels, strings.TrimSpace(line[closeIdx+1:]), nil
}

func parseLabelSet(s string) (map[string]string, error) {
	labels := map[string]string{}
	i := 0
	for i < len(s) {
		for i < len(s) && (s[i] == ' ' || s[i] == ',') {
			i++
		}
		if i >= len(s) {
			break
		}
		eq := strings.IndexByte(s[i:], '=')
		if eq < 0 {
			return nil, fmt.Errorf("invalid label syntax")
		}
		key := strings.TrimSpace(s[i : i+eq])
		i += eq + 1
		if i >= len(s) || s[i] != '"' {
			return nil, fmt.Errorf("label %q value must be quoted", key)
		}
		i++
		var b strings.Builder
		closed := false
		for i < len(s) {
			if s[i] == '\\' && i+1 < len(s) {
				b.WriteByte(s[i+1])
				i += 2
				continue
			}
			if s[i] == '"' {
				i++
				closed = true
				break
			}
			b.WriteByte(s[i])
			i++
		}
		if !closed {
			return nil, fmt.Errorf("unterminated label %q value", key)
		}
		labels[key] = b.String()
	}
	return labels, nil
}

// gatewayMetrics 是 Gateway 内部 /metrics 中与 E1 统计相关的字段。
type gatewayMetrics struct {
	Inflight      float64
	QueueDepth    float64
	QueueBuckets  map[string]float64
	QueueCount    float64
	QueueSum      float64
	RequestsTotal float64
	RejectedTotal float64
}

func parseGatewayMetrics(text, pool string) (gatewayMetrics, error) {
	samples, err := parsePrometheusText(text)
	if err != nil {
		return gatewayMetrics{}, err
	}
	m := gatewayMetrics{QueueBuckets: map[string]float64{}}
	for _, s := range samples {
		switch s.Name {
		case "inflight":
			if s.Labels["pool"] == pool {
				m.Inflight += s.Value
			}
		case "queue_depth":
			if s.Labels["pool"] == pool {
				m.QueueDepth += s.Value
			}
		case "queue_wait_seconds_bucket":
			if s.Labels["pool"] == pool && s.Labels["le"] != "" {
				m.QueueBuckets[s.Labels["le"]] += s.Value
			}
		case "queue_wait_seconds_count":
			if s.Labels["pool"] == pool {
				m.QueueCount += s.Value
			}
		case "queue_wait_seconds_sum":
			if s.Labels["pool"] == pool {
				m.QueueSum += s.Value
			}
		case "requests_total":
			m.RequestsTotal += s.Value
		case "rejected_total":
			m.RejectedTotal += s.Value
		}
	}
	return m, nil
}

// workerMetrics 是 Worker 内部 /metrics 中与 E1 统计相关的活跃请求字段。
type workerMetrics struct {
	ActiveRequests     float64
	MockActiveRequests float64
}

func parseWorkerMetrics(text string) (workerMetrics, error) {
	samples, err := parsePrometheusText(text)
	if err != nil {
		return workerMetrics{}, err
	}
	var m workerMetrics
	for _, s := range samples {
		switch s.Name {
		case "worker_active_requests":
			m.ActiveRequests = s.Value
		case "mock_worker_active_requests":
			m.MockActiveRequests = s.Value
		}
	}
	return m, nil
}

type queueBucket struct {
	Le    string  `json:"le"`
	Count float64 `json:"count"`
}

type queueWaitSummary struct {
	Count                      float64       `json:"count"`
	SumSeconds                 float64       `json:"sum_seconds"`
	P95BucketUpperBoundSeconds *float64      `json:"p95_bucket_upper_bound_seconds"`
	P95ExceedsMaxBucket        bool          `json:"p95_exceeds_max_bucket"`
	Buckets                    []queueBucket `json:"buckets"`
}

// queueWaitDelta 使用阶段前后 Gateway queue_wait_seconds histogram 的 bucket/count 增量计算
// 排队样本数与 P95 所在桶上界（桶估算值，不做线性插值）。无排队样本时 P95 为 nil。
func queueWaitDelta(start, end gatewayMetrics) (queueWaitSummary, []string) {
	var anomalies []string
	countDelta := end.QueueCount - start.QueueCount
	if countDelta < 0 {
		anomalies = append(anomalies, fmt.Sprintf("queue_wait_seconds_count delta negative: %v", countDelta))
		countDelta = 0
	}
	sumDelta := end.QueueSum - start.QueueSum
	if sumDelta < 0 {
		anomalies = append(anomalies, fmt.Sprintf("queue_wait_seconds_sum delta negative: %v", sumDelta))
		sumDelta = 0
	}

	les := map[string]struct{}{}
	for le := range start.QueueBuckets {
		les[le] = struct{}{}
	}
	for le := range end.QueueBuckets {
		les[le] = struct{}{}
	}
	type bucketEntry struct {
		le    string
		upper float64
		inf   bool
		count float64
	}
	entries := make([]bucketEntry, 0, len(les))
	var infDelta float64
	hasInf := false
	for le := range les {
		upper, isInf, ok := parseLE(le)
		if !ok {
			anomalies = append(anomalies, fmt.Sprintf("invalid queue_wait_seconds le label %q", le))
			continue
		}
		delta := end.QueueBuckets[le] - start.QueueBuckets[le]
		if delta < 0 {
			anomalies = append(anomalies, fmt.Sprintf("queue_wait_seconds_bucket le=%s delta negative: %v", le, delta))
			delta = 0
		}
		if isInf {
			hasInf = true
			infDelta = delta
		}
		entries = append(entries, bucketEntry{le: le, upper: upper, inf: isInf, count: delta})
	}
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].inf != entries[j].inf {
			return !entries[i].inf
		}
		return entries[i].upper < entries[j].upper
	})
	buckets := make([]queueBucket, 0, len(entries))
	for _, e := range entries {
		buckets = append(buckets, queueBucket{Le: e.le, Count: e.count})
	}
	if hasInf && math.Abs(infDelta-countDelta) > 0.5 {
		anomalies = append(anomalies, fmt.Sprintf("queue_wait_seconds +Inf bucket delta %v != count delta %v", infDelta, countDelta))
	}

	out := queueWaitSummary{Count: countDelta, SumSeconds: sumDelta, Buckets: buckets}
	if countDelta <= 0 {
		return out, anomalies
	}
	rank := 0.95 * countDelta
	var cumulative float64
	var lastFinite float64
	hasFinite := false
	for _, e := range entries {
		if e.inf {
			continue
		}
		cumulative += e.count
		lastFinite = e.upper
		hasFinite = true
		if cumulative >= rank-1e-9 {
			v := e.upper
			out.P95BucketUpperBoundSeconds = &v
			return out, anomalies
		}
	}
	if hasFinite {
		v := lastFinite
		out.P95BucketUpperBoundSeconds = &v
		out.P95ExceedsMaxBucket = true
	}
	return out, anomalies
}

func parseLE(le string) (float64, bool, bool) {
	if le == "+Inf" || le == "Inf" {
		return math.Inf(1), true, true
	}
	v, err := strconv.ParseFloat(le, 64)
	if err != nil || math.IsNaN(v) {
		return 0, false, false
	}
	return v, false, true
}
