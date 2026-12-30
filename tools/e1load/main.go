// Command e1load 是 Sprint 3 · E1 的小型开放式背压压测工具。
//
// 仅使用 Go 标准库：按绝对计划时间发送固定到达轨迹，控制客户端在途上限为 384，
// 记录计划/实际发送、HTTP 状态、error.code、延迟、阶段归属，并通过内部 /metrics
// 采样 Gateway/Worker 指标、队列 histogram 增量与 10s 排空/1s 稳定恢复判定。
// 原始明细写入仓库外的 -out-dir；不记录请求正文或密钥。
package main

import (
	"flag"
	"fmt"
	"os"
	"time"
)

func main() {
	cfg := runConfig{}
	flag.StringVar(&cfg.GatewayURL, "gateway-url", "http://127.0.0.1:8080", "Gateway base URL")
	flag.StringVar(&cfg.GatewayMetricsURL, "gateway-metrics-url", "http://127.0.0.1:9092/metrics", "Gateway internal /metrics URL")
	flag.StringVar(&cfg.WorkerMetricsURL, "worker-metrics-url", "http://127.0.0.1:9091/metrics", "Worker internal /metrics URL")
	flag.StringVar(&cfg.APIKey, "api-key", "e1-synthetic-local-key", "Gateway Bearer API key (never written to results)")
	flag.StringVar(&cfg.Model, "model", "mock-chat", "Gateway model alias")
	flag.IntVar(&cfg.PromptBytes, "prompt-bytes", 512, "synthetic user prompt length in bytes")
	flag.IntVar(&cfg.MaxTokens, "max-tokens", 64, "max_tokens sent in synthetic request")
	flag.IntVar(&cfg.MaxInflight, "max-inflight", 384, "client in-flight request cap")
	flag.DurationVar(&cfg.RequestTimeout, "request-timeout", 4*time.Second, "fixed per-request HTTP client timeout")
	flag.DurationVar(&cfg.SampleInterval, "sample-interval", 50*time.Millisecond, "internal /metrics sampling interval")
	flag.Float64Var(&cfg.DurationScale, "duration-scale", 1.0, "scale all phase durations (preflight only; formal runs use 1.0)")
	flag.DurationVar(&cfg.LateTolerance, "late-tolerance", 10*time.Millisecond, "scheduled request older than this is recorded as missed and not sent")
	flag.DurationVar(&cfg.DrainTimeout, "drain-timeout", 10*time.Second, "max wait after schedule end for drain/recovery")
	flag.DurationVar(&cfg.RecoveryWindow, "recovery-window", time.Second, "consecutive zero-metrics window required for recovery")
	flag.StringVar(&cfg.OutDir, "out-dir", "", "output directory outside repository (required)")
	flag.StringVar(&cfg.Pool, "pool", "mock-chat", "Gateway pool label for metrics")
	analyzeDir := flag.String("analyze-dir", "", "offline analysis: read summary.json/requests.jsonl/samples.jsonl from this directory")
	flag.Parse()

	if *analyzeDir != "" {
		path, err := runOfflineAnalysis(*analyzeDir, cfg.OutDir)
		if err != nil {
			fmt.Fprintf(os.Stderr, "e1load analyze: %v\n", err)
			os.Exit(1)
		}
		fmt.Println(path)
		return
	}

	if err := executeRun(cfg, os.Stderr); err != nil {
		fmt.Fprintf(os.Stderr, "e1load: %v\n", err)
		os.Exit(1)
	}
}
