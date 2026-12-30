package main

import (
	"encoding/json"
	"net/http"

	"github.com/Li-PengSheng/InferGate/internal/httpserver"
	"github.com/Li-PengSheng/InferGate/internal/worker"
	"google.golang.org/grpc/health"
)

// newWorkerAdminMux 构建 Worker 内部管理端口路由：/healthz、/readyz、/metrics 与 /drain。
// 该端口仅绑定 Pod 内部地址供 kubelet 探针与 preStop 使用，绝不通过 Worker Service 暴露；
// /drain 因此使用 GET 以适配 Kubernetes lifecycle.httpGet，并且完全幂等。
func newWorkerAdminMux(adm *worker.Admission, healthSrv *health.Server, metrics http.Handler) *http.ServeMux {
	mux := httpserver.NewHealthMux(serviceName)
	mux.Handle("GET /readyz", readinessHandler(adm))
	mux.Handle("GET /drain", drainHandler(adm, healthSrv))
	mux.Handle("GET /metrics", metrics)
	return mux
}

// readinessHandler 返回当前是否仍可接收新请求。
// 满载（active == max）时 AcceptingRequests 仍为 true，因此不会因为瞬时并发而摘流；
// 排空、GPU 保护暂停或样本过期时返回 503。
func readinessHandler(adm *worker.Admission) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		snap := adm.Snapshot()
		status := "ready"
		code := http.StatusOK
		if !snap.AcceptingRequests {
			status = "not_ready"
			code = http.StatusServiceUnavailable
		}
		writeWorkerJSON(w, code, struct {
			Status            string `json:"status"`
			Service           string `json:"service"`
			AcceptingRequests bool   `json:"accepting_requests"`
			Draining          bool   `json:"draining"`
			ActiveRequests    int32  `json:"active_requests"`
		}{
			Status:            status,
			Service:           serviceName,
			AcceptingRequests: snap.AcceptingRequests,
			Draining:          snap.Draining,
			ActiveRequests:    snap.ActiveRequests,
		})
	}
}

// drainHandler 是 preStop 使用的幂等排空触发器。
// 只执行 Admission.BeginDrain 与 gRPC Health Shutdown 后立即返回，不等待在途请求，
// 也不直接调用 GracefulStop：真正的限时排空仍由随后的 SIGTERM 触发 serveDualWithConfig 流程，
// 避免 preStop 永久阻塞终止流程。
func drainHandler(adm *worker.Admission, healthSrv *health.Server) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		adm.BeginDrain()
		if healthSrv != nil {
			healthSrv.Shutdown()
		}
		writeWorkerJSON(w, http.StatusOK, struct {
			Status   string `json:"status"`
			Service  string `json:"service"`
			Draining bool   `json:"draining"`
		}{
			Status:   "draining",
			Service:  serviceName,
			Draining: true,
		})
	}
}

// writeWorkerJSON 输出小体量静态 JSON 响应；编码失败只可能来自简单结构体字段，忽略写入错误以保持处理函数非阻塞。
func writeWorkerJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
