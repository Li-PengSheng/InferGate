package main

import (
	"encoding/json"
	"net"
	"net/http"

	"github.com/Li-PengSheng/InferGate/internal/httpserver"
	"github.com/Li-PengSheng/InferGate/internal/worker"
	"google.golang.org/grpc/health"
)

// newWorkerAdminMux 构建 Worker 内部管理端口路由：/healthz、/readyz、/metrics 与 /drain。
// 该端口仅绑定 Pod 内部地址供 kubelet 探针与 preStop 使用，绝不通过 Worker Service 暴露；
// /drain 仅接受回环 RemoteAddr（preStop 通过容器内 `worker drain` 子命令调用），完全幂等。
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
// 仅根据 TCP 对端地址判定是否本地：普通非回环请求直接 403，且绝不信任 X-Forwarded-For/X-Real-IP 等
// 调用方可伪造的代理头；这样即使管理端口被 Pod 网络内其他调用方访问，也不能触发不可逆排空。
func drainHandler(adm *worker.Admission, healthSrv *health.Server) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !isLoopbackRemoteAddr(r.RemoteAddr) {
			writeWorkerJSON(w, http.StatusForbidden, struct {
				Status  string `json:"status"`
				Service string `json:"service"`
				Error   string `json:"error"`
			}{
				Status:  "forbidden",
				Service: serviceName,
				Error:   "drain requires loopback remote address",
			})
			return
		}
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

// isLoopbackRemoteAddr 仅解析 TCP 对端地址；不读取任何代理请求头，避免 X-Forwarded-For 伪造来源。
func isLoopbackRemoteAddr(remoteAddr string) bool {
	host, _, err := net.SplitHostPort(remoteAddr)
	if err != nil {
		return false
	}
	return isLoopbackHost(host)
}

// isLoopbackHost 允许显式回环 IP 与 localhost；由调用方分别用于 RemoteAddr 与本地 drain URL 校验。
func isLoopbackHost(host string) bool {
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// writeWorkerJSON 输出小体量静态 JSON 响应；编码失败只可能来自简单结构体字段，忽略写入错误以保持处理函数非阻塞。
func writeWorkerJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
