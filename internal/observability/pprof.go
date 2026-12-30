package observability

import (
	"net/http"
	"net/http/pprof"
)

// NewPProfMux 构建仅注册标准库 pprof Handler 的专用 ServeMux。
//
// 注意：导入 net/http/pprof 会按其 init 行为向 http.DefaultServeMux 注册诊断路由；
// 因此业务 Gin 路由与内部管理 ServeMux 必须继续使用各自独立实例，绝不复用 http.DefaultServeMux。
// 本函数显式注册 Index、CPU profile、trace、symbol、cmdline 与常用 named profile，
// 使独立诊断监听器无需依赖默认多路复用器即可采集 CPU、heap、goroutine 等数据。
func NewPProfMux() *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	for _, name := range []string{"allocs", "block", "goroutine", "heap", "mutex", "threadcreate"} {
		mux.Handle("/debug/pprof/"+name, pprof.Handler(name))
	}
	return mux
}
