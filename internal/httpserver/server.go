// Package httpserver 封装 Gateway 与 Worker 共用的标准库 HTTP 服务生命周期管理。
//
// 边界说明：
//   - 仅封装两进程共用的标准库 HTTP 服务启动、监听超时、信号优雅停机与诊断服务快速退出逻辑，
//     不包含业务路由或业务状态判断。
//   - 不引入 gRPC、调度器、/readyz 或通用服务框架；Gateway 的 Gin Engine（满足 http.Handler）
//     与 Worker 管理端口均直接复用 Serve。
package httpserver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"time"
)

// HTTP 服务端超时默认值。
const (
	// DefaultReadHeaderTimeout 限制读取请求头的最长时间，防止慢速请求头耗尽连接。
	DefaultReadHeaderTimeout = 5 * time.Second
	// DefaultIdleTimeout 限制 Keep-Alive 空闲连接保留时长。
	DefaultIdleTimeout = 60 * time.Second
	// DefaultShutdownTimeout 限制收到停机信号后排空在途 HTTP 请求的最长等待时间。
	DefaultShutdownTimeout = 5 * time.Second
)

// NewHealthMux 构建最小 HTTP 路由，仅暴露进程存活检查 GET /healthz。
//
// 存活（/healthz）与就绪（/readyz）必须严格区分：
//   - /healthz 只表示进程与 HTTP 监听存活，返回 200 JSON {"status":"ok","service":"<serviceName>"}。
//   - 按 docs/SPEC.md，/readyz 代表调度器或执行器已就绪且未进入排空；本函数不注册 /readyz，
//     各进程按自身就绪语义单独注册，避免把尚无调度/执行能力的进程误报为可承接业务流量。
func NewHealthMux(serviceName string) *http.ServeMux {
	payload, err := json.Marshal(struct {
		Status  string `json:"status"`
		Service string `json:"service"`
	}{
		Status:  "ok",
		Service: serviceName,
	})
	if err != nil {
		// 仅编码两个 string 字段，理论上不会失败；兜底防止初始化期 panic。
		payload = []byte(`{"status":"ok"}`)
	}
	payload = append(payload, '\n')

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(payload)
	})
	return mux
}

// Serve 在后台 goroutine 中运行 HTTP 服务，并由主 goroutine 协调信号取消、
// 有限时间排空以及服务 goroutine 退出回收。
//
// 资源归属与退出约定：
//   - 调用方须先通过 net.Listen 绑定好 ln 并移交给 Serve；正常停机或异常退出时由
//     srv.Shutdown / srv.Close / srv.Serve 负责关闭 ln。
//   - reqCtx 仅在优雅排空超时需要强停剩余连接时取消，避免一收到 SIGTERM 就直接打断尚可在
//     排空窗口内正常完成的请求；单个客户端主动断开仍由 net/http 自动传播到对应 r.Context()。
func Serve(ctx context.Context, ln net.Listener, handler http.Handler, logger *slog.Logger, shutdownTimeout time.Duration) error {
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}

	listenAddr := ln.Addr().String()
	reqCtx, cancelReqs := context.WithCancel(context.Background())
	defer cancelReqs()

	srv := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: DefaultReadHeaderTimeout,
		IdleTimeout:       DefaultIdleTimeout,
		BaseContext:       func(net.Listener) context.Context { return reqCtx },
	}

	// 缓冲为 1 保证后台服务 goroutine 写入唯一退出结果时永不永久阻塞。
	serveErrCh := make(chan error, 1)

	// 服务 goroutine：持续处理 HTTP 连接，直到 srv.Shutdown / srv.Close 停止监听
	// 或底层监听发生非预期错误后退出，并向 serveErrCh 发送唯一结果。
	// 主 goroutine 在下面每一条返回路径中都会等待 serveErrCh，确保不泄漏该 goroutine。
	go func() {
		err := srv.Serve(ln)
		if errors.Is(err, http.ErrServerClosed) {
			// 调用 srv.Shutdown 或 srv.Close 主动关闭监听时，net/http 按约定返回 http.ErrServerClosed；
			// 它代表正常停机而非运行期监听故障，因此归一化为 nil。
			serveErrCh <- nil
			return
		}
		serveErrCh <- err
	}()

	select {
	case err := <-serveErrCh:
		// 未收到退出信号前服务已返回：若存在真实监听错误必须原样上报，不得误判为正常关闭。
		if err != nil {
			return fmt.Errorf("http server failed: %w", err)
		}
		return nil
	case <-ctx.Done():
		logger.Info("shutdown signal received, draining http server", "addr", listenAddr)
	}

	// 不能把已取消的信号 ctx 直接传给 srv.Shutdown，否则 Shutdown 会立即返回 context.Canceled
	// 而跳过在途请求排空；此处必须创建独立的限时清理上下文，为排空设定明确上界。
	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancelShutdown()

	shutdownErr := srv.Shutdown(shutdownCtx)
	if shutdownErr != nil {
		// 排空超时或关闭异常时，先取消剩余请求上下文，再强制关闭底层连接，避免进程无限挂起。
		logger.Warn("graceful shutdown did not complete cleanly, forcing close", "addr", listenAddr, "err", shutdownErr)
		cancelReqs()
		closeErr := srv.Close()
		serveErr := <-serveErrCh
		return fmt.Errorf("shutdown http server: %w", errors.Join(shutdownErr, closeErr, serveErr))
	}

	// 等待服务 goroutine 确认退出，确保监听套接字释放后再返回。
	if serveErr := <-serveErrCh; serveErr != nil {
		return fmt.Errorf("http server exit: %w", serveErr)
	}

	logger.Info("http server stopped cleanly", "addr", listenAddr)
	return nil
}

// ServeDiagnostics 运行独立诊断 HTTP 服务（如本地 pprof），沿用 Serve 的监听超时与非预期监听错误处理，
// 但收到停机信号后立即关闭监听与在途连接，不等待诊断请求优雅完成。
// 长时间 CPU profile 等诊断 Handler 不响应请求 Context 取消，若走优雅排空会拖延业务停机；
// 诊断数据在停机时可丢弃，因此诊断服务必须在信号到达后立即释放端口并返回。
// 调用方负责在启动失败路径关闭尚未移交的 Listener；正常返回或异常返回前本函数会关闭 ln。
func ServeDiagnostics(ctx context.Context, ln net.Listener, handler http.Handler, logger *slog.Logger) error {
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}

	listenAddr := ln.Addr().String()
	srv := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: DefaultReadHeaderTimeout,
		IdleTimeout:       DefaultIdleTimeout,
		BaseContext:       func(net.Listener) context.Context { return ctx },
	}

	serveErrCh := make(chan error, 1)
	// 服务 goroutine：只由本函数通过 srv.Close 停止，并向唯一 channel 发送退出结果，保证不泄漏。
	go func() {
		err := srv.Serve(ln)
		if errors.Is(err, http.ErrServerClosed) {
			serveErrCh <- nil
			return
		}
		serveErrCh <- err
	}()

	select {
	case err := <-serveErrCh:
		if err != nil {
			return fmt.Errorf("diagnostics http server failed: %w", err)
		}
		return nil
	case <-ctx.Done():
		logger.Info("shutdown signal received, closing diagnostics http server", "addr", listenAddr)
	}

	closeErr := srv.Close()
	serveErr := <-serveErrCh
	if serveErr != nil {
		return fmt.Errorf("diagnostics http server exit: %w", serveErr)
	}
	if closeErr != nil && !errors.Is(closeErr, http.ErrServerClosed) {
		return fmt.Errorf("close diagnostics http server: %w", closeErr)
	}
	logger.Info("diagnostics http server stopped", "addr", listenAddr)
	return nil
}
