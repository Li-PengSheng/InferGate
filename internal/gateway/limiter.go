package gateway

import (
	"errors"
	"sync"
)

// HandlerLimiter 实现 Gateway 入口活跃业务 HTTP Handler 的非阻塞并发限制。
//
// 为什么入口容量与 Worker 执行容量必须分开管理：
//   - Gateway 入口容量（INFERGATE_GATEWAY_MAX_HANDLERS）保护网关自身内存、请求体读取与连接处理能力，
//     防止在进入后端 RPC（以及未来 C 阶段排队调度）之前被海量 HTTP 并发拖垮；
//   - Worker 容量（INFERGATE_WORKER_MAX_CONCURRENCY）保护后端推理执行器的本地算力与显存；
//   - 两者独立核算：入口满载立即返回 429，不阻塞等待，不新建 goroutine 排队，也不触发 Worker RPC。
type HandlerLimiter struct {
	mu     sync.Mutex
	max    int
	active int
}

// NewHandlerLimiter 创建容量上限为 max 的入口并发限制器。
func NewHandlerLimiter(max int) (*HandlerLimiter, error) {
	if max <= 0 {
		return nil, errors.New("gateway: max handlers must be positive")
	}
	return &HandlerLimiter{max: max}, nil
}

// TryAcquire 以非阻塞方式原子检查并预留一个入口 Handler 名额。
//
// 若已达上限，立即返回 (nil, false) 且不修改 active 计数；
// 若成功获取，返回由 sync.Once 保护的唯一释放函数 release，
// 调用方必须在请求结束（正常、错误、取消或 panic）时调用 release 归还名额。
func (l *HandlerLimiter) TryAcquire() (release func(), ok bool) {
	l.mu.Lock()
	if l.active >= l.max {
		l.mu.Unlock()
		return nil, false
	}
	l.active++
	l.mu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			l.mu.Lock()
			if l.active > 0 {
				l.active--
			}
			l.mu.Unlock()
		})
	}, true
}

// Active 返回当前正在占用入口名额的活跃 Handler 数量（主要用于测试与观测断言）。
func (l *HandlerLimiter) Active() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.active
}
