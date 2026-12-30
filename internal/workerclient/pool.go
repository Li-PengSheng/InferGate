package workerclient

import (
	"errors"
	"fmt"
	"strings"
	"sync"
)

// InstanceSpec 描述单个静态 Worker 实例的索引 ID 与拨号地址。
type InstanceSpec struct {
	ID   string
	Addr string
}

// Pool 管理静态多 Worker 实例的长期复用 gRPC 客户端集合。
//
// 生命周期与所有权约定：
//   - 每个静态实例在初始化期创建且仅创建一个 *Client（唯一 *grpc.ClientConn）；
//   - 初始化中途若某个实例创建失败，立即关闭所有已创建的 Client，避免连接泄漏；
//   - 初始化完成后 map 只读，无需加锁即可并发按 Lease.InstanceID 精确查找，绝不静默回退默认节点；
//   - 停机时由 Gateway 所有者（cmd/gateway）在 HTTP 排空与探测停止后统一调用一次 Close()。
type Pool struct {
	clients map[string]*Client
	order   []string

	closeOnce sync.Once
	closeErr  error
}

// NewPool 为静态 Worker 实例列表创建长期复用的 Client 集合。
func NewPool(specs []InstanceSpec) (*Pool, error) {
	return newPoolWithFactory(specs, New)
}

func newPoolWithFactory(specs []InstanceSpec, dial func(target string) (*Client, error)) (*Pool, error) {
	if len(specs) == 0 {
		return nil, errors.New("workerclient: at least one worker instance is required")
	}
	clients := make(map[string]*Client, len(specs))
	order := make([]string, 0, len(specs))

	for _, spec := range specs {
		if strings.TrimSpace(spec.ID) == "" {
			closeAll(clients)
			return nil, errors.New("workerclient: worker instance id must not be empty")
		}
		if _, dup := clients[spec.ID]; dup {
			closeAll(clients)
			return nil, fmt.Errorf("workerclient: duplicate worker instance id %q", spec.ID)
		}
		c, err := dial(spec.Addr)
		if err != nil {
			closeAll(clients)
			return nil, fmt.Errorf("workerclient: init worker %q: %w", spec.ID, err)
		}
		clients[spec.ID] = c
		order = append(order, spec.ID)
	}

	return &Pool{
		clients: clients,
		order:   order,
	}, nil
}

// Get 按调度器 Lease.InstanceID 精确查找对应的复用 Client；找不到时返回 (nil, false)，绝不静默回退。
func (p *Pool) Get(instanceID string) (*Client, bool) {
	if p == nil {
		return nil, false
	}
	c, ok := p.clients[instanceID]
	return c, ok
}

// IDs 返回静态配置顺序下的所有实例 ID 副本。
func (p *Pool) IDs() []string {
	if p == nil {
		return nil
	}
	out := make([]string, len(p.order))
	copy(out, p.order)
	return out
}

// ProbeTargets 将集合内所有实例导出为健康探测目标映射（复用同一 ClientConn）。
func (p *Pool) ProbeTargets() map[string]ProbeTarget {
	if p == nil {
		return nil
	}
	out := make(map[string]ProbeTarget, len(p.clients))
	for id, c := range p.clients {
		out[id] = c
	}
	return out
}

// Close 幂等地关闭集合中全部 Worker 的底层 grpc.ClientConn。
func (p *Pool) Close() error {
	if p == nil {
		return nil
	}
	p.closeOnce.Do(func() {
		p.closeErr = closeAll(p.clients)
	})
	return p.closeErr
}

func closeAll(clients map[string]*Client) error {
	var errs []error
	for _, c := range clients {
		if err := c.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
