package k8sdiscovery

import (
	"net"
	"sort"
	"strconv"

	"github.com/Li-PengSheng/InferGate/internal/workerregistry"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
)

// collectInstances 将 EndpointSlice 集合聚合为期望实例列表。
//
// 保守策略：
//   - 只接受 AddressType 为 IPv4、目标命名端口存在、targetRef 为同 namespace 的 Pod 且 UID 非空的端点；
//   - Ready 缺失或为 false、Serving 显式为 false、Terminating 为 true 的端点都不参与调度
//     （上游约定 nil Ready 等价 true，但这里选择把未知状态视为未就绪，避免向状态不明的端点派发）；
//   - 同一 Pod UID 出现多个不同地址或端口时视为冲突，整个 UID 被跳过，绝不按 IP 生成虚假身份；
//   - 相同 UID 的重复端点去重，多个切片合并后按 UID 升序返回，保证 Reconcile 输入确定。
//
// 第二个返回值为被跳过的端点数量，仅用于诊断日志。
func collectInstances(slices []*discoveryv1.EndpointSlice, namespace, service, portName string, capacity int) ([]workerregistry.Instance, int) {
	addresses := make(map[string]string) // Pod UID -> host:port
	conflicts := make(map[string]struct{})
	skipped := 0

	for _, slice := range slices {
		if slice == nil {
			continue
		}
		// List/Watch 已按 Service 名称标签过滤；聚合前再次核对 namespace 与标签，防止缓存注入或切片迁移残留。
		if slice.Namespace != namespace || slice.Labels[discoveryv1.LabelServiceName] != service {
			skipped += len(slice.Endpoints)
			continue
		}
		if slice.AddressType != discoveryv1.AddressTypeIPv4 {
			skipped += len(slice.Endpoints)
			continue
		}
		port, ok := namedPort(slice.Ports, portName)
		if !ok {
			skipped += len(slice.Endpoints)
			continue
		}
		for i := range slice.Endpoints {
			ep := &slice.Endpoints[i]
			if !endpointReady(ep) {
				skipped++
				continue
			}
			uid, addr, ok := endpointInstance(ep, namespace, port)
			if !ok {
				skipped++
				continue
			}
			if _, conflicted := conflicts[uid]; conflicted {
				skipped++
				continue
			}
			if existing, exists := addresses[uid]; exists {
				if existing != addr {
					delete(addresses, uid)
					conflicts[uid] = struct{}{}
					skipped++
				}
				continue
			}
			addresses[uid] = addr
		}
	}

	instances := make([]workerregistry.Instance, 0, len(addresses))
	for uid, addr := range addresses {
		instances = append(instances, workerregistry.Instance{ID: uid, Addr: addr, Capacity: capacity})
	}
	sort.Slice(instances, func(i, j int) bool { return instances[i].ID < instances[j].ID })
	return instances, skipped
}

// namedPort 从 EndpointSlice 的端口列表中选择指定名称的 TCP 端口，绝不回退到 Ports[0]。
// 同名端口重复、端口缺失、协议非 TCP 或数值越界都视为该切片无效。
func namedPort(ports []discoveryv1.EndpointPort, name string) (int, bool) {
	selected := 0
	found := false
	for _, p := range ports {
		if p.Name == nil || *p.Name != name {
			continue
		}
		if found {
			return 0, false
		}
		if p.Port == nil {
			return 0, false
		}
		if p.Protocol != nil && *p.Protocol != corev1.ProtocolTCP {
			return 0, false
		}
		port := int(*p.Port)
		if port <= 0 || port > 65535 {
			return 0, false
		}
		selected = port
		found = true
	}
	return selected, found
}

// endpointReady 判断端点是否可参与调度；nil Ready 按未知处理为不可用。
func endpointReady(ep *discoveryv1.Endpoint) bool {
	c := ep.Conditions
	if c.Ready == nil || !*c.Ready {
		return false
	}
	if c.Serving != nil && !*c.Serving {
		return false
	}
	if c.Terminating != nil && *c.Terminating {
		return false
	}
	return true
}

// endpointInstance 从端点提取稳定身份与拨号地址。
// 只接受单个规范 IPv4 地址与 Pod 的 targetRef UID；缺失或异常字段直接跳过，不用 IP 兜底。
func endpointInstance(ep *discoveryv1.Endpoint, namespace string, port int) (string, string, bool) {
	if len(ep.Addresses) != 1 || ep.TargetRef == nil {
		return "", "", false
	}
	ref := ep.TargetRef
	if ref.Kind != "Pod" || ref.UID == "" {
		return "", "", false
	}
	if ref.Namespace != "" && ref.Namespace != namespace {
		return "", "", false
	}
	addr := ep.Addresses[0]
	ip := net.ParseIP(addr)
	if ip == nil || ip.To4() == nil || ip.String() != addr {
		return "", "", false
	}
	return string(ref.UID), net.JoinHostPort(addr, strconv.Itoa(port)), true
}
