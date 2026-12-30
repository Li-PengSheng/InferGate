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
// 聚合优先级（结果与切片遍历顺序无关）：
//   - 只处理目标 namespace/service 的 IPv4 切片；其他 Service/Namespace 及 IPv6/FQDN 切片不参与 UID 聚合，
//     因此不会用其他服务的数据阻断目标服务实例；
//   - 同一 Pod UID 只要出现任意 terminating、未就绪（Ready nil/false）、Serving 显式 false 或无法解析的
//     地址/端口端点，整个 UID 即被阻断，后续切片中的 ready 条目不能恢复它；
//   - 同一 UID 出现多个不同地址或端口时视为冲突并阻断；同 UID 同地址的重复端点只保留一个；
//   - 两个不同的可派发 UID 同时声明相同 IP:port 时，视为无法区分真实身份的异常数据，相关 UID 全部阻断，
//     避免按实例重复核算容量；已阻断（如 terminating）UID 的地址不参与该判断，保留正常 IP 复用恢复路径。
//   - 阻断只针对当前缓存快照；冲突切片移除后，下一次聚合即可恢复该 UID。
//
// 第二个返回值为被跳过的端点数量，仅用于诊断日志。
func collectInstances(slices []*discoveryv1.EndpointSlice, namespace, service, portName string, capacity int) ([]workerregistry.Instance, int) {
	addresses := make(map[string]string) // 可派发 Pod UID -> host:port
	blocked := make(map[string]struct{})
	skipped := 0

	block := func(uid string) {
		delete(addresses, uid)
		blocked[uid] = struct{}{}
	}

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
			// 端口元数据异常时，对可归属 UID 也记录阻断，避免另一合法切片把同一 UID 重新变成可派发。
			for i := range slice.Endpoints {
				if uid, ok := endpointUID(&slice.Endpoints[i], namespace); ok {
					block(uid)
				}
				skipped++
			}
			continue
		}
		for i := range slice.Endpoints {
			ep := &slice.Endpoints[i]
			uid, ok := endpointUID(ep, namespace)
			if !ok {
				skipped++
				continue
			}
			if _, isBlocked := blocked[uid]; isBlocked {
				skipped++
				continue
			}
			if !endpointReady(ep) {
				block(uid)
				skipped++
				continue
			}
			addr, ok := endpointAddr(ep, port)
			if !ok {
				block(uid)
				skipped++
				continue
			}
			if existing, exists := addresses[uid]; exists {
				if existing != addr {
					block(uid)
					skipped++
				}
				continue
			}
			addresses[uid] = addr
		}
	}

	// 仅对已经可派的候选检查跨 UID 的相同 IP:port；全部排除，避免重复容量核算。
	byAddr := make(map[string][]string)
	for uid, addr := range addresses {
		byAddr[addr] = append(byAddr[addr], uid)
	}
	for _, uids := range byAddr {
		if len(uids) < 2 {
			continue
		}
		for _, uid := range uids {
			delete(addresses, uid)
			blocked[uid] = struct{}{}
		}
		skipped += len(uids)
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

// endpointUID 提取可归属的 Pod UID；targetRef 缺失、非 Pod、UID 为空或 namespace 不匹配时返回 false。
// 该步骤先于就绪判断，保证同一 UID 的非可派发状态能够进入冲突判断。
func endpointUID(ep *discoveryv1.Endpoint, namespace string) (string, bool) {
	if ep == nil || ep.TargetRef == nil {
		return "", false
	}
	ref := ep.TargetRef
	if ref.Kind != "Pod" || ref.UID == "" {
		return "", false
	}
	if ref.Namespace != "" && ref.Namespace != namespace {
		return "", false
	}
	return string(ref.UID), true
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

// endpointAddr 从端点提取单个规范 IPv4 地址并构造 host:port；缺失或异常字段返回 false。
func endpointAddr(ep *discoveryv1.Endpoint, port int) (string, bool) {
	if ep == nil || len(ep.Addresses) != 1 {
		return "", false
	}
	addr := ep.Addresses[0]
	ip := net.ParseIP(addr)
	if ip == nil || ip.To4() == nil || ip.String() != addr {
		return "", false
	}
	return net.JoinHostPort(addr, strconv.Itoa(port)), true
}
