package config

import (
	"fmt"
	"net"
	"net/netip"
	"strings"
)

// 本地 pprof 诊断服务的环境变量名与默认值（Gateway 与 Worker 使用独立开关和地址）。
const (
	// EnvGatewayPProfEnabled 指定 Gateway 是否启用本地 pprof 诊断端口（"true" 或 "false"，默认 "false"）。
	EnvGatewayPProfEnabled = "INFERGATE_GATEWAY_PPROF_ENABLED"
	// EnvGatewayPProfAddr 指定 Gateway pprof 诊断监听地址（须为显式回环 IP:port，默认 "127.0.0.1:6060"）。
	EnvGatewayPProfAddr = "INFERGATE_GATEWAY_PPROF_ADDR"
	// EnvWorkerPProfEnabled 指定 Worker 是否启用本地 pprof 诊断端口（"true" 或 "false"，默认 "false"）。
	EnvWorkerPProfEnabled = "INFERGATE_WORKER_PPROF_ENABLED"
	// EnvWorkerPProfAddr 指定 Worker pprof 诊断监听地址（须为显式回环 IP:port，默认 "127.0.0.1:6061"）。
	EnvWorkerPProfAddr = "INFERGATE_WORKER_PPROF_ADDR"

	// DefaultGatewayPProfEnabled 默认关闭 Gateway 本地 pprof，避免默认暴露诊断能力。
	DefaultGatewayPProfEnabled = false
	// DefaultGatewayPProfAddr 是 Gateway pprof 诊断端口的默认回环监听地址。
	DefaultGatewayPProfAddr = "127.0.0.1:6060"
	// DefaultWorkerPProfEnabled 默认关闭 Worker 本地 pprof，避免默认暴露诊断能力。
	DefaultWorkerPProfEnabled = false
	// DefaultWorkerPProfAddr 是 Worker pprof 诊断端口的默认回环监听地址。
	DefaultWorkerPProfAddr = "127.0.0.1:6061"
)

// PProfConfig 保存进程级本地 pprof 诊断服务配置。
// 默认关闭；启用时只允许绑定显式回环 IP 地址，且不得与业务/管理监听地址冲突。
type PProfConfig struct {
	// Enabled 表示是否创建独立的 pprof 诊断监听器与服务协程。
	Enabled bool
	// Addr 为 pprof 诊断服务的 host:port 监听地址，主机必须是显式回环 IP。
	Addr string
}

// loadPProfConfig 读取并校验单个进程的本地 pprof 开关与监听地址。
// 未设置时使用默认值；显式空值、非法布尔值、非回环/通配/主机名地址与非法端口均拒绝启动。
func loadPProfConfig(enabledKey, addrKey string, defaultEnabled bool, defaultAddr string) (PProfConfig, error) {
	enabledRaw, err := lookupOrDefault(enabledKey, fmt.Sprintf("%t", defaultEnabled))
	if err != nil {
		return PProfConfig{}, err
	}
	var enabled bool
	switch enabledRaw {
	case "true":
		enabled = true
	case "false":
		enabled = false
	default:
		return PProfConfig{}, fmt.Errorf("%s: must be \"true\" or \"false\"", enabledKey)
	}

	addr, err := lookupOrDefault(addrKey, defaultAddr)
	if err != nil {
		return PProfConfig{}, err
	}
	if err := validatePProfAddr(addrKey, addr); err != nil {
		return PProfConfig{}, err
	}
	return PProfConfig{Enabled: enabled, Addr: addr}, nil
}

// validatePProfAddr 校验 pprof 诊断监听地址必须为显式回环 IP:port。
// 拒绝空主机（:6060）、通配地址（0.0.0.0 / ::）、非回环 IP、localhost 等主机名、URI 前缀及非法端口，
// 确保诊断口不会意外绑定到局域网或公网接口。
func validatePProfAddr(envKey, addr string) error {
	if strings.TrimSpace(addr) != addr || addr == "" {
		return fmt.Errorf("%s: invalid pprof listen address format", envKey)
	}
	if strings.Contains(addr, "://") {
		return fmt.Errorf("%s: pprof listen address must be host:port without URI scheme", envKey)
	}
	host, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("%s: invalid pprof listen address format", envKey)
	}
	if host == "" {
		return fmt.Errorf("%s: pprof listen address must include an explicit loopback IP", envKey)
	}
	ip, err := netip.ParseAddr(host)
	if err != nil || ip.Zone() != "" || !ip.IsLoopback() {
		return fmt.Errorf("%s: pprof listen address must use an explicit loopback IP address", envKey)
	}
	port, err := parseStrictDecimalInt(portStr)
	if err != nil || port < minTCPPort || port > maxTCPPort {
		return fmt.Errorf("%s: port must be a decimal integer between %d and %d", envKey, minTCPPort, maxTCPPort)
	}
	return nil
}

// listenAddrsConflict 判断 pprof 诊断地址是否与已有 HTTP/gRPC 监听地址冲突。
// 除规范化地址相等外，空主机或通配 IP 在同一端口上会覆盖回环地址，同样视为冲突。
func listenAddrsConflict(a, b string) bool {
	if canonicalListenAddr(a) == canonicalListenAddr(b) {
		return true
	}
	ah, ap, aerr := net.SplitHostPort(a)
	bh, bp, berr := net.SplitHostPort(b)
	if aerr != nil || berr != nil || ap != bp {
		return false
	}
	isWildcard := func(host string) bool {
		if host == "" {
			return true
		}
		ip, err := netip.ParseAddr(host)
		return err == nil && ip.IsUnspecified()
	}
	return isWildcard(ah) || isWildcard(bh)
}
