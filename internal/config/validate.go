// Package config 负责读取并校验 Gateway 与 Worker 的进程启动配置。
//
// 边界说明：
//   - A1 阶段仅支持使用环境变量覆盖内置默认值，不读取 .env 文件或 YAML，不提供热更新。
//   - 不持有全局可变配置单例；Gateway 与 Worker 各自独立加载自身字段，互不干扰。
//   - 任何校验失败都只报告出错字段与原因，不打印完整配置，避免后续接入凭据时发生泄密。
package config

import (
	"fmt"
	"net"
	"net/netip"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	minTCPPort = 1
	maxTCPPort = 65535
)

// lookupOrDefault 读取单个环境变量。
//
// 必须使用 os.LookupEnv 而非 os.Getenv：os.Getenv 会把“变量未设置”与“显式赋值为空字符串”
// 折叠成相同的 ""，导致部署脚本误把变量置空（例如 INFERGATE_GATEWAY_HTTP_ADDR=""）时
// 静默回退到默认值而掩盖配置错误。这里严格区分两者：未设置时返回默认值，显式空值立即报错。
func lookupOrDefault(envKey, defaultVal string) (string, error) {
	val, ok := os.LookupEnv(envKey)
	if !ok {
		return defaultVal, nil
	}
	if val == "" {
		return "", fmt.Errorf("%s: must not be empty", envKey)
	}
	return val, nil
}

// lookupRequired 读取必填环境变量。
//
// 与 lookupOrDefault 一致使用 os.LookupEnv 区分未设置与显式空值；
// 校验失败仅返回环境变量名，绝不打印字段值，防止凭据泄密。
func lookupRequired(envKey string) (string, error) {
	val, ok := os.LookupEnv(envKey)
	if !ok {
		return "", fmt.Errorf("%s: is required", envKey)
	}
	if val == "" {
		return "", fmt.Errorf("%s: must not be empty", envKey)
	}
	return val, nil
}

// validateAPIKey 校验静态 Bearer API Key 格式。
//
// 仅允许非空且不含空白字符、逗号或控制字符（含 CR/LF/DEL）的可见 ASCII 字符，
// 避免在 HTTP Authorization Header 中引入换行注入、复制粘贴不可见字符，
// 或与入口拒绝逗号拼接凭据的鉴权规则冲突。
// 错误信息仅报告环境变量名与原因，绝不回显密钥原文。
func validateAPIKey(envKey, val string) error {
	if val == "" || strings.TrimSpace(val) == "" {
		return fmt.Errorf("%s: must not be empty or whitespace-only", envKey)
	}
	for i := 0; i < len(val); i++ {
		b := val[i]
		if b <= 0x20 || b >= 0x7f || b == ',' {
			return fmt.Errorf("%s: must contain only visible ASCII characters without spaces, commas, or control characters", envKey)
		}
	}
	return nil
}

// validateModelName 校验模型别名或上游实际模型标识。
//
// 要求非空、无首尾空白且不包含控制字符。
func validateModelName(envKey, val string) error {
	if val == "" || strings.TrimSpace(val) != val {
		return fmt.Errorf("%s: must not be empty or contain leading/trailing whitespace", envKey)
	}
	for i := 0; i < len(val); i++ {
		if val[i] < 0x20 || val[i] == 0x7f {
			return fmt.Errorf("%s: must not contain control characters", envKey)
		}
	}
	return nil
}

// validateDialAddr 校验客户端拨号目标地址（host:port）。
//
// 与监听地址 validateListenAddr 的关键区别：
//   - 监听地址允许空主机（":8080"）与通配地址（"0.0.0.0:8080"、"[::]:8080"）；
//   - 客户端拨号目标必须指定明确主机，拒绝空主机、通配地址以及带协议前缀的 URI（如 "http://..."），
//     防止把服务端监听地址误配为拨号目标或在无意间依赖未预期的默认回环解析。
func validateDialAddr(envKey, addr string) error {
	if strings.TrimSpace(addr) != addr || addr == "" {
		return fmt.Errorf("%s: invalid target address format", envKey)
	}
	if strings.Contains(addr, "://") {
		return fmt.Errorf("%s: target address must be host:port without URI scheme", envKey)
	}

	host, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("%s: invalid target address format", envKey)
	}
	if host == "" {
		return fmt.Errorf("%s: target address must include an explicit host", envKey)
	}

	if err := validateHost(envKey, addr, host); err != nil {
		return err
	}
	if ip, err := netip.ParseAddr(host); err == nil && ip.IsUnspecified() {
		return fmt.Errorf("%s: target address must not use an unspecified wildcard IP", envKey)
	}

	port, err := parseStrictDecimalInt(portStr)
	if err != nil || port < minTCPPort || port > maxTCPPort {
		return fmt.Errorf("%s: port must be a decimal integer between %d and %d", envKey, minTCPPort, maxTCPPort)
	}
	return nil
}

// validateListenAddr 校验 host:port 形式的监听地址。
//
// 支持空主机（如 ":8080"）、合法 IPv4、带方括号的合法 IPv6 及合法主机名，
// 端口必须为十进制整数且位于 [1, 65535]。校验失败时仅返回包含 envKey 的错误。
func validateListenAddr(envKey, addr string) error {
	if strings.TrimSpace(addr) != addr || addr == "" {
		return fmt.Errorf("%s: invalid listen address format", envKey)
	}

	host, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("%s: invalid listen address format", envKey)
	}

	if err := validateHost(envKey, addr, host); err != nil {
		return err
	}

	port, err := parseStrictDecimalInt(portStr)
	if err != nil || port < minTCPPort || port > maxTCPPort {
		return fmt.Errorf("%s: port must be a decimal integer between %d and %d", envKey, minTCPPort, maxTCPPort)
	}

	return nil
}

// validateHost 校验 net.SplitHostPort 拆分出的主机部分。
//
// net.SplitHostPort 本身不校验主机合法性，例如 "[]:8080"、"[127.0.0.1]:8080"、
// "999.999.999.999:8080" 或含空格的主机都会通过拆分，因此必须在此进一步约束。
func validateHost(envKey, rawAddr, host string) error {
	// 必须先检查方括号前缀再放行空主机：net.SplitHostPort("[]:8080") 会返回 host == ""，
	// 若先判断 host == "" 会把非法的 "[]:8080" 误判为合法的空主机监听地址 ":8080"。
	if strings.HasPrefix(rawAddr, "[") {
		ip, err := netip.ParseAddr(host)
		if err != nil || !ip.Is6() {
			return fmt.Errorf("%s: bracketed host must be a valid IPv6 address", envKey)
		}
		return nil
	}

	if host == "" {
		return nil
	}

	// 未带方括号时，若能解析为 IP 地址，只允许 IPv4（裸 IPv6 已被 SplitHostPort 拒绝）。
	if ip, err := netip.ParseAddr(host); err == nil {
		if !ip.Is4() {
			return fmt.Errorf("%s: IPv6 host must be enclosed in brackets", envKey)
		}
		return nil
	}

	if !isValidHostname(host) {
		return fmt.Errorf("%s: invalid host in listen address", envKey)
	}
	return nil
}

// isValidHostname 按 RFC 1123 校验主机名，同时拒绝全数字顶级标签以避免误放行
// "999.999.999.999" 这类非法 IPv4 字面量。
func isValidHostname(host string) bool {
	if len(host) == 0 || len(host) > 253 {
		return false
	}

	labels := strings.Split(host, ".")
	for _, label := range labels {
		if len(label) == 0 || len(label) > 63 {
			return false
		}
		if label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}
		for i := 0; i < len(label); i++ {
			c := label[i]
			isAlphaNum := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
			if !isAlphaNum && c != '-' {
				return false
			}
		}
	}

	// 最后一个标签不能全为数字，否则会把超出 255 的伪 IPv4 当成合法主机名。
	last := labels[len(labels)-1]
	if isAllASCIIDigits(last) {
		return false
	}
	return true
}

// parsePositiveInt 解析十进制正整数容量配置，拒绝非数字字符、符号前缀、零值、负数及 int 溢出。
func parsePositiveInt(envKey, raw string) (int, error) {
	v, err := parseStrictDecimalInt(raw)
	if err != nil || v <= 0 {
		return 0, fmt.Errorf("%s: must be a positive decimal integer within int range", envKey)
	}
	return v, nil
}

// parseBoundedNonNegativeInt 解析 [0, maxVal] 范围内的纯十进制非负整数配置（如等待队列容量，0 表示显式禁用排队），
// 拒绝空串、符号前缀（"+0"/"-1"）、非数字、int 溢出及超过 maxVal 的超大值（防止无界预分配风险）。
func parseBoundedNonNegativeInt(envKey, raw string, maxVal int) (int, error) {
	v, err := parseStrictDecimalInt(raw)
	if err != nil || v < 0 || v > maxVal {
		return 0, fmt.Errorf("%s: must be a decimal integer between 0 and %d", envKey, maxVal)
	}
	return v, nil
}

// parseStrictDecimalInt 只接受纯 ASCII 十进制数字并转为 int。
//
// 不直接依赖 strconv.Atoi 是因为 Atoi 允许 "+64"、"-1" 等带符号形式；
// 先做纯数字字节检查，再用 strconv.Atoi 精确检测 int 上界溢出。
func parseStrictDecimalInt(raw string) (int, error) {
	if len(raw) == 0 || !isAllASCIIDigits(raw) {
		return 0, fmt.Errorf("not a base-10 unsigned integer")
	}
	return strconv.Atoi(raw)
}

func isAllASCIIDigits(s string) bool {
	if len(s) == 0 {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// parseNonNegativeDuration 解析非负 Go 时长字符串（如 "0s"、"10ms"、"1s"），
// 拒绝前后空白、非法格式与负数。
func parseNonNegativeDuration(envKey, raw string) (time.Duration, error) {
	if strings.TrimSpace(raw) != raw || raw == "" {
		return 0, fmt.Errorf("%s: must be a valid non-negative duration (e.g. 0s, 100ms, 1s)", envKey)
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d < 0 {
		return 0, fmt.Errorf("%s: must be a valid non-negative duration (e.g. 0s, 100ms, 1s)", envKey)
	}
	return d, nil
}

// parsePositiveDuration 解析正数 Go 时长字符串（如 "500ms"、"5s"），
// 拒绝前后空白、非法格式、零值与负数。
func parsePositiveDuration(envKey, raw string) (time.Duration, error) {
	if strings.TrimSpace(raw) != raw || raw == "" {
		return 0, fmt.Errorf("%s: must be a valid positive duration (e.g. 500ms, 5s)", envKey)
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d <= 0 {
		return 0, fmt.Errorf("%s: must be a valid positive duration (e.g. 500ms, 5s)", envKey)
	}
	return d, nil
}

// validateHTTPBaseURL 校验指向模型后端（Ollama 或远程 OpenAI 兼容 API）的 HTTP/HTTPS 基础地址。
//
// 安全与格式约束：
//   - 仅允许 http:// 或 https://，拒绝其他协议、前后空白、控制字符、内嵌凭据（user:pass@）、查询串与片段；
//   - 必须包含明确主机且拒绝通配 IP（0.0.0.0 / ::），若显式带端口须为 [1, 65535] 十进制整数；
//   - 规范化去除末尾多余的 '/'，便于后续统一拼接 "/api/chat" 或 "/chat/completions"。
func validateHTTPBaseURL(envKey, raw string) (string, error) {
	if strings.TrimSpace(raw) != raw || raw == "" {
		return "", fmt.Errorf("%s: invalid HTTP base URL", envKey)
	}
	for i := 0; i < len(raw); i++ {
		if raw[i] < 0x20 || raw[i] == 0x7f {
			return "", fmt.Errorf("%s: URL must not contain control characters", envKey)
		}
	}
	u, err := url.Parse(raw)
	if err != nil {
		// 严禁使用 %w 包装 *url.Error：标准库 url.Error.Error() 会把原始 URL 全文（含内嵌凭据或查询参数）拼入错误串并落入启动日志。
		return "", fmt.Errorf("%s: invalid HTTP base URL", envKey)
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return "", fmt.Errorf("%s: URL scheme must be http or https", envKey)
	}
	if u.User != nil {
		return "", fmt.Errorf("%s: URL must not embed credentials", envKey)
	}
	if u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return "", fmt.Errorf("%s: URL must not contain query string or fragment", envKey)
	}
	if u.Host == "" {
		return "", fmt.Errorf("%s: URL must include an explicit host", envKey)
	}

	host := u.Hostname()
	portStr := u.Port()
	if host == "" {
		return "", fmt.Errorf("%s: URL must include an explicit host", envKey)
	}
	if portStr != "" {
		port, err := parseStrictDecimalInt(portStr)
		if err != nil || port < minTCPPort || port > maxTCPPort {
			return "", fmt.Errorf("%s: URL port must be a decimal integer between %d and %d", envKey, minTCPPort, maxTCPPort)
		}
		if err := validateHost(envKey, u.Host, host); err != nil {
			return "", err
		}
	} else {
		// 无端口时仍按主机规则校验（IPv4/IPv6 字面量或合法 RFC 1123 主机名）。
		if strings.HasPrefix(u.Host, "[") {
			if !strings.HasSuffix(u.Host, "]") {
				return "", fmt.Errorf("%s: invalid bracketed IPv6 host", envKey)
			}
			ip, err := netip.ParseAddr(host)
			if err != nil || !ip.Is6() {
				return "", fmt.Errorf("%s: bracketed host must be a valid IPv6 address", envKey)
			}
		} else if ip, err := netip.ParseAddr(host); err == nil {
			if !ip.Is4() {
				return "", fmt.Errorf("%s: IPv6 host must be enclosed in brackets", envKey)
			}
		} else if !isValidHostname(host) {
			return "", fmt.Errorf("%s: invalid host in URL", envKey)
		}
	}
	if ip, err := netip.ParseAddr(host); err == nil && ip.IsUnspecified() {
		return "", fmt.Errorf("%s: URL host must not use an unspecified wildcard IP", envKey)
	}

	u.Scheme = scheme
	u.Path = strings.TrimRight(u.Path, "/")
	u.RawPath = ""
	return u.String(), nil
}

// canonicalListenAddr 将已通过校验的监听地址规范化为“规范主机 + 十进制端口”，
// 用于检测 Worker 的 AdminAddr 与 GRPCAddr 是否指向同一监听端点（包括 IPv6 等价写法）。
// 调用方必须先通过 validateListenAddr 校验 addr。
func canonicalListenAddr(addr string) string {
	host, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		return addr
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		return addr
	}
	if host != "" {
		if ip, err := netip.ParseAddr(host); err == nil {
			host = ip.String()
		} else {
			host = strings.ToLower(host)
		}
	}
	return net.JoinHostPort(host, strconv.Itoa(port))
}
