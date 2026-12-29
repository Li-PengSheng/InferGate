package backend

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"time"
)

const (
	// DefaultMaxUpstreamResponseBytes 是非流式上游 HTTP 响应体允许读取的最大字节数（4 MiB，B2 工程初值，非压测结论）。
	// 防止异常或恶意上游返回超大响应体导致 Worker 或 Gateway 内存无界增长。
	DefaultMaxUpstreamResponseBytes int64 = 4 << 20

	// DefaultMaxUpstreamEventBytes 是流式上游（Ollama NDJSON / 远程 SSE）单行或单事件允许的最大字节数
	// （256 KiB，B2 工程初值，非压测结论），防止缺失换行或超大帧引发无界缓冲。
	DefaultMaxUpstreamEventBytes = 256 << 10
)

var (
	// errUpstreamEventTooLarge 标识上游流式单行或单事件超过安全上限。
	errUpstreamEventTooLarge = errors.New("upstream stream event exceeds maximum allowed size")

	// errUpstreamResponseTooLarge 标识上游非流式 HTTP 响应体超过安全上限。
	errUpstreamResponseTooLarge = errors.New("upstream response body exceeds maximum allowed size")
)

// newSharedHTTPClient 构造面向单个模型后端（Ollama 或远程 OpenAI 兼容 API）复用的 HTTP 客户端与连接池。
//
// 安全与生命周期约束：
//   - 禁用自动 HTTP 重定向（CheckRedirect 返回 http.ErrUseLastResponse），防止 3xx 跳转将上游 Authorization
//     凭据或提示词泄露给非预期主机；
//   - 不在 Client 上设置固定短 Timeout，避免误杀合法长流式推理；超时与取消统一由每次请求的 ctx 传播控制；
//   - 调用方负责在进程退出时调用返回的 Transport.CloseIdleConnections() 释放空闲连接。
func newSharedHTTPClient(maxIdlePerHost int) (*http.Client, *http.Transport) {
	if maxIdlePerHost <= 0 {
		maxIdlePerHost = 16
	}
	dialer := &net.Dialer{
		Timeout:   5 * time.Second,
		KeepAlive: 30 * time.Second,
	}
	transport := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           dialer.DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          64,
		MaxIdleConnsPerHost:   maxIdlePerHost,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   5 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}
	client := &http.Client{
		Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	return client, transport
}

// readBoundedBody 从上游响应体最多读取 limit 字节；若实际响应超出 limit，返回 errUpstreamResponseTooLarge。
func readBoundedBody(r io.Reader, limit int64) ([]byte, error) {
	if limit <= 0 {
		limit = DefaultMaxUpstreamResponseBytes
	}
	data, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > limit {
		return nil, errUpstreamResponseTooLarge
	}
	return data, nil
}

// readBoundedLine 从缓冲流中读取以 '\n' 结尾的单行，严格限制单行最大字节数，避免无界内存增长。
// 遇到流尾且已无剩余字节时返回 io.EOF；若流尾存在未以 '\n' 结尾的最后一行，先返回该行并在下一次调用返回 io.EOF。
func readBoundedLine(r *bufio.Reader, maxBytes int) ([]byte, error) {
	if maxBytes <= 0 {
		maxBytes = DefaultMaxUpstreamEventBytes
	}
	var line []byte
	for {
		frag, err := r.ReadSlice('\n')
		if len(line)+len(frag) > maxBytes {
			return nil, errUpstreamEventTooLarge
		}
		line = append(line, frag...)
		if err == nil {
			return line, nil
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		if errors.Is(err, io.EOF) {
			if len(line) > 0 {
				return line, nil
			}
			return nil, io.EOF
		}
		return nil, err
	}
}

// hasLoneJSONSurrogate 对已通过 UTF-8 校验的 JSON 原始字节执行 O(N) 轻量词法扫描，
// 拒绝字符串内未配对的 UTF-16 代理转义（\uD800–\uDFFF），避免 encoding/json 静默替换为 U+FFFD。
func hasLoneJSONSurrogate(data []byte) bool {
	inString := false
	for i := 0; i < len(data); i++ {
		b := data[i]
		if !inString {
			if b == '"' {
				inString = true
			}
			continue
		}
		if b == '"' {
			inString = false
			continue
		}
		if b != '\\' {
			continue
		}
		if i+1 >= len(data) {
			return false
		}
		if data[i+1] != 'u' {
			i++
			continue
		}
		if i+5 >= len(data) {
			return false
		}
		u1, ok := parseHex4(data[i+2 : i+6])
		if !ok {
			return false
		}
		i += 5

		switch {
		case u1 >= 0xD800 && u1 <= 0xDBFF:
			if i+6 >= len(data) || data[i+1] != '\\' || data[i+2] != 'u' {
				return true
			}
			u2, ok := parseHex4(data[i+3 : i+7])
			if !ok || u2 < 0xDC00 || u2 > 0xDFFF {
				return true
			}
			i += 6
		case u1 >= 0xDC00 && u1 <= 0xDFFF:
			return true
		}
	}
	return false
}

func parseHex4(b []byte) (uint16, bool) {
	if len(b) != 4 {
		return 0, false
	}
	var v uint16
	for _, c := range b {
		v <<= 4
		switch {
		case c >= '0' && c <= '9':
			v |= uint16(c - '0')
		case c >= 'a' && c <= 'f':
			v |= uint16(c-'a') + 10
		case c >= 'A' && c <= 'F':
			v |= uint16(c-'A') + 10
		default:
			return 0, false
		}
	}
	return v, true
}

// isContextError 判断错误是否源于调用方上下文取消或超时（含 Go net/http 包装的上下文错误）。
func isContextError(ctx context.Context, err error) error {
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return context.DeadlineExceeded
	}
	if errors.Is(err, context.Canceled) {
		return context.Canceled
	}
	return nil
}
