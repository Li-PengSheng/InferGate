package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/Li-PengSheng/InferGate/internal/config"
)

// defaultDrainRequestTimeout 是 `worker drain` 子命令一次本地 HTTP 调用的硬上限。
// 只约束 preStop/运维本地触发进程，不改变服务端排空与 GracefulStop 的既有预算。
const defaultDrainRequestTimeout = 2 * time.Second

// runDrainCLI 解析 `worker drain` 子命令并触发本地回环 /drain；返回进程退出码。
// 该子命令使用同一二进制、无需安装 curl/wget；连接目标默认取管理端口并强制回环。
func runDrainCLI(args []string, stderr io.Writer) int {
	return runDrainCLIWithClient(args, stderr, &http.Client{Timeout: defaultDrainRequestTimeout})
}

// runDrainCLIWithClient 允许测试注入带较短超时的 HTTP Client，验证请求有界返回。
func runDrainCLIWithClient(args []string, stderr io.Writer, client *http.Client) int {
	if stderr == nil {
		stderr = io.Discard
	}
	if client == nil {
		client = &http.Client{Timeout: defaultDrainRequestTimeout}
	}
	fs := flag.NewFlagSet("worker drain", flag.ContinueOnError)
	fs.SetOutput(stderr)
	target := fs.String("url", "", "drain URL; default derives from INFERGATE_WORKER_ADMIN_ADDR and uses loopback")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if fs.NArg() != 0 {
		fmt.Fprintln(stderr, "worker drain: unexpected positional arguments")
		return 2
	}
	urlStr := *target
	if urlStr == "" {
		var err error
		urlStr, err = defaultDrainURL()
		if err != nil {
			fmt.Fprintf(stderr, "worker drain: %v\n", err)
			return 2
		}
	}
	u, err := url.Parse(urlStr)
	if err != nil || u.Scheme != "http" || u.Host == "" || u.Path != "/drain" {
		fmt.Fprintln(stderr, "worker drain: url must be http://<loopback>:<port>/drain")
		return 2
	}
	if !isLoopbackHost(u.Hostname()) {
		fmt.Fprintln(stderr, "worker drain: target must be a loopback address")
		return 2
	}
	req, err := http.NewRequest(http.MethodGet, u.String(), nil)
	if err != nil {
		fmt.Fprintf(stderr, "worker drain: build request: %v\n", err)
		return 2
	}
	resp, err := client.Do(req)
	if err != nil {
		fmt.Fprintf(stderr, "worker drain: request failed: %v\n", err)
		return 1
	}
	defer resp.Body.Close()
	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		fmt.Fprintf(stderr, "worker drain: status %d: %s\n", resp.StatusCode, strings.TrimSpace(string(body)))
		return 1
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	return 0
}

// defaultDrainURL 从现有管理端口配置推导本地回环目标：仅取端口并固定连接 127.0.0.1，
// 避免配置为通配地址时误连 Pod 外地址，也避免依赖用户可伪造的代理信息。
func defaultDrainURL() (string, error) {
	raw := config.DefaultWorkerAdminAddr
	if value, ok := os.LookupEnv(config.EnvWorkerAdminAddr); ok {
		raw = value
	}
	_, port, err := net.SplitHostPort(raw)
	if err != nil || port == "" {
		return "", fmt.Errorf("invalid %s address", config.EnvWorkerAdminAddr)
	}
	return "http://" + net.JoinHostPort("127.0.0.1", port) + "/drain", nil
}
