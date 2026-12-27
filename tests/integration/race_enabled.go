//go:build race

package integration

// raceBuild 在测试进程启用 -race 时同步为编译出的真实子进程二进制开启竞态检测。
const raceBuild = true
