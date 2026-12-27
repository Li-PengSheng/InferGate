//go:build !race

package integration

// raceBuild 指示当前测试未启用 -race，编译子进程二进制时不附加 -race 标志。
const raceBuild = false
