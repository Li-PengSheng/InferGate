//go:build unix

package gpuguard

import (
	"os/exec"
	"syscall"
)

// configureSMICommandProcessGroup 将 nvidia-smi 子进程放入独立进程组，
// 并在上下文取消/超时时向整个进程组发送 SIGKILL，避免子进程派生孙进程持住 stdout/stderr 管道导致 cmd.Wait 长时间阻塞。
func configureSMICommandProcessGroup(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		if cmd.Process == nil {
			return nil
		}
		return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	}
}
