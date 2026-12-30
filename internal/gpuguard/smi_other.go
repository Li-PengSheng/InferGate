//go:build !unix

package gpuguard

import "os/exec"

func configureSMICommandProcessGroup(_ *exec.Cmd) {}
