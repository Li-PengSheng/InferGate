// Package kind 验证 Kind 部署/清理脚本的离线命令边界。
package kind

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

type fakeKindEnv struct {
	t             *testing.T
	root          string
	bin           string
	home          string
	logFile       string
	clustersFile  string
	bashPath      string
	scriptDir     string
	extraEnv      []string
	dockerInspect string
}

func newFakeKindEnv(t *testing.T) *fakeKindEnv {
	t.Helper()
	_, thisFile, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller failed")
	}
	root := t.TempDir()
	env := &fakeKindEnv{
		t:             t,
		root:          root,
		bin:           filepath.Join(root, "bin"),
		home:          filepath.Join(root, "home"),
		logFile:       filepath.Join(root, "commands.log"),
		clustersFile:  filepath.Join(root, "clusters.txt"),
		scriptDir:     filepath.Dir(thisFile),
		dockerInspect: "1",
	}
	for _, dir := range []string{env.bin, env.home} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(env.clustersFile, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	var err error
	env.bashPath, err = exec.LookPath("bash")
	if err != nil {
		t.Fatalf("lookup bash: %v", err)
	}
	for _, tool := range []string{"awk", "grep", "dirname", "mkdir", "rm"} {
		toolPath, err := exec.LookPath(tool)
		if err != nil {
			t.Fatalf("lookup %s: %v", tool, err)
		}
		if err := os.Symlink(toolPath, filepath.Join(env.bin, tool)); err != nil {
			t.Fatalf("symlink %s: %v", tool, err)
		}
	}
	env.writeExecutable("kind", fmt.Sprintf(`#!%s
set -u
printf 'kind %%s\n' "$*" >> "$FAKE_LOG"
case "${1:-}" in
  version)
    printf 'kind v0.33.0 go1.26.7 linux/amd64\n'
    ;;
  get)
    if [[ "${2:-}" == "clusters" ]]; then
      if [[ "${FAKE_KIND_GET_FAIL:-0}" == "1" ]]; then
        printf 'synthetic kind get clusters failure\n' >&2
        exit 1
      fi
      printf '%%s' "$(<"${FAKE_KIND_CLUSTERS_FILE:?}")"
    fi
    ;;
esac
if [[ "${1:-}" == "delete" && "${FAKE_KIND_DELETE_FAIL:-0}" == "1" ]]; then
  printf 'synthetic kind delete failure\n' >&2
  exit 1
fi
exit 0
`, env.bashPath))
	env.writeExecutable("kubectl", fmt.Sprintf(`#!%s
set -u
printf 'kubectl %%s\n' "$*" >> "$FAKE_LOG"
if [[ "${1:-}" == "version" && "${2:-}" == "--client" ]]; then
  printf 'Client Version: v1.37.0\nKustomize Version: v5.8.1\n'
  exit 0
fi
if [[ "${FAKE_KUBECTL_CONFIG_GET_CONTEXTS_FAIL:-0}" == "1" && "$*" == *"config get-contexts"* ]]; then
  exit 1
fi
exit 0
`, env.bashPath))
	env.writeExecutable("docker", fmt.Sprintf(`#!%s
set -u
printf 'docker %%s\n' "$*" >> "$FAKE_LOG"
if [[ "${1:-}" == "image" && "${2:-}" == "inspect" ]]; then
  exit "${FAKE_DOCKER_INSPECT_RC:-1}"
fi
if [[ "${1:-}" == "context" && "${2:-}" == "show" ]]; then
  printf 'default\n'
fi
exit 0
`, env.bashPath))
	return env
}

func (e *fakeKindEnv) writeExecutable(name, content string) {
	e.t.Helper()
	path := filepath.Join(e.bin, name)
	if err := os.WriteFile(path, []byte(content), 0o755); err != nil {
		e.t.Fatalf("write fake %s: %v", name, err)
	}
}

func (e *fakeKindEnv) removeKubectl() {
	e.t.Helper()
	if err := os.Remove(filepath.Join(e.bin, "kubectl")); err != nil {
		e.t.Fatalf("remove fake kubectl: %v", err)
	}
}

func (e *fakeKindEnv) setClusters(content string) {
	e.t.Helper()
	if err := os.WriteFile(e.clustersFile, []byte(content), 0o644); err != nil {
		e.t.Fatalf("write clusters: %v", err)
	}
}

func (e *fakeKindEnv) kubeconfigPath() string {
	return filepath.Join(e.home, ".kube", "infergate-f1.kubeconfig")
}

func (e *fakeKindEnv) writeKubeconfig(content string) {
	e.t.Helper()
	path := e.kubeconfigPath()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		e.t.Fatalf("mkdir kubeconfig dir: %v", err)
	}
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		e.t.Fatalf("write kubeconfig: %v", err)
	}
}

func (e *fakeKindEnv) run(script string, extraEnv ...string) (string, int) {
	e.t.Helper()
	cmd := exec.Command(e.bashPath, filepath.Join(e.scriptDir, script))
	cmd.Dir = e.root
	env := []string{
		"HOME=" + e.home,
		"PATH=" + e.bin,
		"LC_ALL=C",
		"FAKE_LOG=" + e.logFile,
		"FAKE_KIND_CLUSTERS_FILE=" + e.clustersFile,
		"FAKE_DOCKER_INSPECT_RC=" + e.dockerInspect,
	}
	env = append(env, extraEnv...)
	cmd.Env = env
	output, err := cmd.CombinedOutput()
	if err == nil {
		return string(output), 0
	}
	if exitErr, ok := err.(*exec.ExitError); ok {
		return string(output), exitErr.ExitCode()
	}
	e.t.Fatalf("run %s: %v", script, err)
	return "", -1
}

func (e *fakeKindEnv) commandLog() string {
	e.t.Helper()
	data, err := os.ReadFile(e.logFile)
	if err != nil {
		if os.IsNotExist(err) {
			return ""
		}
		e.t.Fatalf("read command log: %v", err)
	}
	return string(data)
}

func TestUpRejectsClusterQueryFailure(t *testing.T) {
	env := newFakeKindEnv(t)
	env.setClusters("infergate-f1\n")
	output, code := env.run("up.sh", "FAKE_KIND_GET_FAIL=1")
	if code == 0 {
		t.Fatalf("up.sh exit code = 0 with failing cluster query; output:\n%s", output)
	}
	if !strings.Contains(output, "failed to query kind clusters") {
		t.Fatalf("up.sh output missing query failure diagnostic:\n%s", output)
	}
	log := env.commandLog()
	for _, forbidden := range []string{"docker build", "kind create", "kind load", "kind delete"} {
		if strings.Contains(log, forbidden) {
			t.Fatalf("up.sh ran %q after cluster query failure; log:\n%s", forbidden, log)
		}
	}
	if _, err := os.Lstat(env.kubeconfigPath()); !os.IsNotExist(err) {
		t.Fatalf("up.sh created kubeconfig after cluster query failure: %v", err)
	}
}

func TestDownRejectsClusterQueryFailureAndPreservesLocalResources(t *testing.T) {
	env := newFakeKindEnv(t)
	env.setClusters("infergate-f1\n")
	env.writeKubeconfig("dedicated-kubeconfig-sentinel\n")
	env.dockerInspect = "0"
	output, code := env.run("down.sh", "FAKE_KIND_GET_FAIL=1")
	if code == 0 {
		t.Fatalf("down.sh exit code = 0 with failing cluster query; output:\n%s", output)
	}
	if !strings.Contains(output, "failed to query kind clusters") {
		t.Fatalf("down.sh output missing query failure diagnostic:\n%s", output)
	}
	log := env.commandLog()
	for _, forbidden := range []string{"kind delete", "docker image rm", "kubectl "} {
		if strings.Contains(log, forbidden) {
			t.Fatalf("down.sh ran %q after cluster query failure; log:\n%s", forbidden, log)
		}
	}
	got, err := os.ReadFile(env.kubeconfigPath())
	if err != nil {
		t.Fatalf("down.sh deleted dedicated kubeconfig after query failure: %v", err)
	}
	if string(got) != "dedicated-kubeconfig-sentinel\n" {
		t.Fatalf("dedicated kubeconfig modified: %q", got)
	}
}

func TestUpProceedsWhenProjectClusterAbsent(t *testing.T) {
	for _, tc := range []struct {
		name     string
		clusters string
	}{
		{name: "empty", clusters: ""},
		{name: "other-only", clusters: "other-cluster\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := newFakeKindEnv(t)
			env.setClusters(tc.clusters)
			output, code := env.run("up.sh")
			if code != 0 {
				t.Fatalf("up.sh exit code = %d; output:\n%s", code, output)
			}
			log := env.commandLog()
			if !strings.Contains(log, "docker build") {
				t.Fatalf("up.sh did not build image; log:\n%s", log)
			}
			if !strings.Contains(log, "kind create cluster --name infergate-f1") {
				t.Fatalf("up.sh did not create project cluster; log:\n%s", log)
			}
			if strings.Contains(log, "kind delete") {
				t.Fatalf("up.sh deleted a cluster unexpectedly; log:\n%s", log)
			}
		})
	}
}

func TestUpRefusesExistingProjectCluster(t *testing.T) {
	env := newFakeKindEnv(t)
	env.setClusters("infergate-f1\nother-cluster\n")
	output, code := env.run("up.sh")
	if code == 0 {
		t.Fatalf("up.sh exit code = 0 with existing project cluster; output:\n%s", output)
	}
	if !strings.Contains(output, "already exists") {
		t.Fatalf("up.sh output missing existing cluster refusal:\n%s", output)
	}
	log := env.commandLog()
	for _, forbidden := range []string{"docker build", "kind create", "kind load", "kind delete"} {
		if strings.Contains(log, forbidden) {
			t.Fatalf("up.sh ran %q despite existing project cluster; log:\n%s", forbidden, log)
		}
	}
}

func TestDownRefusesMissingKubeconfig(t *testing.T) {
	env := newFakeKindEnv(t)
	env.setClusters("infergate-f1\n")
	env.dockerInspect = "0"
	output, code := env.run("down.sh")
	if code == 0 {
		t.Fatalf("down.sh exit code = 0 without dedicated kubeconfig; output:\n%s", output)
	}
	if !strings.Contains(output, "dedicated kubeconfig") {
		t.Fatalf("down.sh output missing kubeconfig refusal:\n%s", output)
	}
	log := env.commandLog()
	for _, forbidden := range []string{"kind delete", "docker image rm", "kubectl "} {
		if strings.Contains(log, forbidden) {
			t.Fatalf("down.sh ran %q despite missing kubeconfig; log:\n%s", forbidden, log)
		}
	}
}

func TestDownRefusesContextMismatch(t *testing.T) {
	env := newFakeKindEnv(t)
	env.setClusters("infergate-f1\n")
	env.writeKubeconfig("dedicated-kubeconfig-sentinel\n")
	env.dockerInspect = "0"
	output, code := env.run("down.sh", "FAKE_KUBECTL_CONFIG_GET_CONTEXTS_FAIL=1")
	if code == 0 {
		t.Fatalf("down.sh exit code = 0 with context mismatch; output:\n%s", output)
	}
	if !strings.Contains(output, "context kind-infergate-f1 not found") {
		t.Fatalf("down.sh output missing context refusal:\n%s", output)
	}
	log := env.commandLog()
	if !strings.Contains(log, "kubectl --kubeconfig") {
		t.Fatalf("down.sh did not invoke kubectl config check; log:\n%s", log)
	}
	for _, forbidden := range []string{"kind delete", "docker image rm"} {
		if strings.Contains(log, forbidden) {
			t.Fatalf("down.sh ran %q despite context mismatch; log:\n%s", forbidden, log)
		}
	}
	if _, err := os.Stat(env.kubeconfigPath()); err != nil {
		t.Fatalf("down.sh removed kubeconfig despite context mismatch: %v", err)
	}
}

func TestDownReportsMissingKubectlAccurately(t *testing.T) {
	env := newFakeKindEnv(t)
	env.setClusters("infergate-f1\n")
	env.writeKubeconfig("dedicated-kubeconfig-sentinel\n")
	env.dockerInspect = "0"
	env.removeKubectl()
	output, code := env.run("down.sh")
	if code == 0 {
		t.Fatalf("down.sh exit code = 0 without kubectl; output:\n%s", output)
	}
	if !strings.Contains(output, "missing required command: kubectl") {
		t.Fatalf("down.sh output missing accurate kubectl error:\n%s", output)
	}
	if strings.Contains(output, "context kind-infergate-f1 not found") {
		t.Fatalf("down.sh misreported missing kubectl as context mismatch:\n%s", output)
	}
	log := env.commandLog()
	for _, forbidden := range []string{"kind delete", "docker image rm"} {
		if strings.Contains(log, forbidden) {
			t.Fatalf("down.sh ran %q despite missing kubectl; log:\n%s", forbidden, log)
		}
	}
	if _, err := os.Stat(env.kubeconfigPath()); err != nil {
		t.Fatalf("down.sh removed kubeconfig despite missing kubectl: %v", err)
	}
}

func TestDownCleansOnlyProjectResources(t *testing.T) {
	t.Run("project cluster present", func(t *testing.T) {
		env := newFakeKindEnv(t)
		env.setClusters("other-cluster\ninfergate-f1\n")
		env.writeKubeconfig("dedicated-kubeconfig-sentinel\n")
		env.dockerInspect = "0"
		output, code := env.run("down.sh")
		if code != 0 {
			t.Fatalf("down.sh exit code = %d; output:\n%s", code, output)
		}
		log := env.commandLog()
		if !strings.Contains(log, "kind delete cluster --name infergate-f1") {
			t.Fatalf("down.sh did not delete project cluster; log:\n%s", log)
		}
		if strings.Contains(log, "other-cluster") {
			t.Fatalf("down.sh referenced non-project cluster; log:\n%s", log)
		}
		if !strings.Contains(log, "docker image rm infergate:kind-f1-v1") {
			t.Fatalf("down.sh did not remove project image; log:\n%s", log)
		}
		if _, err := os.Lstat(env.kubeconfigPath()); !os.IsNotExist(err) {
			t.Fatalf("down.sh did not remove dedicated kubeconfig: %v", err)
		}
	})

	for _, tc := range []struct {
		name     string
		clusters string
	}{
		{name: "empty cluster list", clusters: ""},
		{name: "only other cluster present", clusters: "other-cluster\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := newFakeKindEnv(t)
			env.setClusters(tc.clusters)
			const kubeconfig = "dedicated-kubeconfig-sentinel\n"
			env.writeKubeconfig(kubeconfig)
			env.dockerInspect = "0"
			output, code := env.run("down.sh")
			if code != 0 {
				t.Fatalf("down.sh exit code = %d; output:\n%s", code, output)
			}
			if !strings.Contains(output, "kind cluster infergate-f1 not found; nothing to delete") {
				t.Fatalf("down.sh unexpected output:\n%s", output)
			}
			log := env.commandLog()
			for _, forbidden := range []string{"kind delete", "kubectl ", "docker image rm"} {
				if strings.Contains(log, forbidden) {
					t.Fatalf("down.sh ran %q when target cluster did not exist; log:\n%s", forbidden, log)
				}
			}
			got, err := os.ReadFile(env.kubeconfigPath())
			if err != nil {
				t.Fatalf("down.sh removed dedicated kubeconfig when target cluster did not exist: %v", err)
			}
			if string(got) != kubeconfig {
				t.Fatalf("dedicated kubeconfig modified: %q", got)
			}
		})
	}

	t.Run("kind delete failure preserves local resources", func(t *testing.T) {
		env := newFakeKindEnv(t)
		env.setClusters("infergate-f1\n")
		const kubeconfig = "dedicated-kubeconfig-sentinel\n"
		env.writeKubeconfig(kubeconfig)
		env.dockerInspect = "0"
		output, code := env.run("down.sh", "FAKE_KIND_DELETE_FAIL=1")
		if code == 0 {
			t.Fatalf("down.sh exit code = 0 when kind delete failed; output:\n%s", output)
		}
		log := env.commandLog()
		if !strings.Contains(log, "kind delete cluster --name infergate-f1") {
			t.Fatalf("down.sh did not attempt project cluster deletion; log:\n%s", log)
		}
		if strings.Contains(log, "docker image rm") {
			t.Fatalf("down.sh removed image after kind delete failure; log:\n%s", log)
		}
		got, err := os.ReadFile(env.kubeconfigPath())
		if err != nil {
			t.Fatalf("down.sh removed kubeconfig after kind delete failure: %v", err)
		}
		if string(got) != kubeconfig {
			t.Fatalf("dedicated kubeconfig modified: %q", got)
		}
	})
}
