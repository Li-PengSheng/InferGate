package main

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Li-PengSheng/InferGate/internal/config"
)

func TestDefaultWorkerDrainURLUsesLoopbackAndAdminPort(t *testing.T) {
	t.Setenv(config.EnvWorkerAdminAddr, "0.0.0.0:19091")
	got, err := defaultDrainURL()
	if err != nil || got != "http://127.0.0.1:19091/drain" {
		t.Fatalf("defaultDrainURL() = (%q, %v), want loopback admin port", got, err)
	}
	t.Setenv(config.EnvWorkerAdminAddr, ":19092")
	got, err = defaultDrainURL()
	if err != nil || got != "http://127.0.0.1:19092/drain" {
		t.Fatalf("defaultDrainURL() = (%q, %v), want loopback admin port", got, err)
	}
	t.Setenv(config.EnvWorkerAdminAddr, "not-an-address")
	if _, err := defaultDrainURL(); err == nil {
		t.Fatal("defaultDrainURL() expected error for invalid admin address")
	}
}

func TestRunDrainCLITriggersLocalDrainIdempotently(t *testing.T) {
	adm, _, mux := newAdminTestMux(t)
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	target := server.URL + "/drain"
	for i := 0; i < 2; i++ {
		var stderr bytes.Buffer
		code := runDrainCLIWithClient([]string{"-url", target}, &stderr, &http.Client{Timeout: time.Second})
		if code != 0 {
			t.Fatalf("runDrainCLIWithClient() attempt %d = %d, stderr=%s", i, code, stderr.String())
		}
	}
	snap := adm.Snapshot()
	if !snap.Draining || snap.AcceptingRequests {
		t.Fatalf("admission after drain CLI = %+v, want draining=true accepting=false", snap)
	}
}

type drainBlockingTransport struct{}

func (drainBlockingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	<-req.Context().Done()
	return nil, req.Context().Err()
}

func TestRunDrainCLIRequestIsBounded(t *testing.T) {
	client := &http.Client{Timeout: 50 * time.Millisecond, Transport: drainBlockingTransport{}}
	started := time.Now()
	code := runDrainCLIWithClient([]string{"-url", "http://127.0.0.1:9091/drain"}, io.Discard, client)
	if code == 0 {
		t.Fatal("runDrainCLIWithClient() = 0, want Non-zero on timeout")
	}
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("runDrainCLIWithClient() took %s, want bounded by client timeout", elapsed)
	}
}

func TestRunDrainCLIRejectsNonLoopbackAndNon2xx(t *testing.T) {
	var stderr bytes.Buffer
	if code := runDrainCLIWithClient([]string{"-url", "http://10.0.0.5:9091/drain"}, &stderr, &http.Client{Timeout: time.Second}); code != 2 {
		t.Fatalf("non-loopback drain code = %d, want 2", code)
	}
	if !strings.Contains(stderr.String(), "loopback") {
		t.Fatalf("non-loopback drain stderr = %q, want loopback rejection", stderr.String())
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusForbidden)
	}))
	t.Cleanup(server.Close)
	var responseStderr bytes.Buffer
	if code := runDrainCLIWithClient([]string{"-url", server.URL + "/drain"}, &responseStderr, &http.Client{Timeout: time.Second}); code != 1 {
		t.Fatalf("403 drain code = %d, want 1", code)
	}
}
