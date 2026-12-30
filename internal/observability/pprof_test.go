package observability

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestNewPProfMuxCollectsCPUHeapGoroutine(t *testing.T) {
	// D3.1：专用 ServeMux 显式注册标准 pprof Handler，可采集 CPU、heap 与 goroutine。
	srv := httptest.NewServer(NewPProfMux())
	defer srv.Close()

	client := &http.Client{Timeout: 5 * time.Second}
	cases := []struct {
		name       string
		path       string
		wantSubstr string
	}{
		{name: "index", path: "/debug/pprof/", wantSubstr: "Types of profiles"},
		{name: "heap", path: "/debug/pprof/heap?gc=1"},
		{name: "goroutine", path: "/debug/pprof/goroutine?debug=1", wantSubstr: "goroutine profile"},
		{name: "cpu", path: "/debug/pprof/profile?seconds=1"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resp, err := client.Get(srv.URL + tc.path)
			if err != nil {
				t.Fatalf("GET %s error = %v", tc.path, err)
			}
			body, err := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if err != nil {
				t.Fatalf("read %s body error = %v", tc.path, err)
			}
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("GET %s status = %d, want 200", tc.path, resp.StatusCode)
			}
			if len(body) == 0 {
				t.Fatalf("GET %s returned empty profile body", tc.path)
			}
			if tc.wantSubstr != "" && !strings.Contains(string(body), tc.wantSubstr) {
				t.Fatalf("GET %s body does not contain %q", tc.path, tc.wantSubstr)
			}
		})
	}
}
