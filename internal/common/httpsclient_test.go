package common

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"
)

// Planted cases (IONIS-AI/ionis-apps#82): an https server that answers, one that redirects to
// plain http, a plain http URL given directly, and an https-to-https redirect.
func TestHTTPSClient(t *testing.T) {
	plain := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("plaintext")) }))
	defer plain.Close()
	var tlsSrv *httptest.Server
	tlsSrv = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/to-http":
			http.Redirect(w, r, plain.URL+"/x", http.StatusFound)
		case "/to-https":
			http.Redirect(w, r, tlsSrv.URL+"/ok", http.StatusFound)
		default:
			_, _ = w.Write([]byte("ok"))
		}
	}))
	defer tlsSrv.Close()
	c := httpsClient(5*time.Second, tlsSrv.Client().Transport)

	for _, tc := range []struct {
		url    string
		wantOK bool
	}{
		{tlsSrv.URL + "/ok", true},
		{tlsSrv.URL + "/to-https", true},
		{tlsSrv.URL + "/to-http", false},
		{plain.URL + "/x", false},
	} {
		resp, err := c.Get(tc.url)
		if resp != nil {
			resp.Body.Close()
		}
		if (err == nil) != tc.wantOK {
			t.Errorf("GET %s: err %v, want ok=%v", tc.url, err, tc.wantOK)
		}
		if err != nil && !strings.Contains(err.Error(), "HTTPS only") {
			t.Errorf("GET %s: refused for the wrong reason: %v", tc.url, err)
		}
	}
}

// No downloader builds its own http.Client: every one goes through HTTPSClient, so a new tool or
// an edit cannot bring the default client back. The three that already refuse every redirect, and
// wsprdaemon-ingest's loopback-only ClickHouse client, are the named exceptions.
func TestNoUnguardedClients(t *testing.T) {
	allowed := map[string]bool{
		"cmd/pota-spots/main.go":          true, // refuses every redirect
		"cmd/wsprdaemon-download/main.go": true, // refuses every redirect
		"cmd/wsprdaemon-ingest/main.go":   true, // loopback ClickHouse only, refuses redirects
	}
	root := filepath.Join("..", "..")
	bare := regexp.MustCompile(`&http\.Client\{|http\.Client\{\}|http\.DefaultClient|http\.Get\(|http\.Head\(|http\.Post\(`)
	var bad []string
	for _, dir := range []string{"cmd", "internal"} {
		_ = filepath.WalkDir(filepath.Join(root, dir), func(p string, d os.DirEntry, err error) error {
			if err != nil || d.IsDir() || !strings.HasSuffix(p, ".go") || strings.HasSuffix(p, "_test.go") {
				return nil
			}
			rel, _ := filepath.Rel(root, p)
			rel = filepath.ToSlash(rel)
			if allowed[rel] || rel == "internal/common/httpsclient.go" {
				return nil
			}
			b, _ := os.ReadFile(p)
			for i, line := range strings.Split(string(b), "\n") {
				if bare.MatchString(line) {
					bad = append(bad, rel+":"+itoa(i+1)+": "+strings.TrimSpace(line))
				}
			}
			return nil
		})
	}
	if len(bad) > 0 {
		t.Errorf("build HTTP clients with common.HTTPSClient (IONIS-AI/ionis-apps#82):\n  %s", strings.Join(bad, "\n  "))
	}
}
