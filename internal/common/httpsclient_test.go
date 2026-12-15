package common

import (
	"go/ast"
	"go/parser"
	"go/token"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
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

	// A downgrade carrying a token: not followed, the plain server never asked, and the token in
	// no error a caller could log.
	hits := 0
	plain.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { hits++ })
	secretSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, plain.URL+"/x?token=s3cr3t", http.StatusFound)
	}))
	defer secretSrv.Close()
	resp, err := httpsClient(5*time.Second, secretSrv.Client().Transport).Get(secretSrv.URL)
	if err != nil || resp.StatusCode != http.StatusFound || hits != 0 {
		t.Fatalf("downgrade: err %v status %v plain hits %d; want the 302 back, not followed", err, resp, hits)
	}
	resp.Body.Close()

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
		ok := err == nil && resp.StatusCode == http.StatusOK
		if resp != nil {
			resp.Body.Close()
		}
		if ok != tc.wantOK {
			t.Errorf("GET %s: ok=%v (err %v), want ok=%v", tc.url, ok, err, tc.wantOK)
		}
		if err != nil && !strings.Contains(err.Error(), "HTTPS only") {
			t.Errorf("GET %s: refused for the wrong reason: %v", tc.url, err)
		}
	}
}

// No downloader builds its own http.Client: every one goes through HTTPSClient, so a new tool or
// an edit cannot bring the default client back. It reads the Go syntax, so any spelling counts: a
// composite literal, a var of type http.Client, new(http.Client), http.DefaultClient, or the
// package-level http.Get/Head/Post/PostForm. A *http.Client parameter is fine; something built it.
// The three that already refuse every redirect, and wsprdaemon-ingest's loopback-only ClickHouse
// client, are the named exceptions.
func TestNoUnguardedClients(t *testing.T) {
	allowed := map[string]bool{
		"cmd/pota-spots/main.go":          true, // refuses every redirect
		"cmd/wsprdaemon-download/main.go": true, // refuses every redirect
		"cmd/wsprdaemon-ingest/main.go":   true, // loopback ClickHouse only, refuses redirects
		"internal/common/httpsclient.go":  true, // the one place a client is built
	}
	root := filepath.Join("..", "..")
	var bad []string
	scanned := 0
	for _, dir := range []string{"cmd", "internal"} {
		err := filepath.WalkDir(filepath.Join(root, dir), func(p string, d os.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() || !strings.HasSuffix(p, ".go") || strings.HasSuffix(p, "_test.go") {
				return nil
			}
			rel, err := filepath.Rel(root, p)
			if err != nil {
				return err
			}
			rel = filepath.ToSlash(rel)
			scanned++
			if allowed[rel] {
				return nil
			}
			found, err := unguardedClients(p)
			if err != nil {
				return err
			}
			for _, f := range found {
				bad = append(bad, rel+":"+f)
			}
			return nil
		})
		if err != nil {
			t.Fatalf("scanning %s: %v", dir, err)
		}
	}
	// A pass must mean the scan ran over the tree, not over nothing.
	if scanned < 50 {
		t.Fatalf("scanned only %d Go files under cmd/ and internal/: not the source tree", scanned)
	}
	if len(bad) > 0 {
		t.Errorf("build HTTP clients with common.HTTPSClient (IONIS-AI/ionis-apps#82):\n  %s", strings.Join(bad, "\n  "))
	}
}

// unguardedClients lists, as "line: what", each place a file makes or uses net/http's own client.
func unguardedClients(path string) ([]string, error) {
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, path, nil, 0)
	if err != nil {
		return nil, err
	}
	httpName := ""
	for _, imp := range f.Imports {
		if strings.Trim(imp.Path.Value, `"`) == "net/http" {
			httpName = "http"
			if imp.Name != nil {
				httpName = imp.Name.Name
			}
		}
	}
	if httpName == "" || httpName == "_" {
		return nil, nil
	}
	isHTTP := func(e ast.Expr, names ...string) bool {
		sel, ok := e.(*ast.SelectorExpr)
		if !ok {
			return false
		}
		x, ok := sel.X.(*ast.Ident)
		if !ok || x.Name != httpName {
			return false
		}
		for _, n := range names {
			if sel.Sel.Name == n {
				return true
			}
		}
		return false
	}
	var out []string
	add := func(n ast.Node, what string) {
		out = append(out, itoa(fset.Position(n.Pos()).Line)+": "+what)
	}
	ast.Inspect(f, func(n ast.Node) bool {
		switch v := n.(type) {
		case *ast.CompositeLit:
			if isHTTP(v.Type, "Client") {
				add(v, "http.Client{...}")
			}
		case *ast.ValueSpec:
			if isHTTP(v.Type, "Client") {
				add(v, "var of type http.Client")
			}
		case *ast.CallExpr:
			if id, ok := v.Fun.(*ast.Ident); ok && id.Name == "new" && len(v.Args) == 1 && isHTTP(v.Args[0], "Client") {
				add(v, "new(http.Client)")
			}
		case *ast.SelectorExpr:
			// Called or passed as a value: either way the default client.
			if isHTTP(v, "DefaultClient", "Get", "Head", "Post", "PostForm") {
				add(v, "http."+v.Sel.Name)
			}
		}
		return true
	})
	return out, nil
}

func TestUnguardedClientsDetector(t *testing.T) {
	// The detector itself, on planted source: every spelling caught, a parameter type not.
	src := `package x
import h "net/http"
var a h.Client
var b = &h.Client{}
func f(c *h.Client) { _ = new(h.Client); _ = h.DefaultClient; h.Get("u"); retry(h.Head) }
`
	p := filepath.Join(t.TempDir(), "x.go")
	if err := os.WriteFile(p, []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	found, err := unguardedClients(p)
	if err != nil {
		t.Fatal(err)
	}
	if len(found) != 6 {
		t.Fatalf("want 6 (var, literal, new, DefaultClient, Get, Head as a value), got %d: %v", len(found), found)
	}
}
