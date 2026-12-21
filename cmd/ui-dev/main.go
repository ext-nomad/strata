// Local live-UI dev server with reverse proxy to a running Strata backend (e.g. Docker on a home server).
//
// Usage:
//
//	go run ./cmd/ui-dev -backend http://homeserver:9080
//	go run ./cmd/ui-dev -backend http://192.168.1.50:9080 -listen 127.0.0.1:8080
package main

import (
	"flag"
	"log"
	"mime"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"strings"
)

func main() {
	backendFlag := flag.String("backend", "http://127.0.0.1:9080", "Strata backend base URL (e.g. http://192.168.1.50:9080)")
	listenFlag := flag.String("listen", "127.0.0.1:8080", "Local address to serve UI on")
	uiDirFlag := flag.String("ui", "internal/monitor/dashboard/ui", "Path to local dashboard UI directory")
	flag.Parse()

	_ = mime.AddExtensionType(".mjs", "text/javascript; charset=utf-8")
	_ = mime.AddExtensionType(".woff2", "font/woff2")

	target, err := url.Parse(strings.TrimRight(*backendFlag, "/"))
	if err != nil || target.Scheme == "" || target.Host == "" {
		log.Fatalf("invalid -backend URL %q", *backendFlag)
	}

	uiDir, err := filepath.Abs(*uiDirFlag)
	if err != nil {
		log.Fatalf("invalid -ui path: %v", err)
	}
	if _, err := os.Stat(filepath.Join(uiDir, "index.html")); err != nil {
		log.Fatalf("index.html not found in %s: %v", uiDir, err)
	}

	proxy := &httputil.ReverseProxy{
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.SetURL(target)
			pr.Out.Host = target.Host
			// Match target Origin so Strata's WebSocket same-origin check accepts proxied upgrades.
			if pr.In.Header.Get("Origin") != "" {
				pr.Out.Header.Set("Origin", target.Scheme+"://"+target.Host)
			}
		},
	}

	staticHandler := http.StripPrefix("/static/", http.FileServer(http.Dir(filepath.Join(uiDir, "static"))))

	mux := http.NewServeMux()
	serveIndex := func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		http.ServeFile(w, r, filepath.Join(uiDir, "index.html"))
	}

	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/", "/dashboard", "/control":
			serveIndex(w, r)
		default:
			proxy.ServeHTTP(w, r)
		}
	})
	mux.HandleFunc("/static/", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		staticHandler.ServeHTTP(w, r)
	})

	log.Printf("UI dev server listening on http://%s (UI: %s -> backend: %s)", *listenFlag, uiDir, target.String())
	if err := http.ListenAndServe(*listenFlag, mux); err != nil {
		log.Fatal(err)
	}
}
