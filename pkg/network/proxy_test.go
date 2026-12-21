package network

import (
	"net/http"
	"testing"
)

func TestValidateProxyScheme(t *testing.T) {
	valid := []string{"http", "HTTP", "https", "socks5", "socks5h", "SOCKS5H", "socks4", "socks4a"}
	for _, s := range valid {
		if !ValidateProxyScheme(s) {
			t.Errorf("expected scheme %q to be valid", s)
		}
	}

	invalid := []string{"ftp", "ws", "wss", "tcp", "", "unknown"}
	for _, s := range invalid {
		if ValidateProxyScheme(s) {
			t.Errorf("expected scheme %q to be invalid", s)
		}
	}
}

func TestIsBypassed(t *testing.T) {
	tests := []struct {
		host     string
		bypassed bool
	}{
		// 1. Docker / unqualified container hostnames
		{"prowlarr", true},
		{"prowlarr:9696", true},
		{"jellyfin", true},
		{"jellyfin:8096", true},
		{"swarm", true},
		{"swarm:8090", true},
		{"plex", true},
		{"plex:32400", true},

		// 2. Localhost & local domains
		{"localhost", true},
		{"localhost:8080", true},
		{"server.local", true},
		{"server.lan", true},
		{"home.internal", true},

		// 3. Private / Loopback IPs
		{"127.0.0.1", true},
		{"127.0.0.1:8080", true},
		{"10.0.0.5:9080", true},
		{"192.168.1.100:32400", true},
		{"172.18.0.4:8090", true},
		{"[::1]:8080", true},

		// 4. External public hosts (MUST NOT be bypassed)
		{"api.themoviedb.org", false},
		{"torrentio.strem.fun", false},
		{"1.1.1.1", false},
		{"8.8.8.8:53", false},
		{"indexers.rarbg.to", false},
	}

	for _, tt := range tests {
		got := IsBypassed(tt.host)
		if got != tt.bypassed {
			t.Errorf("IsBypassed(%q) = %v, want %v", tt.host, got, tt.bypassed)
		}
	}
}

func TestProxyManager_Dynamic(t *testing.T) {
	mgr := NewProxyManager()

	// Initially unset
	proxyFn := mgr.HTTPProxyFunc()
	req, _ := http.NewRequest("GET", "https://api.themoviedb.org/3/movie/popular", nil)
	u, err := proxyFn(req)
	if err != nil || u != nil {
		t.Fatalf("expected nil proxy when unset, got %v, %v", u, err)
	}

	// Set SOCKS5H proxy
	if err := mgr.SetProxy("socks5h://127.0.0.1:9050"); err != nil {
		t.Fatalf("SetProxy failed: %v", err)
	}
	if mgr.ProxyURL() != "socks5h://127.0.0.1:9050" {
		t.Fatalf("unexpected ProxyURL: %s", mgr.ProxyURL())
	}

	// External request should return proxy URL
	u, err = proxyFn(req)
	if err != nil || u == nil || u.String() != "socks5h://127.0.0.1:9050" {
		t.Fatalf("expected proxy socks5h://127.0.0.1:9050, got %v, %v", u, err)
	}

	// Internal Docker request should bypass
	reqDocker, _ := http.NewRequest("GET", "http://prowlarr:9696/api/v1/search", nil)
	u, err = proxyFn(reqDocker)
	if err != nil || u != nil {
		t.Fatalf("expected docker host to bypass proxy, got %v", u)
	}

	// Internal LAN IP request should bypass
	reqLAN, _ := http.NewRequest("GET", "http://192.168.1.50:32400/status", nil)
	u, err = proxyFn(reqLAN)
	if err != nil || u != nil {
		t.Fatalf("expected LAN host to bypass proxy, got %v", u)
	}

	// Clear proxy dynamically
	if err := mgr.SetProxy(""); err != nil {
		t.Fatalf("clearing proxy failed: %v", err)
	}
	u, err = proxyFn(req)
	if err != nil || u != nil {
		t.Fatalf("expected nil proxy after clearing, got %v", u)
	}
}
