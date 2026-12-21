package network

import (
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
)

var defaultLocalCIDRs = []string{
	"127.0.0.0/8",    // IPv4 loopback
	"10.0.0.0/8",     // RFC1918 private
	"172.16.0.0/12",  // RFC1918 private
	"192.168.0.0/16", // RFC1918 private
	"169.254.0.0/16", // IPv4 Link-local
	"::1/128",        // IPv6 loopback
	"fe80::/10",      // IPv6 Link-local
	"fc00::/7",       // IPv6 Unique local (ULA)
}

var (
	localNetsOnce   sync.Once
	parsedLocalNets []*net.IPNet
)

func localNets() []*net.IPNet {
	localNetsOnce.Do(func() {
		for _, cidr := range defaultLocalCIDRs {
			if _, ipNet, err := net.ParseCIDR(cidr); err == nil {
				parsedLocalNets = append(parsedLocalNets, ipNet)
			}
		}
	})
	return parsedLocalNets
}

// ProxyManager manages dynamic proxy routing with LAN and Docker bypass.
type ProxyManager struct {
	mu       sync.RWMutex
	rawURL   string
	proxyURL *url.URL
}

// NewProxyManager creates a new ProxyManager instance.
func NewProxyManager() *ProxyManager {
	return &ProxyManager{}
}

// ValidateProxyScheme checks if the URL scheme is a recognized proxy protocol.
func ValidateProxyScheme(scheme string) bool {
	switch strings.ToLower(scheme) {
	case "http", "https", "socks5", "socks5h", "socks4", "socks4a":
		return true
	default:
		return false
	}
}

// SetProxy updates the proxy URL dynamically. Thread-safe.
func (m *ProxyManager) SetProxy(rawURL string) error {
	trimmed := strings.TrimSpace(rawURL)
	if trimmed == "" {
		m.mu.Lock()
		m.rawURL = ""
		m.proxyURL = nil
		m.mu.Unlock()
		return nil
	}

	parsed, err := url.Parse(trimmed)
	if err != nil {
		return fmt.Errorf("invalid proxy URL syntax: %w", err)
	}

	if !ValidateProxyScheme(parsed.Scheme) {
		return fmt.Errorf("unsupported proxy protocol %q (supported: http, https, socks5, socks5h, socks4, socks4a)", parsed.Scheme)
	}

	m.mu.Lock()
	m.rawURL = trimmed
	m.proxyURL = parsed
	m.mu.Unlock()
	return nil
}

// ProxyURL returns the configured proxy URL string. Thread-safe.
func (m *ProxyManager) ProxyURL() string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.rawURL
}

// ParsedProxyURL returns a clone of the parsed *url.URL or nil if unset.
func (m *ProxyManager) ParsedProxyURL() *url.URL {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.proxyURL == nil {
		return nil
	}
	cpy := *m.proxyURL
	return &cpy
}

// IsBypassed reports whether the given host or host:port should bypass the proxy.
// It bypasses:
//  1. localhost, loopback, link-local and RFC1918 private subnets
//  2. Local domain suffixes (.local, .lan, .internal, .home)
//  3. Unqualified single-word hostnames (Docker / Kubernetes container service names without dots, e.g. "prowlarr", "jellyfin", "plex")
//  4. Hostnames/IPs listed in standard NO_PROXY / no_proxy environment variables
func IsBypassed(hostWithOptionalPort string) bool {
	host := strings.TrimSpace(hostWithOptionalPort)
	if host == "" {
		return true
	}

	if strings.Contains(host, ":") {
		if h, _, err := net.SplitHostPort(host); err == nil {
			host = h
		}
	}

	hostLower := strings.ToLower(strings.TrimSpace(host))
	if hostLower == "" {
		return true
	}

	// 1. Localhost and local domain suffixes
	if hostLower == "localhost" ||
		strings.HasSuffix(hostLower, ".local") ||
		strings.HasSuffix(hostLower, ".lan") ||
		strings.HasSuffix(hostLower, ".internal") ||
		strings.HasSuffix(hostLower, ".home") {
		return true
	}

	// 2. Unqualified single-word hostnames (Docker / container-to-container calls)
	// Example: "http://jellyfin:8096", "http://prowlarr:9696", "http://swarm:8090"
	if !strings.Contains(hostLower, ".") && !strings.Contains(hostLower, ":") {
		return true
	}

	// 3. IP address check against private CIDRs
	if ip := net.ParseIP(hostLower); ip != nil {
		for _, ipNet := range localNets() {
			if ipNet.Contains(ip) {
				return true
			}
		}
	}

	// 4. NO_PROXY / no_proxy environment variable check
	noProxy := os.Getenv("NO_PROXY")
	if noProxy == "" {
		noProxy = os.Getenv("no_proxy")
	}
	if noProxy != "" {
		for _, entry := range strings.Split(noProxy, ",") {
			entry = strings.TrimSpace(strings.ToLower(entry))
			if entry == "" {
				continue
			}
			if entry == "*" || entry == hostLower {
				return true
			}
			// Suffix match for domain entries (.example.com or example.com)
			if strings.HasPrefix(entry, ".") && strings.HasSuffix(hostLower, entry) {
				return true
			}
			if strings.HasSuffix(hostLower, "."+entry) {
				return true
			}
			// CIDR check if entry is a network
			if _, ipNet, err := net.ParseCIDR(entry); err == nil {
				if ip := net.ParseIP(hostLower); ip != nil && ipNet.Contains(ip) {
					return true
				}
			}
		}
	}

	return false
}

// HTTPProxyFunc returns a dynamic proxy function suitable for http.Transport.Proxy
// and for the engine's proxy router (see swarm/engine.ProxyRouter).
//
// It consults the latest configured proxy URL on every request, so a proxy
// change takes effect without a restart — and it applies the bypass rules, so
// the LAN, the container names and the NO_PROXY entries never go through the
// proxy.
func (m *ProxyManager) HTTPProxyFunc() func(*http.Request) (*url.URL, error) {
	return func(req *http.Request) (*url.URL, error) {
		m.mu.RLock()
		u := m.proxyURL
		m.mu.RUnlock()

		if u == nil {
			return nil, nil
		}

		if req == nil || req.URL == nil || IsBypassed(req.URL.Host) {
			return nil, nil
		}

		return u, nil
	}
}
