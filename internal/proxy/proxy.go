// Package proxy interprets reverse proxy headers.
//
// X-Forwarded-Proto, X-Forwarded-Host, X-Forwarded-For and X-Forwarded-Prefix
// are honoured only when the direct peer is in the configured trusted proxy
// list, so a client that reaches the gateway directly cannot forge them
// (PROXY-2, PROXY-5).
package proxy

import (
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"strings"
)

// List is a set of trusted proxy addresses.
type List struct {
	prefixes []netip.Prefix
}

// ParseTrusted builds a trusted proxy list from CIDRs or bare IPs.
func ParseTrusted(entries []string) (*List, error) {
	l := &List{}
	for _, raw := range entries {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			continue
		}
		if strings.Contains(raw, "/") {
			p, err := netip.ParsePrefix(raw)
			if err != nil {
				return nil, fmt.Errorf("invalid trusted proxy %q: not a CIDR", raw)
			}
			l.prefixes = append(l.prefixes, p.Masked())
			continue
		}
		addr, err := netip.ParseAddr(raw)
		if err != nil {
			return nil, fmt.Errorf("invalid trusted proxy %q: not an IP address", raw)
		}
		addr = addr.Unmap()
		bits := 128
		if addr.Is4() {
			bits = 32
		}
		l.prefixes = append(l.prefixes, netip.PrefixFrom(addr, bits))
	}
	return l, nil
}

// Len returns the number of trusted entries.
func (l *List) Len() int {
	if l == nil {
		return 0
	}
	return len(l.prefixes)
}

// Contains reports whether addr is a trusted proxy.
func (l *List) Contains(addr netip.Addr) bool {
	if l == nil || !addr.IsValid() {
		return false
	}
	addr = addr.Unmap()
	for _, p := range l.prefixes {
		if p.Contains(addr) {
			return true
		}
	}
	return false
}

// Info is the request addressing information after proxy interpretation.
type Info struct {
	// RemoteIP is the address of the direct peer.
	RemoteIP netip.Addr
	// Trusted is true when the direct peer is a trusted proxy.
	Trusted bool
	// Proto is the effective scheme.
	Proto string
	// Host is the effective Host header value.
	Host string
	// Prefix is the effective base path (config value, or X-Forwarded-Prefix
	// from a trusted proxy).
	Prefix string
	// ClientIP is the best guess for the originating client.
	ClientIP string
	// ForwardedFor is the X-Forwarded-For chain as received.
	ForwardedFor []string
}

// Resolve reads the addressing information of r.
func Resolve(r *http.Request, trusted *List, basePath string) Info {
	info := Info{Proto: scheme(r)}
	if addrPort, err := netip.ParseAddrPort(r.RemoteAddr); err == nil {
		info.RemoteIP = addrPort.Addr().Unmap()
	} else if host, _, err := net.SplitHostPort(r.RemoteAddr); err == nil {
		if addr, err := netip.ParseAddr(host); err == nil {
			info.RemoteIP = addr.Unmap()
		}
	}
	info.Trusted = trusted.Contains(info.RemoteIP)
	info.Host = r.Host
	info.ClientIP = info.RemoteIP.String()
	info.Prefix = basePath

	if !info.Trusted {
		return info
	}
	if v := headerValue(r, "X-Forwarded-Proto"); v != "" {
		v = strings.ToLower(strings.TrimSpace(v))
		if v == "http" || v == "https" {
			info.Proto = v
		}
	}
	if v := headerValue(r, "X-Forwarded-Host"); v != "" {
		info.Host = v
	}
	if v := headerValue(r, "X-Forwarded-Prefix"); v != "" && basePath == "" {
		info.Prefix = NormalizeBasePath(v)
	}
	if chain := r.Header.Values("X-Forwarded-For"); len(chain) > 0 {
		var addrs []string
		for _, v := range chain {
			for _, part := range strings.Split(v, ",") {
				part = strings.TrimSpace(part)
				if part != "" {
					addrs = append(addrs, part)
				}
			}
		}
		info.ForwardedFor = addrs
		info.ClientIP = originatingClient(addrs, trusted, info.RemoteIP)
	}
	return info
}

// originatingClient walks the X-Forwarded-For chain from the closest hop and
// returns the first address that is not a trusted proxy.
func originatingClient(chain []string, trusted *List, remote netip.Addr) string {
	for i := len(chain) - 1; i >= 0; i-- {
		addr, err := netip.ParseAddr(strings.TrimSpace(chain[i]))
		if err != nil {
			continue
		}
		addr = addr.Unmap()
		if !trusted.Contains(addr) {
			return addr.String()
		}
	}
	if len(chain) > 0 {
		return strings.TrimSpace(chain[0])
	}
	return remote.String()
}

func scheme(r *http.Request) string {
	if r.TLS != nil {
		return "https"
	}
	return "http"
}

func headerValue(r *http.Request, name string) string {
	v := r.Header.Get(name)
	if v == "" {
		return ""
	}
	// A comma separated list may be sent; the first value is the closest hop.
	if idx := strings.IndexByte(v, ','); idx >= 0 {
		v = v[:idx]
	}
	return strings.TrimSpace(v)
}

// NormalizeBasePath returns the path with a leading slash and no trailing
// slash, or "" for the root.
func NormalizeBasePath(p string) string {
	p = strings.TrimSpace(p)
	if p == "" || p == "/" {
		return ""
	}
	p = strings.TrimRight(p, "/")
	if !strings.HasPrefix(p, "/") {
		p = "/" + p
	}
	return p
}

// StripPrefix removes prefix from path and reports whether it was present.
func StripPrefix(path, prefix string) (string, bool) {
	if prefix == "" {
		return path, true
	}
	if path == prefix {
		return "/", true
	}
	if strings.HasPrefix(path, prefix+"/") {
		return path[len(prefix):], true
	}
	return path, false
}
