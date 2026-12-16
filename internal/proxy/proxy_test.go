package proxy

import (
	"net/http/httptest"
	"net/netip"
	"testing"
)

func TestParseTrusted(t *testing.T) {
	l, err := ParseTrusted([]string{"127.0.0.1", "10.0.0.0/8", "::1"})
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if l.Len() != 3 {
		t.Fatalf("len = %d", l.Len())
	}
	for _, ok := range []string{"127.0.0.1", "10.1.2.3", "::1"} {
		if !l.Contains(netip.MustParseAddr(ok)) {
			t.Fatalf("%s should be trusted", ok)
		}
	}
	for _, bad := range []string{"192.168.1.1", "203.0.113.5"} {
		if l.Contains(netip.MustParseAddr(bad)) {
			t.Fatalf("%s should not be trusted", bad)
		}
	}
	if _, err := ParseTrusted([]string{"not-an-ip"}); err == nil {
		t.Fatalf("invalid entry accepted")
	}
	if _, err := ParseTrusted([]string{"10.0.0.0/99"}); err == nil {
		t.Fatalf("invalid CIDR accepted")
	}
	var empty *List
	if empty.Contains(netip.MustParseAddr("127.0.0.1")) || empty.Len() != 0 {
		t.Fatalf("nil list trusted an address")
	}
}

func TestResolveTrustedAndUntrusted(t *testing.T) {
	trusted, err := ParseTrusted([]string{"127.0.0.1/32"})
	if err != nil {
		t.Fatalf("parse: %v", err)
	}

	r := httptest.NewRequest("GET", "/v1/inbox", nil)
	r.RemoteAddr = "127.0.0.1:5555"
	r.Header.Set("X-Forwarded-Proto", "https")
	r.Header.Set("X-Forwarded-Host", "bus.example.com")
	r.Header.Set("X-Forwarded-For", "203.0.113.9, 127.0.0.1")
	r.Header.Set("X-Forwarded-Prefix", "/bus")

	info := Resolve(r, trusted, "")
	if !info.Trusted {
		t.Fatalf("loopback should be trusted")
	}
	if info.Proto != "https" || info.Host != "bus.example.com" {
		t.Fatalf("proto/host = %s %s", info.Proto, info.Host)
	}
	if info.Prefix != "/bus" {
		t.Fatalf("prefix = %s", info.Prefix)
	}
	if info.ClientIP != "203.0.113.9" {
		t.Fatalf("client ip = %s", info.ClientIP)
	}

	// an explicitly configured base path wins over the header
	info = Resolve(r, trusted, "/configured")
	if info.Prefix != "/configured" {
		t.Fatalf("configured prefix = %s", info.Prefix)
	}

	// an untrusted peer cannot forge anything
	r.RemoteAddr = "198.51.100.7:5555"
	info = Resolve(r, trusted, "")
	if info.Trusted {
		t.Fatalf("public address treated as a trusted proxy")
	}
	if info.Proto != "http" || info.Host != "example.com" {
		t.Fatalf("forged headers were honoured: %s %s", info.Proto, info.Host)
	}
	if info.Prefix != "" {
		t.Fatalf("forged prefix honoured: %s", info.Prefix)
	}
	if info.ClientIP != "198.51.100.7" {
		t.Fatalf("client ip = %s", info.ClientIP)
	}

	// no trusted proxy configured at all
	r.RemoteAddr = "127.0.0.1:5555"
	if info := Resolve(r, nil, ""); info.Trusted {
		t.Fatalf("nil trusted list trusted loopback")
	}
}

func TestForwardedForChain(t *testing.T) {
	trusted, _ := ParseTrusted([]string{"127.0.0.1", "10.0.0.0/8"})
	r := httptest.NewRequest("GET", "/", nil)
	r.RemoteAddr = "127.0.0.1:1"
	r.Header.Set("X-Forwarded-For", "203.0.113.9, 10.1.1.1")
	info := Resolve(r, trusted, "")
	if info.ClientIP != "203.0.113.9" {
		t.Fatalf("client ip = %s", info.ClientIP)
	}
	if len(info.ForwardedFor) != 2 {
		t.Fatalf("chain = %v", info.ForwardedFor)
	}
}

func TestStripPrefix(t *testing.T) {
	cases := []struct {
		path, prefix, want string
		ok                 bool
	}{
		{"/bus/hash/v1", "/bus", "/hash/v1", true},
		{"/hash/v1", "", "/hash/v1", true},
		{"/bus", "/bus", "/", true},
		{"/busy/hash", "/bus", "/busy/hash", false},
	}
	for _, c := range cases {
		got, ok := StripPrefix(c.path, c.prefix)
		if got != c.want || ok != c.ok {
			t.Fatalf("StripPrefix(%q,%q) = %q,%v want %q,%v", c.path, c.prefix, got, ok, c.want, c.ok)
		}
	}
}

func TestNormalizeBasePath(t *testing.T) {
	cases := map[string]string{"": "", "/": "", "bus": "/bus", "/bus/": "/bus"}
	for in, want := range cases {
		if got := NormalizeBasePath(in); got != want {
			t.Fatalf("NormalizeBasePath(%q) = %q", in, got)
		}
	}
}
