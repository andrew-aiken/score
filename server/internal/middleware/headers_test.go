package middleware_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/andrew-aiken/score/internal/middleware"
)

// serveWithHeaders runs a request through SecurityHeaders wrapping a no-op handler
func serveWithHeaders(t *testing.T, natsPublicURL, host, path string) http.Header {
	t.Helper()

	handler, err := middleware.SecurityHeaders(natsPublicURL, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	if err != nil {
		t.Fatalf("SecurityHeaders(%q) failed: %v", natsPublicURL, err)
	}

	req := httptest.NewRequest(http.MethodGet, path, nil)
	req.Host = host
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	return rec.Header()
}

func TestSecurityHeaders(t *testing.T) {
	for _, path := range []string{"/", "/api/checks"} {
		t.Run(path, func(t *testing.T) {
			headers := serveWithHeaders(t, "", "score.local:3000", path)

			for name, want := range map[string]string{
				"X-Content-Type-Options": "nosniff",
				"X-Frame-Options":        "DENY",
				"Referrer-Policy":        "no-referrer",
			} {
				if got := headers.Get(name); got != want {
					t.Errorf("%s = %q, want %q", name, got, want)
				}
			}

			csp := headers.Get("Content-Security-Policy")
			for _, want := range []string{"script-src 'self'", "frame-ancestors 'none'", "object-src 'none'"} {
				if !strings.Contains(csp, want) {
					t.Errorf("CSP %q missing %q", csp, want)
				}
			}
			for _, unsafe := range []string{"'unsafe-inline'", "'unsafe-eval'"} {
				if strings.Contains(csp, unsafe) {
					t.Errorf("CSP %q must not contain %s", csp, unsafe)
				}
			}
		})
	}
}

func TestSecurityHeaders_ConnectSrc(t *testing.T) {
	tests := []struct {
		name          string
		natsPublicURL string
		host          string
		want          string
	}{
		{"configured url", "wss://nats.example.com:443", "score.local:3000", "connect-src 'self' wss://nats.example.com:443;"},
		{"configured url ignores host", "ws://nats.example.com", "attacker.example", "connect-src 'self' ws://nats.example.com;"},
		{"fallback from host", "", "score.local:3000", "connect-src 'self' ws://score.local:8080 wss://score.local:8080;"},
		{"fallback without port", "", "score.local", "connect-src 'self' ws://score.local:8080 wss://score.local:8080;"},
		{"fallback ipv6", "", "[::1]:3000", "connect-src 'self' ws://[::1]:8080 wss://[::1]:8080;"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			csp := serveWithHeaders(t, tt.natsPublicURL, tt.host, "/").Get("Content-Security-Policy")
			if !strings.Contains(csp, tt.want) {
				t.Errorf("CSP %q missing %q", csp, tt.want)
			}
		})
	}
}

func TestSecurityHeaders_InvalidURL(t *testing.T) {
	for _, natsPublicURL := range []string{"http://x", "nats://x", "::bad", "ws://"} {
		if _, err := middleware.SecurityHeaders(natsPublicURL, http.NotFoundHandler()); err == nil {
			t.Errorf("SecurityHeaders(%q) = nil error, want error", natsPublicURL)
		}
	}
}
