package middleware

import (
	"fmt"
	"net"
	"net/http"
	"net/url"
)

const natsFallbackPort = "8080"

// cspTemplate only allows the bundled frontend, Google Fonts, and connections back to this server and the NATS websocket (%s)
const cspTemplate = "default-src 'self'; " +
	"script-src 'self'; " +
	"style-src 'self' https://fonts.googleapis.com; " +
	"font-src 'self' https://fonts.gstatic.com; " +
	"img-src 'self' data:; " +
	"connect-src 'self' %s; " +
	"object-src 'none'; " +
	"base-uri 'self'; " +
	"form-action 'self'; " +
	"frame-ancestors 'none'"

// SecurityHeaders sets the content security policy and hardening headers on every response.
// natsPublicURL is the websocket address handed to the frontend; empty means the frontend falls back to <host>:8080
func SecurityHeaders(natsPublicURL string, next http.Handler) (http.Handler, error) {
	natsSource := ""
	if natsPublicURL != "" {
		u, err := url.Parse(natsPublicURL)
		if err != nil || (u.Scheme != "ws" && u.Scheme != "wss") || u.Host == "" {
			return nil, fmt.Errorf("invalid nats public url %q: must be a ws:// or wss:// address", natsPublicURL)
		}
		natsSource = u.Scheme + "://" + u.Host
	}

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		source := natsSource
		if source == "" {
			// Mirror the frontend fallback, which connects to the page's hostname
			host := r.Host
			if h, _, err := net.SplitHostPort(r.Host); err == nil {
				host = h
			}
			hostPort := net.JoinHostPort(host, natsFallbackPort)
			source = "ws://" + hostPort + " wss://" + hostPort
		}

		h := w.Header()
		h.Set("Content-Security-Policy", fmt.Sprintf(cspTemplate, source))
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("X-Frame-Options", "DENY")
		h.Set("Referrer-Policy", "no-referrer")

		next.ServeHTTP(w, r)
	}), nil
}
