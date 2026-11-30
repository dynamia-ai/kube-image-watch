package model

import (
	"net/url"
	"strings"
)

// NormalizeAPIServer canonicalizes a Kubernetes API server URL for deterministic cluster identity checks.
func NormalizeAPIServer(rawHost string) string {
	h := strings.TrimSpace(rawHost)
	if h == "" {
		return ""
	}
	if !strings.Contains(h, "://") {
		h = "https://" + h
	}
	u, err := url.Parse(h)
	if err != nil {
		return strings.TrimRight(strings.ToLower(rawHost), "/")
	}
	scheme := strings.ToLower(u.Scheme)
	host := strings.ToLower(u.Host)
	if scheme == "https" && strings.HasSuffix(host, ":443") {
		host = strings.TrimSuffix(host, ":443")
	} else if scheme == "http" && strings.HasSuffix(host, ":80") {
		host = strings.TrimSuffix(host, ":80")
	}
	path := strings.TrimRight(u.Path, "/")
	return scheme + "://" + host + path
}
