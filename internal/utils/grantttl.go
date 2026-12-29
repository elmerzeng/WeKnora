package utils

import (
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	// DefaultResourceGrantTTL is the default validity period for `/r/<token>`
	// capability links. Override with RESOURCE_GRANT_TTL when a shorter or
	// longer lifetime is required.
	DefaultResourceGrantTTL = 2 * time.Hour
	// resourceGrantTTLEnv overrides DefaultResourceGrantTTL with a Go duration
	// ("24h") or an integer number of seconds.
	resourceGrantTTLEnv = "RESOURCE_GRANT_TTL"
)

// ResolveResourceGrantTTL picks the TTL for a resource access grant: an
// explicit positive ttl wins, then RESOURCE_GRANT_TTL, then
// DefaultResourceGrantTTL. Invalid or non-positive values fall back to the
// default.
func ResolveResourceGrantTTL(ttl time.Duration) time.Duration {
	if ttl > 0 {
		return ttl
	}
	raw := strings.TrimSpace(os.Getenv(resourceGrantTTLEnv))
	if raw != "" {
		if d, err := time.ParseDuration(raw); err == nil && d > 0 {
			return d
		}
		if secs, err := strconv.ParseInt(raw, 10, 64); err == nil && secs > 0 {
			return time.Duration(secs) * time.Second
		}
	}
	return DefaultResourceGrantTTL
}
