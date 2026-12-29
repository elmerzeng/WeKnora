package utils

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestResolveResourceGrantTTL(t *testing.T) {
	t.Run("default", func(t *testing.T) {
		t.Setenv("RESOURCE_GRANT_TTL", "")
		assert.Equal(t, DefaultResourceGrantTTL, ResolveResourceGrantTTL(0))
	})

	t.Run("duration env", func(t *testing.T) {
		t.Setenv("RESOURCE_GRANT_TTL", "876000h")
		assert.Equal(t, 876000*time.Hour, ResolveResourceGrantTTL(0))
	})

	t.Run("seconds env", func(t *testing.T) {
		t.Setenv("RESOURCE_GRANT_TTL", "86400")
		assert.Equal(t, 24*time.Hour, ResolveResourceGrantTTL(0))
	})

	t.Run("invalid env falls back", func(t *testing.T) {
		t.Setenv("RESOURCE_GRANT_TTL", "not-a-duration")
		assert.Equal(t, DefaultResourceGrantTTL, ResolveResourceGrantTTL(0))
	})

	t.Run("explicit ttl wins", func(t *testing.T) {
		t.Setenv("RESOURCE_GRANT_TTL", "876000h")
		assert.Equal(t, time.Hour, ResolveResourceGrantTTL(time.Hour))
	})
}
