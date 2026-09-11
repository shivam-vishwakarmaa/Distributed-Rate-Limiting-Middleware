package unit

import (
	"strings"
	"testing"

	"rate-limiter/internal/limiter"

	"github.com/stretchr/testify/assert"
)

func TestKeyBuilder_PlainKeysAreReadable(t *testing.T) {
	t.Parallel()
	k := limiter.NewKeyBuilder("ratelimit", false)
	assert.Equal(t, "ratelimit:fixed_window:/api/orders:user-1",
		k.Build("fixed_window", "/api/orders", "user-1"))
}

func TestKeyBuilder_DefaultsThePrefix(t *testing.T) {
	t.Parallel()
	k := limiter.NewKeyBuilder("", false)
	assert.True(t, strings.HasPrefix(k.Build("fixed_window", "/", "u"), "ratelimit:"))
}

// Hashing keeps raw API keys out of the Redis keyspace, where anyone with
// KEYS access or a memory dump would otherwise read them verbatim.
func TestKeyBuilder_HashingHidesTheRawIdentity(t *testing.T) {
	t.Parallel()
	k := limiter.NewKeyBuilder("ratelimit", true)
	secret := "key:sk_live_super_secret_value"

	got := k.Build("fixed_window", "/api", secret)
	assert.NotContains(t, got, "sk_live_super_secret_value")
	assert.Contains(t, got, "ratelimit:fixed_window:/api:")
}

// A long identity must not produce an unboundedly long Redis key.
func TestKeyBuilder_HashingBoundsKeyLength(t *testing.T) {
	t.Parallel()
	k := limiter.NewKeyBuilder("ratelimit", true)

	short := k.Identity("a")
	long := k.Identity(strings.Repeat("x", 100_000))

	assert.Len(t, short, 32, "128 bits rendered as hex")
	assert.Len(t, long, 32, "key length is independent of identity length")
}

func TestKeyBuilder_HashingIsStableAndDistinct(t *testing.T) {
	t.Parallel()
	k := limiter.NewKeyBuilder("ratelimit", true)

	assert.Equal(t, k.Identity("alice"), k.Identity("alice"),
		"the same client must always map to the same bucket")
	assert.NotEqual(t, k.Identity("alice"), k.Identity("bob"))
}

func TestKeyBuilder_SeparatesAlgorithmsRoutesAndClients(t *testing.T) {
	t.Parallel()
	k := limiter.NewKeyBuilder("rl", false)

	keys := map[string]bool{}
	for _, algo := range []string{"fixed_window", "token_bucket"} {
		for _, route := range []string{"/a", "/b"} {
			for _, client := range []string{"u1", "u2"} {
				keys[k.Build(algo, route, client)] = true
			}
		}
	}
	assert.Len(t, keys, 8, "every algorithm/route/client triple needs its own key")
}
