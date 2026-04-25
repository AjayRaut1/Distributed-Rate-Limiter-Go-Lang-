package limiter

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

// RateLimiter implements a Token Bucket algorithm backed by Redis.
// Each client gets a "bucket" that holds up to `capacity` tokens.
// Tokens refill at a fixed rate (1 token per refillInterval).
// Each request consumes one token. If the bucket is empty, the request is denied.
type RateLimiter struct {
	client         *redis.Client
	capacity       int64         // max tokens the bucket can hold
	refillInterval time.Duration // how often one token is added back
}

// NewRateLimiter creates a RateLimiter.
//   - addr:           Redis address (e.g. "localhost:6379")
//   - capacity:       max burst size (bucket capacity)
//   - refillInterval: time between each token refill (e.g. 200ms = 5 req/s)
func NewRateLimiter(addr string, capacity int64, refillInterval time.Duration) *RateLimiter {
	client := redis.NewClient(&redis.Options{
		Addr: addr,
	})

	// verifying if redis is connected succefully or not
	ctx := context.Background()
	_, err := client.Ping(ctx).Result()
	if err != nil {
		fmt.Println("Redis not connected:", err)
	}
	fmt.Println("Redis connected")

	return &RateLimiter{
		client:         client,
		capacity:       capacity,
		refillInterval: refillInterval,
	}
}

// tokenBucketScript is a Lua script executed atomically on Redis.
// It reads the current token count and last refill timestamp, calculates
// how many tokens to add based on elapsed time, then either consumes one
// token (allowed) or rejects the request (bucket empty).
//
// KEYS[1]  = bucket key for this client
// ARGV[1]  = current time in nanoseconds
// ARGV[2]  = bucket capacity
// ARGV[3]  = refill interval in nanoseconds
// ARGV[4]  = TTL for the key in seconds (auto-cleanup)
var tokenBucketScript = redis.NewScript(`
local key            = KEYS[1]
local now            = tonumber(ARGV[1])
local capacity       = tonumber(ARGV[2])
local refill_ns      = tonumber(ARGV[3])
local ttl_seconds    = tonumber(ARGV[4])

local bucket      = redis.call("HMGET", key, "tokens", "last_refill")
local tokens      = tonumber(bucket[1])
local last_refill = tonumber(bucket[2])

if tokens == nil then
    tokens      = capacity
    last_refill = now
end

local elapsed       = now - last_refill
local tokens_earned = math.floor(elapsed / refill_ns)

if tokens_earned > 0 then
    tokens      = math.min(capacity, tokens + tokens_earned)
    last_refill = last_refill + (tokens_earned * refill_ns)
end

local allowed = 0
if tokens >= 1 then
    tokens  = tokens - 1
    allowed = 1
end

redis.call("HMSET", key, "tokens", tokens, "last_refill", last_refill)
redis.call("EXPIRE", key, ttl_seconds)

return allowed
`)

// Allow checks whether clientID is allowed to make a request right now.
// Returns true if a token was consumed from their bucket, false if the
// bucket is empty (rate limit exceeded).
func (rl *RateLimiter) Allow(ctx context.Context, clientID string) (bool, error) {
	key := fmt.Sprintf("token_bucket:%s", clientID)
	now := time.Now().UnixNano()
	refillNs := rl.refillInterval.Nanoseconds()

	ttlSeconds := int64(rl.capacity) * int64(rl.refillInterval.Seconds()+1)
	if ttlSeconds < 10 {
		ttlSeconds = 10
	}

	result, err := tokenBucketScript.Run(ctx, rl.client,
		[]string{key},
		now,
		rl.capacity,
		refillNs,
		ttlSeconds,
	).Int()

	if err != nil {
		return false, fmt.Errorf("redis script error: %w", err)
	}

	return result == 1, nil
}

// Close shuts down the Redis connection.
func (rl *RateLimiter) Close() error {
	return rl.client.Close()
}
