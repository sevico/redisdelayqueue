package redisdelayqueue

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// BUG 1: Job hash TTL is based on DeadTTL, but if delay > DeadTTL,
// the hash expires before the job fires.
func TestBug_HashTTLShorterThanDelay(t *testing.T) {
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	q, err := New(client, &Options{
		Prefix:         "test:",
		DeadTTL:        1 * time.Hour,  // hash TTL = 3600s
		ReaperInterval: 1 * time.Hour,
	})
	require.NoError(t, err)
	defer q.Close()

	ctx := context.Background()
	_, err = q.Add(ctx, &Job{
		ID:        "long-delay",
		Payload:   []byte("important-data"),
		Delay:     2 * time.Hour, // longer than DeadTTL!
		Timestamp: 1000,
	})
	require.NoError(t, err)

	// Simulate time passing: hash expires at 1h, but job fires at 2h
	ttl := mr.TTL("test:job:long-delay")
	t.Logf("Hash TTL: %v", ttl)

	// TTL should be at least as long as the delay
	assert.GreaterOrEqual(t, ttl, 2*time.Hour,
		"Hash TTL (%v) should be >= delay (2h), otherwise hash expires before job fires", ttl)
}

// BUG 2: reap.lua has no LIMIT — unbounded ZRANGEBYSCORE can block Redis
func TestBug_ReaperUnboundedScan(t *testing.T) {
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	q, err := New(client, &Options{
		Prefix:         "test:",
		MaxRetries:     100,
		ReaperInterval: 1 * time.Hour,
	})
	require.NoError(t, err)
	defer q.Close()

	ctx := context.Background()
	now := time.Now().UnixMilli()

	// Simulate: 1000 timed-out jobs in processing (e.g., after outage)
	for i := range 1000 {
		jobKey := q.jobKey("mass-timeout-" + time.Now().Format("") + string(rune(i)))
		_ = jobKey
	}
	// This test is more about documenting the concern.
	// With 1000 jobs, the Lua script runs 1000 iterations atomically.
	// In production with real Redis this blocks all other operations.
	// Fix: add LIMIT to reap.lua and call it in a loop.

	// For now just verify reap works with many jobs
	for i := range 100 {
		id := "timeout-" + string([]byte{byte('a' + i%26), byte('a' + i/26)})
		client.HSet(ctx, q.jobKey(id), map[string]any{
			"payload": "data", "delay": "0", "timestamp": "1000",
			"retries": "0", "max_retries": "100", "created_at": "1000",
		})
		client.ZAdd(ctx, q.processingKey, redis.Z{
			Score: float64(now - 10000), Member: q.jobKey(id),
		})
	}

	count, err := q.reap(ctx)
	require.NoError(t, err)
	assert.Equal(t, int64(100), count)
}

// BUG 3: If Consume fetches a job but the hash was expired/deleted,
// loadJob returns nil. The nil job is silently dropped — it stays in
// the processing ZSET forever as an orphan.
func TestBug_ConsumeExpiredHash(t *testing.T) {
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	q, err := New(client, &Options{
		Prefix:            "test:",
		ProcessingTimeout: 30 * time.Second,
		MaxRetries:        3,
		ReaperInterval:    1 * time.Hour,
		PollInterval:      50 * time.Millisecond,
	})
	require.NoError(t, err)
	defer q.Close()

	ctx := context.Background()

	// Add a job, then delete its hash (simulating TTL expiry)
	_, err = q.Add(ctx, &Job{
		ID: "ghost", Payload: []byte("data"),
		Delay: 0, Timestamp: 1000,
	})
	require.NoError(t, err)
	mr.FastForward(1 * time.Second)

	// Delete hash to simulate TTL expiry
	client.Del(ctx, q.jobKey("ghost"))

	// Consume should handle this gracefully — not leave orphan in processing
	consumeCtx, cancel := context.WithTimeout(ctx, 1*time.Second)
	defer cancel()

	called := false
	_ = q.Consume(consumeCtx, func(job *Job) error {
		called = true
		return nil
	})

	// Handler should NOT have been called (no data to deliver)
	assert.False(t, called, "handler should not be called for expired job")

	// The job should NOT be stuck in processing ZSET
	processingMembers, _ := mr.ZMembers("test:processing")
	assert.NotContains(t, processingMembers, "test:job:ghost",
		"expired job should not be orphaned in processing ZSET")
}
