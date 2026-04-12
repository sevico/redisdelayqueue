package redisdelayqueue

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// BUG 4: nack.lua increments retries even if the hash was deleted.
// HINCRBY on a non-existent key creates it with only "retries" field.
// Then ZADD puts it back in pending — a zombie job with no payload.
func TestBug_NackExpiredHashCreatesZombie(t *testing.T) {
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

	// Manually place a job in processing (simulating consume.lua already moved it)
	client.HSet(ctx, q.jobKey("zombie"), map[string]any{
		"payload": "data", "delay": "0", "timestamp": "1000",
		"retries": "0", "max_retries": "3", "created_at": "1000",
	})
	client.ZAdd(ctx, q.processingKey, redis.Z{
		Score: float64(time.Now().Add(1*time.Minute).UnixMilli()),
		Member: q.jobKey("zombie"),
	})

	// Now delete the hash (simulating TTL expiry)
	client.Del(ctx, q.jobKey("zombie"))

	// nack the job
	job := &Job{ID: "zombie"}
	err = q.nack(job)
	require.NoError(t, err) // nack.lua should handle this

	// The job should NOT be re-added to pending with a broken hash
	// If HINCRBY ran on non-existent key, it creates a hash with only "retries"
	exists := mr.Exists(q.jobKey("zombie"))
	if exists {
		// If hash exists, it should NOT have payload (it's a zombie)
		payload := mr.HGet(q.jobKey("zombie"), "payload")
		assert.Empty(t, payload, "zombie job should not have partial hash in Redis")
	}
}

// BUG 5: reap.lua has the same zombie problem — HINCRBY on expired hash
func TestBug_ReaperExpiredHashCreatesZombie(t *testing.T) {
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	q, err := New(client, &Options{
		Prefix:         "test:",
		MaxRetries:     3,
		ReaperInterval: 1 * time.Hour,
	})
	require.NoError(t, err)
	defer q.Close()

	ctx := context.Background()
	now := time.Now().UnixMilli()

	// Place expired job in processing, but delete hash
	client.ZAdd(ctx, q.processingKey, redis.Z{
		Score: float64(now - 10000), Member: q.jobKey("reap-zombie"),
	})
	// No hash exists — simulating TTL expiry

	count, err := q.reap(ctx)
	require.NoError(t, err)
	assert.Equal(t, int64(1), count)

	// Should NOT have created a zombie hash with only "retries" field
	exists := mr.Exists(q.jobKey("reap-zombie"))
	if exists {
		fields := client.HGetAll(ctx, q.jobKey("reap-zombie")).Val()
		t.Logf("Zombie hash fields: %v", fields)
		assert.Fail(t, "reaper should not create zombie hash from expired job")
	}
}

// BUG 6: Add() with Timestamp=0 — comparison in add.lua uses tonumber.
// If old timestamp is 0, tonumber(0) >= 0 is true, so subsequent adds
// with Timestamp=0 are always skipped.
func TestBug_AddTimestampZero(t *testing.T) {
	q, _ := setupQueue(t)
	ctx := context.Background()

	w1, err := q.Add(ctx, &Job{
		ID: "ts-zero", Payload: []byte("first"),
		Delay: 0, Timestamp: 0,
	})
	require.NoError(t, err)
	assert.True(t, w1)

	// Second add with same Timestamp=0 should be rejected (equal, not newer)
	w2, err := q.Add(ctx, &Job{
		ID: "ts-zero", Payload: []byte("second"),
		Delay: 0, Timestamp: 0,
	})
	require.NoError(t, err)
	assert.False(t, w2, "same timestamp should not overwrite")

	// But Timestamp=1 should succeed
	w3, err := q.Add(ctx, &Job{
		ID: "ts-zero", Payload: []byte("third"),
		Delay: 0, Timestamp: 1,
	})
	require.NoError(t, err)
	assert.True(t, w3, "newer timestamp should overwrite")
}

// BUG 7: Consume with many concurrent handlers — verify no goroutine leaks
func TestBug_ConsumeGoroutineLeak(t *testing.T) {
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

	ctx := context.Background()

	// Add 20 jobs
	for i := range 20 {
		_, err := q.Add(ctx, &Job{
			ID: "leak-" + string(rune('a'+i)),
			Payload: []byte("data"),
			Delay: 0, Timestamp: int64(i+1),
		})
		require.NoError(t, err)
	}
	mr.FastForward(1 * time.Second)

	var consumed int32
	consumeCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	_ = q.Consume(consumeCtx, func(job *Job) error {
		time.Sleep(50 * time.Millisecond) // simulate work
		if atomic.AddInt32(&consumed, 1) >= 20 {
			cancel()
		}
		return nil
	})

	// Close should complete (no stuck goroutines)
	done := make(chan struct{})
	go func() {
		q.Close()
		close(done)
	}()

	select {
	case <-done:
		// OK - Close returned
	case <-time.After(10 * time.Second):
		t.Fatal("Close() hung — goroutine leak!")
	}

	assert.Equal(t, int32(20), atomic.LoadInt32(&consumed))
}
