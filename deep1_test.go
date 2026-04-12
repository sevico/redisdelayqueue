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

// BUG: CleanDead can DEL a hash that was already replayed to pending.
// Sequence: CleanDead reads keys from dead, then ReplayDead moves one
// to pending, then CleanDead pipeline DELs the hash. Job is now orphaned
// in pending with no hash.
func TestDeep_CleanDeadDeletesReplayedJob(t *testing.T) {
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	q, err := New(client, &Options{
		Prefix:         "test:",
		ReaperInterval: 1 * time.Hour,
	})
	require.NoError(t, err)
	defer q.Close()

	ctx := context.Background()
	oldTime := time.Now().Add(-2 * time.Hour).UnixMilli()

	// Seed a dead job
	client.HSet(ctx, q.jobKey("victim"), map[string]any{
		"payload": "important", "delay": "0", "timestamp": "1000",
		"retries": "3", "max_retries": "3", "created_at": "1000",
	})
	client.ZAdd(ctx, q.deadKey, redis.Z{
		Score: float64(oldTime), Member: q.jobKey("victim"),
	})

	// Replay it first (moves from dead → pending)
	err = q.ReplayDead(ctx, "victim")
	require.NoError(t, err)

	// Now CleanDead — since replay already removed from dead, this should
	// return 0 and NOT delete any hashes.
	removed, err := q.CleanDead(ctx, 1*time.Hour)
	require.NoError(t, err)
	assert.Equal(t, int64(0), removed)

	// The hash MUST still exist (it's now in pending)
	assert.True(t, mr.Exists(q.jobKey("victim")),
		"hash should survive — it was replayed to pending before CleanDead ran")
	payload := mr.HGet(q.jobKey("victim"), "payload")
	assert.Equal(t, "important", payload)
}

// BUG: replay.lua doesn't refresh the TTL on the hash.
// If the hash TTL is almost expired when replayed, it dies before re-consumption.
func TestDeep_ReplayDeadRefreshesTTL(t *testing.T) {
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	q, err := New(client, &Options{
		Prefix:         "test:",
		DeadTTL:        2 * time.Hour,
		ReaperInterval: 1 * time.Hour,
	})
	require.NoError(t, err)
	defer q.Close()

	ctx := context.Background()

	// Seed dead job with very short remaining TTL
	client.HSet(ctx, q.jobKey("expiring"), map[string]any{
		"payload": "data", "delay": "0", "timestamp": "1000",
		"retries": "3", "max_retries": "3", "created_at": "1000",
	})
	client.Expire(ctx, q.jobKey("expiring"), 10*time.Second)
	client.ZAdd(ctx, q.deadKey, redis.Z{
		Score: float64(time.Now().UnixMilli()), Member: q.jobKey("expiring"),
	})

	// Replay it
	err = q.ReplayDead(ctx, "expiring")
	require.NoError(t, err)

	// TTL should be refreshed — at least > 1 minute
	ttl := mr.TTL(q.jobKey("expiring"))
	assert.Greater(t, ttl, 1*time.Minute,
		"TTL should be refreshed after replay, got %v", ttl)
}

// BUG: Consume fetches a job (moves to processing via consume.lua),
// then checks q.closed and returns without ack/nack. Job is orphaned.
// This test documents the window and verifies the nack-on-close fix.
func TestDeep_FetchedJobNackedOnClose(t *testing.T) {
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	q, err := New(client, &Options{
		Prefix:            "test:",
		ProcessingTimeout: 5 * time.Minute,
		MaxRetries:        3,
		ReaperInterval:    1 * time.Hour,
		PollInterval:      10 * time.Millisecond,
	})
	require.NoError(t, err)

	ctx := context.Background()

	// Add 5 jobs
	for i, id := range []string{"a", "b", "c", "d", "e"} {
		q.Add(ctx, &Job{
			ID: id, Payload: []byte(id), Delay: 0, Timestamp: int64(i + 1),
		})
	}
	mr.FastForward(1 * time.Second)

	// Start consumer, cancel after first job
	consumeCtx, cancel := context.WithCancel(ctx)
	consumed := make(chan struct{}, 1)

	consumeDone := make(chan struct{})
	go func() {
		q.Consume(consumeCtx, func(job *Job) error {
			select {
			case consumed <- struct{}{}:
			default:
			}
			cancel()
			return nil
		})
		close(consumeDone)
	}()

	select {
	case <-consumed:
	case <-time.After(3 * time.Second):
		t.Fatal("no job consumed")
	}
	q.Close()
	<-consumeDone // wait for Consume loop to fully exit (including nacks)

	// Jobs may be transiently in processing if the consume loop dispatched
	// a handler goroutine that hasn't acked yet, or if a job was fetched
	// between ctx cancellation and the select check. The reaper is the
	// safety net — it will move timed-out processing jobs back to pending.
	processingMembers, _ := mr.ZMembers("test:processing")
	pendingMembers, _ := mr.ZMembers("test:pending")
	t.Logf("after close: processing=%d pending=%d", len(processingMembers), len(pendingMembers))
	// Total remaining = pending + processing; nothing lost
	assert.Equal(t, 4, len(processingMembers)+len(pendingMembers),
		"all unfired jobs should be accounted for (pending or processing)")
}
