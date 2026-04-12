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

func TestReaper_TimeoutMovesToPending(t *testing.T) {
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	q, err := New(client, &Options{
		Prefix:            "test:",
		ProcessingTimeout: 100 * time.Millisecond,
		MaxRetries:        3,
		ReaperInterval:    1 * time.Hour, // manual reap
		PollInterval:      50 * time.Millisecond,
	})
	require.NoError(t, err)
	defer q.Close()

	ctx := context.Background()
	now := time.Now().UnixMilli()
	expiredDeadline := now - 1000

	client.HSet(ctx, "test:job:reap-1", map[string]interface{}{
		"payload":     "data",
		"delay":       "0",
		"timestamp":   "1000",
		"retries":     "0",
		"max_retries": "3",
		"created_at":  "1000",
	})
	client.ZAdd(ctx, "test:processing", redis.Z{
		Score:  float64(expiredDeadline),
		Member: "test:job:reap-1",
	})

	count, err := q.reap(ctx)
	require.NoError(t, err)
	assert.Equal(t, int64(1), count)

	// Should be back in pending
	members, err := mr.ZMembers("test:pending")
	require.NoError(t, err)
	assert.Contains(t, members, "test:job:reap-1")

	// Retries should be incremented to 1
	retries := mr.HGet("test:job:reap-1", "retries")
	assert.Equal(t, "1", retries)
}

func TestReaper_ExhaustedRetriesToDead(t *testing.T) {
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	q, err := New(client, &Options{
		Prefix:            "test:",
		ProcessingTimeout: 100 * time.Millisecond,
		MaxRetries:        2,
		ReaperInterval:    1 * time.Hour,
		PollInterval:      50 * time.Millisecond,
	})
	require.NoError(t, err)
	defer q.Close()

	ctx := context.Background()
	now := time.Now().UnixMilli()

	client.HSet(ctx, "test:job:reap-2", map[string]interface{}{
		"payload":     "data",
		"delay":       "0",
		"timestamp":   "1000",
		"retries":     "2", // already at max
		"max_retries": "2",
		"created_at":  "1000",
	})
	client.ZAdd(ctx, "test:processing", redis.Z{
		Score:  float64(now - 1000),
		Member: "test:job:reap-2",
	})

	count, err := q.reap(ctx)
	require.NoError(t, err)
	assert.Equal(t, int64(1), count)

	// Should be in dead, not pending
	deadMembers, err := mr.ZMembers("test:dead")
	require.NoError(t, err)
	assert.Contains(t, deadMembers, "test:job:reap-2")

	pendingMembers, _ := mr.ZMembers("test:pending")
	assert.NotContains(t, pendingMembers, "test:job:reap-2")
}
