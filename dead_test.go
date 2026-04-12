package redisdelayqueue

import (
	"context"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func seedDeadJob(t *testing.T, q *Queue, id string, deadAt int64) {
	t.Helper()
	ctx := context.Background()
	q.client.HSet(ctx, q.jobKey(id), map[string]interface{}{
		"payload":     "dead-data-" + id,
		"delay":       "0",
		"timestamp":   "1000",
		"retries":     "3",
		"max_retries": "3",
		"created_at":  "1000",
	})
	q.client.ZAdd(ctx, q.deadKey, redis.Z{
		Score:  float64(deadAt),
		Member: q.jobKey(id),
	})
}

func TestListDead(t *testing.T) {
	q, _ := setupQueue(t)
	now := time.Now().UnixMilli()

	seedDeadJob(t, q, "dead-1", now-3000)
	seedDeadJob(t, q, "dead-2", now-2000)
	seedDeadJob(t, q, "dead-3", now-1000)

	ctx := context.Background()
	jobs, err := q.ListDead(ctx, 0, 2)
	require.NoError(t, err)
	assert.Len(t, jobs, 2)
	assert.Equal(t, "dead-1", jobs[0].ID)
	assert.Equal(t, "dead-2", jobs[1].ID)

	// Page 2
	jobs, err = q.ListDead(ctx, 2, 2)
	require.NoError(t, err)
	assert.Len(t, jobs, 1)
	assert.Equal(t, "dead-3", jobs[0].ID)
}

func TestReplayDead(t *testing.T) {
	q, mr := setupQueue(t)
	now := time.Now().UnixMilli()
	seedDeadJob(t, q, "replay-1", now)

	ctx := context.Background()
	err := q.ReplayDead(ctx, "replay-1")
	require.NoError(t, err)

	// Should be in pending now
	pendingMembers, err := mr.ZMembers("test:pending")
	require.NoError(t, err)
	assert.Contains(t, pendingMembers, "test:job:replay-1")

	// Should not be in dead (key may not exist when set is empty)
	deadMembers, _ := mr.ZMembers("test:dead")
	assert.NotContains(t, deadMembers, "test:job:replay-1")

	// Retries should be reset to 0
	retries := mr.HGet("test:job:replay-1", "retries")
	assert.Equal(t, "0", retries)
}

func TestReplayDead_NotInDead(t *testing.T) {
	q, _ := setupQueue(t)
	ctx := context.Background()

	err := q.ReplayDead(ctx, "nonexistent")
	assert.ErrorIs(t, err, ErrNotInDead)
}

func TestCleanDead(t *testing.T) {
	q, mr := setupQueue(t)
	now := time.Now().UnixMilli()

	seedDeadJob(t, q, "old-1", now-7200000) // 2 hours ago
	seedDeadJob(t, q, "old-2", now-3600000) // 1 hour ago
	seedDeadJob(t, q, "new-1", now)         // just now

	ctx := context.Background()
	removed, err := q.CleanDead(ctx, 30*time.Minute)
	require.NoError(t, err)
	assert.Equal(t, int64(2), removed)

	deadMembers, err := mr.ZMembers("test:dead")
	require.NoError(t, err)
	assert.Len(t, deadMembers, 1)
	assert.Contains(t, deadMembers, "test:job:new-1")
}
