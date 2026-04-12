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

func setupQueue(t *testing.T) (*Queue, *miniredis.Miniredis) {
	t.Helper()
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	q, err := New(client, &Options{
		Prefix:            "test:",
		ProcessingTimeout: 5 * time.Second,
		MaxRetries:        3,
		ReaperInterval:    1 * time.Hour,
		PollInterval:      50 * time.Millisecond,
	})
	require.NoError(t, err)
	t.Cleanup(func() { q.Close() })
	return q, mr
}

func TestAdd_Basic(t *testing.T) {
	q, mr := setupQueue(t)
	ctx := context.Background()

	written, err := q.Add(ctx, &Job{
		ID:        "job-1",
		Payload:   []byte(`{"hello":"world"}`),
		Delay:     5 * time.Second,
		Timestamp: 1000,
	})
	require.NoError(t, err)
	assert.True(t, written)

	members, err := mr.ZMembers("test:pending")
	require.NoError(t, err)
	assert.Contains(t, members, "test:job:job-1")

	assert.True(t, mr.Exists("test:job:job-1"))
	payload := mr.HGet("test:job:job-1", "payload")
	assert.Equal(t, `{"hello":"world"}`, payload)
}

func TestAdd_EmptyID(t *testing.T) {
	q, _ := setupQueue(t)
	ctx := context.Background()

	_, err := q.Add(ctx, &Job{
		Payload:   []byte("test"),
		Timestamp: 1000,
	})
	assert.ErrorIs(t, err, ErrJobIDRequired)
}

func TestAdd_IdempotentUpdate_NewerWins(t *testing.T) {
	q, mr := setupQueue(t)
	ctx := context.Background()

	_, err := q.Add(ctx, &Job{
		ID:        "job-1",
		Payload:   []byte("old"),
		Delay:     5 * time.Second,
		Timestamp: 1000,
	})
	require.NoError(t, err)

	written, err := q.Add(ctx, &Job{
		ID:        "job-1",
		Payload:   []byte("new"),
		Delay:     10 * time.Second,
		Timestamp: 2000,
	})
	require.NoError(t, err)
	assert.True(t, written)

	payload := mr.HGet("test:job:job-1", "payload")
	assert.Equal(t, "new", payload)
}

func TestAdd_IdempotentUpdate_OlderSkipped(t *testing.T) {
	q, mr := setupQueue(t)
	ctx := context.Background()

	_, err := q.Add(ctx, &Job{
		ID:        "job-1",
		Payload:   []byte("newer"),
		Delay:     5 * time.Second,
		Timestamp: 2000,
	})
	require.NoError(t, err)

	written, err := q.Add(ctx, &Job{
		ID:        "job-1",
		Payload:   []byte("older"),
		Delay:     10 * time.Second,
		Timestamp: 1000,
	})
	require.NoError(t, err)
	assert.False(t, written)

	payload := mr.HGet("test:job:job-1", "payload")
	assert.Equal(t, "newer", payload)
}

func TestAdd_ZeroDelay_FiresImmediately(t *testing.T) {
	q, mr := setupQueue(t)
	ctx := context.Background()

	before := time.Now().UnixMilli()
	_, err := q.Add(ctx, &Job{
		ID:        "job-1",
		Payload:   []byte("now"),
		Delay:     0,
		Timestamp: 1000,
	})
	require.NoError(t, err)

	score, err := mr.ZScore("test:pending", "test:job:job-1")
	require.NoError(t, err)
	assert.InDelta(t, float64(before), score, 2000)
}
