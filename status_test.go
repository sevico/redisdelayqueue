package redisdelayqueue

import (
	"context"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestStatus_Pending(t *testing.T) {
	q, _ := setupQueue(t)
	ctx := context.Background()

	_, err := q.Add(ctx, &Job{
		ID:        "status-1",
		Payload:   []byte("data"),
		Delay:     10 * time.Minute,
		Timestamp: 1000,
	})
	require.NoError(t, err)

	status, err := q.Status(ctx, "status-1")
	require.NoError(t, err)
	assert.Equal(t, StatusPending, status)
}

func TestStatus_Processing(t *testing.T) {
	q, _ := setupQueue(t)
	ctx := context.Background()

	q.client.ZAdd(ctx, q.processingKey, redis.Z{
		Score:  float64(time.Now().Add(1 * time.Minute).UnixMilli()),
		Member: q.jobKey("status-2"),
	})

	status, err := q.Status(ctx, "status-2")
	require.NoError(t, err)
	assert.Equal(t, StatusProcessing, status)
}

func TestStatus_Dead(t *testing.T) {
	q, _ := setupQueue(t)
	ctx := context.Background()

	q.client.ZAdd(ctx, q.deadKey, redis.Z{
		Score:  float64(time.Now().UnixMilli()),
		Member: q.jobKey("status-3"),
	})

	status, err := q.Status(ctx, "status-3")
	require.NoError(t, err)
	assert.Equal(t, StatusDead, status)
}

func TestStatus_NotFound(t *testing.T) {
	q, _ := setupQueue(t)
	ctx := context.Background()

	status, err := q.Status(ctx, "nonexistent")
	require.NoError(t, err)
	assert.Equal(t, StatusNotFound, status)
}
