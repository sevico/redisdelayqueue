package redisdelayqueue

import (
	"context"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestConsume_BasicDelivery(t *testing.T) {
	q, mr := setupQueue(t)
	ctx := context.Background()

	_, err := q.Add(ctx, &Job{
		ID:        "job-1",
		Payload:   []byte("hello"),
		Delay:     0,
		Timestamp: 1000,
	})
	require.NoError(t, err)
	mr.FastForward(1 * time.Second)

	consumeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	var received *Job
	err = q.Consume(consumeCtx, func(job *Job) error {
		received = job
		cancel()
		return nil
	})
	assert.ErrorIs(t, err, context.Canceled)
	q.Close() // wait for in-flight goroutine to finish ack
	require.NotNil(t, received)
	assert.Equal(t, "job-1", received.ID)
	assert.Equal(t, []byte("hello"), received.Payload)

	// Job should be fully deleted after ack
	assert.False(t, mr.Exists("test:job:job-1"))
}

func TestConsume_DelayEnforcement(t *testing.T) {
	q, _ := setupQueue(t)
	ctx := context.Background()

	_, err := q.Add(ctx, &Job{
		ID:        "job-1",
		Payload:   []byte("delayed"),
		Delay:     10 * time.Minute,
		Timestamp: 1000,
	})
	require.NoError(t, err)

	consumeCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()

	called := false
	_ = q.Consume(consumeCtx, func(job *Job) error {
		called = true
		return nil
	})
	assert.False(t, called)
}

func TestConsume_MultiConsumerNoDuplicate(t *testing.T) {
	q, mr := setupQueue(t)
	ctx := context.Background()

	const jobCount = 50
	for i := 0; i < jobCount; i++ {
		_, err := q.Add(ctx, &Job{
			ID:        "job-" + strconv.Itoa(i),
			Payload:   []byte("data"),
			Delay:     0,
			Timestamp: int64(i + 1),
		})
		require.NoError(t, err)
	}
	mr.FastForward(1 * time.Second)

	var mu sync.Mutex
	seen := make(map[string]int)
	var totalConsumed int32

	consumeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	for c := 0; c < 5; c++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = q.Consume(consumeCtx, func(job *Job) error {
				mu.Lock()
				seen[job.ID]++
				mu.Unlock()
				if atomic.AddInt32(&totalConsumed, 1) >= jobCount {
					cancel()
				}
				return nil
			})
		}()
	}
	wg.Wait()

	for id, count := range seen {
		assert.Equal(t, 1, count, "job %s consumed %d times", id, count)
	}
}
