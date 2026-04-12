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

func TestFullLifecycle_AddConsumeAck(t *testing.T) {
	q, mr := setupQueue(t)
	ctx := context.Background()

	_, err := q.Add(ctx, &Job{
		ID:        "lifecycle-1",
		Payload:   []byte(`{"order":"12345"}`),
		Delay:     0,
		Timestamp: time.Now().UnixMilli(),
	})
	require.NoError(t, err)
	mr.FastForward(1 * time.Second)

	consumeCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	var received *Job
	_ = q.Consume(consumeCtx, func(job *Job) error {
		received = job
		cancel()
		return nil
	})

	require.NotNil(t, received)
	assert.Equal(t, "lifecycle-1", received.ID)
	assert.Equal(t, []byte(`{"order":"12345"}`), received.Payload)

	// Fully cleaned up
	assert.False(t, mr.Exists("test:job:lifecycle-1"))
}

func TestFullLifecycle_RetryThenDead(t *testing.T) {
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	q, err := New(client, &Options{
		Prefix:            "test:",
		ProcessingTimeout: 200 * time.Millisecond,
		MaxRetries:        2,
		ReaperInterval:    100 * time.Millisecond,
		PollInterval:      50 * time.Millisecond,
	})
	require.NoError(t, err)
	defer q.Close()

	ctx := context.Background()
	_, err = q.Add(ctx, &Job{
		ID:        "fail-job",
		Payload:   []byte("always-fail"),
		Delay:     0,
		Timestamp: 1000,
	})
	require.NoError(t, err)
	mr.FastForward(1 * time.Second)

	var attempts int32
	consumeCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	go func() {
		// Poll until the job ends up in dead
		for {
			select {
			case <-consumeCtx.Done():
				return
			default:
			}
			status, _ := q.Status(ctx, "fail-job")
			if status == StatusDead {
				cancel()
				return
			}
			time.Sleep(100 * time.Millisecond)
		}
	}()

	_ = q.Consume(consumeCtx, func(job *Job) error {
		atomic.AddInt32(&attempts, 1)
		return assert.AnError // always fail
	})

	// Job should end up in dead after retries exhausted
	status, err := q.Status(ctx, "fail-job")
	require.NoError(t, err)
	assert.Equal(t, StatusDead, status)
	assert.GreaterOrEqual(t, atomic.LoadInt32(&attempts), int32(1))
}

func TestFullLifecycle_GracefulShutdown(t *testing.T) {
	q, mr := setupQueue(t)
	ctx := context.Background()

	_, err := q.Add(ctx, &Job{
		ID:        "shutdown-1",
		Payload:   []byte("data"),
		Delay:     0,
		Timestamp: 1000,
	})
	require.NoError(t, err)
	mr.FastForward(1 * time.Second)

	handlerStarted := make(chan struct{})
	handlerDone := make(chan struct{})

	go q.Consume(ctx, func(job *Job) error {
		close(handlerStarted)
		time.Sleep(200 * time.Millisecond) // simulate work
		close(handlerDone)
		return nil
	})

	select {
	case <-handlerStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("handler never started")
	}

	// Close while handler is running — should wait for it
	closeDone := make(chan error, 1)
	go func() { closeDone <- q.Close() }()

	select {
	case <-handlerDone:
		// Handler completed before close returned — correct
	case <-time.After(5 * time.Second):
		t.Fatal("Close() did not wait for in-flight handler")
	}

	select {
	case err := <-closeDone:
		assert.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("Close() did not return")
	}
}

func TestFullLifecycle_OutOfOrderArrival(t *testing.T) {
	q, mr := setupQueue(t)
	ctx := context.Background()

	// End event arrives first with timestamp=1000
	_, err := q.Add(ctx, &Job{
		ID:        "stream:app:name:hls",
		Payload:   []byte(`{"event":"end"}`),
		Delay:     2 * time.Second,
		Timestamp: 1000,
	})
	require.NoError(t, err)

	// Cancel event arrives second with timestamp=2000 (newer, should overwrite)
	written, err := q.Add(ctx, &Job{
		ID:        "stream:app:name:hls",
		Payload:   []byte(`{"event":"cancel"}`),
		Delay:     2 * time.Second,
		Timestamp: 2000,
	})
	require.NoError(t, err)
	assert.True(t, written)

	payload := mr.HGet("test:job:stream:app:name:hls", "payload")
	assert.Equal(t, `{"event":"cancel"}`, payload)

	// Old event should NOT overwrite
	written, err = q.Add(ctx, &Job{
		ID:        "stream:app:name:hls",
		Payload:   []byte(`{"event":"old-start"}`),
		Delay:     2 * time.Second,
		Timestamp: 500,
	})
	require.NoError(t, err)
	assert.False(t, written)

	payload = mr.HGet("test:job:stream:app:name:hls", "payload")
	assert.Equal(t, `{"event":"cancel"}`, payload)
}
