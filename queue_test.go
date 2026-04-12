package redisdelayqueue

import (
	"context"
	"sync"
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
	q.Close() // wait for in-flight goroutine to finish ack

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

// T1: Consume exits when Close() is called
func TestConsume_ExitsOnClose(t *testing.T) {
	q, _ := setupQueue(t)

	go func() {
		time.Sleep(100 * time.Millisecond)
		q.Close()
	}()

	err := q.Consume(context.Background(), func(job *Job) error {
		return nil
	})
	// Close cancels the internal context; Consume may return ErrQueueClosed
	// or context.Canceled depending on which select branch fires first.
	assert.Error(t, err)
}

// T2: Add with negative delay uses DefaultDelay
func TestAdd_NegativeDelay(t *testing.T) {
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	q, err := New(client, &Options{
		Prefix:       "test:",
		DefaultDelay: 10 * time.Second,
		ReaperInterval: 1 * time.Hour,
	})
	require.NoError(t, err)
	defer q.Close()

	ctx := context.Background()
	before := time.Now()
	written, err := q.Add(ctx, &Job{
		ID:        "neg-delay",
		Payload:   []byte("test"),
		Delay:     -5 * time.Second,
		Timestamp: 1000,
	})
	require.NoError(t, err)
	assert.True(t, written)

	// Score should be ~now + 10s (DefaultDelay), not now - 5s
	score, err := mr.ZScore("test:pending", "test:job:neg-delay")
	require.NoError(t, err)
	expectedMs := float64(before.Add(10 * time.Second).UnixMilli())
	assert.InDelta(t, expectedMs, score, 2000)
}

// T3: Multiple reapers running concurrently don't double-process
func TestReaper_ConcurrentSafety(t *testing.T) {
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	q, err := New(client, &Options{
		Prefix:            "test:",
		ProcessingTimeout: 100 * time.Millisecond,
		MaxRetries:        5,
		ReaperInterval:    1 * time.Hour,
		PollInterval:      50 * time.Millisecond,
	})
	require.NoError(t, err)
	defer q.Close()

	ctx := context.Background()
	now := time.Now().UnixMilli()

	// Place 10 timed-out jobs in processing
	for i := range 10 {
		jobID := "concurrent-" + string(rune('a'+i))
		client.HSet(ctx, "test:job:"+jobID, map[string]any{
			"payload": "data", "delay": "0", "timestamp": "1000",
			"retries": "0", "max_retries": "5", "created_at": "1000",
		})
		client.ZAdd(ctx, "test:processing", redis.Z{
			Score: float64(now - 1000), Member: "test:job:" + jobID,
		})
	}

	// Run 5 reapers concurrently
	var totalReaped int64
	var wg sync.WaitGroup
	for range 5 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			count, _ := q.reap(ctx)
			atomic.AddInt64(&totalReaped, count)
		}()
	}
	wg.Wait()

	// Each job should be reaped exactly once across all reapers
	assert.Equal(t, int64(10), totalReaped)

	// All should be in pending (retry), none in processing
	pendingMembers, _ := mr.ZMembers("test:pending")
	assert.Len(t, pendingMembers, 10)
	processingMembers, _ := mr.ZMembers("test:processing")
	assert.Len(t, processingMembers, 0)
}

// T4: CleanDead with no expired jobs returns 0
func TestCleanDead_NoExpired(t *testing.T) {
	q, _ := setupQueue(t)
	now := time.Now().UnixMilli()

	seedDeadJob(t, q, "recent-1", now)

	ctx := context.Background()
	removed, err := q.CleanDead(ctx, 1*time.Hour)
	require.NoError(t, err)
	assert.Equal(t, int64(0), removed)
}

// T5: Status transitions through Add -> Consume -> completion
func TestStatus_LifecycleTransitions(t *testing.T) {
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

	// Before add: NotFound
	status, err := q.Status(ctx, "lifecycle-status")
	require.NoError(t, err)
	assert.Equal(t, StatusNotFound, status)

	// After add: Pending
	_, err = q.Add(ctx, &Job{
		ID: "lifecycle-status", Payload: []byte("data"),
		Delay: 0, Timestamp: 1000,
	})
	require.NoError(t, err)
	status, err = q.Status(ctx, "lifecycle-status")
	require.NoError(t, err)
	assert.Equal(t, StatusPending, status)

	// Consume it: during handler it should be Processing
	mr.FastForward(1 * time.Second)
	handlerRunning := make(chan struct{})
	handlerDone := make(chan struct{})

	go q.Consume(ctx, func(job *Job) error {
		close(handlerRunning)
		<-handlerDone
		return nil
	})

	select {
	case <-handlerRunning:
	case <-time.After(3 * time.Second):
		t.Fatal("handler never started")
	}

	status, err = q.Status(ctx, "lifecycle-status")
	require.NoError(t, err)
	assert.Equal(t, StatusProcessing, status)

	close(handlerDone) // let handler finish (ack)
	q.Close()          // wait for ack goroutine

	// After ack: NotFound (deleted)
	status, err = q.Status(ctx, "lifecycle-status")
	require.NoError(t, err)
	assert.Equal(t, StatusNotFound, status)
}

// T6: Handler panic doesn't crash the queue
func TestConsume_HandlerPanicRecovery(t *testing.T) {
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
	_, err = q.Add(ctx, &Job{
		ID: "panic-job", Payload: []byte("data"),
		Delay: 0, Timestamp: 1000,
	})
	require.NoError(t, err)

	// Add a normal job after the panic one
	_, err = q.Add(ctx, &Job{
		ID: "normal-job", Payload: []byte("ok"),
		Delay: 0, Timestamp: 1001,
	})
	require.NoError(t, err)
	mr.FastForward(1 * time.Second)

	var normalReceived int32
	consumeCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	_ = q.Consume(consumeCtx, func(job *Job) error {
		if job.ID == "panic-job" {
			panic("handler exploded!")
		}
		atomic.AddInt32(&normalReceived, 1)
		cancel()
		return nil
	})
	q.Close()

	// The normal job should still have been consumed
	assert.Equal(t, int32(1), atomic.LoadInt32(&normalReceived))
}
