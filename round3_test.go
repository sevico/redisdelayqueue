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

// BUG 8: Add() while job is in processing should move it back to pending.
// Verify the consumer that held it doesn't cause problems when it finishes.
func TestBug_AddWhileProcessing(t *testing.T) {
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

	// Add initial job
	_, err = q.Add(ctx, &Job{
		ID: "racing", Payload: []byte("v1"),
		Delay: 0, Timestamp: 1000,
	})
	require.NoError(t, err)
	mr.FastForward(1 * time.Second)

	// Consumer picks it up; handler blocks
	handlerStarted := make(chan struct{})
	handlerDone := make(chan struct{})
	consumeCtx, consumeCancel := context.WithCancel(ctx)
	defer consumeCancel()

	go q.Consume(consumeCtx, func(job *Job) error {
		close(handlerStarted)
		<-handlerDone
		return nil // ack
	})

	select {
	case <-handlerStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("handler never started")
	}

	// While handler is running, Add() with newer timestamp
	written, err := q.Add(ctx, &Job{
		ID: "racing", Payload: []byte("v2"),
		Delay: 5 * time.Minute, // far future so consumer won't pick it up again
		Timestamp: 2000,
	})
	require.NoError(t, err)
	assert.True(t, written)

	// Let handler finish — it will try to ack, but job was ZREM'd from processing by Add
	close(handlerDone)
	consumeCancel() // stop consumer so it doesn't re-fetch
	q.Close()       // wait for in-flight goroutines

	// Verify: payload in Redis should be v2, not v1 (ack should NOT have deleted it)
	payload := mr.HGet("test:job:racing", "payload")
	assert.Equal(t, "v2", payload, "ack should not delete hash when ZREM returned 0")
}

// BUG 9: Multiple Consume calls + Close — all consumers should exit cleanly
func TestBug_MultipleConsumersClose(t *testing.T) {
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	q, err := New(client, &Options{
		Prefix:         "test:",
		ReaperInterval: 1 * time.Hour,
		PollInterval:   50 * time.Millisecond,
	})
	require.NoError(t, err)

	ctx := context.Background()

	var wg sync.WaitGroup
	var exitErrors int32
	for range 5 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			err := q.Consume(ctx, func(job *Job) error { return nil })
			if err != nil {
				atomic.AddInt32(&exitErrors, 1)
			}
		}()
	}

	time.Sleep(100 * time.Millisecond) // let consumers start
	q.Close()

	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()

	select {
	case <-done:
		// All consumers exited
	case <-time.After(5 * time.Second):
		t.Fatal("some consumers did not exit after Close()")
	}

	// All should have returned with an error
	assert.Equal(t, int32(5), atomic.LoadInt32(&exitErrors))
}

// BUG 10: ReplayDead for a job that was already replayed (concurrent calls)
func TestBug_ReplayDeadConcurrent(t *testing.T) {
	q, _ := setupQueue(t)
	now := time.Now().UnixMilli()
	seedDeadJob(t, q, "race-replay", now)

	ctx := context.Background()
	var successCount int32
	var errCount int32

	var wg sync.WaitGroup
	for range 10 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			err := q.ReplayDead(ctx, "race-replay")
			if err == nil {
				atomic.AddInt32(&successCount, 1)
			} else {
				atomic.AddInt32(&errCount, 1)
			}
		}()
	}
	wg.Wait()

	// Exactly one should succeed (atomic Lua ZREM returns 0 for others)
	assert.Equal(t, int32(1), atomic.LoadInt32(&successCount),
		"exactly one concurrent ReplayDead should succeed")
}

// BUG 11: Add with very large payload — verify no truncation
func TestBug_LargePayload(t *testing.T) {
	q, mr := setupQueue(t)
	ctx := context.Background()

	// 1MB payload
	payload := make([]byte, 1024*1024)
	for i := range payload {
		payload[i] = byte(i % 256)
	}

	written, err := q.Add(ctx, &Job{
		ID: "big", Payload: payload,
		Delay: 0, Timestamp: 1000,
	})
	require.NoError(t, err)
	assert.True(t, written)
	mr.FastForward(1 * time.Second)

	consumeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	var received []byte
	_ = q.Consume(consumeCtx, func(job *Job) error {
		received = job.Payload
		cancel()
		return nil
	})
	q.Close()

	require.NotNil(t, received)
	assert.Equal(t, len(payload), len(received), "payload should not be truncated")
	assert.Equal(t, payload, received)
}
