# redisdelayqueue

A distributed delay queue for Go, backed by Redis.

- **Delayed jobs**: submit jobs that fire after a specified delay
- **Distributed-safe**: multiple consumers compete fairly via atomic Lua scripts
- **Automatic retry**: failed jobs are retried up to a configurable maximum
- **Dead letter queue**: exhausted jobs are moved to a dead letter queue for inspection and replay
- **Idempotent updates**: jobs with the same ID are only overwritten by newer timestamps

## Install

```bash
go get github.com/sevico/redisdelayqueue
```

## Quick Start

```go
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/redis/go-redis/v9"
	rdq "github.com/sevico/redisdelayqueue"
)

func main() {
	client := redis.NewClient(&redis.Options{Addr: "localhost:6379"})

	queue, err := rdq.New(client, &rdq.Options{
		Prefix:     "myapp:",
		MaxRetries: 3,
	})
	if err != nil {
		log.Fatal(err)
	}
	defer queue.Close()

	ctx := context.Background()

	// Add a job that fires in 5 seconds
	queue.Add(ctx, &rdq.Job{
		ID:        "order:12345",
		Payload:   []byte(`{"action":"send_reminder"}`),
		Delay:     5 * time.Second,
		Timestamp: time.Now().UnixMilli(),
	})

	// Consume jobs (blocks until ctx is cancelled)
	queue.Consume(ctx, func(job *rdq.Job) error {
		fmt.Printf("Got job %s: %s\n", job.ID, job.Payload)
		return nil // return nil to ack, error to nack
	})
}
```

## Options

| Field | Default | Description |
|-------|---------|-------------|
| Prefix | "rdq:" | Redis key namespace |
| ProcessingTimeout | 30s | Time before an unacked job is considered timed out |
| MaxRetries | 3 | Retries before moving to dead letter |
| ReaperInterval | 5s | How often to scan for timed-out jobs |
| DeadTTL | 168h | How long to keep dead letter jobs |
| PollInterval | 500ms | Consumer poll frequency |

## API

### Add

```go
written, err := queue.Add(ctx, &rdq.Job{
    ID:        "unique-id",
    Payload:   []byte("data"),
    Delay:     10 * time.Second,
    Timestamp: time.Now().UnixMilli(),
})
```

If a job with the same ID exists, it is only overwritten when the new Timestamp is greater.

### Consume

```go
err := queue.Consume(ctx, func(job *rdq.Job) error {
    // process job
    return nil  // ack
    // return err // nack -> retry or dead letter
})
```

Multiple goroutines and processes can call Consume concurrently. Each job is delivered to exactly one consumer.

### Dead Letter

```go
jobs, _ := queue.ListDead(ctx, 0, 10)
queue.ReplayDead(ctx, "job-id")
queue.CleanDead(ctx, 24*time.Hour)
```

### Status

```go
status, _ := queue.Status(ctx, "job-id")
// status: Pending, Processing, Dead, or NotFound
```

## Architecture

Uses three Redis sorted sets to track job lifecycle:

```
Add() -> [pending ZSET] -> Consume() -> [processing ZSET] -> Ack -> deleted
                                              |
                                         timeout/nack
                                              |
                                    retries left? -> [pending]
                                    exhausted?    -> [dead ZSET]
```

All state transitions are atomic Lua scripts. Redis single-threaded execution guarantees no race conditions.

## License

MIT
