package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"time"

	"github.com/redis/go-redis/v9"
	rdq "github.com/sevico/redisdelayqueue"
)

func main() {
	client := redis.NewClient(&redis.Options{
		Addr: "localhost:6379",
	})

	queue, err := rdq.New(client, &rdq.Options{
		Prefix:            "myapp:",
		ProcessingTimeout: 30 * time.Second,
		MaxRetries:        3,
	})
	if err != nil {
		log.Fatal(err)
	}

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
	defer cancel()

	written, err := queue.Add(ctx, &rdq.Job{
		ID:        "order:12345",
		Payload:   []byte(`{"action":"send_reminder"}`),
		Delay:     5 * time.Second,
		Timestamp: time.Now().UnixMilli(),
	})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("Job added: %v\n", written)

	fmt.Println("Waiting for jobs...")
	err = queue.Consume(ctx, func(job *rdq.Job) error {
		fmt.Printf("Processing job %s: %s\n", job.ID, job.Payload)
		return nil
	})
	if err != nil && err != context.Canceled {
		log.Fatal(err)
	}

	queue.Close()
	fmt.Println("Shutdown complete")
}
