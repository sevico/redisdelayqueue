package redisdelayqueue

import (
	"context"
	"errors"

	redisv9 "github.com/redis/go-redis/v9"
)

func (q *Queue) Status(ctx context.Context, id string) (JobStatus, error) {
	jobKey := q.jobKey(id)

	// Check processing first (most time-sensitive)
	_, err := q.client.ZScore(ctx, q.processingKey, jobKey).Result()
	if err == nil {
		return StatusProcessing, nil
	}
	if !errors.Is(err, redisv9.Nil) {
		return StatusNotFound, err
	}

	// Check pending
	_, err = q.client.ZScore(ctx, q.pendingKey, jobKey).Result()
	if err == nil {
		return StatusPending, nil
	}
	if !errors.Is(err, redisv9.Nil) {
		return StatusNotFound, err
	}

	// Check dead
	_, err = q.client.ZScore(ctx, q.deadKey, jobKey).Result()
	if err == nil {
		return StatusDead, nil
	}
	if !errors.Is(err, redisv9.Nil) {
		return StatusNotFound, err
	}

	return StatusNotFound, nil
}
