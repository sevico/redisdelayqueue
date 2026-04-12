package redisdelayqueue

import "errors"

var (
	ErrJobIDRequired = errors.New("redisdelayqueue: job ID is required")
	ErrQueueClosed   = errors.New("redisdelayqueue: queue is closed")
	ErrJobNotFound   = errors.New("redisdelayqueue: job not found")
	ErrNotInDead     = errors.New("redisdelayqueue: job is not in dead letter queue")
)
