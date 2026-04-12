package redisdelayqueue

import "time"

type JobStatus int

const (
	StatusNotFound   JobStatus = iota
	StatusPending
	StatusProcessing
	StatusDead
)

func (s JobStatus) String() string {
	switch s {
	case StatusPending:
		return "pending"
	case StatusProcessing:
		return "processing"
	case StatusDead:
		return "dead"
	default:
		return "not_found"
	}
}

type Job struct {
	ID        string
	Payload   []byte
	Delay     time.Duration
	Timestamp int64

	Retries    int
	MaxRetries int
	CreatedAt  int64
}
