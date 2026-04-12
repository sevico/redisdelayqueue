package redisdelayqueue

import (
	"context"
	"errors"
	"strconv"
	"time"

	redisv9 "github.com/redis/go-redis/v9"
)

func (q *Queue) Consume(ctx context.Context, handler func(*Job) error) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-q.ctx.Done():
			return ErrQueueClosed
		default:
		}

		job, err := q.fetchOne(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return q.consumeExitErr(ctx)
			}
			if !q.pollSleep(ctx) {
				return q.consumeExitErr(ctx)
			}
			continue
		}
		if job == nil {
			if !q.pollSleep(ctx) {
				return q.consumeExitErr(ctx)
			}
			continue
		}

		// After fetchOne, check if we should still dispatch. The job is now
		// in the processing ZSET. If we can't dispatch it, nack it back.
		// Use ctx.Err() instead of select+default — select with default is
		// non-deterministic and can skip a ready ctx.Done() channel.
		q.closeMu.Lock()
		if q.closed || ctx.Err() != nil {
			q.closeMu.Unlock()
			q.nack(job)
			if q.closed {
				return ErrQueueClosed
			}
			return q.consumeExitErr(ctx)
		}
		q.wg.Add(1)
		q.closeMu.Unlock()

		go func() {
			defer q.wg.Done()
			defer func() {
				if r := recover(); r != nil {
					q.nack(job)
				}
			}()
			if herr := handler(job); herr != nil {
				q.nack(job)
			} else {
				q.ack(job)
			}
		}()
	}
}

func (q *Queue) consumeExitErr(ctx context.Context) error {
	select {
	case <-q.ctx.Done():
		return ErrQueueClosed
	default:
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return ErrQueueClosed
}

func (q *Queue) pollSleep(ctx context.Context) bool {
	timer := time.NewTimer(q.opts.PollInterval)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-q.ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func (q *Queue) fetchOne(ctx context.Context) (*Job, error) {
	now := time.Now().UnixMilli()
	timeout := q.opts.ProcessingTimeout.Milliseconds()

	result, err := consumeScript.Run(ctx, q.client,
		[]string{q.pendingKey, q.processingKey},
		strconv.FormatInt(now, 10),
		strconv.FormatInt(timeout, 10),
	).Result()

	if err != nil {
		if errors.Is(err, redisv9.Nil) {
			return nil, nil
		}
		return nil, err
	}

	jobKey, ok := result.(string)
	if !ok || jobKey == "" {
		return nil, nil
	}

	job, err := q.loadJob(ctx, jobKey)
	if err != nil {
		return nil, err
	}
	// If the hash expired (TTL) but the ZSET member remained, clean up the
	// orphaned member from the processing ZSET so it doesn't stay forever.
	if job == nil {
		q.client.ZRem(ctx, q.processingKey, jobKey)
		return nil, nil
	}
	return job, nil
}

func (q *Queue) loadJob(ctx context.Context, jobKey string) (*Job, error) {
	data, err := q.client.HGetAll(ctx, jobKey).Result()
	if err != nil {
		return nil, err
	}
	if len(data) == 0 {
		return nil, nil
	}

	id := jobKey[len(q.jobKeyPrefix):]

	retries, _ := strconv.Atoi(data["retries"])
	maxRetries, _ := strconv.Atoi(data["max_retries"])
	timestamp, _ := strconv.ParseInt(data["timestamp"], 10, 64)
	createdAt, _ := strconv.ParseInt(data["created_at"], 10, 64)

	job := &Job{
		ID:         id,
		Payload:    []byte(data["payload"]),
		Timestamp:  timestamp,
		Retries:    retries,
		MaxRetries: maxRetries,
		CreatedAt:  createdAt,
	}
	return job, nil
}

func (q *Queue) ack(job *Job) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return ackScript.Run(ctx, q.client, []string{q.processingKey, q.jobKey(job.ID)}).Err()
}

func (q *Queue) nack(job *Job) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	now := time.Now().UnixMilli()
	_, err := nackScript.Run(ctx, q.client,
		[]string{q.processingKey, q.pendingKey, q.deadKey, q.jobKey(job.ID)},
		strconv.Itoa(q.opts.MaxRetries),
		strconv.FormatInt(now, 10),
	).Int()
	return err
}
