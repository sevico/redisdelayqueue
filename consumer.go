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
				return err
			}
			time.Sleep(q.opts.PollInterval)
			continue
		}
		if job == nil {
			time.Sleep(q.opts.PollInterval)
			continue
		}

		q.wg.Add(1)
		if herr := handler(job); herr != nil {
			q.nack(job)
		} else {
			q.ack(job)
		}
		q.wg.Done()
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

	return q.loadJob(ctx, jobKey)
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

func (q *Queue) ack(job *Job) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ackScript.Run(ctx, q.client, []string{q.processingKey, q.jobKey(job.ID)})
}

func (q *Queue) nack(job *Job) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	now := time.Now().UnixMilli()
	q.client.ZRem(ctx, q.processingKey, q.jobKey(job.ID))
	retries, _ := q.client.HIncrBy(ctx, q.jobKey(job.ID), "retries", 1).Result()

	if int(retries) > q.opts.MaxRetries {
		q.client.ZAdd(ctx, q.deadKey, redisv9.Z{
			Score:  float64(now),
			Member: q.jobKey(job.ID),
		})
	} else {
		q.client.ZAdd(ctx, q.pendingKey, redisv9.Z{
			Score:  float64(now),
			Member: q.jobKey(job.ID),
		})
	}
}
