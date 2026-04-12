package redisdelayqueue

import (
	"context"
	"strconv"
	"time"
)

func (q *Queue) Add(ctx context.Context, job *Job) (bool, error) {
	if job.ID == "" {
		return false, ErrJobIDRequired
	}

	now := time.Now()
	deadline := now.Add(job.Delay)
	if job.Delay < 0 {
		deadline = now.Add(q.opts.DefaultDelay)
	}
	deadlineMs := deadline.UnixMilli()

	ttlSeconds := int64(q.opts.DeadTTL.Seconds())
	if ttlSeconds <= 0 {
		ttlSeconds = 604800
	}
	// TTL must be at least delay + DeadTTL so the hash survives until the job
	// is consumed and has time to go through retries and dead letter.
	delaySeconds := int64(job.Delay.Seconds())
	if delaySeconds > 0 {
		ttlSeconds = delaySeconds + ttlSeconds
	}

	result, err := addScript.Run(ctx, q.client,
		[]string{q.pendingKey, q.jobKey(job.ID), q.processingKey, q.deadKey},
		job.Payload,
		strconv.FormatInt(deadlineMs, 10),
		strconv.FormatInt(job.Timestamp, 10),
		strconv.Itoa(q.opts.MaxRetries),
		strconv.FormatInt(ttlSeconds, 10),
		strconv.FormatInt(now.UnixMilli(), 10),
	).Int()

	if err != nil {
		return false, err
	}
	return result == 1, nil
}
