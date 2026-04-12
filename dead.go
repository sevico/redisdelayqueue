package redisdelayqueue

import (
	"context"
	"strconv"
	"time"

	redisv9 "github.com/redis/go-redis/v9"
)

func (q *Queue) ListDead(ctx context.Context, offset, limit int64) ([]*Job, error) {
	keys, err := q.client.ZRangeByScore(ctx, q.deadKey, &redisv9.ZRangeBy{
		Min:    "-inf",
		Max:    "+inf",
		Offset: offset,
		Count:  limit,
	}).Result()
	if err != nil {
		return nil, err
	}

	jobs := make([]*Job, 0, len(keys))
	for _, jobKey := range keys {
		job, err := q.loadJob(ctx, jobKey)
		if err != nil {
			return nil, err
		}
		if job != nil {
			jobs = append(jobs, job)
		}
	}
	return jobs, nil
}

func (q *Queue) ReplayDead(ctx context.Context, id string) error {
	jobKey := q.jobKey(id)
	now := time.Now().UnixMilli()
	ttlSeconds := int64(q.opts.DeadTTL.Seconds())

	result, err := replayScript.Run(ctx, q.client,
		[]string{q.deadKey, q.pendingKey, jobKey},
		strconv.FormatInt(now, 10),
		strconv.FormatInt(ttlSeconds, 10),
	).Int()
	if err != nil {
		return err
	}
	if result == 0 {
		return ErrNotInDead
	}
	return nil
}

func (q *Queue) CleanDead(ctx context.Context, olderThan time.Duration) (int64, error) {
	cutoff := time.Now().Add(-olderThan).UnixMilli()

	result, err := cleanScript.Run(ctx, q.client,
		[]string{q.deadKey},
		strconv.FormatInt(cutoff, 10),
	).Int64()
	if err != nil {
		return 0, err
	}
	return result, nil
}
