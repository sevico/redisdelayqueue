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

	removed, err := q.client.ZRem(ctx, q.deadKey, jobKey).Result()
	if err != nil {
		return err
	}
	if removed == 0 {
		return ErrNotInDead
	}

	q.client.HSet(ctx, jobKey, "retries", "0")

	now := time.Now().UnixMilli()
	return q.client.ZAdd(ctx, q.pendingKey, redisv9.Z{
		Score:  float64(now),
		Member: jobKey,
	}).Err()
}

func (q *Queue) CleanDead(ctx context.Context, olderThan time.Duration) (int64, error) {
	cutoff := time.Now().Add(-olderThan).UnixMilli()

	keys, err := q.client.ZRangeByScore(ctx, q.deadKey, &redisv9.ZRangeBy{
		Min: "-inf",
		Max: strconv.FormatInt(cutoff, 10),
	}).Result()
	if err != nil {
		return 0, err
	}

	if len(keys) == 0 {
		return 0, nil
	}

	pipe := q.client.Pipeline()
	pipe.ZRemRangeByScore(ctx, q.deadKey, "-inf", strconv.FormatInt(cutoff, 10))
	for _, jobKey := range keys {
		pipe.Del(ctx, jobKey)
	}
	_, err = pipe.Exec(ctx)
	if err != nil {
		return 0, err
	}

	return int64(len(keys)), nil
}
