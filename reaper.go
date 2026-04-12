package redisdelayqueue

import (
	"context"
	"strconv"
	"time"
)

func (q *Queue) runReaper() {
	defer q.wg.Done()

	ticker := time.NewTicker(q.opts.ReaperInterval)
	defer ticker.Stop()

	for {
		select {
		case <-q.ctx.Done():
			return
		case <-ticker.C:
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			q.reap(ctx)
			cancel()
		}
	}
}

func (q *Queue) reap(ctx context.Context) (int64, error) {
	now := time.Now().UnixMilli()

	result, err := reapScript.Run(ctx, q.client,
		[]string{q.processingKey, q.pendingKey, q.deadKey},
		strconv.FormatInt(now, 10),
		strconv.Itoa(q.opts.MaxRetries),
	).Int64()

	if err != nil {
		return 0, err
	}
	return result, nil
}
