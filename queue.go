package redisdelayqueue

import (
	"context"
	"sync"

	"github.com/redis/go-redis/v9"
)

type Queue struct {
	client *redis.Client
	opts   Options

	pendingKey    string
	processingKey string
	deadKey       string
	jobKeyPrefix  string

	cancel  context.CancelFunc
	ctx     context.Context
	wg      sync.WaitGroup
	closeMu sync.Mutex
	closed  bool
}

func New(client *redis.Client, opts *Options) (*Queue, error) {
	if opts == nil {
		opts = &Options{}
	}
	opts.setDefaults()

	ctx, cancel := context.WithCancel(context.Background())

	q := &Queue{
		client:        client,
		opts:          *opts,
		pendingKey:    opts.Prefix + "pending",
		processingKey: opts.Prefix + "processing",
		deadKey:       opts.Prefix + "dead",
		jobKeyPrefix:  opts.Prefix + "job:",
		ctx:           ctx,
		cancel:        cancel,
	}

	q.wg.Add(1)
	go q.runReaper()

	return q, nil
}

func (q *Queue) jobKey(id string) string {
	return q.jobKeyPrefix + id
}

func (q *Queue) Close() error {
	q.closeMu.Lock()
	defer q.closeMu.Unlock()
	if q.closed {
		return nil
	}
	q.closed = true
	q.cancel()
	q.wg.Wait()
	return nil
}
