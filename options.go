package redisdelayqueue

import "time"

type Options struct {
	Prefix            string
	DefaultDelay      time.Duration
	ProcessingTimeout time.Duration
	MaxRetries        int
	ReaperInterval    time.Duration
	DeadTTL           time.Duration
	PollInterval      time.Duration
}

func (o *Options) setDefaults() {
	if o.Prefix == "" {
		o.Prefix = "rdq:"
	}
	if o.ProcessingTimeout <= 0 {
		o.ProcessingTimeout = 30 * time.Second
	}
	if o.MaxRetries <= 0 {
		o.MaxRetries = 3
	}
	if o.ReaperInterval <= 0 {
		o.ReaperInterval = 5 * time.Second
	}
	if o.DeadTTL <= 0 {
		o.DeadTTL = 7 * 24 * time.Hour
	}
	if o.PollInterval <= 0 {
		o.PollInterval = 500 * time.Millisecond
	}
}
