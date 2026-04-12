package redisdelayqueue

func (q *Queue) runReaper() {
	defer q.wg.Done()
	<-q.ctx.Done()
}
