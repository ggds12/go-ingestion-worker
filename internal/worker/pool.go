package worker

import (
	"context"
	"fmt"
	"sync"
)

type Job interface {
	Run(ctx context.Context) error
}

type Pool struct {
	numWorkers int
	jobs       chan Job
	wg         sync.WaitGroup
}

func New(numWorkers int) *Pool {
	return &Pool{
		numWorkers: numWorkers,
		jobs:       make(chan Job, numWorkers*2),
	}
}

func (p *Pool) Start(ctx context.Context) {
	for i := range p.numWorkers {
		p.wg.Add(1)
		go func(id int) {
			defer p.wg.Done()
			for {
				select {
				case job, ok := <-p.jobs:
					if !ok {
						return
					}
					if err := job.Run(ctx); err != nil {
						fmt.Printf("worker %d: job error: %v\n", id, err)
					}
				case <-ctx.Done():
					return
				}
			}
		}(i)
	}
}

func (p *Pool) Submit(ctx context.Context, job Job) error {
	select {
	case p.jobs <- job:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("submit: %w", ctx.Err())
	}
}

func (p *Pool) Shutdown() {
	close(p.jobs)
	p.wg.Wait()
}
