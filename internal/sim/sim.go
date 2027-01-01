// Package sim runs real queue workers against a shared in-memory broker and
// reports each step as an Event, so that a UI can show what the queue does.
package sim

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand"
	"sync"
	"time"

	"jobqueue/queue"
)

// Event is one thing that happened to a job or a worker.
type Event struct {
	Kind        string `json:"kind"` // enqueued, started, reclaimed, done, retry, ready, dead, replayed, worker, crashed
	Worker      string `json:"worker,omitempty"`
	JobID       string `json:"jobId,omitempty"`
	Type        string `json:"type,omitempty"`
	Attempt     int    `json:"attempt"` // failed attempts so far
	MaxAttempts int    `json:"maxAttempts,omitempty"`
	Error       string `json:"error,omitempty"`
	// Due is when a retry is due, or when a started job's lease ends, in Unix ms.
	Due int64 `json:"due,omitempty"`
}

// Config sets the pace of the simulation.
type Config struct {
	Lease   time.Duration
	Work    func() time.Duration // how long a job takes; keep it below Lease
	Backoff queue.Backoff
}

var maxAttempts = map[string]int{"good": 3, "flaky": 5, "failing": 3}

// Sim owns the broker and its workers.
type Sim struct {
	ctx    context.Context
	cfg    Config
	broker *queue.MemoryBroker

	// mu is held across each broker change and its event, so events are
	// emitted in the order the changes happened.
	mu      sync.Mutex
	emit    func(Event)
	workers map[string]*worker
	started int
	retries []scheduled
}

type scheduled struct {
	job *queue.Job
	at  time.Time
}

// New returns a Sim with no workers. emit is called with a lock held and must
// not call back into the Sim.
func New(ctx context.Context, cfg Config, emit func(Event)) *Sim {
	return &Sim{ctx: ctx, cfg: cfg, broker: queue.NewMemoryBroker(cfg.Lease), emit: emit, workers: map[string]*worker{}}
}

// Enqueue adds a job of type good, flaky or failing.
func (s *Sim) Enqueue(jobType string) error {
	max, ok := maxAttempts[jobType]
	if !ok {
		return fmt.Errorf("sim: unknown job type %q", jobType)
	}
	job, err := queue.NewJob(jobType, nil, max)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.broker.Enqueue(s.ctx, job); err != nil {
		return err
	}
	s.emit(jobEvent("enqueued", "", job))
	return nil
}

// AddWorker starts a worker that processes one job at a time.
func (s *Sim) AddWorker() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.started++
	ctx, cancel := context.WithCancel(s.ctx)
	wb := &worker{Broker: s.broker, sim: s, name: fmt.Sprintf("Worker %d", s.started), cancel: cancel}
	s.workers[wb.name] = wb

	w := queue.NewWorker(wb, queue.Config{
		Consumer:        wb.name,
		Concurrency:     1,
		JobTimeout:      s.cfg.Lease * 4 / 5,
		PollWait:        250 * time.Millisecond,
		PromoteInterval: 50 * time.Millisecond,
		Backoff:         s.cfg.Backoff,
		Logger:          slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	w.Handle("good", s.handler(0))
	w.Handle("flaky", s.handler(0.5))
	w.Handle("failing", s.handler(1))
	s.emit(Event{Kind: "worker", Worker: wb.name})
	go w.Run(ctx)
}

func (s *Sim) handler(failRate float64) queue.Handler {
	return func(ctx context.Context, _ *queue.Job) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(s.cfg.Work()):
		}
		if rand.Float64() < failRate {
			return errors.New("simulated failure")
		}
		return nil
	}
}

// Crash stops a worker without letting it settle the job it holds, as if its
// process had been killed. The job stays leased until another worker claims it.
func (s *Sim) Crash(name string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	w, ok := s.workers[name]
	if !ok {
		return
	}
	delete(s.workers, name)
	w.crashed = true
	w.cancel()
	s.emit(Event{Kind: "crashed", Worker: name})
}

// Replay puts a dead-lettered job back on the queue.
func (s *Sim) Replay(jobID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	dead, err := s.broker.ListDead(s.ctx, 0)
	if err != nil {
		return err
	}
	for _, d := range dead {
		if d.Job.ID != jobID {
			continue
		}
		if err := s.broker.Replay(s.ctx, d.ID); err != nil {
			return err
		}
		d.Job.Attempt, d.Job.LastError = 0, ""
		s.emit(jobEvent("replayed", "", d.Job))
		return nil
	}
	return queue.ErrNotFound
}

// worker is one worker's view of the shared broker. Once crashed, nothing it
// does reaches the broker.
type worker struct {
	queue.Broker
	sim     *Sim
	name    string
	cancel  context.CancelFunc
	crashed bool // guarded by sim.mu
}

func (w *worker) Dequeue(ctx context.Context, consumer string, wait time.Duration) (*queue.Delivery, error) {
	d, err := w.Broker.Dequeue(ctx, consumer, wait)
	if d == nil || err != nil {
		return d, err
	}
	w.sim.mu.Lock()
	defer w.sim.mu.Unlock()
	kind := "started"
	if d.Reclaimed {
		kind = "reclaimed"
	}
	e := jobEvent(kind, w.name, d.Job)
	e.Due = time.Now().Add(w.sim.cfg.Lease).UnixMilli()
	w.sim.emit(e)
	return d, nil
}

// settle runs change and reports it, unless the worker has crashed.
func (w *worker) settle(e Event, change func() error) error {
	w.sim.mu.Lock()
	defer w.sim.mu.Unlock()
	if w.crashed {
		return nil
	}
	if err := change(); err != nil {
		return err
	}
	w.sim.emit(e)
	return nil
}

func (w *worker) Ack(ctx context.Context, d *queue.Delivery) error {
	return w.settle(jobEvent("done", w.name, d.Job), func() error { return w.Broker.Ack(ctx, d) })
}

func (w *worker) DeadLetter(ctx context.Context, d *queue.Delivery) error {
	return w.settle(jobEvent("dead", w.name, d.Job), func() error { return w.Broker.DeadLetter(ctx, d) })
}

func (w *worker) Retry(ctx context.Context, d *queue.Delivery, at time.Time) error {
	e := jobEvent("retry", w.name, d.Job)
	e.Due = at.UnixMilli()
	return w.settle(e, func() error {
		w.sim.retries = append(w.sim.retries, scheduled{d.Job, at})
		return w.Broker.Retry(ctx, d, at)
	})
}

// PromoteDue mirrors the broker's rule for which retries are due, because the
// broker reports only how many it moved.
func (w *worker) PromoteDue(ctx context.Context, now time.Time) (int, error) {
	s := w.sim
	s.mu.Lock()
	defer s.mu.Unlock()
	n, err := w.Broker.PromoteDue(ctx, now)
	if err != nil {
		return n, err
	}
	kept := s.retries[:0]
	for _, r := range s.retries {
		if r.at.After(now) {
			kept = append(kept, r)
			continue
		}
		s.emit(jobEvent("ready", "", r.job))
	}
	s.retries = kept
	return n, nil
}

func jobEvent(kind, workerName string, j *queue.Job) Event {
	return Event{Kind: kind, Worker: workerName, JobID: j.ID, Type: j.Type, Attempt: j.Attempt, MaxAttempts: j.MaxAttempts, Error: j.LastError}
}
