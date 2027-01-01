package sim

import (
	"context"
	"reflect"
	"testing"
	"time"

	"jobqueue/queue"
)

func newTestSim(t *testing.T, work time.Duration) (*Sim, chan Event) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	events := make(chan Event, 1000)
	return New(ctx, Config{
		Lease:   150 * time.Millisecond,
		Work:    func() time.Duration { return work },
		Backoff: queue.Backoff{Base: 10 * time.Millisecond, Max: 20 * time.Millisecond},
	}, func(e Event) { events <- e }), events
}

// until collects job event kinds up to and including last.
func until(t *testing.T, events chan Event, last string) (kinds []string, e Event) {
	t.Helper()
	timeout := time.After(5 * time.Second)
	for {
		select {
		case e = <-events:
			kinds = append(kinds, e.Kind)
			if e.Kind == last {
				return kinds, e
			}
		case <-timeout:
			t.Fatalf("no %q event; got %v", last, kinds)
		}
	}
}

func expect(t *testing.T, got []string, want ...string) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("events:\n got %v\nwant %v", got, want)
	}
}

func TestFailingJobRetriesDiesAndReplays(t *testing.T) {
	s, events := newTestSim(t, time.Millisecond)
	s.AddWorker()
	if err := s.Enqueue("failing"); err != nil {
		t.Fatal(err)
	}
	kinds, dead := until(t, events, "dead")
	expect(t, kinds, "worker", "enqueued", "started", "retry", "ready", "started", "retry", "ready", "started", "dead")
	if dead.Attempt != 3 || dead.Error == "" {
		t.Fatalf("dead event = %+v", dead)
	}

	if err := s.Replay(dead.JobID); err != nil {
		t.Fatal(err)
	}
	kinds, again := until(t, events, "dead")
	expect(t, kinds, "replayed", "started", "retry", "ready", "started", "retry", "ready", "started", "dead")
	if again.JobID != dead.JobID || again.Attempt != 3 {
		t.Fatalf("replayed job = %+v, want 3 fresh attempts of %s", again, dead.JobID)
	}
	if err := s.Replay("nope"); err != queue.ErrNotFound {
		t.Fatalf("Replay of unknown job = %v", err)
	}
}

func TestCrashedWorkersJobIsReclaimed(t *testing.T) {
	s, events := newTestSim(t, 50*time.Millisecond)
	s.AddWorker()
	if err := s.Enqueue("good"); err != nil {
		t.Fatal(err)
	}
	_, started := until(t, events, "started")
	s.Crash(started.Worker)
	s.AddWorker()

	// No "done" may come from the crashed worker, though its handler finishes.
	kinds, done := until(t, events, "done")
	expect(t, kinds, "crashed", "worker", "reclaimed", "retry", "ready", "started", "done")
	if done.Worker == started.Worker || done.Attempt != 1 {
		t.Fatalf("done = %+v, want another worker after 1 failed attempt", done)
	}
}

func TestUnknownJobType(t *testing.T) {
	s, _ := newTestSim(t, 0)
	if err := s.Enqueue("nope"); err == nil {
		t.Fatal("want an error")
	}
}
