package worker

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
)

// eventLog records, in order, what the worker did against the broker.
type eventLog struct {
	mu     sync.Mutex
	events []string
}

func (l *eventLog) add(e string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.events = append(l.events, e)
}

func (l *eventLog) snapshot() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.events...)
}

// fakeConsumer hands out queued messages, then blocks until ctx is done.
type fakeConsumer struct {
	log  *eventLog
	msgs chan *kafka.Message
}

func (c *fakeConsumer) Fetch(ctx context.Context) (*kafka.Message, error) {
	c.log.add("fetch")
	select {
	case m := <-c.msgs:
		return m, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (c *fakeConsumer) Commit(_ context.Context, m *kafka.Message) error {
	c.log.add(fmt.Sprintf("commit:%d", m.Offset))
	return nil
}

// flakyPublisher fails its first `failures` publishes, then succeeds.
type flakyPublisher struct {
	log      *eventLog
	mu       sync.Mutex
	failures int
}

func (p *flakyPublisher) Publish(_ context.Context, topic string, _, _ []byte) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.failures > 0 {
		p.failures--
		p.log.add("publish-fail:" + topic)
		return errors.New("broker unavailable")
	}
	p.log.add("publish-ok:" + topic)
	return nil
}

const validTask = `{"id":"t1","type":"process_aircraft","payload":{"hex":"abc123","flight":"UAL1","lat":33.9,"lon":-118.4,"observed_at":"2026-06-01T13:00:00Z"},"attempts":0,"created_at":"2026-06-01T13:00:00Z"}`

func newTestWorker(c Consumer, p Publisher) *Worker {
	w := New(c, p, 3, slog.New(slog.NewTextHandler(io.Discard, nil)))
	w.retryDelay = time.Millisecond
	return w
}

func waitFor(t *testing.T, log *eventLog, want string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		for _, e := range log.snapshot() {
			if e == want {
				return
			}
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("timed out waiting for %q; events: %v", want, log.snapshot())
}

func TestRunCommitsOnlyAfterPublishSucceedsAndDoesNotSkipTheMessage(t *testing.T) {
	log := &eventLog{}
	c := &fakeConsumer{log: log, msgs: make(chan *kafka.Message, 1)}
	c.msgs <- &kafka.Message{Offset: 7, Value: []byte(validTask)}
	p := &flakyPublisher{log: log, failures: 2}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- newTestWorker(c, p).Run(ctx) }()

	waitFor(t, log, "commit:7")
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run returned error: %v", err)
	}

	events := log.snapshot()
	commitAt, resultAt, fetchesBeforeCommit, commits := -1, -1, 0, 0
	for i, e := range events {
		switch e {
		case "commit:7":
			commits++
			commitAt = i
		case "publish-ok:results":
			if commitAt == -1 {
				resultAt = i
			}
		case "fetch":
			if commitAt == -1 {
				fetchesBeforeCommit++
			}
		}
	}

	if commits != 1 {
		t.Errorf("want exactly one commit of offset 7, got %d; events: %v", commits, events)
	}
	if resultAt == -1 {
		t.Errorf("committed offset 7 before its result reached the results topic; events: %v", events)
	}
	if fetchesBeforeCommit != 1 {
		t.Errorf("fetched %d messages before committing offset 7, want 1 (the failed message must be retried, not skipped); events: %v", fetchesBeforeCommit, events)
	}
}

func TestRunStopsOnCancelWithoutCommittingWhileBrokerIsDown(t *testing.T) {
	log := &eventLog{}
	c := &fakeConsumer{log: log, msgs: make(chan *kafka.Message, 1)}
	c.msgs <- &kafka.Message{Offset: 7, Value: []byte(validTask)}
	p := &flakyPublisher{log: log, failures: 1 << 30}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- newTestWorker(c, p).Run(ctx) }()

	waitFor(t, log, "publish-fail:task-status")
	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run returned error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return after cancel")
	}

	for _, e := range log.snapshot() {
		if e == "commit:7" {
			t.Fatalf("committed offset 7 although no publish succeeded; events: %v", log.snapshot())
		}
	}
}
