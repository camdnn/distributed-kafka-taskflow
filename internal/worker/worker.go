// Package worker
package worker

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"kafka-taskflow/internal/queue"
	"kafka-taskflow/internal/retry"
	"kafka-taskflow/internal/task"

	"github.com/segmentio/kafka-go"
)

// Consumer is what the worker needs from a Kafka consumer group: fetch a
// message without advancing the offset, then commit it once handled.
// *queue.Consumer satisfies it.
type Consumer interface {
	Fetch(ctx context.Context) (*kafka.Message, error)
	Commit(ctx context.Context, msg *kafka.Message) error
}

// Publisher sends one message to a topic. *queue.Producer satisfies it.
type Publisher interface {
	Publish(ctx context.Context, topic string, key, value []byte) error
}

// defaultRetryDelay is how long the worker waits before retrying a message
// whose publishes failed.
const defaultRetryDelay = time.Second

type Worker struct {
	consumer    Consumer
	producer    Publisher
	maxAttempts int
	retryDelay  time.Duration
	seen        sync.Map
	log         *slog.Logger
}

// New is a ctor to build a new worker
func New(c Consumer, p Publisher, maxAttempts int, log *slog.Logger) *Worker {
	return &Worker{
		consumer:    c,
		producer:    p,
		maxAttempts: maxAttempts,
		retryDelay:  defaultRetryDelay,
		log:         log,
	}
}

// Run fetches each task, handles it, and commits its offset only once every
// publish for that task has succeeded. If a publish fails, the same message is
// retried after retryDelay rather than skipped: kafka-go commits are
// cumulative, so committing a later message would silently drop this one.
func (w *Worker) Run(ctx context.Context) error {
	for {
		msg, err := w.consumer.Fetch(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			w.log.Error("fetch failed", "err", err)
			continue
		}

		if err := w.handleUntilPublished(ctx, msg); err != nil {
			return nil // ctx cancelled: leave the offset uncommitted for redelivery
		}
		if err := w.consumer.Commit(ctx, msg); err != nil {
			w.log.Error("commit failed", "err", err)
		}
	}
}

// handleUntilPublished retries handle on one message until its publishes all
// succeed, or ctx is cancelled.
func (w *Worker) handleUntilPublished(ctx context.Context, msg *kafka.Message) error {
	for {
		err := w.handle(ctx, msg.Value)
		if err == nil {
			return nil
		}
		w.log.Warn("publish failed, retrying message", "offset", msg.Offset, "err", err)
		select {
		case <-time.After(w.retryDelay):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// handle decodes and validates the task, detects emergencies, and publishes
// the outcome. It returns an error only when a publish fails, so the caller
// can retry; bad data is routed to retries or the dead-letter topic instead.
func (w *Worker) handle(ctx context.Context, value []byte) error {
	t, err := task.FromJSON(value)
	if err != nil {
		w.log.Error("undecodeable task, skipping", "err", err)
		return nil
	}

	// start running processes on the task
	if err := w.publishStatus(ctx, t, task.StatusRunning, ""); err != nil {
		return err
	}

	// decode payload into aircraft struct
	a, err := task.AircraftFromJSON(t.Payload)
	if err != nil {
		return w.deadLetter(ctx, t, a, err.Error())
	}

	// in-memory idempotency key: see the README for its limits
	key := a.Hex + a.ObservedAt.Format("2006-01-02T15:04:05.000000000Z07:00")
	if _, dup := w.seen.Load(key); dup {
		w.log.Info("duplicate, skipping", "hex", a.Hex)
		return nil
	}

	// if airplane data is invalidated handle the error
	if err := a.Validate(); err != nil {
		return w.handleFailure(ctx, t, a, err.Error())
	}

	// if a squawk emergency code detected then create a new alert and publish it
	if a.IsEmergency() {
		if err := w.publish(ctx, queue.TopicAlerts, task.NewAlert(a)); err != nil {
			return err
		}
	}

	// publish the passed aircraft data to result topic
	if err := w.publish(ctx, queue.TopicResults, task.NewResult(a)); err != nil {
		return err
	}
	w.log.Info("processed aircraft", "hex", a.Hex, "flight", a.Flight)
	if err := w.publishStatus(ctx, t, task.StatusCompleted, ""); err != nil {
		return err
	}
	w.seen.Store(key, struct{}{})
	return nil
}

// routes a validation failure to retries or dead-letter
func (w *Worker) handleFailure(ctx context.Context, t *task.Task, a *task.Aircraft, reason string) error {
	if t.Attempts >= w.maxAttempts {
		return w.deadLetter(ctx, t, a, reason)
	}
	retryAt := time.Now().Add(retry.Backoff(t.Attempts))
	t.RetryAt = &retryAt
	if err := w.publish(ctx, queue.TopicRetries, t); err != nil {
		return err
	}
	return w.publishStatus(ctx, t, task.StatusRetrying, reason)
}

// publish a dead letter topic
func (w *Worker) deadLetter(ctx context.Context, t *task.Task, a *task.Aircraft, reason string) error {
	hex := ""
	if a != nil {
		hex = a.Hex
	}

	// create new deadletter and publish
	dl := task.NewDeadLetter(t.ID, hex, reason, t.Attempts)

	if err := w.publish(ctx, queue.TopicDeadLetter, dl); err != nil {
		return err
	}
	return w.publishStatus(ctx, t, task.StatusDeadLettered, reason)
}

// publish sends the event to the given topic. A serialization failure is
// logged and dropped (retrying cannot fix it); a publish failure is returned.
func (w *Worker) publish(ctx context.Context, topic string, event interface{ ToJSON() ([]byte, error) }) error {
	data, err := event.ToJSON()
	if err != nil {
		w.log.Error("serialize event failed", "topic", topic, "err", err)
		return nil
	}

	if err := w.producer.Publish(ctx, topic, nil, data); err != nil {
		return fmt.Errorf("publish to %s: %w", topic, err)
	}
	return nil
}

func (w *Worker) publishStatus(ctx context.Context, t *task.Task, status task.TaskStatus, msg string) error {
	ev := task.NewStatusEvent(t, status, msg)
	return w.publish(ctx, queue.TopicStatus, ev)
}
