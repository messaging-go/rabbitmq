package rabbitmq_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"
	amqp "github.com/wagslane/go-rabbitmq"

	rabbitmq "github.com/messaging-go/rabbitmq"
)

var _ rabbitmq.Consumer = (*amqp.Consumer)(nil)

var errTest = errors.New("test error")

// fakeConsumer passes its deliveries to the handler, then blocks until closed like the real consumer.
type fakeConsumer struct {
	startErr   error
	deliveries []amqp.Delivery
	actions    []amqp.Action
	closed     chan struct{}
	closeCalls int
}

func newFakeConsumer(bodies ...string) *fakeConsumer {
	consumer := &fakeConsumer{closed: make(chan struct{})}

	for _, body := range bodies {
		var delivery amqp.Delivery

		delivery.Body = []byte(body)
		consumer.deliveries = append(consumer.deliveries, delivery)
	}

	return consumer
}

func (c *fakeConsumer) Run(handler amqp.Handler) error {
	if c.startErr != nil {
		return c.startErr
	}

	for _, delivery := range c.deliveries {
		c.actions = append(c.actions, handler(delivery))
	}

	<-c.closed

	return nil
}

func (c *fakeConsumer) Close() {
	c.closeCalls++
	close(c.closed)
}

func TestHandler_Process(t *testing.T) {
	t.Parallel()

	t.Run("settles each message based on the error from next", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			results := map[string]error{
				"success":         nil,
				"retryable":       errTest,
				"discard":         rabbitmq.ErrDiscard,
				"wrapped discard": fmt.Errorf("%w: %w", rabbitmq.ErrDiscard, errTest),
			}
			consumer := newFakeConsumer("success", "retryable", "discard", "wrapped discard")

			go func() {
				assert.NoError(t, rabbitmq.New(consumer).Process(ctx, amqp.Delivery{},
					func(_ context.Context, item amqp.Delivery) error {
						return results[string(item.Body)]
					},
				))
			}()

			synctest.Wait()
			assert.Equal(t, []amqp.Action{
				amqp.Ack,
				amqp.NackRequeue,
				amqp.NackDiscard,
				amqp.NackDiscard,
			}, consumer.actions)
		})
	})

	t.Run("keeps running until the context is cancelled", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			consumer := newFakeConsumer()
			returned := false

			go func() {
				assert.NoError(t, rabbitmq.New(consumer).Process(ctx, amqp.Delivery{}, nil))

				returned = true
			}()

			synctest.Wait()
			assert.False(t, returned, "Process returned before the context was cancelled")
			assert.Zero(t, consumer.closeCalls)

			cancel()
			synctest.Wait()
			assert.True(t, returned, "Process did not return after the context was cancelled")
			assert.Equal(t, 1, consumer.closeCalls)
		})
	})

	t.Run("returns the startup error and leaves the consumer open", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			consumer := newFakeConsumer()
			consumer.startErr = errTest

			err := rabbitmq.New(consumer).Process(ctx, amqp.Delivery{}, nil)

			cancel()
			synctest.Wait()
			assert.Zero(t, consumer.closeCalls)
			assert.ErrorIs(t, err, errTest)
		})
	})
}
