package rabbitmq

import (
	"context"
	"errors"
	"fmt"

	amqp "github.com/wagslane/go-rabbitmq"
)

// ErrDiscard marks an error as non-retryable. When the error returned by next wraps ErrDiscard,
// the message is nacked without requeue, so it is dropped or dead-lettered if the queue is configured for it.
// Middlewares should return it instead of calling Ack or Nack on the delivery, Process settles every message itself.
var ErrDiscard = errors.New("discard message")

// Consumer is the part of *amqp.Consumer that Handler needs.
type Consumer interface {
	// Run blocks until the consumer is closed, or returns an error if it can't start.
	Run(handler amqp.Handler) error
	Close()
}

type Handler struct {
	consumer Consumer
}

func New(consumer Consumer) *Handler {
	return &Handler{
		consumer: consumer,
	}
}

func (h Handler) Process(
	ctx context.Context,
	_ amqp.Delivery,
	next func(ctx context.Context, item amqp.Delivery) error,
) error {
	stop := context.AfterFunc(ctx, h.consumer.Close)
	defer stop()

	err := h.consumer.Run(func(d amqp.Delivery) amqp.Action {
		err := next(ctx, d)

		switch {
		case err == nil:
			return amqp.Ack
		case errors.Is(err, ErrDiscard):
			return amqp.NackDiscard
		default:
			return amqp.NackRequeue
		}
	})
	if err != nil {
		return fmt.Errorf("failed to run consumer: %w", err)
	}

	return nil
}
