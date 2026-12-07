package kafka

import (
	"context"
	"log"
	"os"
	"time"

	"github.com/segmentio/kafka-go"
)

type Message = kafka.Message

type groupReader interface {
	FetchMessage(context.Context) (Message, error)
	CommitMessages(context.Context, ...Message) error
	Close() error
}

type Consumer struct{ r groupReader }

func NewConsumer(topic, groupID string) *Consumer {
	broker := os.Getenv("KAFKA_BROKER")
	if broker == "" {
		broker = "localhost:9092"
	}
	return &Consumer{r: kafka.NewReader(kafka.ReaderConfig{
		Brokers:     []string{broker},
		Topic:       topic,
		GroupID:     groupID,
		MinBytes:    1,
		MaxBytes:    1 << 20, // 1 MB
		StartOffset: kafka.FirstOffset,
	})}
}

// Run handles one message at a time. A transient handler failure retries the
// same message before fetching again, so later offsets cannot skip it.
func (c *Consumer) Run(ctx context.Context, topic string, handle func(context.Context, []byte) error) {
	for ctx.Err() == nil {
		msg, err := c.r.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() == nil {
				log.Printf("[consumer] fetch topic=%s: %v", topic, err)
				wait(ctx, time.Second)
			}
			continue
		}

		for delay := 100 * time.Millisecond; ; delay = min(2*delay, 5*time.Second) {
			if ctx.Err() != nil {
				return
			}
			if err := handle(ctx, msg.Value); err != nil {
				log.Printf("[consumer] retry topic=%s partition=%d offset=%d: %v", topic, msg.Partition, msg.Offset, err)
				wait(ctx, delay)
				continue
			}
			break
		}

		// The handler completed. If this commit fails, replay is safe, and
		// a later successful commit can cover the already-processed offset.
		if err := c.r.CommitMessages(ctx, msg); err != nil && ctx.Err() == nil {
			log.Printf("[consumer] commit topic=%s partition=%d offset=%d: %v", topic, msg.Partition, msg.Offset, err)
		}
	}
}

func wait(ctx context.Context, delay time.Duration) {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}

func (c *Consumer) Close() error { return c.r.Close() }
