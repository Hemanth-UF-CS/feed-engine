package kafka

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"
)

type testReader struct {
	calls  []string
	cancel context.CancelFunc
}

func (r *testReader) FetchMessage(context.Context) (Message, error) {
	r.calls = append(r.calls, "fetch")
	return Message{Offset: 10, Value: []byte("post")}, nil
}

func (r *testReader) CommitMessages(context.Context, ...Message) error {
	r.calls = append(r.calls, "commit")
	r.cancel()
	return nil
}

func (*testReader) Close() error { return nil }

func TestConsumerRetriesBeforeCommitting(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	reader := &testReader{cancel: cancel}
	consumer := &Consumer{r: reader}
	attempts := 0
	consumer.Run(ctx, "posts", func(_ context.Context, value []byte) error {
		reader.calls = append(reader.calls, "handle")
		if string(value) != "post" {
			t.Fatalf("unexpected message: %q", value)
		}
		attempts++
		if attempts == 1 {
			return errors.New("temporary failure")
		}
		return nil
	})
	if want := []string{"fetch", "handle", "handle", "commit"}; !slices.Equal(reader.calls, want) {
		t.Fatalf("calls = %v, want %v", reader.calls, want)
	}
}

func TestConsumerDoesNotCommitCancelledHandler(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	reader := &testReader{cancel: cancel}
	consumer := &Consumer{r: reader}
	consumer.Run(ctx, "posts", func(ctx context.Context, _ []byte) error {
		cancel()
		return ctx.Err()
	})
	if want := []string{"fetch"}; !slices.Equal(reader.calls, want) {
		t.Fatalf("calls = %v, want %v", reader.calls, want)
	}
}
