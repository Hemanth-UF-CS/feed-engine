package fanout

import (
	"context"
	"errors"
	"slices"
	"testing"
)

type testStore struct {
	done bool
}

func (s *testStore) IsProcessed(context.Context, string) (bool, error) { return s.done, nil }
func (s *testStore) GetFollowers(context.Context, int) ([]int, error)  { return []int{1, 2, 3}, nil }
func (s *testStore) MarkProcessed(context.Context, string) error {
	s.done = true
	return nil
}
func (s *testStore) ApplyLike(context.Context, string, int) error { return nil }

type testCache struct {
	attempts []int
	fail     bool
}

func (c *testCache) AddToFeed(_ context.Context, userID, _ int, _ float64) error {
	c.attempts = append(c.attempts, userID)
	if userID == 2 && c.fail {
		return errors.New("Redis unavailable")
	}
	return nil
}

func TestFanoutReplayAfterPartialWrite(t *testing.T) {
	store := &testStore{}
	cache := &testCache{fail: true}
	worker := NewWorker(store, cache)
	msg := []byte(`{"event_id":"event-1","user_id":42,"post_id":7,"timestamp":"2026-01-01T00:00:00Z"}`)

	if err := worker.HandlePostCreated(t.Context(), msg); err == nil || store.done {
		t.Fatalf("partial fan-out must remain retryable: err=%v done=%v", err, store.done)
	}
	cache.fail = false
	if err := worker.HandlePostCreated(t.Context(), msg); err != nil || !store.done {
		t.Fatalf("retry should complete fan-out: err=%v done=%v", err, store.done)
	}
	if err := worker.HandlePostCreated(t.Context(), msg); err != nil {
		t.Fatal(err)
	}
	if want := []int{1, 2, 1, 2, 3}; !slices.Equal(cache.attempts, want) {
		t.Fatalf("write attempts = %v, want %v", cache.attempts, want)
	}
}

func TestMalformedEventIsPermanent(t *testing.T) {
	worker := NewWorker(nil, nil)
	if err := worker.HandlePostCreated(t.Context(), []byte(`{}`)); !errors.Is(err, ErrInvalidEvent) {
		t.Fatalf("missing fields should be permanent, got %v", err)
	}
	if err := worker.HandleInteraction(t.Context(), []byte(`{`)); !errors.Is(err, ErrInvalidEvent) {
		t.Fatalf("invalid JSON should be permanent, got %v", err)
	}
}
