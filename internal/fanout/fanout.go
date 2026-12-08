package fanout

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"

	"github.com/Hemanth-UF-CS/feed-engine/internal/models"
)

// ErrInvalidEvent identifies malformed payloads that cannot succeed on retry.
var ErrInvalidEvent = errors.New("invalid event")

type eventStore interface {
	IsProcessed(context.Context, string) (bool, error)
	MarkProcessed(context.Context, string) error
	GetFollowers(context.Context, int) ([]int, error)
	ApplyLike(context.Context, string, int) error
}

type feedCache interface {
	AddToFeed(context.Context, int, int, float64) error
}

// Worker processes Kafka messages and fans post events out to follower feeds.
type Worker struct {
	db    eventStore
	cache feedCache
}

func NewWorker(d eventStore, c feedCache) *Worker {
	return &Worker{db: d, cache: c}
}

func (w *Worker) HandlePostCreated(ctx context.Context, raw []byte) error {
	var ev models.PostCreatedEvent
	if err := json.Unmarshal(raw, &ev); err != nil {
		return fmt.Errorf("%w: decode post.created: %s", ErrInvalidEvent, err)
	}
	if ev.EventID == "" || ev.UserID <= 0 || ev.PostID <= 0 || ev.Timestamp.IsZero() {
		return fmt.Errorf("%w: post.created requires event ID, user ID, post ID, and timestamp", ErrInvalidEvent)
	}

	done, err := w.db.IsProcessed(ctx, ev.EventID)
	if err != nil {
		return fmt.Errorf("check processed event: %w", err)
	}
	if done {
		return nil
	}

	followers, err := w.db.GetFollowers(ctx, ev.UserID)
	if err != nil {
		return fmt.Errorf("get followers for user %d: %w", ev.UserID, err)
	}

	score := float64(ev.Timestamp.Unix())
	for _, followerID := range followers {
		// Redis ZADD sets the score for a unique post member, so replaying
		// the successful writes from a partial fan-out is safe.
		if err := w.cache.AddToFeed(ctx, followerID, ev.PostID, score); err != nil {
			return fmt.Errorf("add to feed user=%d post=%d: %w", followerID, ev.PostID, err)
		}
	}
	if err := w.db.MarkProcessed(ctx, ev.EventID); err != nil {
		return fmt.Errorf("mark processed: %w", err)
	}

	log.Printf("[fanout] post=%d user=%d fanned-out to %d followers", ev.PostID, ev.UserID, len(followers))
	return nil
}

func (w *Worker) HandleInteraction(ctx context.Context, raw []byte) error {
	var ev models.InteractionEvent
	if err := json.Unmarshal(raw, &ev); err != nil {
		return fmt.Errorf("%w: decode post.interaction: %s", ErrInvalidEvent, err)
	}
	if ev.EventID == "" || ev.PostID <= 0 {
		return fmt.Errorf("%w: post.interaction requires event ID and post ID", ErrInvalidEvent)
	}
	if ev.Action != "like" {
		return nil // This service does not apply comments to the feed.
	}
	if err := w.db.ApplyLike(ctx, ev.EventID, ev.PostID); err != nil {
		return fmt.Errorf("apply like post=%d: %w", ev.PostID, err)
	}
	return nil
}
