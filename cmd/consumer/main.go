package main

import (
	"context"
	"errors"
	"log"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/Hemanth-UF-CS/feed-engine/internal/cache"
	"github.com/Hemanth-UF-CS/feed-engine/internal/db"
	"github.com/Hemanth-UF-CS/feed-engine/internal/fanout"
	"github.com/Hemanth-UF-CS/feed-engine/internal/kafka"
	"github.com/Hemanth-UF-CS/feed-engine/internal/models"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	database, err := db.New(ctx)
	if err != nil {
		log.Fatalf("postgres: %v", err)
	}
	defer database.Close()

	redisCache := cache.New()
	if err := redisCache.Ping(ctx); err != nil {
		log.Fatalf("redis: %v", err)
	}

	topicCtx, cancelTopics := context.WithTimeout(ctx, time.Minute)
	if err := kafka.EnsureTopics(topicCtx, models.EventPostCreated, models.EventPostInteraction); err != nil {
		log.Fatalf("kafka: %v", err)
	}
	cancelTopics()

	worker := fanout.NewWorker(database, redisCache)

	var wg sync.WaitGroup

	for _, subscription := range []struct {
		topic, group string
		handle       func(context.Context, []byte) error
	}{
		{models.EventPostCreated, "feed-consumer-posts", worker.HandlePostCreated},
		{models.EventPostInteraction, "feed-consumer-interactions", worker.HandleInteraction},
	} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c := kafka.NewConsumer(subscription.topic, subscription.group)
			defer c.Close()
			log.Println("[consumer] listening on topic:", subscription.topic)
			c.Run(ctx, subscription.topic, func(ctx context.Context, value []byte) error {
				err := subscription.handle(ctx, value)
				if errors.Is(err, fanout.ErrInvalidEvent) {
					log.Printf("[consumer] discard malformed event on %s: %v", subscription.topic, err)
					return nil
				}
				return err
			})
		}()
	}

	log.Println("[consumer] started — waiting for events (Ctrl+C to stop)")
	wg.Wait()
	log.Println("[consumer] shutdown complete")
}
