package db

import (
	"os"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestApplyLikeRollsBackMarkerAndDeduplicates(t *testing.T) {
	dsn := os.Getenv("FEED_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("FEED_TEST_POSTGRES_DSN is not set")
	}
	ctx := t.Context()
	admin, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()

	schema := "test_" + uuid.New().String()
	schema = `"` + schema + `"`
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if _, err := admin.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Errorf("clean up test schema: %v", err)
		}
	}()

	config, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	config.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	d := &DB{pool: pool}
	defer d.Close()

	if err := d.RunMigrations(ctx, "../../migrations/001_init.sql"); err != nil {
		t.Fatal(err)
	}
	author, err := d.CreateUser(ctx, "author")
	if err != nil {
		t.Fatal(err)
	}
	post, err := d.CreatePost(ctx, author.ID, "test")
	if err != nil {
		t.Fatal(err)
	}

	// Deliberately fail the write after its uniqueness check. The marker
	// should roll back with the counter update so a replay can succeed.
	if _, err := pool.Exec(ctx, "UPDATE posts SET likes=2147483647 WHERE id=$1", post.ID); err != nil {
		t.Fatal(err)
	}
	const eventID = "like-event"
	if err := d.ApplyLike(ctx, eventID, post.ID); err == nil {
		t.Fatal("expected counter overflow")
	}
	if done, err := d.IsProcessed(ctx, eventID); err != nil || done {
		t.Fatalf("failed increment left a marker: done=%v err=%v", done, err)
	}

	if _, err := pool.Exec(ctx, "UPDATE posts SET likes=0 WHERE id=$1", post.ID); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := d.ApplyLike(ctx, eventID, post.ID); err != nil {
			t.Fatal(err)
		}
	}
	post, err = d.GetPost(ctx, post.ID)
	if err != nil {
		t.Fatal(err)
	}
	if post.Likes != 1 {
		t.Fatalf("likes after replay = %d, want 1", post.Likes)
	}
}
