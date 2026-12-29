package db

import (
	"context"
	"fmt"
	"io/fs"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
)

func Connect(ctx context.Context, log *slog.Logger, url string) (*pgxpool.Pool, error) {
	return connect(ctx, log, url)
}

func connect(ctx context.Context, log *slog.Logger, url string) (*pgxpool.Pool, error) {
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		return nil, fmt.Errorf("db: parse config: %w", err)
	}
	backoff := 250 * time.Millisecond
	deadline := time.Now().Add(30 * time.Second)

	for {
		err = pool.Ping(ctx)
		if err == nil {
			return pool, nil
		}

		if time.Now().After(deadline) {
			pool.Close()
			return nil, fmt.Errorf("db: ping: %w", err)
		}
		log.WarnContext(ctx, "postgres not ready, retrying", "err", err, "backoff", backoff)
		select {
		case <-ctx.Done():
			pool.Close()
			return nil, ctx.Err()
		case <-time.After(backoff):

		}
		backoff = min(backoff*2, 4*time.Second)
	}
}

func Migrate(ctx context.Context, log *slog.Logger, pool *pgxpool.Pool, schema string, fsys fs.FS) error {
	if _, err := pool.Exec(ctx, "CREATE SCHEMA IF NOT EXISTS "+pgx.Identifier{schema}.Sanitize()); err != nil {
		return fmt.Errorf("db: create schema: %w", err)
	}
	sqlDB := stdlib.OpenDBFromPool(pool)
	defer sqlDB.Close() //nolint:errcheck // closing the wrapper does not close the pool

	p, err := goose.NewProvider(goose.DialectPostgres, sqlDB, fsys,
		goose.WithTableName(schema+".goose_db_version"),
		goose.WithDisableGlobalRegistry(true),
	)
	if err != nil {
		return fmt.Errorf("db: goose: %w", err)
	}
	results, err := p.Up(ctx)
	if err != nil {
		return fmt.Errorf("db: migrate: %w", err)
	}
	for _, r := range results {
		log.InfoContext(ctx, "migration applied", "schema", schema, "version", r.Source.Version, "duration_ms", r.Duration.Milliseconds())
	}
	return nil
}
