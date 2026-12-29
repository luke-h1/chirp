package events

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/luke-h1/chirp/pkg/metrics"
	"github.com/luke-h1/chirp/pkg/requestid"
	"github.com/redis/go-redis/v9"
)

const OutboxDDL = `CREATE TABLE %s.outbox (
    id         bigserial PRIMARY KEY,
    stream     text NOT NULL,
    type       text NOT NULL,
    payload    jsonb NOT NULL,
    request_id text NOT NULL DEFAULT '',
    created_at timestamptz NOT NULL DEFAULT now()
)`

func Enqueue(ctx context.Context, tx pgx.Tx, schema, stream, typ string, payload any) error {
	b, err := json.Marshal(payload)
	if err != nil {
		return err
	}

	_, err = tx.Exec(ctx, "INSERT INTO"+pgx.Identifier{schema, "outbox"}.Sanitize()+
		"(stream, type, payload, request_id) VALUES ($1, $2, $3, $4)",
		stream, typ, b, requestid.From(ctx))

	return err
}

type Relay struct {
	Pool     *pgxpool.Pool
	Redis    redis.UniversalClient
	Schema   string
	Log      *slog.Logger
	Interval time.Duration
	Batch    int
	MaxLen   int64
}

func (r *Relay) Run(ctx context.Context) error {
	interval, batch, maxLen := r.Interval, r.Batch, r.MaxLen

	if interval == 0 {
		interval = 100 * time.Millisecond
	}

	if batch == 0 {
		batch = 500
	}

	if maxLen == 0 {
		maxLen = 1_000_000
	}

	table := pgx.Identifier{r.Schema, "outbox"}.Sanitize()

	query := fmt.Sprintf(`DELETE FROM %[1]s WHERE id IN (
		SELECT ID FROM %[1]s ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED
		) RETURNING id, stream, type, payload, request_id`, table)

	t := time.NewTicker(interval)

	defer t.Stop()
	for {
		n, err := r.relayOnce(ctx, query, batch, maxLen)
		if err != nil && ctx.Err() == nil {
			metrics.Outbox.WithLabelValues(r.Schema, "error").Inc()
			r.Log.ErrorContext(ctx, "outbox relay failed", "err", err)
		} else if n > 0 {
			metrics.Outbox.WithLabelValues(r.Schema, "ok").Add(float64(n))
		}

		if n == batch {
			continue
		}

		select {
		case <-ctx.Done():
			return nil

		case <-t.C:
		}
	}
}

func (r *Relay) relayOnce(ctx context.Context, query string, batch int, maxLen int64) (int, error) {
	n := 0
	err := pgx.BeginFunc(ctx, r.Pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, query, batch)
		if err != nil {
			return err
		}
		defer rows.Close()

		type row struct {
			id                     int64
			stream, typ, requestID string
			payload                []byte
		}

		var out []row

		for rows.Next() {
			var x row
			if err := rows.Scan(&x.id, &x.stream, &x.typ, &x.payload, &x.requestID); err != nil {
				return err
			}

			out = append(out, x)
		}

		if err := rows.Err(); err != nil {
			return err
		}

		if len(out) == 0 {
			return nil
		}

		pipe := r.Redis.Pipeline()

		for _, x := range out {
			pipe.XAdd(ctx, &redis.XAddArgs{
				Stream: x.stream,
				MaxLen: maxLen,
				Approx: true,
				Values: map[string]any{
					"type":       x.typ,
					"payload":    x.payload,
					"request_id": x.requestID,
				},
			})
		}

		if _, err := pipe.Exec(ctx); err != nil {
			return fmt.Errorf("xadd: %w", err)
		}
		n = len(out)
		return nil
	})
	return n, err
}
