package app

import (
	"context"
	"errors"
	"io/fs"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/luke-h1/chirp/pkg/authjwt"
	"github.com/luke-h1/chirp/pkg/db"
	"github.com/luke-h1/chirp/pkg/envx"
	"github.com/luke-h1/chirp/pkg/httpx"
	"github.com/luke-h1/chirp/pkg/logx"
	"github.com/luke-h1/chirp/pkg/redisx"
	"github.com/luke-h1/chirp/pkg/snowflake"
	"github.com/luke-h1/chirp/pkg/workerid"
	"github.com/redis/go-redis/v9"
	"golang.org/x/sync/errgroup"
)

type Options struct {
	Name         string
	Schema       string
	Migrations   fs.FS
	Redis        bool
	SnowflakeIDs bool
	// reads X-User-ID set by gw
	TrustIdentity bool
}

type Deps struct {
	Ready    func(httpx.ReadyCheck)
	Log      *slog.Logger
	Pool     *pgxpool.Pool
	ReadPool *pgxpool.Pool
	Redis    redis.UniversalClient
	IDs      *snowflake.Generator
}

type Background func(ctx context.Context) error

type Setup func(ctx context.Context, d Deps, mux *http.ServeMux) ([]Background, error)

func Run(opts Options, setup Setup) {
	log := logx.New(opts.Name, os.Getenv("LOG_LEVEL"))
	migrateOnly := len(os.Args) > 1 && os.Args[1] == "migrate"

	Main(log, func(ctx context.Context) error {
		var e envx.Env
		port := e.String("PORT", "8080")
		drain := e.Duration("SHUTDOWN_TIMEOUT", 20*time.Second)
		migrateOnStart := e.Bool("MIGRATE_ON_START", false)

		var dbURL, dbReadURL, redisURL, redisAddrs string
		redisCluster := false

		if opts.Schema != "" {
			dbURL = e.Required("DATABASE_URL")
			dbReadURL = e.String("DATABASE_READ_URL", dbURL)
		}

		if opts.Redis && !migrateOnly {
			redisCluster = e.Bool("REDIS_CLUSTER", false)
			if redisCluster {
				redisAddrs = e.Required("REDIS_ADDRS")
			} else {
				redisURL = e.Required("REDIS_URL")
			}
		}

		if err := e.Err(); err != nil {
			return err
		}

		var checks []httpx.ReadyCheck

		d := Deps{Log: log, Ready: func(c httpx.ReadyCheck) { checks = append(checks, c) }}

		if opts.Schema != "" {
			pool, err := db.Connect(ctx, log, dbURL)
			if err != nil {
				return err
			}
			defer pool.Close()
			if migrateOnly || migrateOnStart {
				if err := db.Migrate(ctx, log, pool, opts.Schema, opts.Migrations); err != nil {
					return err
				}
			}
			if migrateOnly {
				return nil
			}
			d.Pool = pool
			d.ReadPool = pool
			checks = append(checks, func(ctx context.Context) error {
				return pool.Ping(ctx)
			})
			if dbReadURL != dbURL {
				readPool, err := db.Connect(ctx, log, dbReadURL)
				if err != nil {
					return err
				}
				defer readPool.Close()
				d.ReadPool = readPool
				checks = append(checks, func(ctx context.Context) error {
					return readPool.Ping(ctx)
				})
			}
		}
		var bg []Background

		if opts.Redis {
			rdb, err := Redis(redisCluster, redisx.SplitAddrs(redisAddrs), redisURL)
			if err != nil {
				return err
			}
			defer func() {
				if err := rdb.Close(); err != nil {
					log.Error("redis close failed", "err", err)
				}
			}()
			if err := waitRedis(ctx, log, rdb); err != nil {
				return err
			}
			d.Redis = rdb
			checks = append(checks, func(ctx context.Context) error { return rdb.Ping(ctx).Err() })
		}

		if opts.SnowflakeIDs {
			lease, err := workerid.Acquire(ctx, d.Redis, 30*time.Second)
			if err != nil {
				return err
			}
			defer func() {
				if err := lease.Release(context.WithoutCancel(ctx)); err != nil {
					log.Error("worker id lease release failed", "err", err)
				}
			}()
			log.Info("snowflake worker id leased", "worker_id", lease.ID)
			if d.IDs, err = snowflake.New(lease.ID); err != nil {
				return err
			}
			bg = append(bg, func(ctx context.Context) error {
				if err := lease.Keep(ctx); err != nil {
					return errors.Join(errors.New("stopping: snowflake ids are no longer unique"), err)
				}
				return nil
			})
		}
		mux := http.NewServeMux()
		more, err := setup(ctx, d, mux)
		if err != nil {
			return err
		}

		httpx.Health(mux, checks...)
		mux.Handle("GET /metrics", httpx.MetricsHandler())
		bg = append(bg, more...)
		mws := []httpx.Middleware{httpx.RequestID, httpx.Metrics(opts.Name), httpx.AccessLog(log), httpx.Recover(log)}
		if opts.TrustIdentity {
			mws = append(mws, authjwt.TrustGatewayHeaders)
		}

		srv := httpx.NewServer(":"+port, httpx.Chain(mux, mws...))

		g, gctx := errgroup.WithContext(ctx)
		g.Go(func() error {
			return httpx.Serve(gctx, log, srv, drain)
		})

		for _, fn := range bg {
			g.Go(func() error { return fn(gctx) })
		}

		if err := g.Wait(); err != nil && ctx.Err() == nil {
			return err
		}
		return nil
	})
}

func waitRedis(ctx context.Context, log *slog.Logger, rdb redis.UniversalClient) error {
	backoff := 250 * time.Millisecond
	deadline := time.Now().Add(60 * time.Second)
	for {
		err := rdb.Ping(ctx).Err()
		if err == nil {
			return nil
		}
		if time.Now().After(deadline) {
			return err
		}
		log.WarnContext(ctx, "redis not ready, retrying", "err", err, "backoff", backoff)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, 4*time.Second)
	}
}
