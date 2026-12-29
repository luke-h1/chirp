package app

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/luke-h1/chirp/pkg/redisx"
	"github.com/redis/go-redis/v9"
)

func Main(log *slog.Logger, fn func(ctx context.Context) error) {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	err := fn(ctx)
	stop()

	if err != nil {
		log.Error("exit", "err", err)
		os.Exit(1)
	}
	log.Info("stopped")
}

func Redis(cluster bool, addrs []string, url string) (redis.UniversalClient, error) {
	return redisx.Open(cluster, addrs, url)
}
