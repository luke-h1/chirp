package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	Product = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "chirp_product_events_total",
		Help: "Product events by name and result.",
	}, []string{"event", "result"})

	Cache = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "chirp_cache_requests_total",
		Help: "Cache lookups by cache and result.",
	}, []string{"cache", "result"})

	Fanout = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "chirp_fanout_events_total",
		Help: "Fanout events by stream, type, and result.",
	}, []string{"stream", "type", "result"})

	StreamLag = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "chirp_stream_lag",
		Help: "Redis stream consumer group lag in messages.",
	}, []string{"stream", "group"})

	StreamPending = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "chirp_stream_pending",
		Help: "Redis stream consumer group pending messages.",
	}, []string{"stream", "group"})

	Outbox = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "chirp_outbox_relayed_total",
		Help: "Outbox rows relayed to Redis by schema and result.",
	}, []string{"schema", "result"})
)

func Event(event string, err error) {
	result := "ok"
	if err != nil {
		result = "error"
	}
	Product.WithLabelValues(event, result).Inc()
}

func CacheHit(cache string, n int) {
	if n > 0 {
		Cache.WithLabelValues(cache, "hit").Add(float64(n))
	}
}

func CacheMiss(cache string, n int) {
	if n > 0 {
		Cache.WithLabelValues(cache, "miss").Add(float64(n))
	}
}

func CacheError(cache string) {
	Cache.WithLabelValues(cache, "error").Inc()
}
