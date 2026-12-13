package server

import (
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/RandomCodeSpace/skylite/internal/wire"
)

// Only the pod deciding a terminal frame counts it. Never label a metric
// with a URL, database, principal, SQL text or an error's message.
type metrics struct {
	responses *prometheus.CounterVec
	duration  *prometheus.HistogramVec
	lockWait  prometheus.Histogram
}

// probes is called before serving requests, only with a probe listener.
// Use a private registry so unconnected collectors and process details
// cannot appear on this unauthenticated listener.
func (s *Server) probes() http.Handler {
	buckets := []float64{.0005, .001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2, 5, 10, 20, 30, 60}
	m := &metrics{
		responses: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "skylite_responses_total", Help: "Local terminal responses by operation and protocol outcome, including replays.",
		}, []string{"operation", "code"}),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "skylite_response_duration_seconds", Help: "Time from request headers to the local terminal response.", Buckets: buckets,
		}, []string{"operation"}),
		lockWait: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "skylite_write_lock_wait_seconds", Help: "Time spent acquiring a write lock, including failed attempts.", Buckets: buckets,
		}),
	}
	s.metrics = m
	reg := prometheus.NewRegistry()
	reg.MustRegister(m.responses, m.duration, m.lockWait,
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "skylite_write_lock_waiters", Help: "Requests waiting for a write lock across all databases.",
		}, func() float64 {
			s.chMu.Lock()
			defer s.chMu.Unlock()
			n := 0
			for _, d := range s.dbs {
				if d.chans != nil {
					n += len(d.chans.lock.queue)
				}
			}
			return float64(n)
		}),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "skylite_connection_waiters", Help: "Requests waiting for a SQLite connection.",
		}, func() float64 {
			s.pool.mu.Lock()
			defer s.pool.mu.Unlock()
			return float64(len(s.pool.queue))
		}),
	)
	scrape := promhttp.HandlerFor(reg, promhttp.HandlerOpts{MaxRequestsInFlight: 2, DisableCompression: true})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/metrics" {
			scrape.ServeHTTP(w, r)
			return
		}
		s.readyz(w, r)
	})
}

func (m *metrics) observe(st *stream, arrived time.Time, e *wire.Error) {
	operation := [...]string{
		0: "invalid", wire.KindQuery: "query", wire.KindDescribe: "describe", wire.KindOpen: "open",
		wire.KindChannel: "channel", wire.KindCancel: "cancel", wire.KindClose: "close",
		wire.KindResolve: "resolve", wire.KindStatus: "status", wire.KindPut: "put",
	}[st.kind]
	if st.kind == wire.KindChannel && st.op != wire.OpUnknown {
		operation = [...]string{
			wire.OpBegin: "begin", wire.OpExecute: "execute", wire.OpBatch: "batch",
			wire.OpDescribe: "channel_describe", wire.OpCommit: "commit", wire.OpRollback: "rollback", wire.OpPing: "ping",
		}[st.op]
	}
	code := "done"
	if e != nil {
		code = string(e.Code)
	}
	m.responses.WithLabelValues(operation, code).Inc()
	m.duration.WithLabelValues(operation).Observe(time.Since(arrived).Seconds())
}
