package main

import (
	"context"
	"database/sql"
	"net/http"
	"os"
	"runtime"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdk "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

type telemetry struct {
	db       *sql.DB
	reg      *prometheus.Registry
	accepted *prometheus.HistogramVec
	attempts *prometheus.CounterVec
	timings  *prometheus.HistogramVec
}

func newTelemetry(ctx context.Context, role string, db *sql.DB) (*telemetry, func(), error) {
	t := &telemetry{db: db, reg: prometheus.NewRegistry(), accepted: prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "relay_acceptance_seconds", Help: "Submission response duration."}, []string{"status"}), attempts: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "relay_attempts_total", Help: "Locally observed attempts."}, []string{"outcome"}), timings: prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "relay_delivery_seconds", Help: "Delivery timings in seconds."}, []string{"measurement"})}
	t.reg.MustRegister(t.accepted, t.attempts, t.timings, prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "relay_goroutines", Help: "Current process goroutines including this scrape.",
	}, func() float64 { return float64(runtime.NumGoroutine()) }))
	stop := func() {}
	if os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT") != "" {
		exporter, err := otlptracehttp.New(ctx, otlptracehttp.WithTimeout(time.Second))
		if err != nil {
			return nil, stop, err
		}
		provider := sdk.NewTracerProvider(sdk.WithResource(resource.NewSchemaless(attribute.String("service.name", "relay-"+role))), sdk.WithBatcher(exporter, sdk.WithBatchTimeout(250*time.Millisecond), sdk.WithMaxQueueSize(128), sdk.WithMaxExportBatchSize(32), sdk.WithExportTimeout(time.Second)))
		otel.SetTracerProvider(provider)
		stop = func() {
			ctx, c := context.WithTimeout(context.Background(), time.Second)
			defer c()
			_ = provider.Shutdown(ctx)
		}
	}
	return t, stop, nil
}

func startAcceptance(ctx context.Context) (context.Context, trace.Span) {
	return otel.Tracer("relay").Start(ctx, "accept", trace.WithNewRoot())
}

func traceParent(ctx context.Context) string {
	c := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, c)
	return c["traceparent"]
}

func startAttempt(ctx context.Context, parent string) (context.Context, trace.Span) {
	linked := propagation.TraceContext{}.Extract(ctx, propagation.MapCarrier{"traceparent": parent})
	return otel.Tracer("relay").Start(ctx, "dispatch", trace.WithNewRoot(), trace.WithLinks(trace.LinkFromContext(linked)))
}

type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) WriteHeader(status int) {
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}

func (t *telemetry) acceptance(h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		out := statusWriter{w, 200}
		h(&out, r)
		t.accepted.WithLabelValues(strconv.Itoa(out.status)).Observe(time.Since(start).Seconds())
	}
}

func (t *telemetry) observe(j job, o outcome, start time.Time, persisted bool) {
	t.attempts.WithLabelValues(o.reason).Inc()
	t.timings.WithLabelValues("eligibility").Observe(start.Sub(j.due).Seconds())
	if j.generation == 1 {
		t.timings.WithLabelValues("first_attempt").Observe(start.Sub(j.created).Seconds())
	}
	if persisted && o.state == "acknowledged" {
		t.timings.WithLabelValues("observed_ack_persisted").Observe(time.Since(j.created).Seconds())
	}
}

func (t *telemetry) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), time.Second)
		defer cancel()
		reg := prometheus.NewRegistry()
		work := prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "relay_work", Help: "Retained deliveries by eligibility."}, []string{"class"})
		age := prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "relay_oldest_seconds", Help: "Age since acceptance by class."}, []string{"class"})
		rows, err := t.db.QueryContext(ctx, `SELECT CASE WHEN state='pending' THEN CASE WHEN due<=now() THEN 'ready' ELSE 'scheduled' END ELSE state END AS class,count(*),extract(epoch FROM now()-min(created_at)) FROM deliveries JOIN events ON events.id=event GROUP BY class`)
		if err != nil {
			http.Error(w, "metrics unavailable", 503)
			return
		}
		defer rows.Close()
		for rows.Next() {
			var class string
			var n, seconds float64
			if rows.Scan(&class, &n, &seconds) != nil {
				http.Error(w, "metrics unavailable", 503)
				return
			}
			work.WithLabelValues(class).Set(n)
			age.WithLabelValues(class).Set(seconds)
		}
		if rows.Err() != nil {
			http.Error(w, "metrics unavailable", 503)
			return
		}
		var retained, lag float64
		if t.db.QueryRowContext(ctx, `SELECT coalesce(sum(octet_length(body)),0),
 greatest(0,extract(epoch FROM now()-min(payload_expires)))
 FROM events JOIN payloads ON event=events.id`).Scan(&retained, &lag) != nil {
			http.Error(w, "metrics unavailable", 503)
			return
		}
		reg.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "relay_payload_bytes", Help: "Retained envelope bytes."}, func() float64 { return retained }),
			prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "relay_cleanup_lag_seconds", Help: "Oldest retained payload past expiry."}, func() float64 { return lag }))
		var expired float64
		if t.db.QueryRowContext(ctx, "SELECT count(*) FROM observations WHERE kind='expiry'").Scan(&expired) != nil {
			http.Error(w, "metrics unavailable", 503)
			return
		}
		reg.MustRegister(work, age, prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "relay_expired_leases", Help: "Retained lease expiry facts."}, func() float64 { return expired }), prometheus.NewCounterFunc(prometheus.CounterOpts{Name: "relay_db_pool_waits_total", Help: "Connection pool waits."}, func() float64 { return float64(t.db.Stats().WaitCount) }))
		promhttp.HandlerFor(prometheus.Gatherers{reg, t.reg}, promhttp.HandlerOpts{}).ServeHTTP(w, r)
	})
}
