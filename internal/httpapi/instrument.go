package httpapi

import (
	"net/http"
	"strconv"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/MichalSalek/inventory-service-go/internal/telemetry"
)

// The status of a request whose client went away before the answer, as nginx logs it.
const clientClosedRequest = 499

type recorder struct {
	http.ResponseWriter
	status int
}

func (r *recorder) WriteHeader(status int) {
	if r.status == 0 {
		r.status = status
	}
	r.ResponseWriter.WriteHeader(status)
}

func (r *recorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }

// instrument measures a route and, when traced, opens a server span that continues the caller's
// trace. The trace id goes back in X-Trace-Id, so a client can look its request up. Probes and
// scrapes are only counted; as spans they would bury the requests that matter.
func instrument(route string, traced bool, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		started := time.Now()
		answer := &recorder{ResponseWriter: w}
		var span trace.Span
		if traced {
			ctx, s := telemetry.Tracer().Start(telemetry.Continue(r.Context(), r.Header.Get("traceparent")), r.Method+" "+route,
				trace.WithSpanKind(trace.SpanKindServer), trace.WithAttributes(
					attribute.String("http.request.method", r.Method),
					attribute.String("http.route", route),
					attribute.String("url.path", r.URL.Path),
				))
			span = s
			if id := s.SpanContext().TraceID(); id.IsValid() {
				w.Header().Set("X-Trace-Id", id.String())
			}
			r = r.WithContext(ctx)
		}
		next.ServeHTTP(answer, r)
		status := answer.status
		if status == 0 {
			status = http.StatusOK
		}
		if r.Context().Err() != nil {
			status = clientClosedRequest
		}
		telemetry.HTTPDuration.WithLabelValues(r.Method, route, strconv.Itoa(status)).Observe(time.Since(started).Seconds())
		if span != nil {
			span.SetAttributes(attribute.Int("http.response.status_code", status))
			if status >= http.StatusInternalServerError {
				span.SetStatus(codes.Error, "")
			}
			span.End()
		}
	})
}
