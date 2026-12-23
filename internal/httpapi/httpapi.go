// Package httpapi serves the stock levels, the probes and the metrics.
package httpapi

import (
	"context"
	_ "embed"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"mime"
	"net/http"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/MichalSalek/inventory-service-go/internal/contract"
	"github.com/MichalSalek/inventory-service-go/internal/telemetry"
)

//go:embed openapi.json
var openapi []byte

const (
	maxBody  = 100 << 10
	maxStock = 1_000_000
	probe    = 5 * time.Second
)

// Readiness tells whether the consumer has joined its group.
type Readiness interface{ Ready() bool }

type api struct {
	pool   *pgxpool.Pool
	events Readiness
	log    *slog.Logger
}

func New(pool *pgxpool.Pool, events Readiness, log *slog.Logger) http.Handler {
	a := &api{pool, events, log}
	mux := http.NewServeMux()
	// Metrics are labelled with the route as the other services write it, never with the raw path:
	// one label value per SKU would make them grow without bound.
	route := func(pattern, label string, handle http.HandlerFunc) {
		mux.Handle(pattern, instrument(label, true, handle))
	}
	quiet := func(pattern, label string, handle http.Handler) {
		mux.Handle(pattern, instrument(label, false, handle))
	}

	route("GET /stock/{sku}", "/stock/:sku", a.getStock)
	route("PUT /stock/{sku}", "/stock/:sku", a.putStock)
	quiet("GET /health", "/health", http.HandlerFunc(a.ready))
	quiet("GET /health/live", "/health/live", http.HandlerFunc(a.live))
	quiet("GET /metrics", "/metrics", telemetry.MetricsHandler())
	quiet("GET /docs-json", "/docs-json", http.HandlerFunc(document))
	route("/", "unmatched", func(w http.ResponseWriter, r *http.Request) {
		fail(w, http.StatusNotFound, "Cannot "+r.Method+" "+r.URL.Path)
	})
	return mux
}

type stock struct {
	SKU       string `json:"sku"`
	Available int    `json:"available"`
}

func (a *api) getStock(w http.ResponseWriter, r *http.Request) {
	sku, ok := pathSKU(w, r)
	if !ok {
		return
	}
	level := stock{SKU: sku}
	err := a.pool.QueryRow(r.Context(), `SELECT available FROM stock WHERE sku = $1`, sku).Scan(&level.Available)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		fail(w, http.StatusNotFound, "sku "+sku+" not found")
	case err != nil:
		a.broken(w, r, err)
	default:
		answer(w, http.StatusOK, level)
	}
}

// putStock is an operator action, used by the demo and the load tests to prepare a sale. There is
// no authentication.
func (a *api) putStock(w http.ResponseWriter, r *http.Request) {
	sku, ok := pathSKU(w, r)
	if !ok {
		return
	}
	var body struct {
		Available jsontext.Value `json:"available"`
	}
	if media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type")); err != nil || media != "application/json" {
		fail(w, http.StatusBadRequest, "the body must be application/json")
		return
	}
	if err := json.UnmarshalRead(http.MaxBytesReader(w, r.Body, maxBody), &body, contract.Lenient); err != nil {
		if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
			fail(w, http.StatusRequestEntityTooLarge, "request entity too large")
			return
		}
		fail(w, http.StatusBadRequest, err.Error())
		return
	}
	available, err := contract.WholeNumber(body.Available)
	if err != nil || available < 0 || available > maxStock {
		fail(w, http.StatusBadRequest, "available must be a whole number from 0 to 1000000")
		return
	}
	_, err = a.pool.Exec(r.Context(), `INSERT INTO stock (sku, available) VALUES ($1, $2)
		ON CONFLICT (sku) DO UPDATE SET available = EXCLUDED.available`, sku, available)
	if err != nil {
		a.broken(w, r, err)
		return
	}
	answer(w, http.StatusOK, stock{sku, int(available)})
}

// live says that the process answers. A failing database must not restart every pod.
func (a *api) live(w http.ResponseWriter, _ *http.Request) { answer(w, http.StatusOK, healthy) }

// ready says that the database answers and the consumer has joined its group.
func (a *api) ready(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), probe)
	defer cancel()
	if err := a.pool.Ping(ctx); err != nil {
		fail(w, http.StatusServiceUnavailable, "database unavailable")
		return
	}
	if !a.events.Ready() {
		fail(w, http.StatusServiceUnavailable, "consumer has not joined its group yet")
		return
	}
	answer(w, http.StatusOK, healthy)
}

var healthy = map[string]string{"status": "ok"}

func document(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	_, _ = w.Write(openapi)
}

func (a *api) broken(w http.ResponseWriter, r *http.Request, err error) {
	if r.Context().Err() == nil {
		a.log.Error("request failed", "method", r.Method, "path", r.URL.Path, "error", err)
	}
	fail(w, http.StatusInternalServerError, "Internal server error")
}

func pathSKU(w http.ResponseWriter, r *http.Request) (string, bool) {
	sku := r.PathValue("sku")
	if n := utf8.RuneCountInString(sku); n < 1 || n > 64 || !utf8.ValidString(sku) {
		fail(w, http.StatusBadRequest, "sku must have 1 to 64 characters")
		return "", false
	}
	return sku, true
}

func answer(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	// A path in a 404 may hold bytes that are not text.
	_ = json.MarshalWrite(w, body, jsontext.EscapeForHTML(false), jsontext.AllowInvalidUTF8(true))
}

func fail(w http.ResponseWriter, status int, message string) {
	answer(w, status, struct {
		Message    string `json:"message"`
		Error      string `json:"error,omitempty"`
		StatusCode int    `json:"statusCode"`
	}{message, http.StatusText(status), status})
}
