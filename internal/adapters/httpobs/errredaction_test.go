package httpobs

import (
	"bytes"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"
)

func captureLogs(t *testing.T) *bytes.Buffer {
	t.Helper()
	buf := &bytes.Buffer{}
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(buf, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return buf
}

func TestServerErrorLineNamesRouteNotPath(t *testing.T) {
	logs := captureLogs(t)
	r := chi.NewRouter()
	r.Use(RequestLogger(slog.Default()))
	r.Get("/things/{id}", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusInternalServerError) })
	r.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/things/ID-4711", nil))

	if !strings.Contains(logs.String(), `"route":"/things/{id}"`) || strings.Contains(logs.String(), "ID-4711") {
		t.Fatalf("want the route pattern, not the path: %s", logs.String())
	}
}
