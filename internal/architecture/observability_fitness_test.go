package architecture

import (
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// Observability standard v2 (ADR-0059): every binary logs through
// telemetry.NewTraceHandler, and every pgxpool is traced by otelpgx.

func unwrappedLogger(src string) bool {
	return strings.Contains(src, "slog.NewJSONHandler(") && !strings.Contains(src, "telemetry.NewTraceHandler(")
}

func untracedPool(src string) bool {
	if strings.Contains(src, "pgxpool.New(") {
		return true
	}
	return strings.Contains(src, "pgxpool.NewWithConfig(") && !strings.Contains(src, "otelpgx.NewTracer(")
}

func TestLoggersCarryTraceContextAndPoolsAreTraced(t *testing.T) {
	// internal/testing builds pools for tests only; it is not a binary.
	for _, root := range []string{"../../cmd", "../../internal/adapters"} {
		if err := filepath.WalkDir(root, checkObservability(t)); err != nil {
			t.Fatal(err)
		}
	}
}

func checkObservability(t *testing.T) fs.WalkDirFunc {
	return func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return err
		}
		b, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if unwrappedLogger(string(b)) {
			t.Errorf("%s: WHAT: slog JSON handler without trace ids. WHY: log lines cannot be joined to traces. FIX: wrap it in telemetry.NewTraceHandler(...)", path)
		}
		if untracedPool(string(b)) {
			t.Errorf("%s: WHAT: pgxpool without a tracer. WHY: queries are invisible in traces. FIX: set cfg.ConnConfig.Tracer = otelpgx.NewTracer() and use pgxpool.NewWithConfig", path)
		}
		return nil
	}
}

func TestObservabilityDetectorsFailOnBadFixtures(t *testing.T) {
	if !unwrappedLogger(`slog.New(slog.NewJSONHandler(os.Stdout, nil))`) {
		t.Error("an unwrapped handler passed")
	}
	if !untracedPool(`pgxpool.NewWithConfig(ctx, cfg)`) || !untracedPool(`pgxpool.New(ctx, url)`) {
		t.Error("an untraced pool passed")
	}
}
