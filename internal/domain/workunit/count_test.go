package workunit

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/claudioed/wes-work-planning/internal/domain/shared"
)

func TestNewCountWork(t *testing.T) {
	longest := strings.Repeat("a", MaxCountTaskIdLen)
	cases := []struct {
		name                     string
		taskId, bin, sku, reason string
		wantErr                  bool
	}{
		{"whole bin", "ct-1", "B1", "", "MANUAL", false},
		{"one sku, unknown reason kept", "ct-1", "B1", "SKU-1", "SHORT_PICK", false},
		{"longest task id", longest, "B1", "", "MANUAL", false},
		{"task id too long", longest + "a", "B1", "", "MANUAL", true},
		{"no task id", " ", "B1", "", "MANUAL", true},
		{"no bin", "ct-1", " ", "", "MANUAL", true},
		{"no reason", "ct-1", "B1", "", " ", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := NewCountWork(tc.taskId, tc.bin, tc.sku, tc.reason)
			if tc.wantErr {
				if !errors.Is(err, ErrInvalidCountWork) {
					t.Fatalf("err = %v, want ErrInvalidCountWork", err)
				}
				return
			}
			if err != nil || got != (CountWork{TaskId: tc.taskId, Bin: tc.bin, SKU: tc.sku, Reason: tc.reason}) {
				t.Fatalf("got %+v, %v", got, err)
			}
		})
	}
}

func TestCountWorkRehydratesAndParses(t *testing.T) {
	count := CountWork{TaskId: "ct-1", Bin: "B1", Reason: "MANUAL"}
	path, _ := shared.NewPathId("COUNT")
	snap := Snapshot{ID: "count-ct-1", PathId: path, Reference: "ct-1", WorkKind: WorkKindCount, Count: &count}
	if got, ok := Rehydrate(snap).Count(); !ok || got != count {
		t.Fatalf("rehydrated = %+v, %v", got, ok)
	}
	if k, err := ParseWorkKind("COUNT"); err != nil || k != WorkKindCount || k.IsTransfer() || k.IsPickKind() {
		t.Fatalf("ParseWorkKind = %s, %v", k, err)
	}
}

func TestCountWorkUnit(t *testing.T) {
	count, err := NewCountWork(" ct-1 ", " B1 ", " SKU-1 ", " MANUAL ")
	if err != nil {
		t.Fatal(err)
	}
	if count != (CountWork{TaskId: "ct-1", Bin: "B1", SKU: "SKU-1", Reason: "MANUAL"}) {
		t.Fatalf("not trimmed: %+v", count)
	}
	path, _ := shared.NewPathId("COUNT")
	unit, err := NewWorkUnit(CountWorkUnitId(" ct-1 "), path, shared.NewCPT(time.Unix(0, 0)), count.TaskId, WithCount(count))
	if err != nil {
		t.Fatal(err)
	}
	if unit.Id() != "count-ct-1" || unit.SKU() != "SKU-1" || unit.WorkKind() != WorkKindCount {
		t.Fatalf("unit = %s %s %s", unit.Id(), unit.SKU(), unit.WorkKind())
	}
	if got, ok := unit.Count(); !ok || got != count {
		t.Fatalf("Count() = %+v, %v", got, ok)
	}
	plain, _ := NewWorkUnit("w", path, shared.NewCPT(time.Unix(0, 0)), "r")
	if _, ok := plain.Count(); ok {
		t.Fatal("a plain unit has no count")
	}
}
