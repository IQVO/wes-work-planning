package workunit_test

import (
	"errors"
	"testing"
	"unicode"
	"unicode/utf8"

	"github.com/claudioed/wes-work-planning/internal/domain/workunit"
)

// loose_bin and pick_task_id are trimmed and required (400
// invalid-case-break when blank). The OpenAPI schema cannot state "not blank
// after trimming" portably, so the domain is the authority and the operation
// documents the rule; this table pins it for every code point.
var caseBreakText = map[string]func(value string) (workunit.CaseBreak, error){
	"looseBin": func(v string) (workunit.CaseBreak, error) {
		return workunit.NewCaseBreak("LPN-1", "sku-1", v, "task-1")
	},
	"pickTaskId": func(v string) (workunit.CaseBreak, error) {
		return workunit.NewCaseBreak("LPN-1", "sku-1", "LOOSE-A1", v)
	},
}

func TestNewCaseBreak_EveryCodePointAlone(t *testing.T) {
	for field, build := range caseBreakText {
		for _, r := range codePoints() {
			_, err := build(string(r))
			blank := unicode.IsSpace(r)
			if blank != errors.Is(err, workunit.ErrInvalidCaseBreak) || (!blank && err != nil) {
				t.Fatalf("%s %+q (U+%04X): white space=%v, error=%v", field, string(r), r, blank, err)
			}
		}
	}
}

func TestNewCaseBreak_PaddedTextIsTrimmedNotRefused(t *testing.T) {
	brk, err := workunit.NewCaseBreak("LPN-1", "sku-1", " \u00a0LOOSE-A1\u3000", "\ufeff")
	if err != nil {
		t.Fatalf("got %v, want a break with trimmed text", err)
	}
	if brk.LooseBin != "LOOSE-A1" || brk.PickTaskId != "\ufeff" {
		t.Fatalf("got %+v, want looseBin trimmed and a BOM (not white space) kept", brk)
	}
}

// codePoints is the whole Basic Multilingual Plane (every white-space
// character lives there) plus the edges of the astral planes; the full range
// adds a million cases and minutes under -race without adding a white space.
func codePoints() []rune {
	points := make([]rune, 0, 0x10010)
	for r := rune(0); r <= 0xFFFF; r++ {
		if utf8.ValidRune(r) {
			points = append(points, r)
		}
	}
	return append(points, 0x10000, 0x1F600, 0x1FFFF, 0xE0001, 0x10FFFF)
}
