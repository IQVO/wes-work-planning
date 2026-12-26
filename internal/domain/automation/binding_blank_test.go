package automation_test

import (
	"errors"
	"strings"
	"testing"
	"unicode"
	"unicode/utf8"

	"github.com/claudioed/wes-work-planning/internal/domain/automation"
)

// "A binding needs a subsystem id" means: at least one character that is not
// white space (Go's unicode.IsSpace) once the id is trimmed. The OpenAPI
// schema cannot say that portably (ECMA-262, Python re and Go disagree on
// U+0085, U+FEFF and U+001C..U+001F), so the domain is the authority and the
// operation documents the rule: these tables are its pin.

// Every code point alone: refused exactly when it is white space.
func TestNewBinding_EveryCodePointAlone(t *testing.T) {
	for _, r := range codePoints() {
		_, err := automation.NewBinding("ASRS", string(r))
		if blank := unicode.IsSpace(r); blank != errors.Is(err, automation.ErrInvalidBinding) || (!blank && err != nil) {
			t.Fatalf("id %+q (U+%04X): white space=%v, error=%v", string(r), r, blank, err)
		}
	}
}

// Only white space, however long or mixed: refused. One non-white-space
// character anywhere: accepted, and the id is kept as sent (never trimmed).
func TestNewBinding_WhiteSpaceRunsAndPaddedIDs(t *testing.T) {
	const space = "\t\n\v\f\r \u0085\u00a0\u1680\u2000\u200a\u2028\u2029\u202f\u205f\u3000"
	for _, id := range []string{"", " ", space, strings.Repeat(" ", 4096), "\u000b"} {
		if _, err := automation.NewBinding("STATION", id); !errors.Is(err, automation.ErrInvalidBinding) {
			t.Errorf("id %+q: got %v, want ErrInvalidBinding", id, err)
		}
	}
	for _, id := range []string{"A", " A", "A ", space + "A" + space, "\ufeff", "\u200b", "\u001c", "\u0000", "a b", "__main__"} {
		b, err := automation.NewBinding("AMR_FLEET", id)
		if err != nil || b.ID != id {
			t.Errorf("id %+q: got %+v, %v, want it kept as sent", id, b, err)
		}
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
