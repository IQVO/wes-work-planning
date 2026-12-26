package http

import (
	"bufio"
	"fmt"
	"io"
	"net"
	nethttp "net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"
)

// The Idempotency-Key parameter of apis/openapi.yaml documents the rule in
// prose (a request-parameter pattern is an oasdiff ERR on four operations):
// "1 to 128 printable ASCII characters (0x21-0x7E, spaces allowed inside, not
// at the ends)". This table pins that the prose is what the service does, on
// the wire: a real net/http server parses the header (it strips the spaces and
// tabs at the ends and refuses control characters itself), then the same
// checks as RequireIdempotencyKey run in the same order (empty -> required,
// not validIdempotencyKey -> invalid).

// documentedKey is the documented rule on the value the handler receives.
var documentedKey = regexp.MustCompile(`^[!-~]([ -~]*[!-~])?$`)

const (
	outcomeValid    = "valid"
	outcomeInvalid  = "idempotency-key-invalid"
	outcomeRequired = "idempotency-key-required"
	outcomeServer   = "server-400" // refused by net/http before any handler
)

func idempotencyProbe() *httptest.Server {
	return httptest.NewServer(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		key := r.Header.Get(IdempotencyKeyHeader)
		switch {
		case key == "":
			fmt.Fprint(w, outcomeRequired)
		case !validIdempotencyKey(key):
			fmt.Fprint(w, outcomeInvalid)
		default:
			fmt.Fprint(w, outcomeValid)
		}
	}))
}

// send writes one request with the header value exactly as given (bytes, no
// client-side validation) and returns the probe's verdict.
func send(t *testing.T, addr, value string) string {
	t.Helper()
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	if _, err := fmt.Fprintf(conn, "POST /probe HTTP/1.1\r\nHost: probe\r\nContent-Length: 0\r\nConnection: close\r\n%s: %s\r\n\r\n", IdempotencyKeyHeader, value); err != nil {
		t.Fatal(err)
	}
	resp, err := nethttp.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatalf("value %q: %v", value, err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode == nethttp.StatusBadRequest && !strings.Contains(string(body), "idempotency-key") {
		return outcomeServer
	}
	return string(body)
}

func TestIdempotencyKeyRule_DocumentedRuleIsWhatTheServiceDoes(t *testing.T) {
	srv := idempotencyProbe()
	defer srv.Close()
	addr := strings.TrimPrefix(srv.URL, "http://")

	r128 := strings.Repeat("k", 128)
	cases := []struct {
		name, value, want string
	}{
		{"uuid", "6f1c9a52-8f6e-4a0b-9d44-2c1b0f7a3e55", outcomeValid},
		{"0x21 !", "!", outcomeValid},
		{"0x7E ~", "~", outcomeValid},
		{"0x20 alone", " ", outcomeRequired},
		{"empty", "", outcomeRequired},
		{"only spaces", "     ", outcomeRequired},
		{"space inside", "a b", outcomeValid},
		{"spaces at the ends are stripped by HTTP", "  a b  ", outcomeValid},
		{"tab inside", "a\tb", outcomeInvalid},
		{"tab alone is an end", "\t", outcomeRequired},
		{"0x1F", "a\x1fb", outcomeServer},
		{"0x7F", "a\x7fb", outcomeServer},
		{"bare CR", "a\rb", outcomeServer},
		{"bare LF", "a\nb", outcomeServer},
		{"0x80", "a\x80b", outcomeInvalid},
		{"U+00A0 (C2 A0)", "a\u00a0b", outcomeInvalid},
		{"U+00A0 alone", "\u00a0", outcomeInvalid},
		{"non-ASCII letter", "chave-é", outcomeInvalid},
		{"128 characters", r128, outcomeValid},
		{"129 characters", r128 + "k", outcomeInvalid},
		{"128 with inner spaces", strings.Repeat("a ", 63) + "ab", outcomeValid},
		{"129 with inner spaces", strings.Repeat("a ", 64) + "ab", outcomeInvalid},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := send(t, addr, c.value); got != c.want {
				t.Fatalf("value %q: got %s, want %s", c.value, got, c.want)
			}
			// The documented rule, applied to what the handler receives (the
			// value without the spaces and tabs HTTP strips at the ends),
			// accepts exactly what the handler accepts.
			if c.want == outcomeServer {
				return
			}
			received := strings.Trim(c.value, " \t")
			documented := len(received) <= 128 && documentedKey.MatchString(received)
			if documented != (c.want == outcomeValid) {
				t.Fatalf("value %q: documented rule says valid=%v, handler says %s", c.value, documented, c.want)
			}
		})
	}
}

// The function itself, for the bytes a bare table does not reach: it accepts
// 0x20-0x7E (a space at an end too: HTTP never delivers one) and nothing else.
func TestValidIdempotencyKey_EveryByte(t *testing.T) {
	for b := 0; b <= 0xFF; b++ {
		key := "a" + string([]byte{byte(b)}) + "b"
		if b >= 0x80 {
			key = "a" + string(rune(b)) + "b" // the UTF-8 form of U+0080..U+00FF
		}
		want := b >= 0x20 && b <= 0x7e
		if got := validIdempotencyKey(key); got != want {
			t.Errorf("byte 0x%02X (%q): got %v, want %v", b, key, got, want)
		}
	}
}
