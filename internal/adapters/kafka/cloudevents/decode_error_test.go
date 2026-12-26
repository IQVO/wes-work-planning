package cloudevents_test

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/claudioed/wes-work-planning/internal/adapters/kafka/cloudevents"
)

const secret = "jane.doe@example.com"

func envelope(members string) []byte {
	return []byte(`{"specversion":"1.0","id":"1","source":"/s","type":"t.t","datacontenttype":"application/json",` + members + `}`)
}

// Decode failures reach logs, span status and x-dlq-error: none may quote the
// input.
func TestDataAsErrorsNeverQuoteThePayload(t *testing.T) {
	type payload struct {
		Qty int       `json:"qty"`
		At  time.Time `json:"at"`
	}
	for name, data := range map[string]string{
		"wrong type": `{"note":"` + secret + `","qty":"` + secret + `"}`,
		"bad time":   `{"at":"` + secret + `"}`,
		"not object": `["` + secret + `"]`,
	} {
		t.Run(name, func(t *testing.T) {
			e, err := cloudevents.Decode(envelope(`"data":` + data))
			if err != nil {
				t.Fatal(err)
			}
			var dst payload
			err = cloudevents.DataAs(e, &dst)
			if err == nil {
				t.Fatal("want an error")
			}
			if strings.Contains(err.Error(), "jane") {
				t.Fatalf("error quotes the payload: %v", err)
			}
		})
	}
}

func TestDecodeErrorsNeverQuoteTheInput(t *testing.T) {
	for name, value := range map[string][]byte{
		"not json":    []byte(secret),
		"bad time":    envelope(`"time":"` + secret + `"`),
		"bad version": []byte(`{"specversion":"` + secret + `","id":"1","source":"/s","type":"t.t"}`),
	} {
		t.Run(name, func(t *testing.T) {
			_, err := cloudevents.Decode(value)
			if !errors.Is(err, cloudevents.ErrNotCloudEvent) {
				t.Fatalf("error = %v, want ErrNotCloudEvent", err)
			}
			if strings.Contains(err.Error(), "jane") {
				t.Fatalf("error quotes the input: %v", err)
			}
		})
	}
}
