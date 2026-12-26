package cloudevents

import (
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"time"

	ce "github.com/cloudevents/sdk-go/v2/event"
)

// Decode failures reach logs, span status and the x-dlq-error header. The SDK,
// encoding/json and time quote the input in their error texts (DataAs quotes
// the WHOLE payload), so the errors built here name only the kind of fault,
// and the field, and never wrap the original.

// DataAs is e.DataAs with an error that does not quote the payload.
func DataAs(e ce.Event, dst any) error {
	err := e.DataAs(dst)
	if err == nil {
		return nil
	}
	// Decode again, into a throwaway value, to learn what was wrong.
	if t := reflect.TypeOf(dst); t != nil && t.Kind() == reflect.Pointer {
		if jsonErr := json.Unmarshal(e.Data(), reflect.New(t.Elem()).Interface()); jsonErr != nil {
			err = jsonErr
		}
	}
	return fmt.Errorf("cloudevents: cannot decode data: %s", describeFault(err))
}

func describeFault(err error) string {
	var typeErr *json.UnmarshalTypeError
	var syntaxErr *json.SyntaxError
	var timeErr *time.ParseError
	var validation ce.ValidationError
	switch {
	case errors.As(err, &typeErr):
		// Value is "string", "number 1e700", ...: keep the kind only.
		kind, _, _ := strings.Cut(typeErr.Value, " ")
		return fmt.Sprintf("field %q cannot hold a JSON %s", typeErr.Field, kind)
	case errors.As(err, &syntaxErr):
		return "invalid JSON"
	case errors.As(err, &timeErr):
		return "invalid timestamp"
	case errors.As(err, &validation):
		attrs := make([]string, 0, len(validation))
		for name := range validation {
			attrs = append(attrs, name)
		}
		slices.Sort(attrs)
		return "invalid attributes: " + strings.Join(attrs, ", ")
	default:
		return "malformed event"
	}
}
