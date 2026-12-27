package kafka

// The pinned workforce-management spec documents more messages on
// warehouse.workforce.events than this context reads: handleWorkforceEvent
// acts on ShiftPlanCommitted only. The four messages below are
// DELIBERATELY IGNORED here. LabourMoveRecommended is the newest (the
// producer publishes it only when move recommendations are on); the
// attendance pair and PathHeadcountSampled were documented before but
// never named.
//
// The test keeps that a decision rather than an accident: a new or renamed
// message on the channel fails it and forces someone to rule on the new
// message, and every example the producer documents is run through the
// real dispatch path to show the offset may be committed (nil), nothing is
// stored and nothing is dead-lettered.

import (
	"context"
	"log/slog"
	"slices"
	"sort"
	"testing"

	kafkago "github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel/trace"

	"github.com/claudioed/wes-work-planning/internal/adapters/kafka/cloudevents"
	"github.com/claudioed/wes-work-planning/internal/adapters/outbound/memory"
	"github.com/claudioed/wes-work-planning/internal/application/usecases"
	"github.com/claudioed/wes-work-planning/internal/domain/laborview"
)

// deliberatelyIgnoredWorkforceMessages are the pinned spec's message
// names on the workforce channel that this context does not read, each
// with the CloudEvents type it carries.
var deliberatelyIgnoredWorkforceMessages = map[string]string{
	"AssociateShiftStartedIntegration": "com.warehouse.wes.workforce-management.associate.AssociateShiftStarted",
	"AssociateShiftEndedIntegration":   "com.warehouse.wes.workforce-management.associate.AssociateShiftEnded",
	"PathHeadcountSampled":             "com.warehouse.wes.workforce-management.assignment.PathHeadcountSampled",
	"LabourMoveRecommended":            "com.warehouse.wes.workforce-management.moverecommendation.LabourMoveRecommended",
}

// savesCountingLaborViews counts the writes the labor-plan view receives.
type savesCountingLaborViews struct {
	*memory.LaborPlanViewRepo
	saves int
}

func (r *savesCountingLaborViews) Save(ctx context.Context, view laborview.LaborPlanObserved) error {
	r.saves++
	return r.LaborPlanViewRepo.Save(ctx, view)
}

func TestPinnedWorkforceSpec_UnreadMessagesAreDeliberatelyIgnored(t *testing.T) {
	doc := loadPinnedAsyncAPI(t, pinnedWorkforceSpec)
	names, _ := doc.channelMessageNames(t, cloudevents.TopicWorkforceEvents)
	sort.Strings(names)
	want := []string{"ShiftPlanCommitted"}
	for name := range deliberatelyIgnoredWorkforceMessages {
		want = append(want, name)
	}
	sort.Strings(want)
	if !slices.Equal(names, want) {
		t.Fatalf("the pinned spec documents %v on %s, this context reads ShiftPlanCommitted and names the rest as deliberately ignored (%v): rule on the difference",
			names, cloudevents.TopicWorkforceEvents, want)
	}
	for name, wantType := range deliberatelyIgnoredWorkforceMessages {
		msg := doc.message(t, name)
		if len(msg.Examples) == 0 {
			t.Fatalf("pinned spec documents %s without an example", name)
		}
		for _, ex := range msg.Examples {
			t.Run(name+"/"+ex.Name, func(t *testing.T) {
				runIgnoredWorkforceExample(t, ex, wantType)
			})
		}
	}
}

// runIgnoredWorkforceExample serves one producer example through the real
// dispatch (decode, handle, dead-letter on failure): nil, no write to the
// labor-plan view, nothing dead-lettered.
func runIgnoredWorkforceExample(t *testing.T, ex pinnedExample, wantType string) {
	t.Helper()
	if got, _ := ex.Payload["type"].(string); got != wantType {
		t.Fatalf("example type %q, want %q", got, wantType)
	}
	views := &savesCountingLaborViews{LaborPlanViewRepo: memory.NewLaborPlanViewRepo()}
	dlq := &fakeDLQ{}
	consumer := &Consumer{
		observeLabor: usecases.NewObserveLaborPlan(views, memory.NewProcessedEventRepo()),
		catalogue:    testCatalogue(),
		dlqWriters:   map[string]dlqWriter{cloudevents.TopicWorkforceEvents: dlq},
		logger:       slog.New(slog.DiscardHandler),
	}
	ctx := context.Background()
	msg := kafkago.Message{Topic: cloudevents.TopicWorkforceEvents, Value: goldenJSON(t, ex.Payload)}
	if err := consumer.dispatch(ctx, ctx, trace.SpanFromContext(ctx), cloudevents.TopicWorkforceEvents, msg, consumer.handleWorkforceEvent); err != nil {
		t.Fatalf("an ignored workforce message must be committed past, got: %v", err)
	}
	if views.saves != 0 {
		t.Errorf("an ignored workforce message wrote the labor-plan view %d time(s)", views.saves)
	}
	if dlq.count() != 0 {
		t.Errorf("an ignored workforce message was dead-lettered %d time(s)", dlq.count())
	}
}
