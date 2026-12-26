package kafka_test

import (
	"context"
	"testing"
	"time"

	"github.com/claudioed/wes-work-planning/internal/adapters/kafka/cloudevents"
	outboundkafka "github.com/claudioed/wes-work-planning/internal/adapters/outbound/kafka"
	"github.com/claudioed/wes-work-planning/internal/domain/shared"
)

func pathBacklogEvent(t *testing.T, buckets []shared.BacklogBucket) shared.PathBacklogObserved {
	t.Helper()
	return shared.NewPathBacklogObserved(shared.PathBacklogObserved{
		SiteId: "site-1", PathId: mustPathId(t, "pick-a"), Version: 7, Window: 30 * time.Minute,
		CompletedUnits: 12, Buckets: buckets,
	}, time.Date(2026, 9, 30, 12, 0, 0, 0, time.UTC))
}

func TestCloudEvents_Golden_PathBacklogObserved(t *testing.T) {
	pub := outboundkafka.NewPublisherWithWriter(&fakeWriter{}, nil, nil, func() string { return "11111111-1111-4111-8111-111111111111" })
	event := pathBacklogEvent(t, []shared.BacklogBucket{
		{CutoffAt: time.Date(2026, 9, 30, 14, 0, 0, 0, time.UTC), PendingUnits: 3, ReleasedUnits: 1},
		{CutoffAt: time.Date(2026, 9, 30, 18, 0, 0, 0, time.UTC), PendingUnits: 5},
	})

	encoded, err := pub.Encode(context.Background(), event)
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	if len(encoded) != 1 {
		t.Fatalf("got %d encoded, want 1", len(encoded))
	}
	tc := goldenCase{
		name: "PathBacklogObserved", event: event, subject: "site-1/pick-a",
		ceType: "com.warehouse.wes.work-planning.workpool.PathBacklogObserved",
	}
	assertGolden(t, encoded[0], tc, cloudevents.StreamEvents, "events_PathBacklogObserved")
	if string(encoded[0].Key) != tc.subject {
		t.Errorf("key = %q, want %q", encoded[0].Key, tc.subject)
	}
}

// The snapshot is an integration fact only: the analytics stream skips it.
func TestAnalyticsPublisher_SkipsPathBacklogObserved(t *testing.T) {
	pub := outboundkafka.NewAnalyticsPublisherWithWriter(&fakeWriter{}, func() string { return "22222222-2222-4222-8222-222222222222" })
	encoded, err := pub.Encode(context.Background(), pathBacklogEvent(t, nil))
	if err != nil || len(encoded) != 0 {
		t.Fatalf("Encode = %d messages, err %v; want none", len(encoded), err)
	}
}
