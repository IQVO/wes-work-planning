package kafka_test

import (
	"context"
	"testing"
	"time"

	outboundkafka "github.com/claudioed/wes-work-planning/internal/adapters/outbound/kafka"
	"github.com/claudioed/wes-work-planning/internal/adapters/outbound/memory"
	"github.com/claudioed/wes-work-planning/internal/domain/shared"
	"github.com/claudioed/wes-work-planning/internal/domain/workunit"
)

// ADR-0063: a released COUNT unit's WorkReleased carries ONE nested `count`
// object and no expected quantity.

func encodeCountRelease(t *testing.T, sku string) []byte {
	t.Helper()
	count, err := workunit.NewCountWork("ct-1", "WH1-STOR-AMB-A01-01-01-A", sku, "MANUAL")
	if err != nil {
		t.Fatal(err)
	}
	pathId, _ := shared.NewPathId("COUNT")
	unit, err := workunit.NewWorkUnit("count-ct-1", pathId, shared.NewCPT(time.Date(2026, 8, 22, 22, 0, 0, 0, time.UTC)), "ct-1",
		workunit.WithSiteId("WH1"), workunit.WithCount(count))
	if err != nil {
		t.Fatal(err)
	}
	released := time.Date(2026, 8, 21, 22, 0, 0, 0, time.UTC)
	if err := unit.Release(released); err != nil {
		t.Fatal(err)
	}
	workUnits := memory.NewWorkUnitRepo()
	if err := workUnits.Save(context.Background(), unit); err != nil {
		t.Fatal(err)
	}
	pub := outboundkafka.NewPublisherWithWriter(&fakeWriter{}, workUnits, nil, func() string { return "11111111-1111-4111-8111-111111111111" })
	encoded, err := pub.Encode(context.Background(), shared.NewWorkReleased("count-ct-1", pathId, released))
	if err != nil || len(encoded) != 1 {
		t.Fatalf("Encode: %d, %v", len(encoded), err)
	}
	return encoded[0].Value
}

func TestCloudEvents_Golden_WorkReleased_Count(t *testing.T) {
	assertReplenishGolden(t, encodeCountRelease(t, ""), "ce_events_WorkReleasedCount.golden.json")
}

func TestCloudEvents_Golden_WorkReleased_CountOneSKU(t *testing.T) {
	assertReplenishGolden(t, encodeCountRelease(t, "SKU-1"), "ce_events_WorkReleasedCountSKU.golden.json")
}
