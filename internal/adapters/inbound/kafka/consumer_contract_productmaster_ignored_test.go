package kafka

// The pinned product-master spec documents more messages on
// warehouse.product-master.events than this context reads. The two
// readers of that topic (the classification copy and the pack-level copy)
// act on ProductClassified and the three ProductPackLevel* types only; the
// five messages below are DELIBERATELY IGNORED here. ProductShelfLifeDeclared
// is the newest (ProductStackingDeclared was already pinned, unnamed): the producer names inventory-storage and inbound-receiving
// as its consumers, and this context holds no stock and no dates.
//
// The test keeps that a decision rather than an accident: a new or renamed
// message on the channel fails it and forces someone to rule on the new
// message, and every example the producer documents is run through both
// real consumers (Run: decode, apply, commit) to show the offset is
// committed past it, nothing is stored and nothing is dead-lettered.

import (
	"context"
	"slices"
	"sort"
	"testing"
	"time"

	"github.com/claudioed/wes-work-planning/internal/adapters/kafka/cloudevents"
	"github.com/claudioed/wes-work-planning/internal/adapters/outbound/memory"
	"github.com/claudioed/wes-work-planning/internal/adapters/outbound/productclassificationcopy"
	"github.com/claudioed/wes-work-planning/internal/application/usecases"
)

// deliberatelyIgnoredProductMasterMessages are the pinned spec's message
// names on the product-master channel that no consumer here reads, each
// with the CloudEvents type it carries.
var deliberatelyIgnoredProductMasterMessages = map[string]string{
	"ProductRegistered":         "com.warehouse.wms.product-master.product.ProductRegistered",
	"ProductDescriptionChanged": "com.warehouse.wms.product-master.product.ProductDescriptionChanged",
	"ProductDimensionsDeclared": "com.warehouse.wms.product-master.product.ProductDimensionsDeclared",
	"ProductMeasured":           "com.warehouse.wms.product-master.product.ProductMeasured",
	"ProductShelfLifeDeclared":  "com.warehouse.wms.product-master.product.ProductShelfLifeDeclared",
	"ProductStackingDeclared":   "com.warehouse.wms.product-master.product.ProductStackingDeclared",
}

// consumedProductMasterMessages are the channel's messages this context reads.
var consumedProductMasterMessages = []string{
	"ProductClassified", "ProductPackLevelDeclared", "ProductPackLevelRetired", "ProductPackLevelMeasured",
}

func TestPinnedProductMasterSpec_UnreadMessagesAreDeliberatelyIgnored(t *testing.T) {
	doc := loadPinnedAsyncAPI(t, pinnedProductMasterSpec)
	names, _ := doc.channelMessageNames(t, cloudevents.TopicProductMasterEvents)
	sort.Strings(names)

	want := append([]string{}, consumedProductMasterMessages...)
	for name := range deliberatelyIgnoredProductMasterMessages {
		want = append(want, name)
	}
	sort.Strings(want)
	if !slices.Equal(names, want) {
		t.Fatalf("the pinned spec documents %v on %s, this context reads %v and names the rest as deliberately ignored (%v): rule on the difference",
			names, cloudevents.TopicProductMasterEvents, consumedProductMasterMessages, want)
	}

	for name, wantType := range deliberatelyIgnoredProductMasterMessages {
		msg := doc.message(t, name)
		if len(msg.Examples) == 0 {
			t.Fatalf("pinned spec documents %s without an example", name)
		}
		for _, ex := range msg.Examples {
			t.Run(name+"/"+ex.Name, func(t *testing.T) {
				runIgnoredProductMasterExample(t, ex, wantType)
			})
		}
	}
}

// runIgnoredProductMasterExample serves one producer example to both real
// consumers over a fake reader and asserts: committed, nothing stored,
// event id never claimed, nothing dead-lettered.
func runIgnoredProductMasterExample(t *testing.T, ex pinnedExample, wantType string) {
	t.Helper()
	if got, _ := ex.Payload["type"].(string); got != wantType {
		t.Fatalf("example type %q, want %q", got, wantType)
	}
	eventID, _ := ex.Payload["id"].(string)
	sku := goldenSKU(t, ex)

	copies := productclassificationcopy.NewMemoryStore()
	processed := memory.NewProcessedEventRepo()
	classReader := newFakeReader(goldenMsg(t, ex))
	class := newProductClassificationConsumer(classReader, usecases.NewObserveProductClassification(copies, processed), nil)
	packReader, packDLQ := newFakeReader(goldenMsg(t, ex)), &fakeDLQ{}
	pack := newPackLevelConsumer(packReader, packDLQ, cloudevents.TopicProductMasterEvents,
		usecases.NewObservePackLevel(copies, processed), nil)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 2)
	go func() { done <- class.Run(ctx) }()
	go func() { done <- pack.Run(ctx) }()
	for _, r := range []*fakeReader{classReader, packReader} {
		select {
		case <-r.committed:
		case <-time.After(5 * time.Second):
			t.Fatal("an ignored product-master message was not committed past")
		}
	}
	cancel()
	for range 2 {
		if err := <-done; err != nil {
			t.Errorf("consumer Run returned %v", err)
		}
	}

	if len(packDLQ.msgs) != 0 {
		t.Errorf("an ignored product-master message was dead-lettered: %d message(s)", len(packDLQ.msgs))
	}
	view, err := copies.GetClassification(context.Background(), sku)
	if err != nil {
		t.Fatalf("read the copy for %s: %v", sku, err)
	}
	if view.Known || view.Case != nil || copies.Version(sku) != 0 {
		t.Errorf("an ignored product-master message stored something for %s: %+v", sku, view)
	}
	// TryMarkProcessed reports "already seen": false means this probe is the
	// first to claim the id, so no consumer touched it.
	if seen, err := processed.TryMarkProcessed(context.Background(), eventID, time.Now()); err != nil || seen {
		t.Errorf("an ignored product-master message claimed its event id %q (seen=%v err=%v)", eventID, seen, err)
	}
}
