package usecases_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/wes-work-planning/internal/adapters/kafka/cloudevents"
	"github.com/claudioed/wes-work-planning/internal/adapters/outbound/kafka"
	"github.com/claudioed/wes-work-planning/internal/adapters/outbound/memory"
	"github.com/claudioed/wes-work-planning/internal/application/ports"
	"github.com/claudioed/wes-work-planning/internal/application/usecases"
	"github.com/claudioed/wes-work-planning/internal/domain/release"
	"github.com/claudioed/wes-work-planning/internal/domain/shared"
	"github.com/claudioed/wes-work-planning/internal/domain/workunit"
)

// The CloudEvents types apis/asyncapi.yaml documents for the three work-unit facts.
const (
	ceWorkUnitCreated   = "com.warehouse.wes.work-planning.workunit.WorkUnitCreated"
	ceWorkReleased      = "com.warehouse.wes.work-planning.workunit.WorkReleased"
	ceWorkUnitCompleted = "com.warehouse.wes.work-planning.workunit.WorkUnitCompleted"
)

var modelPaths = []string{"pick-a", "pack-b"}

// modelSeen is one CloudEvent as a consumer reads it off the topic.
type modelSeen struct{ typ, subject string }

// modelTeePublisher records every domain event a use case publishes and what the Kafka
// publisher turns it into on the wire (CloudEvents 1.0, decoded back).
type modelTeePublisher struct {
	enc    *kafka.Publisher
	wire   []modelSeen
	encErr error
}

func (p *modelTeePublisher) Publish(ctx context.Context, events ...shared.DomainEvent) error {
	msgs, err := p.enc.Encode(ctx, events...)
	if err != nil {
		p.encErr = err
		return nil
	}
	for _, m := range msgs {
		e, err := cloudevents.Decode(m.Value)
		if err != nil {
			p.encErr = err
			return nil
		}
		p.wire = append(p.wire, modelSeen{typ: e.Type(), subject: e.Subject()})
	}
	return nil
}

// modelStepClock advances one minute per reading, so every timestamp is distinct.
type modelStepClock struct{ now time.Time }

func (c *modelStepClock) Now() time.Time {
	c.now = c.now.Add(time.Minute)
	return c.now
}

// modelEntry / modelPool are the model of a path's pool: the entries in enqueue order with
// the lifecycle state of their unit (the pool and the unit agree in this model: the use
// cases keep them in step).
type modelEntry struct {
	id    string
	cpt   int
	state workunit.State
}

type modelPool struct {
	mode    release.FeedMode
	limit   int
	entries []modelEntry
}

func (p *modelPool) count(s workunit.State) int {
	n := 0
	for _, e := range p.entries {
		if e.state == s {
			n++
		}
	}
	return n
}

// serviceModel drives EnqueueWorkUnit / ReleaseNextWork / ApplyTaskCompleted / ConfigurePool
// over the in-memory adapters and predicts results, stored state and the CloudEvents on the
// wire with maps and counters.
type serviceModel struct {
	ctx       context.Context
	pools     *memory.WorkPoolRepo
	units     *memory.WorkUnitRepo
	pub       *modelTeePublisher
	enqueue   *usecases.EnqueueWorkUnit
	release   *usecases.ReleaseNextWork
	completed *usecases.ApplyTaskCompleted
	configure *usecases.ConfigurePool

	model     map[string]*modelPool
	unitPath  map[string]string
	processed map[string]bool
	events    []string
	wire      []modelSeen
	nextEvent int
	reached   map[string]int
}

func newServiceModel() *serviceModel {
	pools, units := memory.NewWorkPoolRepo(), memory.NewWorkUnitRepo()
	n := 0
	pub := &modelTeePublisher{enc: kafka.NewPublisherWithWriter(nil, units, nil, func() string { n++; return fmt.Sprintf("ce-%d", n) })}
	clock := &modelStepClock{now: time.Date(2026, 10, 8, 8, 0, 0, 0, time.UTC)}
	processed := memory.NewProcessedEventRepo()
	return &serviceModel{
		ctx: context.Background(), pools: pools, units: units, pub: pub,
		enqueue:   usecases.NewEnqueueWorkUnit(units, pools, pub, clock),
		release:   usecases.NewReleaseNextWork(pools, units, pub, clock),
		completed: usecases.NewApplyTaskCompleted(usecases.NewRecordCompletion(units, pools, pub, clock), processed),
		configure: usecases.NewConfigurePool(pools),
		model:     map[string]*modelPool{}, unitPath: map[string]string{}, processed: map[string]bool{}, reached: map[string]int{},
	}
}

func modelPathId(t *rapid.T, p string) shared.PathId {
	pid, err := shared.NewPathId(p)
	if err != nil {
		t.Fatal(err)
	}
	return pid
}

// expect compares a use case's error with the model's prediction (errors.Is).
func expect(t *rapid.T, op string, got, want error) {
	switch {
	case want != nil && !errors.Is(got, want):
		t.Fatalf("%s: got %v, model says %v", op, got, want)
	case want == nil && got != nil:
		t.Fatalf("%s: unexpected error %v", op, got)
	}
}

func (h *serviceModel) poolOf(path string) *modelPool {
	if p, ok := h.model[path]; ok {
		return p
	}
	p := &modelPool{mode: release.ReleaseFed, limit: 1000}
	h.model[path] = p
	return p
}

func (h *serviceModel) doEnqueue(t *rapid.T) {
	path := rapid.SampledFrom(modelPaths).Draw(t, "path")
	id := fmt.Sprintf("%s-w%d", path, rapid.IntRange(0, 4).Draw(t, "n"))
	cpt := rapid.IntRange(0, 3).Draw(t, "cpt")
	ref := rapid.SampledFrom([]string{"order-1", "order-1", "order-1", ""}).Draw(t, "ref")
	line := rapid.SampledFrom([]int{0, 1, 2, 0, -1}).Draw(t, "line")
	var want error
	p := h.model[path]
	switch {
	case ref == "":
		want = workunit.ErrEmptyReference
	case line < 0:
		want = workunit.ErrInvalidLineNo
	case p != nil && slices.ContainsFunc(p.entries, func(e modelEntry) bool { return e.id == id }):
		want = release.ErrDuplicateEntry
	}
	unit, err := h.enqueue.Execute(h.ctx, usecases.EnqueueWorkUnitRequest{
		WorkUnitId: id, PathId: modelPathId(t, path), CPT: shared.NewCPT(time.Date(2026, 10, 9, cpt, 0, 0, 0, time.UTC)), Reference: ref, LineNo: line,
	})
	expect(t, "enqueue "+id, err, want)
	if want != nil {
		h.reached["enqueueRefused"]++
		return
	}
	if unit.Id() != id || unit.State() != workunit.Pending || unit.LineNo() != line {
		t.Fatalf("enqueued %s: got %s %v line %d", id, unit.Id(), unit.State(), unit.LineNo())
	}
	pool := h.poolOf(path)
	pool.entries = append(pool.entries, modelEntry{id: id, cpt: cpt, state: workunit.Pending})
	h.unitPath[id] = path
	h.events = append(h.events, "WorkUnitCreated")
	h.wire = append(h.wire, modelSeen{ceWorkUnitCreated, id})
}

// nextPending is the earliest-CPT pending entry, the first enqueued among equals.
func (p *modelPool) nextPending() int {
	best := -1
	for i, e := range p.entries {
		if e.state == workunit.Pending && (best == -1 || e.cpt < p.entries[best].cpt) {
			best = i
		}
	}
	return best
}

func (h *serviceModel) doRelease(t *rapid.T) {
	path := rapid.SampledFrom(modelPaths).Draw(t, "path")
	p := h.model[path]
	var want error
	next := -1
	if p == nil {
		want = ports.ErrNotFound
	} else {
		next = p.nextPending()
		if next == -1 {
			want = release.ErrEmptyPool
		} else if p.mode == release.ReleaseFed && p.count(workunit.Released) >= p.limit {
			want = release.ErrWIPLimitReached
		}
	}
	unit, err := h.release.Execute(h.ctx, usecases.ReleaseNextWorkRequest{PathId: modelPathId(t, path)})
	expect(t, "release "+path, err, want)
	if want != nil {
		h.reached[fmt.Sprintf("release:%v", want)]++
		return
	}
	e := &p.entries[next]
	if unit.Id() != e.id || unit.State() != workunit.Released {
		t.Fatalf("release %s handed out %s (%v), model %s", path, unit.Id(), unit.State(), e.id)
	}
	e.state = workunit.Released
	h.events = append(h.events, "WorkReleased")
	h.wire = append(h.wire, modelSeen{ceWorkReleased, e.id})
}

func (h *serviceModel) entry(id string) *modelEntry {
	path, ok := h.unitPath[id]
	if !ok {
		return nil
	}
	p := h.model[path]
	i := slices.IndexFunc(p.entries, func(e modelEntry) bool { return e.id == id })
	return &p.entries[i]
}

// doComplete applies a fulfillment TaskCompleted: a fresh event id or a replay of a used one,
// for a known unit in any state or an id this context never planned.
func (h *serviceModel) doComplete(t *rapid.T) {
	eventId := fmt.Sprintf("tc-%d", h.nextEvent)
	if h.nextEvent > 0 && rapid.IntRange(0, 3).Draw(t, "replay") == 0 {
		eventId = fmt.Sprintf("tc-%d", rapid.IntRange(0, h.nextEvent-1).Draw(t, "old"))
	} else {
		h.nextEvent++
	}
	ids := []string{"never-planned"}
	for id := range h.unitPath {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	id := rapid.SampledFrom(ids).Draw(t, "unit")
	e := h.entry(id)
	var wantOutcome usecases.TaskCompletedOutcome
	var want error
	switch {
	case h.processed[eventId]:
		wantOutcome = usecases.TaskCompletedAlreadyProcessed
	case e == nil:
		wantOutcome = usecases.TaskCompletedUnknownWorkUnit
	case e.state == workunit.Completed:
		wantOutcome = usecases.TaskCompletedAlreadyCompleted
	case e.state == workunit.Pending:
		want = workunit.ErrNotReleased
	}
	outcome, err := h.completed.Execute(h.ctx, usecases.ApplyTaskCompletedRequest{EventId: eventId, WorkUnitId: id, OccurredAt: time.Now()})
	expect(t, "complete "+id+" via "+eventId, err, want)
	h.reached[fmt.Sprintf("complete:%d:%v", wantOutcome, want)]++
	if want != nil {
		return // refused: the processed-event mark is rolled back, nothing else changes
	}
	if outcome != wantOutcome {
		t.Fatalf("complete %s via %s: outcome %d, model %d", id, eventId, outcome, wantOutcome)
	}
	if wantOutcome == usecases.TaskCompletedApplied {
		e.state = workunit.Completed
		h.events = append(h.events, "WorkUnitCompleted")
		h.wire = append(h.wire, modelSeen{ceWorkUnitCompleted, id})
	}
	h.processed[eventId] = true
}

func (h *serviceModel) doConfigure(t *rapid.T) {
	path := rapid.SampledFrom(modelPaths).Draw(t, "path")
	mode := rapid.SampledFrom([]release.FeedMode{release.ReleaseFed, release.ReleaseFed, release.FlowFed, release.FeedMode(9)}).Draw(t, "mode")
	limit := rapid.SampledFrom([]int{0, 1, 1, 2, 3}).Draw(t, "limit")
	var want error
	switch {
	case mode != release.ReleaseFed && mode != release.FlowFed:
		want = release.ErrUnknownFeedMode
	case limit <= 0:
		want = release.ErrInvalidWIPLimit
	}
	pool, err := h.configure.Execute(h.ctx, usecases.ConfigurePoolRequest{PathId: modelPathId(t, path), Mode: mode, WIPLimit: limit})
	expect(t, "configure "+path, err, want)
	if want != nil {
		return
	}
	p := h.poolOf(path)
	p.mode, p.limit = mode, limit
	if pool.Mode() != mode || pool.WIPLimit() != limit {
		t.Fatalf("configure %s returned %v/%d", path, pool.Mode(), pool.WIPLimit())
	}
}

// check compares every stored pool and work unit and the events on the wire with the model.
func (h *serviceModel) check(t *rapid.T) {
	for _, path := range modelPaths {
		h.checkPool(t, path)
	}
	for id, path := range h.unitPath {
		u, err := h.units.FindById(h.ctx, id)
		if err != nil || u.State() != h.entry(id).state || u.PathId().String() != path {
			t.Fatalf("stored unit %s: %v %v, model %v on %s", id, u, err, h.entry(id).state, path)
		}
	}
	if h.pub.encErr != nil {
		t.Fatalf("encode: %v", h.pub.encErr)
	}
	if !slices.Equal(h.pub.wire, h.wire) {
		t.Fatalf("wire %v\nmodel %v", h.pub.wire, h.wire)
	}
}

func (h *serviceModel) checkPool(t *rapid.T, path string) {
	got, err := h.pools.FindByPathId(h.ctx, modelPathId(t, path))
	p, ok := h.model[path]
	if !ok {
		if !errors.Is(err, ports.ErrNotFound) {
			t.Fatalf("pool %s exists (%v), model has none", path, err)
		}
		return
	}
	if err != nil || got.Mode() != p.mode || got.WIPLimit() != p.limit {
		t.Fatalf("pool %s: %v, model %v/%d", path, err, p.mode, p.limit)
	}
	checkEntries(t, path, got, p)
	if p.mode == release.ReleaseFed && p.count(workunit.Released) >= p.limit && p.nextPending() >= 0 {
		h.reached["saturated"]++
	}
}

func checkEntries(t *rapid.T, path string, got *release.WorkPool, p *modelPool) {
	entries := got.Entries()
	if len(entries) != len(p.entries) || got.WIP() != p.count(workunit.Released) || got.BacklogDepth() != p.count(workunit.Pending) {
		t.Fatalf("pool %s: %d entries WIP %d backlog %d, model %+v", path, len(entries), got.WIP(), got.BacklogDepth(), p.entries)
	}
	for i, e := range p.entries {
		g := entries[i]
		if g.WorkUnitId != e.id || g.Released != (e.state != workunit.Pending) || g.Completed != (e.state == workunit.Completed) {
			t.Fatalf("pool %s entry %d = %+v, model %+v", path, i, g, e)
		}
	}
}

func runServiceModel(t *rapid.T, reached map[string]int) {
	h := newServiceModel()
	t.Repeat(map[string]func(*rapid.T){
		"enqueue":   h.doEnqueue,
		"release":   h.doRelease,
		"complete":  h.doComplete,
		"configure": h.doConfigure,
		"":          h.check,
	})
	for k, v := range h.reached {
		reached[k] += v
	}
}

// TestWorkPlanningServiceModelProp drives enqueue / release / TaskCompleted / configure through
// the real use cases over the in-memory adapters: errors, handed-out units, outcomes, every
// stored pool entry and unit state follow the model; a replayed TaskCompleted event id is
// AlreadyProcessed and publishes nothing; a refused completion rolls its mark back so a retry
// is applied; the CloudEvents on the wire (type, subject, count, order) are the model's.
func TestWorkPlanningServiceModelProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) { runServiceModel(t, map[string]int{}) })
}

// TestWorkPlanningServiceModelPropCoverage: the run reached every outcome the model predicts.
func TestWorkPlanningServiceModelPropCoverage(t *testing.T) {
	reached := map[string]int{}
	rapid.Check(t, func(t *rapid.T) { runServiceModel(t, reached) })
	applied, replay := fmt.Sprintf("complete:%d:<nil>", usecases.TaskCompletedApplied), fmt.Sprintf("complete:%d:<nil>", usecases.TaskCompletedAlreadyProcessed)
	unknown, again := fmt.Sprintf("complete:%d:<nil>", usecases.TaskCompletedUnknownWorkUnit), fmt.Sprintf("complete:%d:<nil>", usecases.TaskCompletedAlreadyCompleted)
	notReleased := fmt.Sprintf("complete:%d:%v", usecases.TaskCompletedApplied, workunit.ErrNotReleased)
	for _, k := range []string{
		"enqueueRefused", "saturated", applied, replay, unknown, again, notReleased,
		fmt.Sprintf("release:%v", ports.ErrNotFound), fmt.Sprintf("release:%v", release.ErrEmptyPool), fmt.Sprintf("release:%v", release.ErrWIPLimitReached),
	} {
		if reached[k] == 0 {
			t.Fatalf("never reached %q: %v", k, reached)
		}
	}
}
