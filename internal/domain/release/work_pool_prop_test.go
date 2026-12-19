package release

import (
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/wes-work-planning/internal/domain/automation"
	"github.com/claudioed/wes-work-planning/internal/domain/shared"
)

type propState int

const (
	propPending propState = iota
	propReleased
	propCompleted
)

type propEntry struct {
	id    string
	cpt   time.Time
	state propState
}

const propAlarm = 3

var propBase = time.Date(2026, 10, 8, 8, 0, 0, 0, time.UTC)

// poolHarness drives a WorkPool and an independent, deliberately naive model of it with the same
// random commands; every command must give the same answer (including the exact error), and after
// every command the pool's whole observable state must equal the model's.
type poolHarness struct {
	pool     *WorkPool
	mode     FeedMode
	limit    int
	alarm    int
	entries  []propEntry
	bindings []automation.Binding
	version  int64
}

func newPoolHarness(t *rapid.T) *poolHarness {
	mode := rapid.SampledFrom([]FeedMode{ReleaseFed, FlowFed}).Draw(t, "mode")
	limit := rapid.IntRange(1, 4).Draw(t, "limit")
	pid, err := shared.NewPathId("pick-a")
	if err != nil {
		t.Fatal(err)
	}
	alarm := rapid.IntRange(0, propAlarm).Draw(t, "alarm")
	return &poolHarness{pool: NewWorkPool(pid, mode, limit, alarm), mode: mode, limit: limit, alarm: alarm}
}

func drawID(t *rapid.T) string {
	return fmt.Sprintf("w%d", rapid.IntRange(0, 6).Draw(t, "id"))
}

func drawCPT(t *rapid.T) time.Time {
	return propBase.Add(time.Duration(rapid.IntRange(0, 4).Draw(t, "cpt")) * time.Minute)
}

func (h *poolHarness) find(id string) int {
	return slices.IndexFunc(h.entries, func(e propEntry) bool { return e.id == id })
}

func (h *poolHarness) count(s propState) int {
	n := 0
	for _, e := range h.entries {
		if e.state == s {
			n++
		}
	}
	return n
}

func (h *poolHarness) full() bool { return h.mode == ReleaseFed && h.count(propReleased) >= h.limit }

func sameErr(t *rapid.T, op string, got, want error) {
	if !errors.Is(got, want) {
		t.Fatalf("%s: got error %v, model says %v", op, got, want)
	}
}

func (h *poolHarness) enqueue(t *rapid.T) {
	id, cpt := drawID(t), drawCPT(t)
	var want error
	if h.find(id) >= 0 {
		want = ErrDuplicateEntry
	} else {
		h.entries = append(h.entries, propEntry{id: id, cpt: cpt})
	}
	sameErr(t, "Enqueue", h.pool.Enqueue(id, shared.NewCPT(cpt)), want)
}

func (h *poolHarness) releaseNext(t *rapid.T) {
	best := -1
	for i, e := range h.entries {
		if e.state == propPending && (best == -1 || e.cpt.Before(h.entries[best].cpt)) {
			best = i
		}
	}
	var want error
	wantID := ""
	switch {
	case best == -1:
		want = ErrEmptyPool
	case h.full():
		want = ErrWIPLimitReached
	default:
		h.entries[best].state = propReleased
		wantID = h.entries[best].id
	}
	got, err := h.pool.ReleaseNext()
	sameErr(t, "ReleaseNext", err, want)
	if got != wantID {
		t.Fatalf("ReleaseNext released %q, model says %q", got, wantID)
	}
	if err == nil && h.mode == ReleaseFed && h.pool.WIP() > h.limit {
		t.Fatalf("ReleaseNext pushed WIP %d past the limit %d", h.pool.WIP(), h.limit)
	}
}

func (h *poolHarness) release(t *rapid.T) {
	id := drawID(t)
	i := h.find(id)
	var want error
	switch {
	case i < 0:
		want = ErrUnknownEntry
	case h.entries[i].state != propPending:
		want = ErrAlreadyReleased
	case h.full():
		want = ErrWIPLimitReached
	default:
		h.entries[i].state = propReleased
	}
	sameErr(t, "Release", h.pool.Release(id), want)
}

func (h *poolHarness) withdraw(t *rapid.T) {
	id := drawID(t)
	i := h.find(id)
	var want error
	switch {
	case i < 0:
		want = ErrUnknownEntry
	case h.entries[i].state != propPending:
		want = ErrAlreadyReleased
	default:
		h.entries = slices.Delete(h.entries, i, i+1)
	}
	sameErr(t, "Withdraw", h.pool.Withdraw(id), want)
}

func (h *poolHarness) complete(t *rapid.T) {
	id := drawID(t)
	i := h.find(id)
	var want error
	switch {
	case i < 0:
		want = ErrUnknownEntry
	case h.entries[i].state == propPending:
		want = ErrNotReleased
	default:
		h.entries[i].state = propCompleted
	}
	sameErr(t, "Complete", h.pool.Complete(id), want)
}

func (h *poolHarness) configure(t *rapid.T) {
	mode := rapid.SampledFrom([]FeedMode{ReleaseFed, FlowFed, FeedMode(7)}).Draw(t, "newMode")
	limit := rapid.SampledFrom([]int{-1, 0, 1, 2, 3, 5, MaxWIPLimit, MaxWIPLimit + 1}).Draw(t, "newLimit")
	var want error
	wantChanged := false
	switch {
	case mode != ReleaseFed && mode != FlowFed:
		want = ErrUnknownFeedMode
	case limit <= 0 || limit > MaxWIPLimit:
		want = ErrInvalidWIPLimit
	case mode != h.mode || limit != h.limit:
		h.mode, h.limit, wantChanged = mode, limit, true
	}
	changed, err := h.pool.Configure(mode, limit)
	sameErr(t, "Configure", err, want)
	if changed != wantChanged {
		t.Fatalf("Configure(%v, %d) changed=%v, model says %v", mode, limit, changed, wantChanged)
	}
}

func (h *poolHarness) reconcile(t *rapid.T) {
	id := drawID(t)
	unitReleased, unitCompleted := rapid.Bool().Draw(t, "unitReleased"), rapid.Bool().Draw(t, "unitCompleted")
	i := h.find(id)
	var want error
	switch {
	case i < 0:
		want = ErrUnknownEntry
	case unitCompleted:
		h.entries[i].state = propCompleted
	case unitReleased && h.entries[i].state == propPending:
		h.entries[i].state = propReleased
	}
	sameErr(t, "Reconcile", h.pool.Reconcile(id, unitReleased, unitCompleted), want)
}

func (h *poolHarness) restore(t *rapid.T) {
	id, cpt := drawID(t), drawCPT(t)
	isReleased, isCompleted := rapid.Bool().Draw(t, "restoredReleased"), rapid.Bool().Draw(t, "restoredCompleted")
	var want error
	if h.find(id) >= 0 {
		want = ErrDuplicateEntry
	} else {
		st := propPending
		if isCompleted {
			st = propCompleted
		} else if isReleased {
			st = propReleased
		}
		h.entries = append(h.entries, propEntry{id: id, cpt: cpt, state: st})
	}
	sameErr(t, "RestoreEntry", h.pool.RestoreEntry(id, shared.NewCPT(cpt), isReleased, isCompleted), want)
}

func (h *poolHarness) setBindings(t *rapid.T) {
	in := drawBindings(t)
	var want error
	wantChanged := false
	if len(in) > MaxAutomationBindings || slices.ContainsFunc(in, func(b automation.Binding) bool { return !bindingValid(b) }) {
		want = ErrInvalidAutomationBinding
	} else {
		var next []automation.Binding
		for _, b := range in {
			if !slices.Contains(next, b) {
				next = append(next, b)
			}
		}
		wantChanged = !slices.Equal(next, h.bindings)
		h.bindings = next
	}
	changed, err := h.pool.SetAutomationBindings(in)
	sameErr(t, "SetAutomationBindings", err, want)
	if changed != wantChanged {
		t.Fatalf("SetAutomationBindings(%v) changed=%v, model says %v", in, changed, wantChanged)
	}
}

func (h *poolHarness) setVersion(t *rapid.T) {
	h.version = rapid.Int64Range(0, 1<<40).Draw(t, "version")
	h.pool.SetVersion(h.version)
}

func (h *poolHarness) check(t *rapid.T) {
	h.checkEntries(t)
	h.checkCounts(t)
	h.checkRehydrate(t)
}

// poolView is everything a WorkPool shows through its getters.
type poolView struct {
	Path      string
	Mode      FeedMode
	Limit     int
	Alarm     int
	Entries   []PoolEntrySnapshot
	Bindings  []automation.Binding
	Version   int64
	Backlog   int
	WIP       int
	Over      bool
	Remaining int
	Known     bool
}

func viewOf(p *WorkPool) string {
	remaining, known := p.RemainingCapacity()
	return fmt.Sprintf("%+v", poolView{
		Path: p.PathId().String(), Mode: p.Mode(), Limit: p.WIPLimit(), Alarm: p.AlarmThreshold(), Entries: p.Entries(),
		Bindings: p.AutomationBindings(), Version: p.Version(), Backlog: p.BacklogDepth(), WIP: p.WIP(),
		Over: p.IsOverAlarmThreshold(), Remaining: remaining, Known: known,
	})
}

// checkRehydrate rebuilds the pool the way a repository does (NewWorkPool + RestoreEntry +
// SetAutomationBindings + SetVersion from the getters) and requires the same view: every
// state a command reaches must survive persistence.
func (h *poolHarness) checkRehydrate(t *rapid.T) {
	cp := NewWorkPool(h.pool.PathId(), h.pool.Mode(), h.pool.WIPLimit(), h.pool.AlarmThreshold())
	for _, e := range h.pool.Entries() {
		if err := cp.RestoreEntry(e.WorkUnitId, e.CPT, e.Released, e.Completed); err != nil {
			t.Fatalf("RestoreEntry(%+v) refused a state the pool holds: %v", e, err)
		}
	}
	if _, err := cp.SetAutomationBindings(h.pool.AutomationBindings()); err != nil {
		t.Fatalf("SetAutomationBindings refused the stored bindings: %v", err)
	}
	cp.SetVersion(h.pool.Version())
	if got, want := viewOf(cp), viewOf(h.pool); got != want {
		t.Fatalf("rehydrated pool\n%s\nwant\n%s", got, want)
	}
	if !slices.Equal(h.pool.AutomationBindings(), h.bindings) || h.pool.Version() != h.version {
		t.Fatalf("bindings/version = %v/%d, model %v/%d", h.pool.AutomationBindings(), h.pool.Version(), h.bindings, h.version)
	}
}

// states labels the model state for the generator-coverage test.
func (h *poolHarness) states() []string {
	var out []string
	if h.count(propPending) > 0 {
		out = append(out, "pending")
	}
	if h.count(propReleased) > 0 {
		out = append(out, "released")
	}
	if h.count(propCompleted) > 0 {
		out = append(out, "completed")
	}
	if h.full() && h.count(propPending) > 0 {
		out = append(out, "saturated")
	}
	if h.mode == FlowFed && h.count(propReleased) > h.limit {
		out = append(out, "flowFedPastLimit")
	}
	if h.count(propPending) > h.alarm {
		out = append(out, "overAlarm")
	}
	if len(h.bindings) > 0 {
		out = append(out, "bound")
	}
	return out
}

func (h *poolHarness) checkEntries(t *rapid.T) {
	got := h.pool.Entries()
	if len(got) != len(h.entries) {
		t.Fatalf("pool holds %d entries, model %d", len(got), len(h.entries))
	}
	for i, e := range h.entries {
		g := got[i]
		wantReleased := e.state != propPending
		if g.WorkUnitId != e.id || !g.CPT.Time().Equal(e.cpt) || g.Released != wantReleased || g.Completed != (e.state == propCompleted) {
			t.Fatalf("entry %d is %+v, model says %+v", i, g, e)
		}
	}
}

func (h *poolHarness) checkCounts(t *rapid.T) {
	if h.pool.BacklogDepth() != h.count(propPending) || h.pool.WIP() != h.count(propReleased) {
		t.Fatalf("backlog/WIP = %d/%d, model %d/%d", h.pool.BacklogDepth(), h.pool.WIP(), h.count(propPending), h.count(propReleased))
	}
	if h.pool.Mode() != h.mode || h.pool.WIPLimit() != h.limit {
		t.Fatalf("mode/limit = %v/%d, model %v/%d", h.pool.Mode(), h.pool.WIPLimit(), h.mode, h.limit)
	}
	if h.pool.IsOverAlarmThreshold() != (h.count(propPending) > h.alarm) || h.pool.AlarmThreshold() != h.alarm {
		t.Fatalf("IsOverAlarmThreshold = %v with backlog %d", h.pool.IsOverAlarmThreshold(), h.count(propPending))
	}
	remaining, known := h.pool.RemainingCapacity()
	if known != (h.mode == ReleaseFed) || remaining < 0 || (known && remaining != max(0, h.limit-h.count(propReleased))) {
		t.Fatalf("RemainingCapacity = %d,%v with mode %v limit %d WIP %d", remaining, known, h.mode, h.limit, h.count(propReleased))
	}
}

// TestWorkPoolModelProp: any sequence of commands leaves the pool in the state the naive model
// predicts, with the same errors and changed flags: earliest-CPT-first handout, at-most-once
// release, the WIP ceiling on release-fed pools (never on flow-fed), completion freeing a slot,
// de-duplicated automation bindings, a refused command changing nothing, and every reached
// state surviving a repository round trip (NewWorkPool + RestoreEntry).
func TestWorkPoolModelProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) { runWorkPoolModel(t, nil) })
}

// TestWorkPoolModelPropCoverage: across the run every command ran and the model reached
// pending, released and completed entries, a saturated release-fed pool with work waiting, a
// flow-fed pool past its WIP number, a backlog over the alarm threshold and a bound pool.
func TestWorkPoolModelPropCoverage(t *testing.T) {
	cov := newModelCoverage()
	rapid.Check(t, func(t *rapid.T) { runWorkPoolModel(t, cov) })
	cov.require(t, "pending", "released", "completed", "saturated", "flowFedPastLimit", "overAlarm", "bound")
}

func runWorkPoolModel(t *rapid.T, cov *modelCoverage) {
	h := newPoolHarness(t)
	cov.repeat(t, map[string]func(*rapid.T){
		"enqueue":     h.enqueue,
		"releaseNext": h.releaseNext,
		"release":     h.release,
		"withdraw":    h.withdraw,
		"complete":    h.complete,
		"configure":   h.configure,
		"reconcile":   h.reconcile,
		"restore":     h.restore,
		"setBindings": h.setBindings,
		"setVersion":  h.setVersion,
	}, h.check, h.states)
}

// TestWorkPoolReleaseOrderProp: draining a release-fed pool with room for everything hands the work
// out in non-decreasing CPT order, each unit exactly once.
func TestWorkPoolReleaseOrderProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		n := rapid.IntRange(0, 12).Draw(t, "n")
		pid, _ := shared.NewPathId("pick-a")
		pool := NewWorkPool(pid, ReleaseFed, n+1, 0)
		for i := range n {
			if err := pool.Enqueue(fmt.Sprintf("u%d", i), shared.NewCPT(propBase.Add(time.Duration(rapid.IntRange(0, 30).Draw(t, "cpt"))*time.Minute))); err != nil {
				t.Fatal(err)
			}
		}
		cpts := map[string]time.Time{}
		for _, e := range pool.Entries() {
			cpts[e.WorkUnitId] = e.CPT.Time()
		}
		seen := map[string]bool{}
		var last time.Time
		for range n {
			id, err := NewReleasePolicy().Apply(pool)
			if err != nil {
				t.Fatalf("Apply: %v", err)
			}
			if seen[id] || cpts[id].Before(last) {
				t.Fatalf("released %q twice or out of CPT order (cpt %v after %v)", id, cpts[id], last)
			}
			seen[id], last = true, cpts[id]
		}
		if _, err := pool.ReleaseNext(); !errors.Is(err, ErrEmptyPool) {
			t.Fatalf("drained pool: got %v, want ErrEmptyPool", err)
		}
	})
}

func drawBinding(t *rapid.T) automation.Binding {
	return automation.Binding{
		Kind: rapid.SampledFrom([]automation.Kind{automation.KindAMRFleet, automation.KindASRS, automation.KindStation, "NOPE"}).Draw(t, "kind"),
		ID:   rapid.SampledFrom([]string{"a", "b", "c", "", "  "}).Draw(t, "bid"),
	}
}

// drawValidBinding draws only from the 9 valid bindings, so a list can reach the size limit
// without being refused for another reason.
func drawValidBinding(t *rapid.T) automation.Binding {
	return automation.Binding{
		Kind: rapid.SampledFrom([]automation.Kind{automation.KindAMRFleet, automation.KindASRS, automation.KindStation}).Draw(t, "vkind"),
		ID:   rapid.SampledFrom([]string{"a", "b", "c"}).Draw(t, "vid"),
	}
}

func drawBindings(t *rapid.T) []automation.Binding {
	draw := drawBinding
	if rapid.Bool().Draw(t, "validOnly") {
		draw = drawValidBinding
	}
	return rapid.SliceOfN(rapid.Custom(draw), 0, MaxAutomationBindings+3).Draw(t, "bindings")
}

func bindingValid(b automation.Binding) bool {
	_, err := automation.NewBinding(string(b.Kind), b.ID)
	return err == nil
}

// TestSetAutomationBindingsProp: more than MaxAutomationBindings or any invalid binding is refused
// and leaves the pool untouched; an accepted list is stored de-duplicated in first-seen order;
// repeating it reports no change; the getter returns a copy.
func TestSetAutomationBindingsProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		pid, _ := shared.NewPathId("pick-a")
		pool := NewWorkPool(pid, ReleaseFed, 1, 0)
		for range rapid.IntRange(1, 4).Draw(t, "rounds") {
			in := drawBindings(t)
			if len(in) > MaxAutomationBindings || slices.ContainsFunc(in, func(b automation.Binding) bool { return !bindingValid(b) }) {
				checkBindingsRefused(t, pool, in)
				continue
			}
			checkBindingsAccepted(t, pool, in)
		}
	})
}

func checkBindingsRefused(t *rapid.T, pool *WorkPool, in []automation.Binding) {
	before := pool.AutomationBindings()
	changed, err := pool.SetAutomationBindings(in)
	if !errors.Is(err, ErrInvalidAutomationBinding) || changed || !slices.Equal(pool.AutomationBindings(), before) {
		t.Fatalf("refused list %v: err=%v changed=%v stored=%v (was %v)", in, err, changed, pool.AutomationBindings(), before)
	}
}

func checkBindingsAccepted(t *rapid.T, pool *WorkPool, in []automation.Binding) {
	before := pool.AutomationBindings()
	changed, err := pool.SetAutomationBindings(in)
	if err != nil {
		t.Fatalf("valid list %v refused: %v", in, err)
	}
	var want []automation.Binding
	for _, b := range in {
		if !slices.Contains(want, b) {
			want = append(want, b)
		}
	}
	if got := pool.AutomationBindings(); !slices.Equal(got, want) || changed != !slices.Equal(before, want) {
		t.Fatalf("stored %v (changed=%v), want %v from %v (was %v)", got, changed, want, in, before)
	}
	if again, err := pool.SetAutomationBindings(in); err != nil || again {
		t.Fatalf("repeating %v: changed=%v err=%v", in, again, err)
	}
	if got := pool.AutomationBindings(); len(got) > 0 {
		got[0].ID = "mutated"
		if pool.AutomationBindings()[0].ID == "mutated" {
			t.Fatal("AutomationBindings leaks the pool's internal slice")
		}
	}
}

// TestParseRoundTripProp: the persisted forms of FeedMode and entry state parse back to what
// produced them, and any other string is refused.
func TestParseRoundTripProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		for _, m := range []FeedMode{ReleaseFed, FlowFed} {
			if got, err := ParseFeedMode(m.String()); err != nil || got != m {
				t.Fatalf("ParseFeedMode(%q) = %v, %v", m.String(), got, err)
			}
		}
		s := rapid.String().Draw(t, "s")
		if _, err := ParseFeedMode(s); (err == nil) != (s == "ReleaseFed" || s == "FlowFed") {
			t.Fatalf("ParseFeedMode(%q) error = %v", s, err)
		}
		rel, comp, err := ParseEntryState(s)
		switch s {
		case "pending", "released", "completed":
			want := map[string][2]bool{"pending": {false, false}, "released": {true, false}, "completed": {true, true}}[s]
			if err != nil || rel != want[0] || comp != want[1] {
				t.Fatalf("ParseEntryState(%q) = %v,%v,%v", s, rel, comp, err)
			}
		default:
			if !errors.Is(err, ErrUnknownEntryState) {
				t.Fatalf("ParseEntryState(%q) error = %v, want ErrUnknownEntryState", s, err)
			}
		}
	})
}
