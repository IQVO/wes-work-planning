package memory

import (
	"cmp"
	"context"
	"slices"
	"sync"
	"time"

	"github.com/claudioed/wes-work-planning/internal/application/ports"
	"github.com/claudioed/wes-work-planning/internal/domain/shared"
	"github.com/claudioed/wes-work-planning/internal/domain/workunit"
)

// PathBacklogRepo is the in-memory ports.PathBacklogRepo over a WorkUnitRepo
// (ADR-0060), a test double like the rest of this package.
type PathBacklogRepo struct {
	units *WorkUnitRepo

	mu           sync.Mutex
	publications map[shared.PathBacklogKey]shared.PathBacklogPublication
}

var _ ports.PathBacklogRepo = (*PathBacklogRepo)(nil)

// NewPathBacklogRepo reads the backlog from units.
func NewPathBacklogRepo(units *WorkUnitRepo) *PathBacklogRepo {
	return &PathBacklogRepo{units: units, publications: map[shared.PathBacklogKey]shared.PathBacklogPublication{}}
}

func isOpen(u *workunit.WorkUnit) bool {
	return u.State() == workunit.Pending || u.State() == workunit.Released
}

// Keys implements ports.PathBacklogRepo.
func (r *PathBacklogRepo) Keys(context.Context) ([]shared.PathBacklogKey, error) {
	set := map[shared.PathBacklogKey]bool{}
	r.units.mu.RLock()
	for _, u := range r.units.byId {
		if isOpen(u) && u.SiteId() != "" {
			set[shared.PathBacklogKey{SiteId: u.SiteId(), PathId: u.PathId()}] = true
		}
	}
	r.units.mu.RUnlock()
	r.mu.Lock()
	defer r.mu.Unlock()
	for key, p := range r.publications {
		if p.Open {
			set[key] = true
		}
	}
	keys := make([]shared.PathBacklogKey, 0, len(set))
	for key := range set {
		keys = append(keys, key)
	}
	slices.SortFunc(keys, func(a, b shared.PathBacklogKey) int {
		return cmp.Or(cmp.Compare(a.SiteId, b.SiteId), cmp.Compare(a.PathId.String(), b.PathId.String()))
	})
	return keys, nil
}

// SitelessOpenUnits implements ports.PathBacklogRepo.
func (r *PathBacklogRepo) SitelessOpenUnits(context.Context) (int, error) {
	r.units.mu.RLock()
	defer r.units.mu.RUnlock()
	n := 0
	for _, u := range r.units.byId {
		if isOpen(u) && u.SiteId() == "" {
			n++
		}
	}
	return n, nil
}

// Claim implements ports.PathBacklogRepo; a single process never contends.
func (r *PathBacklogRepo) Claim(_ context.Context, key shared.PathBacklogKey) (shared.PathBacklogPublication, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.publications[key], true, nil
}

// Backlog implements ports.PathBacklogRepo.
func (r *PathBacklogRepo) Backlog(_ context.Context, key shared.PathBacklogKey, from, to time.Time) (shared.PathBacklog, error) {
	r.units.mu.RLock()
	defer r.units.mu.RUnlock()
	var backlog shared.PathBacklog
	byCutoff := map[time.Time]shared.BacklogBucket{}
	for _, u := range r.units.byId {
		if u.SiteId() != key.SiteId || !u.PathId().Equals(key.PathId) {
			continue
		}
		if completedIn(u, from, to) {
			backlog.CompletedUnits++
		}
		if isOpen(u) {
			addToBucket(byCutoff, u)
		}
	}
	for _, b := range byCutoff {
		backlog.Buckets = append(backlog.Buckets, b)
	}
	slices.SortFunc(backlog.Buckets, func(a, b shared.BacklogBucket) int { return a.CutoffAt.Compare(b.CutoffAt) })
	return backlog, nil
}

func completedIn(u *workunit.WorkUnit, from, to time.Time) bool {
	done := u.CompletedAt()
	return u.State() == workunit.Completed && done != nil && !done.Before(from) && done.Before(to)
}

func addToBucket(byCutoff map[time.Time]shared.BacklogBucket, u *workunit.WorkUnit) {
	cutoff := u.CPT().Time().UTC()
	b := byCutoff[cutoff]
	b.CutoffAt = cutoff
	if u.State() == workunit.Pending {
		b.PendingUnits++
	} else {
		b.ReleasedUnits++
	}
	byCutoff[cutoff] = b
}

// Save implements ports.PathBacklogRepo.
func (r *PathBacklogRepo) Save(_ context.Context, key shared.PathBacklogKey, p shared.PathBacklogPublication) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.publications[key] = p
	return nil
}
