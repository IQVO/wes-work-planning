package memory

import (
	"context"
	"sync"

	"github.com/claudioed/wes-work-planning/internal/application/ports"
	"github.com/claudioed/wes-work-planning/internal/domain/flowsignal"
	"github.com/claudioed/wes-work-planning/internal/domain/shared"
)

// FlowSignalLatchRepo is the in-memory ports.FlowSignalLatchRepo used by
// unit tests (the runtime is Postgres only, ADR-0044). It stores copies, and
// HoldForTest simulates another replica holding a path's lock.
type FlowSignalLatchRepo struct {
	mu     sync.Mutex
	byPath map[string]flowsignal.PathLatches
	held   map[string]bool
}

var _ ports.FlowSignalLatchRepo = (*FlowSignalLatchRepo)(nil)

// NewFlowSignalLatchRepo returns an empty repository.
func NewFlowSignalLatchRepo() *FlowSignalLatchRepo {
	return &FlowSignalLatchRepo{byPath: map[string]flowsignal.PathLatches{}, held: map[string]bool{}}
}

// ClaimForSampling implements ports.FlowSignalLatchRepo.
func (r *FlowSignalLatchRepo) ClaimForSampling(_ context.Context, pathId shared.PathId) (*flowsignal.PathLatches, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.held[pathId.String()] {
		return nil, false, nil
	}
	stored, ok := r.byPath[pathId.String()]
	if !ok {
		return flowsignal.NewPathLatches(pathId), true, nil
	}
	cp := stored
	return &cp, true, nil
}

// Save implements ports.FlowSignalLatchRepo.
func (r *FlowSignalLatchRepo) Save(_ context.Context, latches *flowsignal.PathLatches) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.byPath[latches.PathId().String()] = *latches
	return nil
}

// HoldForTest makes ClaimForSampling refuse pathId until the returned func
// is called, the way another replica's row lock would.
func (r *FlowSignalLatchRepo) HoldForTest(pathId shared.PathId) (release func()) {
	r.mu.Lock()
	r.held[pathId.String()] = true
	r.mu.Unlock()
	return func() {
		r.mu.Lock()
		delete(r.held, pathId.String())
		r.mu.Unlock()
	}
}
