package memory

import (
	"context"
	"slices"
	"strings"

	"github.com/claudioed/wes-work-planning/internal/application/ports"
	"github.com/claudioed/wes-work-planning/internal/domain/shared"
)

var _ ports.WorkPoolPaths = (*WorkPoolRepo)(nil)

// PathIds implements ports.WorkPoolPaths: every stored pool's path, in id
// order.
func (r *WorkPoolRepo) PathIds(_ context.Context) ([]shared.PathId, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]shared.PathId, 0, len(r.byPath))
	for _, p := range r.byPath {
		out = append(out, p.PathId())
	}
	slices.SortFunc(out, func(a, b shared.PathId) int { return strings.Compare(a.String(), b.String()) })
	return out, nil
}
