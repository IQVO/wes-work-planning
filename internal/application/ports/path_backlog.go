package ports

import (
	"context"
	"time"

	"github.com/claudioed/wes-work-planning/internal/domain/shared"
)

// PathBacklogRepo is the grouped backlog query and the per-key publication
// record behind the backlog snapshot (ADR-0060). Work units with no site
// belong to no key.
type PathBacklogRepo interface {
	// Keys returns every key with open work, plus every key whose last
	// publication carried open work, ordered by (site, path).
	Keys(ctx context.Context) ([]shared.PathBacklogKey, error)
	// SitelessOpenUnits counts the open units that no snapshot can carry.
	SitelessOpenUnits(ctx context.Context) (int, error)
	// Claim returns key's last publication and LOCKS it for the enclosing
	// UnitOfWork. claimed is false when another replica holds it.
	Claim(ctx context.Context, key shared.PathBacklogKey) (last shared.PathBacklogPublication, claimed bool, err error)
	// Backlog reads key's open work and the units completed in [from, to).
	Backlog(ctx context.Context, key shared.PathBacklogKey, from, to time.Time) (shared.PathBacklog, error)
	// Save records a publication in the enclosing UnitOfWork.
	Save(ctx context.Context, key shared.PathBacklogKey, publication shared.PathBacklogPublication) error
}

// PathBacklogMetrics is the publisher's telemetry port. A nil
// PathBacklogMetrics records nothing.
type PathBacklogMetrics interface {
	// SitelessUnits reports the open units left out of the last pass.
	SitelessUnits(ctx context.Context, units int)
	// PublishFailed counts one key whose snapshot failed; the next pass
	// retries it.
	PublishFailed(ctx context.Context)
}
