package shared

import "time"

// PathBacklogKey identifies one backlog snapshot stream (ADR-0060).
type PathBacklogKey struct {
	SiteId string
	PathId PathId
}

// PathBacklogPublication is what was last published for a key. The zero value
// means never published.
type PathBacklogPublication struct {
	// Version is the last published snapshot's version; it only grows.
	Version int64
	// ObservedAt is that snapshot's observation time.
	ObservedAt time.Time
	// Open reports that it carried open work, so a drain is still to be told.
	Open bool
}

// PathBacklog is one key's work as stored: its open work by CPT cutoff, in
// ascending cutoff order, and the units completed in the asked window.
type PathBacklog struct {
	Buckets        []BacklogBucket
	CompletedUnits int
}
