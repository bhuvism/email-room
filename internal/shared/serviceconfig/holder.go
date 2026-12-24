package serviceconfig

import (
	"context"
	"log"
	"sync/atomic"
	"time"

	"emailroom/internal/shared/models"
	"emailroom/internal/shared/mongostore"
)

// Holder caches the imap_service IMAPConfiguration in memory and refreshes
// it on a ticker so Mongo edits take effect without a pod restart.
//
// Reads are lock-free via atomic.Pointer — Snapshot() returns a stable
// pointer to the most recently loaded config. Consumers must treat the
// returned struct as immutable.
//
// Not every field benefits from hot-reload: values consumed at construction
// time (regex compiles, cron registration, fixed-size pools) keep their
// startup snapshot until the pod restarts. Per-operation reads do see the
// latest snapshot on the next call.
type Holder struct {
	mongo *mongostore.Store
	cfg   atomic.Pointer[models.IMAPConfiguration]
}

// New seeds the holder with a value already loaded synchronously at startup
// so the first consumer doesn't race the first refresh tick.
func New(mongo *mongostore.Store, initial *models.IMAPConfiguration) *Holder {
	h := &Holder{mongo: mongo}
	h.cfg.Store(initial)
	return h
}

// Snapshot returns the most recently loaded config. The returned pointer is
// stable for the caller's use but may be replaced by the next refresh; do
// not retain it across operation boundaries if you want fresh values.
func (h *Holder) Snapshot() *models.IMAPConfiguration {
	return h.cfg.Load()
}

func (h *Holder) ShouldPushToDownstreamQueue() bool {
	return h.cfg.Load().PushToDownstreamQueue
}

// Refresh re-reads imap_service from Mongo. On error the previous snapshot
// is kept so a transient DB blip does not flip behavior.
func (h *Holder) Refresh(ctx context.Context) error {
	cfg, err := h.mongo.GetIMAPServiceConfig(ctx)
	if err != nil {
		return err
	}
	h.cfg.Store(&cfg.Configuration)
	return nil
}

// RunRefresh blocks until ctx is cancelled; call it in its own goroutine.
func (h *Holder) RunRefresh(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := h.Refresh(ctx); err != nil {
				log.Printf("[serviceconfig] refresh failed (keeping previous snapshot): %v", err)
				continue
			}
			log.Printf("[serviceconfig] refreshed (push_to_downstream_queue=%t)", h.ShouldPushToDownstreamQueue())
		}
	}
}
