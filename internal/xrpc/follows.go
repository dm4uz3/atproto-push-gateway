package xrpc

import (
	"log"
)

// backfillFollows mirrors a registered DID's existing follow records into the
// store. Unlike blocks, this one is all-or-nothing: the DID is only marked
// complete if every page landed, because "only notify me about people I
// follow" filtering is gated on that mark. A half-mirrored follow set that
// looked complete would silently swallow notifications, which is
// indistinguishable from the gateway being broken.
func (h *Handler) backfillFollows(actorDID string) {
	// 100 records/page. Follow lists are much longer than block lists, so this
	// cap is 5000 pages' worth of headroom above what anyone here has.
	const maxPages = 100

	total, err := h.backfillRecords(actorDID, "app.bsky.graph.follow", maxPages,
		func(subjectDID, rkey string) error {
			return h.store.AddFollow(actorDID, subjectDID, rkey)
		})
	if err != nil {
		log.Printf("[follows-backfill] %s: %v (got %d follows before failing; releasing the claim to retry on next register)", actorDID, err, total)
		if rerr := h.store.ReleaseFollowsBackfill(actorDID); rerr != nil {
			log.Printf("[follows-backfill] %s: release error: %v", actorDID, rerr)
		}
		return
	}

	if err := h.store.MarkFollowsBackfillComplete(actorDID); err != nil {
		log.Printf("[follows-backfill] %s: complete error: %v", actorDID, err)
		return
	}

	log.Printf("[follows-backfill] %s: seeded %d follows, follows-based filtering is now live for this DID", actorDID, total)
}

// StartPendingFollowsBackfills kicks the backfill for every already-registered
// DID that doesn't have one yet. Without this, filtering would stay off for
// existing users until each of them next opened the app and re-registered a
// push token, which could be days.
func (h *Handler) StartPendingFollowsBackfills() {
	for _, did := range h.store.RegisteredDIDs() {
		h.maybeStartFollowsBackfill(did)
	}
}

// maybeStartFollowsBackfill claims and runs the follow backfill for this DID
// if nobody else has. Claims that never complete are cleared at startup, so a
// failed run retries the next time the app registers its push token.
func (h *Handler) maybeStartFollowsBackfill(actorDID string) {
	claimed, err := h.store.ClaimFollowsBackfill(actorDID)
	if err != nil {
		log.Printf("[follows-backfill] claim error: %v", err)
		return
	}
	if !claimed {
		return
	}
	go h.backfillFollows(actorDID)
}
