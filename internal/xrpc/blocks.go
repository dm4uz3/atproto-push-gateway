package xrpc

import (
	"log"
)

// backfillBlocks fetches historical block records from the DID's PDS and seeds
// them into the store. Runs asynchronously. A failed run leaves the claim
// uncompleted, which the next startup clears so it retries; blocks created
// while we weren't looking still land via the live Jetstream path.
func (h *Handler) backfillBlocks(actorDID string) {
	const maxPages = 20 // safety: 100 records/page * 20 = 2000 blocks max

	total, err := h.backfillRecords(actorDID, "app.bsky.graph.block", maxPages,
		func(subjectDID, rkey string) error {
			if err := h.store.AddBlock(actorDID, subjectDID, rkey); err != nil {
				log.Printf("[blocks-backfill] %s: add: %v", actorDID, err)
			}
			return nil
		})
	if err != nil {
		log.Printf("[blocks-backfill] %s: %v (seeded %d before giving up; will retry)", actorDID, err, total)
		return
	}

	if err := h.store.MarkBlocksBackfillComplete(actorDID); err != nil {
		log.Printf("[blocks-backfill] %s: complete error: %v", actorDID, err)
		return
	}

	log.Printf("[blocks-backfill] %s: seeded %d existing blocks", actorDID, total)
}

// StartPendingBlocksBackfills kicks the backfill for every already-registered
// DID that doesn't have a completed one. See StartPendingFollowsBackfills.
func (h *Handler) StartPendingBlocksBackfills() {
	for _, did := range h.store.RegisteredDIDs() {
		h.maybeStartBlocksBackfill(did)
	}
}

// maybeStartBlocksBackfill claims the backfill for this DID via
// MarkBlocksBackfilled and runs it asynchronously if claimed.
func (h *Handler) maybeStartBlocksBackfill(actorDID string) {
	claimed, err := h.store.MarkBlocksBackfilled(actorDID)
	if err != nil {
		log.Printf("[blocks-backfill] claim error: %v", err)
		return
	}
	if !claimed {
		return
	}
	go h.backfillBlocks(actorDID)
}
