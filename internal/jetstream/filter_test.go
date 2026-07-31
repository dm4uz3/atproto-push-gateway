package jetstream

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/dracoblue/atproto-push-gateway/internal/store"
)

// newFilterTestConsumer returns a consumer whose store has one registered
// recipient (did:plc:target) and a completed follow backfill, i.e. the state
// where follows-based filtering is actually enforced.
func newFilterTestConsumer(t *testing.T) (*Consumer, *store.Store, *captureSender) {
	t.Helper()

	s, err := store.New(":memory:")
	if err != nil {
		t.Fatalf("store.New: %v", err)
	}
	t.Cleanup(func() { s.Close() })

	if err := s.RegisterToken("did:plc:target", "android", "tok", "app.witchsky.dev"); err != nil {
		t.Fatalf("RegisterToken: %v", err)
	}
	if _, err := s.ClaimFollowsBackfill("did:plc:target"); err != nil {
		t.Fatalf("ClaimFollowsBackfill: %v", err)
	}
	if err := s.MarkFollowsBackfillComplete("did:plc:target"); err != nil {
		t.Fatalf("MarkFollowsBackfillComplete: %v", err)
	}

	sender := &captureSender{}
	c := &Consumer{
		store:        s,
		sender:       sender,
		fetchTimeout: time.Second,
	}
	return c, s, sender
}

func TestShouldNotifyFiltersStrangers(t *testing.T) {
	c, s, _ := newFilterTestConsumer(t)

	for _, reason := range []string{reasonLike, reasonReply, reasonRepost, reasonQuote, reasonMention} {
		if c.shouldNotify("did:plc:stranger", "did:plc:target", reason) {
			t.Errorf("a %s from a stranger passed the filter", reason)
		}
	}

	if err := s.AddFollow("did:plc:target", "did:plc:friend", "rk1"); err != nil {
		t.Fatalf("AddFollow: %v", err)
	}
	for _, reason := range []string{reasonLike, reasonReply} {
		if !c.shouldNotify("did:plc:friend", "did:plc:target", reason) {
			t.Errorf("a %s from someone the target follows was filtered out", reason)
		}
	}

	// A stranger's follow or verification is exactly the notification you
	// don't want to lose, so those stay unfiltered.
	for _, reason := range []string{reasonFollow, reasonVerified, reasonUnverified} {
		if !c.shouldNotify("did:plc:stranger", "did:plc:target", reason) {
			t.Errorf("a %s from a stranger was filtered out; that reason is not follows-only", reason)
		}
	}

	if c.filteredEvents.Load() != 5 {
		t.Errorf("filteredEvents = %d, want 5", c.filteredEvents.Load())
	}
}

func TestShouldNotifyPassesEverythingUntilBackfillCompletes(t *testing.T) {
	c, _, _ := newFilterTestConsumer(t)

	// A second recipient who registered but whose follow backfill hasn't
	// finished. Enforcing follows-only here would silently drop everything.
	if err := c.store.RegisterToken("did:plc:fresh", "android", "tok2", "app.witchsky.dev"); err != nil {
		t.Fatalf("RegisterToken: %v", err)
	}

	if !c.shouldNotify("did:plc:stranger", "did:plc:fresh", reasonLike) {
		t.Error("notifications were filtered for a DID with an incomplete follow backfill")
	}
}

func TestHandleLikeSkipsAppViewFetchWhenFiltered(t *testing.T) {
	// The filter has to run before enrichment, otherwise every like on the
	// network still costs an AppView round trip.
	prov := &fakePostTextProvider{text: "whatever", ok: true}
	c, _, sender := newFilterTestConsumer(t)
	c.postText = prov

	rawLike := json.RawMessage(`{
		"$type": "app.bsky.feed.like",
		"subject": {"uri": "at://did:plc:target/app.bsky.feed.post/xyz", "cid": "bafy"}
	}`)
	c.handleLike("did:plc:stranger", "rk1", rawLike)

	prov.mu.Lock()
	calls := len(prov.calls)
	prov.mu.Unlock()
	if calls != 0 {
		t.Errorf("post text provider was called %d times for a filtered like, want 0", calls)
	}

	sender.mu.Lock()
	defer sender.mu.Unlock()
	if len(sender.sent) != 0 {
		t.Errorf("sender got %d notifications for a filtered like, want 0", len(sender.sent))
	}
}

func TestHandleFollowRecordsTheEdgeForRegisteredUsers(t *testing.T) {
	c, s, _ := newFilterTestConsumer(t)

	raw := json.RawMessage(`{"$type": "app.bsky.graph.follow", "subject": "did:plc:newfriend"}`)
	c.handleFollow("did:plc:target", "rk9", raw)

	if !s.IsFollowing("did:plc:target", "did:plc:newfriend") {
		t.Fatal("a live follow by a registered user was not mirrored into the store")
	}
	// ...so their likes start arriving immediately, without a re-backfill.
	if !c.shouldNotify("did:plc:newfriend", "did:plc:target", reasonLike) {
		t.Error("a like from a freshly followed account was filtered out")
	}

	// Someone else's follow is not our business to store.
	c.handleFollow("did:plc:stranger", "rk10", raw)
	if s.IsFollowing("did:plc:stranger", "did:plc:newfriend") {
		t.Error("stored a follow for an unregistered DID")
	}

	c.handleFollowDelete("did:plc:target", "rk9")
	if s.IsFollowing("did:plc:target", "did:plc:newfriend") {
		t.Error("unfollow was not applied")
	}
	if c.shouldNotify("did:plc:newfriend", "did:plc:target", reasonLike) {
		t.Error("a like from an unfollowed account passed the filter")
	}
}
