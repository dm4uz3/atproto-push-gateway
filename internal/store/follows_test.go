package store

import (
	"path/filepath"
	"testing"
)

func TestFollowRoundTrip(t *testing.T) {
	s, err := New(":memory:")
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer s.Close()

	if err := s.AddFollow("did:plc:alice", "did:plc:bob", "rk1"); err != nil {
		t.Fatalf("AddFollow: %v", err)
	}

	if !s.IsFollowing("did:plc:alice", "did:plc:bob") {
		t.Error("alice should follow bob")
	}
	// Following is not symmetric, and the wrong direction here would mean
	// notifications reaching people who never followed anyone.
	if s.IsFollowing("did:plc:bob", "did:plc:alice") {
		t.Error("bob should not follow alice")
	}

	followed, err := s.RemoveFollowByRKey("did:plc:alice", "rk1")
	if err != nil {
		t.Fatalf("RemoveFollowByRKey: %v", err)
	}
	if followed != "did:plc:bob" {
		t.Errorf("RemoveFollowByRKey returned %q, want did:plc:bob", followed)
	}
	if s.IsFollowing("did:plc:alice", "did:plc:bob") {
		t.Error("alice should no longer follow bob")
	}

	// Unknown rkey is a no-op, not an error — Jetstream delivers deletes for
	// records we never recorded all the time.
	followed, err = s.RemoveFollowByRKey("did:plc:alice", "nope")
	if err != nil || followed != "" {
		t.Errorf("RemoveFollowByRKey(unknown) = (%q, %v), want (\"\", nil)", followed, err)
	}
}

func TestFollowsBackfillClaimLifecycle(t *testing.T) {
	s, err := New(":memory:")
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer s.Close()

	claimed, err := s.ClaimFollowsBackfill("did:plc:alice")
	if err != nil || !claimed {
		t.Fatalf("first claim = (%v, %v), want (true, nil)", claimed, err)
	}

	claimed, err = s.ClaimFollowsBackfill("did:plc:alice")
	if err != nil || claimed {
		t.Fatalf("second claim = (%v, %v), want (false, nil)", claimed, err)
	}

	// Claimed is not the same as complete: filtering must stay off until the
	// backfill actually finished.
	if s.HasCompleteFollows("did:plc:alice") {
		t.Error("HasCompleteFollows = true after a bare claim, want false")
	}

	if err := s.MarkFollowsBackfillComplete("did:plc:alice"); err != nil {
		t.Fatalf("MarkFollowsBackfillComplete: %v", err)
	}
	if !s.HasCompleteFollows("did:plc:alice") {
		t.Error("HasCompleteFollows = false after completion, want true")
	}
}

func TestIncompleteBackfillClaimIsRetriedAfterRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.db")

	s, err := New(path)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if _, err := s.ClaimFollowsBackfill("did:plc:alice"); err != nil {
		t.Fatalf("ClaimFollowsBackfill: %v", err)
	}
	if _, err := s.ClaimFollowsBackfill("did:plc:carol"); err != nil {
		t.Fatalf("ClaimFollowsBackfill: %v", err)
	}
	if err := s.MarkFollowsBackfillComplete("did:plc:carol"); err != nil {
		t.Fatalf("MarkFollowsBackfillComplete: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Reopening drops the never-completed claim so the next registerPush
	// tries again, but keeps the completed one.
	s2, err := New(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer s2.Close()

	claimed, err := s2.ClaimFollowsBackfill("did:plc:alice")
	if err != nil {
		t.Fatalf("ClaimFollowsBackfill: %v", err)
	}
	if !claimed {
		t.Error("alice's incomplete claim survived a restart; it should have been cleared for retry")
	}
	if !s2.HasCompleteFollows("did:plc:carol") {
		t.Error("carol's completed backfill was lost across a restart")
	}
}
