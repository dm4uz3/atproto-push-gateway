package store

import (
	"fmt"
	"path/filepath"
	"sync"
	"testing"
)

// registrations race the jetstream workers and backfills for the write lock,
// and losing that race must mean waiting, not dropping someone's token.
func TestRegisterTokenSurvivesConcurrentWriters(t *testing.T) {
	// needs a real file, every pooled connection to :memory: gets its own db
	s, err := New(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer s.Close()

	const workers, perWorker = 8, 50
	var wg sync.WaitGroup
	for w := range workers {
		wg.Add(2)
		go func() {
			defer wg.Done()
			for i := range perWorker {
				did := fmt.Sprintf("did:plc:user-%d-%d", w, i)
				if err := s.RegisterToken(did, "android", "token", "app"); err != nil {
					t.Errorf("RegisterToken: %v", err)
				}
			}
		}()
		go func() {
			defer wg.Done()
			for i := range perWorker {
				if err := s.AddFollow(fmt.Sprintf("did:plc:f%d", w), fmt.Sprintf("did:plc:t%d", i), fmt.Sprint(i)); err != nil {
					t.Errorf("AddFollow: %v", err)
				}
			}
		}()
	}
	wg.Wait()
}
